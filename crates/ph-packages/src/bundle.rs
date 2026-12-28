//! One file with a package for a server that has no folders. It is a plain tar
//! archive: first `powerhouse.json`, then each file in the order of the
//! manifest. So a server can check and store one file after the other while the
//! bytes arrive, and never holds the whole archive.
//!
//! The digest of the package is the one of its manifest, and the manifest has
//! the digest of each file. There is only one correct archive for a digest: a
//! change of any other byte is an error too.
use crate::{PackageManifest, VerifiedPackage, manifest::valid_digest, sha256, verify};
use ph_model::{ModelError, Result};
use std::{io::Write, mem::take};

/// The sizes that a server without folders accepts. It keeps the files of all
/// installed packages in its memory, and a Worker has 128 MB for everything.
pub const MAX_FILE: u64 = 8 * 1024 * 1024;
/// All files of one package.
pub const MAX_PACKAGE: u64 = 16 * 1024 * 1024;
/// The number of files of one package.
pub const MAX_FILES: usize = 256;

pub(crate) const MANIFEST: &str = "powerhouse.json";
const BLOCK: usize = 512;
/// Two empty blocks end an archive.
const END: usize = 2 * BLOCK;

fn invalid(text: impl Into<String>) -> ModelError {
    ModelError::Invalid(text.into())
}
/// A package is larger than a server without folders accepts.
fn too_large(text: String) -> ModelError {
    ModelError::Invalid(format!("the package is too large: {text}"))
}

/// The only header that is correct for a file.
fn header(path: &str, size: u64) -> Result<[u8; BLOCK]> {
    let long = || invalid(format!("the path {path} is too long for an archive"));
    let (folder, name) = match path.len() {
        ..=100 => ("", path),
        // The last part must fit, and a folder can take the rest.
        _ => split(path, 100).ok_or_else(long)?,
    };
    if folder.len() > 155 {
        return Err(long());
    }
    let mut block = [0; BLOCK];
    let mut put = |at: usize, text: &str| {
        block[at..at + text.len()].copy_from_slice(text.as_bytes());
    };
    put(0, name);
    put(100, "0000644");
    put(108, "0000000");
    put(116, "0000000");
    put(124, &format!("{size:011o}"));
    put(136, "00000000000");
    put(148, "        ");
    put(156, "0");
    put(257, "ustar\u{0}00");
    put(345, folder);
    let sum: u32 = block.iter().map(|byte| u32::from(*byte)).sum();
    block[148..156].copy_from_slice(format!("{sum:06o}\0 ").as_bytes());
    Ok(block)
}
/// The folder and the rest, which has at most this length.
fn split(path: &str, most: usize) -> Option<(&str, &str)> {
    let mut places = path.match_indices('/');
    let (at, _) = places.find(|(at, _)| path.len() - at - 1 <= most)?;
    Some((&path[..at], &path[at + 1..]))
}
fn padding(size: u64) -> usize {
    (size.next_multiple_of(BLOCK as u64) - size) as usize
}

/// Whether a server without folders can take a package with this manifest. The
/// sizes of its files are not in there.
fn accepted(manifest: &PackageManifest) -> Result<()> {
    verify::structure(manifest)?;
    if manifest.node_tree.is_some() {
        return Err(invalid(
            "the package needs its folder node_modules. Bundle its code first",
        ));
    }
    let count = manifest.artifacts.len();
    if count > MAX_FILES {
        return Err(too_large(format!(
            "it has {count} files, and {MAX_FILES} are allowed"
        )));
    }
    Ok(())
}
/// Count this file. `total` has the ones before it.
fn count(total: &mut u64, path: &str, size: u64) -> Result<()> {
    if size > MAX_FILE {
        return Err(too_large(format!(
            "{path} has {size} bytes, and {MAX_FILE} are allowed for one file"
        )));
    }
    *total += size;
    if *total > MAX_PACKAGE {
        return Err(too_large(format!(
            "its files have more than {MAX_PACKAGE} bytes"
        )));
    }
    Ok(())
}

/// Write the archive of a package. Returns the digest that a server needs with
/// it.
pub fn write(package: &VerifiedPackage, mut out: impl Write) -> anyhow::Result<String> {
    let manifest = &package.manifest;
    accepted(manifest)?;
    let text = manifest.canonical()?;
    let digest = sha256(&text);
    let mut total = 0;
    let mut file = |path: &str, bytes: &[u8]| -> anyhow::Result<()> {
        let size = bytes.len() as u64;
        out.write_all(&header(path, size)?)?;
        out.write_all(bytes)?;
        out.write_all(&[0; BLOCK][..padding(size)])?;
        Ok(())
    };
    file(MANIFEST, &text)?;
    for artifact in &manifest.artifacts {
        let bytes = package.bytes(&artifact.path)?;
        count(&mut total, &artifact.path, bytes.len() as u64)?;
        file(&artifact.path, &bytes)?;
    }
    out.write_all(&[0; END])?;
    out.flush()?;
    Ok(digest)
}

/// A complete part of an archive, whose digest is correct.
#[derive(Debug)]
pub enum Part {
    /// The first part.
    Manifest(Box<PackageManifest>),
    File {
        path: String,
        sha256: String,
        bytes: Vec<u8>,
    },
}

enum Step {
    Header,
    Content,
    Padding,
    End,
    Done,
}
/// Reads an archive while its bytes arrive.
pub struct Reader {
    digest: String,
    manifest: Option<Box<PackageManifest>>,
    /// The files that are complete.
    files: usize,
    total: u64,
    step: Step,
    /// The bytes of this step, and how many it needs.
    bytes: Vec<u8>,
    need: usize,
}
impl Reader {
    /// `digest` is the one of the package. Nothing else is accepted.
    pub fn new(digest: &str) -> Result<Self> {
        if !valid_digest(digest) {
            return Err(invalid(
                "expected the digest of a package, 64 small hexadecimal digits",
            ));
        }
        Ok(Self {
            digest: digest.to_owned(),
            manifest: None,
            files: 0,
            total: 0,
            step: Step::Header,
            bytes: vec![],
            need: BLOCK,
        })
    }
    /// The size of all files until now, without the manifest.
    pub fn size(&self) -> u64 {
        self.total
    }
    /// Take bytes from the start of `block`, up to the end of the next part.
    /// Without a part, all of them are taken, and more are needed.
    pub fn read(&mut self, block: &mut &[u8]) -> Result<Option<Part>> {
        loop {
            let (taken, rest) = block.split_at(block.len().min(self.need - self.bytes.len()));
            self.bytes.extend_from_slice(taken);
            *block = rest;
            if matches!(self.step, Step::Done) {
                return match block.is_empty() {
                    true => Ok(None),
                    false => Err(invalid("the archive has bytes after its end")),
                };
            }
            if self.bytes.len() < self.need {
                return Ok(None);
            }
            let bytes = take(&mut self.bytes);
            match self.step {
                Step::Header => self.header(&bytes)?,
                Step::Content => {
                    let part = self.content(bytes)?;
                    return Ok(Some(part));
                }
                Step::Padding | Step::End => {
                    if bytes.iter().any(|byte| *byte != 0) {
                        return Err(invalid("the archive has bytes that belong to no file"));
                    }
                    match self.step {
                        Step::Padding => self.next(),
                        _ => (self.step, self.need) = (Step::Done, 0),
                    }
                }
                Step::Done => {}
            }
        }
    }
    /// The bytes have ended.
    pub fn finish(self) -> Result<Box<PackageManifest>> {
        match (self.step, self.manifest) {
            (Step::Done, Some(manifest)) => Ok(manifest),
            _ => Err(invalid("the archive ended early")),
        }
    }
    /// The path of the file that this archive must have here.
    fn path(&self) -> Option<&str> {
        match &self.manifest {
            None => Some(MANIFEST),
            Some(manifest) => Some(&manifest.artifacts.get(self.files)?.path),
        }
    }
    fn next(&mut self) {
        (self.step, self.need) = match self.path() {
            Some(_) => (Step::Header, BLOCK),
            None => (Step::End, END),
        };
    }
    fn header(&mut self, block: &[u8]) -> Result<()> {
        let path = self.path().unwrap_or_default().to_owned();
        let expected = || invalid(format!("the archive does not have {path} at its place"));
        let digits = std::str::from_utf8(&block[124..135]).map_err(|_| expected())?;
        let size = u64::from_str_radix(digits, 8).map_err(|_| expected())?;
        if header(&path, size)? != block {
            return Err(expected());
        }
        if self.manifest.is_some() {
            count(&mut self.total, &path, size)?;
        } else if size > verify::MAX_MANIFEST {
            return Err(too_large(format!("{path} has {size} bytes")));
        }
        (self.step, self.need) = (Step::Content, size as usize);
        Ok(())
    }
    fn content(&mut self, bytes: Vec<u8>) -> Result<Part> {
        let pad = padding(bytes.len() as u64);
        let part = match &self.manifest {
            None => {
                let manifest = PackageManifest::parse(&bytes)?;
                // The text must be the canonical one, so that its digest is the
                // one of the package.
                if sha256(&bytes) != self.digest || manifest.digest()? != self.digest {
                    return Err(invalid(format!(
                        "digest mismatch for {MANIFEST}. The digest of a package is the SHA-256 of this file in its canonical form, with all fields"
                    )));
                }
                accepted(&manifest)?;
                let manifest = Box::new(manifest);
                self.manifest = Some(manifest.clone());
                Part::Manifest(manifest)
            }
            Some(manifest) => {
                let artifact = &manifest.artifacts[self.files];
                if sha256(&bytes) != artifact.sha256 {
                    let path = &artifact.path;
                    return Err(invalid(format!("digest mismatch for {path}")));
                }
                let part = Part::File {
                    path: artifact.path.clone(),
                    sha256: artifact.sha256.clone(),
                    bytes,
                };
                self.files += 1;
                part
            }
        };
        match pad {
            0 => self.next(),
            _ => (self.step, self.need) = (Step::Padding, pad),
        }
        Ok(part)
    }
}
