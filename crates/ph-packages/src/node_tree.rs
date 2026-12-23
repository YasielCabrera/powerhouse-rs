//! Digest a relocatable npm production installation without loading package code.
//! Hash canonical slash-separated names and type/size boundaries, including
//! empty directories. A new file can change Node resolution as much as an edit.
use ph_model::{ModelError, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    env::consts::{ARCH, OS},
    fs,
    io::{self, Read},
    path::Path,
};

const MAX_BYTES: u64 = 4 * 1024 * 1024 * 1024;
const MAX_ENTRIES: u64 = 500_000;
const MAX_DEPTH: usize = 96;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct NodeTree {
    pub sha256: String,
    pub entries: u64,
    pub bytes: u64,
    pub os: String,
    pub arch: String,
}

struct Scan {
    sum: Sha256,
    entries: u64,
    bytes: u64,
    buffer: Vec<u8>,
}

fn invalid(reason: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, reason)
}
impl Scan {
    fn directory(&mut self, path: &Path, depth: usize) -> io::Result<()> {
        if depth > MAX_DEPTH || !fs::symlink_metadata(path)?.is_dir() {
            return Err(invalid(
                "unexpected directory or symlink in Node dependencies",
            ));
        }
        let mut list = Vec::new();
        for item in fs::read_dir(path)? {
            let item = item?;
            self.entries += 1;
            if self.entries > MAX_ENTRIES {
                return Err(invalid("too many Node dependency entries"));
            }
            let name = item
                .file_name()
                .into_string()
                .map_err(|_| invalid("expected UTF-8 npm filenames"))?;
            if name.contains(['/', '\\', ':']) {
                return Err(invalid("invalid npm filename"));
            }
            list.push(name);
        }
        list.sort_unstable();
        for name in list {
            let child = path.join(&name);
            let info = fs::symlink_metadata(&child)?;
            self.sum.update((name.len() as u64).to_be_bytes());
            self.sum.update(name.as_bytes());
            if info.is_dir() {
                self.sum.update(b"D");
                self.directory(&child, depth + 1)?;
                self.sum.update(b"E");
            } else if info.is_file() {
                let length = info.len();
                if length > MAX_BYTES - self.bytes {
                    return Err(invalid("Node dependency tree too large"));
                }
                self.sum.update(b"F");
                self.sum.update(length.to_be_bytes());
                let mut file = fs::File::open(&child)?.take(length + 1);
                let mut actual = 0;
                loop {
                    let count = file.read(&mut self.buffer)?;
                    if count == 0 {
                        break;
                    }
                    self.sum.update(&self.buffer[..count]);
                    actual += count as u64;
                }
                if actual != length {
                    return Err(invalid("dependency changed while reading"));
                }
                self.bytes += length;
            } else {
                return Err(invalid(
                    "links and special files are not portable Node dependencies",
                ));
            }
        }
        Ok(())
    }
}

impl NodeTree {
    /// Read a complete install that npm prepared with `--no-bin-links`.
    pub fn capture(package: &Path) -> Result<Self> {
        let mut scan = Scan {
            sum: Sha256::new(),
            entries: 0,
            bytes: 0,
            buffer: vec![0; 64 * 1024],
        };
        scan.sum.update(b"powerhouse-node-tree/1\0");
        scan.directory(&package.join("node_modules"), 0)
            .map_err(|e| ModelError::Invalid(format!("invalid Node dependency tree: {e}")))?;
        Ok(Self {
            sha256: format!("{:x}", scan.sum.finalize()),
            entries: scan.entries,
            bytes: scan.bytes,
            os: OS.to_owned(),
            arch: ARCH.to_owned(),
        })
    }
    pub fn verify(&self, package: &Path) -> Result<()> {
        if (self.os.as_str(), self.arch.as_str()) != (OS, ARCH) {
            return Err(ModelError::Unavailable(format!(
                "build the standalone dependencies for {OS}/{ARCH}"
            )));
        }
        if self != &Self::capture(package)? {
            return Err(ModelError::Invalid(
                "Node dependency digest mismatch".into(),
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn relocation_is_allowed_but_extra_files_links_and_mutations_are_not() {
        let dir = tempfile::tempdir().unwrap();
        let make = |base: &str| {
            let root = dir.path().join(base);
            let package = root.join("node_modules/@org/a");
            fs::create_dir_all(&package).unwrap();
            fs::write(package.join("index.js"), b"ok").unwrap();
            (root, package)
        };
        let (a, _) = make("one");
        let (b, package) = make("two");
        let pin = NodeTree::capture(&a).unwrap();
        pin.verify(&b).unwrap();
        let main = package.join("index.js");
        fs::write(&main, b"no").unwrap();
        assert!(pin.verify(&b).is_err());
        fs::write(&main, b"ok").unwrap();
        fs::create_dir(package.join("extra")).unwrap();
        assert!(pin.verify(&b).is_err());
        fs::remove_dir(package.join("extra")).unwrap();
        let extra = package.join("package.json");
        fs::write(&extra, b"{}").unwrap();
        assert!(pin.verify(&b).is_err());
        fs::remove_file(&extra).unwrap();
        pin.verify(&b).unwrap();
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(&main, &extra).unwrap();
            assert!(NodeTree::capture(&b).is_err());
        }
    }
}
