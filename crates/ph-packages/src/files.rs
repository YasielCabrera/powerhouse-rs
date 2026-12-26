//! The files of packages on a server without folders. Each file has the
//! digest of its content as its name, so two versions share what is equal.
use crate::{PackageManifest, VerifiedPackage, verify, verify_files};
use anyhow::{Context, Result, ensure};
use async_trait::async_trait;
use futures::{StreamExt, TryStreamExt, stream};
use ph_model::ModelError;
use std::{
    cell::RefCell,
    collections::BTreeMap,
    fs,
    io::{ErrorKind, Write},
    path::{Path, PathBuf},
    time::UNIX_EPOCH,
};

/// The files that arrive at the same time.
const READS: usize = 6;

/// A storage for the files of packages. It only keeps bytes. Who reads a file
/// compares it with the digest, and who writes one has done so.
#[async_trait]
pub trait PackageFiles: Send + Sync {
    /// The complete file, or nothing if the storage does not have it.
    async fn read(&self, sha256: &str) -> Result<Option<Vec<u8>>>;
    /// Nobody can read the file before it is complete. The same file can be
    /// there already.
    async fn write(&self, sha256: &str, bytes: Vec<u8>) -> Result<()>;
    /// Without an error if the file is not there.
    async fn remove(&self, sha256: &str) -> Result<()>;
    /// Every file, in pages. `after` is the end of the last page.
    async fn list(&self, after: Option<String>) -> Result<StoredFiles>;
}

#[derive(Debug, Default)]
pub struct StoredFiles {
    /// The digests, and when each file was written, in milliseconds since 1970.
    pub files: Vec<(String, u64)>,
    /// Where the next page begins, or nothing after the last one.
    pub after: Option<String>,
}

/// Read a package from the storage and check everything, as [`verify`] does
/// for a folder. `manifest` comes from a place that the caller trusts.
///
/// [`verify`]: crate::verify
pub async fn verify_stored(manifest: &[u8], storage: &dyn PackageFiles) -> Result<VerifiedPackage> {
    let parsed = PackageManifest::parse(manifest)?;
    verify::structure(&parsed)?;
    let read = parsed.artifacts.iter().map(|artifact| async move {
        let bytes = storage.read(&artifact.sha256).await;
        let bytes = bytes.with_context(|| format!("read {}", artifact.path))?;
        Ok::<_, anyhow::Error>((artifact.path.clone(), bytes))
    });
    // As a list, so that the compiler sees that the stream is `Send`.
    let read: Vec<_> = read.collect();
    let files: BTreeMap<_, _> = stream::iter(read)
        .buffer_unordered(READS)
        .try_collect()
        .await?;
    // The package takes the bytes, because there can be many of them.
    let files = RefCell::new(files);
    let package = verify_files(manifest, |path| {
        let bytes = files.borrow_mut().remove(path).flatten();
        bytes.ok_or_else(|| {
            ModelError::Unavailable(format!("the storage does not have the file {path}"))
        })
    });
    Ok(package?)
}

/// The files in a folder of this computer.
pub struct Folder(PathBuf);
impl Folder {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self(path.into())
    }
    fn file(&self, sha256: &str) -> Result<PathBuf> {
        ensure!(crate::manifest::valid_digest(sha256), "invalid digest");
        Ok(self.0.join(sha256))
    }
}
#[async_trait]
impl PackageFiles for Folder {
    async fn read(&self, sha256: &str) -> Result<Option<Vec<u8>>> {
        present(fs::read(self.file(sha256)?))
    }
    async fn write(&self, sha256: &str, bytes: Vec<u8>) -> Result<()> {
        let path = self.file(sha256)?;
        fs::create_dir_all(&self.0)?;
        let mut file = tempfile::NamedTempFile::new_in(&self.0)?;
        file.write_all(&bytes)?;
        file.as_file().sync_all()?;
        file.persist(path)?;
        Ok(())
    }
    async fn remove(&self, sha256: &str) -> Result<()> {
        present(fs::remove_file(self.file(sha256)?)).map(drop)
    }
    async fn list(&self, _after: Option<String>) -> Result<StoredFiles> {
        let mut found = StoredFiles::default();
        let Some(entries) = present(fs::read_dir(&self.0))? else {
            return Ok(found);
        };
        for entry in entries {
            let entry = entry?;
            let name = entry.file_name().into_string().unwrap_or_default();
            if crate::manifest::valid_digest(&name) {
                found.files.push((name, written(&entry.path())?));
            }
        }
        Ok(found)
    }
}
fn written(path: &Path) -> Result<u64> {
    let time = fs::metadata(path)?.modified()?;
    let time = time.duration_since(UNIX_EPOCH).unwrap_or_default();
    Ok(u64::try_from(time.as_millis())?)
}
fn present<T>(result: std::io::Result<T>) -> Result<Option<T>> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}
