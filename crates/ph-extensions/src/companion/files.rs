//! The files of the packages. The server has them, and this program keeps them
//! in a folder of its own until it ends.
use super::{Out, Report};
use crate::Result;
use anyhow::{Context, bail, ensure};
use async_trait::async_trait;
use ph_packages::{PackageFiles, StoredFiles, VerifiedPackage, sha256, verify_stored};
use std::{
    collections::HashMap,
    fs,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, PoisonError},
};
use tempfile::TempDir;
use tokio::sync::{Semaphore, oneshot};

/// The digest at the start of an answer.
const DIGEST: usize = 32;

/// The files that the server of one connection has.
pub(super) struct Files {
    out: Out,
    /// The server has little memory, so it gets one question at a time.
    turn: Semaphore,
    waiting: Mutex<HashMap<String, oneshot::Sender<Vec<u8>>>>,
}
impl Files {
    pub fn new(out: Out) -> Self {
        Self {
            out,
            turn: Semaphore::new(1),
            waiting: Default::default(),
        }
    }
    pub fn arrived(&self, message: &[u8]) {
        let Some((digest, content)) = message.split_at_checked(DIGEST) else {
            return;
        };
        let mut waiting = self.waiting.lock().unwrap_or_else(PoisonError::into_inner);
        // The process that needed it can have stopped.
        if let Some(waiting) = waiting.remove(&hex::encode(digest)) {
            let _ = waiting.send(content.to_vec());
        }
    }
    async fn get(&self, package: &str, digest: &str) -> Result<Vec<u8>> {
        let _turn = self.turn.acquire().await?;
        let (send, answer) = oneshot::channel();
        {
            let mut waiting = self.waiting.lock().unwrap_or_else(PoisonError::into_inner);
            waiting.insert(digest.to_owned(), send);
        }
        let read = Report::Read {
            package,
            file: digest,
        };
        self.out.send(read.message()).await?;
        let bytes = answer.await?;
        ensure!(
            sha256(&bytes) == digest,
            "the server sent other bytes than those of the file {digest}"
        );
        Ok(bytes)
    }
}
/// The files of one package.
struct Of<'a>(&'a Files, &'a str);
#[async_trait]
impl PackageFiles for Of<'_> {
    async fn read(&self, digest: &str) -> Result<Option<Vec<u8>>> {
        self.0.get(self.1, digest).await.map(Some)
    }
    async fn write(&self, _: &str, _: Vec<u8>) -> Result<()> {
        bail!("the files belong to the server")
    }
    async fn remove(&self, _: &str) -> Result<()> {
        bail!("the files belong to the server")
    }
    async fn list(&self, _: Option<String>) -> Result<StoredFiles> {
        bail!("the files belong to the server")
    }
}

/// The packages in the folder of this program.
pub(super) struct Packages {
    folder: TempDir,
    ready: tokio::sync::Mutex<HashMap<String, Arc<VerifiedPackage>>>,
}
impl Packages {
    pub fn new() -> Result<Self> {
        let mut folder = tempfile::Builder::new();
        Ok(Self {
            folder: folder.prefix("ph-extension-host-").tempdir()?,
            ready: Default::default(),
        })
    }
    /// The package with this digest. Its files come from the server once, and
    /// are compared with their digests before each start.
    pub async fn get(&self, digest: &str, files: &Files) -> Result<Arc<VerifiedPackage>> {
        let mut ready = self.ready.lock().await;
        if let Some(package) = ready.get(digest).cloned() {
            let same = package.clone();
            match tokio::task::spawn_blocking(move || same.recheck()).await? {
                Ok(()) => return Ok(package),
                Err(error) => eprintln!("the files of a package arrive again: {error:#}"),
            }
            ready.remove(digest);
        }
        // This also shows that the digest is one, and no other path.
        let manifest = files.get(digest, digest).await?;
        let package = verify_stored(&manifest, &Of(files, digest)).await?;
        // An earlier connection can have ended while it wrote the files.
        let folder = tempfile::Builder::new()
            .prefix("package-")
            .tempdir_in(self.folder.path())?;
        let write = move || {
            let package = write(folder.path(), &manifest, &package)?;
            let _ = folder.keep();
            Ok::<_, anyhow::Error>(package)
        };
        let package = Arc::new(tokio::task::spawn_blocking(write).await??);
        ready.insert(digest.to_owned(), package.clone());
        Ok(package)
    }
}
/// `package` has only checked paths, which stay inside of the folder.
fn write(folder: &Path, manifest: &[u8], package: &VerifiedPackage) -> Result<VerifiedPackage> {
    let put = |path: PathBuf, bytes: &[u8]| -> Result<()> {
        fs::create_dir_all(path.parent().context("a folder")?)?;
        fs::write(path, bytes)?;
        Ok(())
    };
    let own = folder.join("powerhouse.json");
    put(own.clone(), manifest)?;
    for path in package.paths() {
        ensure!(path != "powerhouse.json", "the manifest names itself");
        put(folder.join(path), &package.bytes(path)?)?;
    }
    Ok(ph_packages::verify(&own)?)
}
