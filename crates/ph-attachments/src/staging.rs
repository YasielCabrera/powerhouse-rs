//! Uploads that have not finished. A server that is killed leaves their files
//! behind, and another server can share the folder. So only the time of the
//! last write tells whether an upload still runs.
use crate::{ObjectStoreExt, Path, Service};
use anyhow::Result;
use futures::TryStreamExt;
use object_store::{ObjectStore, buffered::BufWriter};
use std::{
    path::PathBuf,
    sync::atomic::Ordering,
    time::{Duration, Instant, SystemTime},
};

const FOLDER: &str = "staging";
const FILE_BLOCK: usize = 1024 * 1024;
/// The clocks of two servers, or of a server and its storage, can differ.
const MARGIN: Duration = Duration::from_secs(60);

/// One upload on its way.
pub(crate) struct Staged {
    pub path: Path,
    name: String,
    folder: Option<PathBuf>,
    interval: Duration,
    touched: Instant,
}
impl Staged {
    /// The writer collects a block before it writes, so a slow upload can
    /// leave its file alone for long. Mark the file as used.
    pub async fn touch(&mut self) {
        let Some(folder) = &self.folder else {
            return;
        };
        if self.touched.elapsed() < self.interval {
            return;
        }
        self.touched = Instant::now();
        let (folder, name) = (folder.clone(), self.name.clone());
        // The object store adds a suffix to the name of an unfinished file.
        let mark = move || -> std::io::Result<()> {
            for file in std::fs::read_dir(folder)? {
                let file = file?;
                if file.file_name().to_string_lossy().starts_with(&name) {
                    let file = std::fs::File::options().write(true).open(file.path())?;
                    file.set_modified(SystemTime::now())?;
                }
            }
            Ok(())
        };
        let _ = tokio::task::spawn_blocking(mark).await;
    }
}

impl Service {
    pub(crate) fn stage(&self) -> Staged {
        let name = uuid::Uuid::new_v4().to_string();
        Staged {
            path: Path::from(format!("{FOLDER}/{name}")),
            name,
            folder: self.root.as_ref().map(|root| root.join(FOLDER)),
            interval: Duration::from_secs(self.ttl_seconds.into()) / 4,
            touched: Instant::now(),
        }
    }
    /// A file gets smaller blocks than the parts of an object store, so that
    /// its time follows the upload.
    pub(crate) fn writer(&self, staged: &Staged) -> BufWriter {
        let (objects, path) = (self.objects.clone(), staged.path.clone());
        match self.root {
            Some(_) => BufWriter::with_capacity(objects, path, FILE_BLOCK),
            None => BufWriter::new(objects, path),
        }
    }
    /// Remove what no upload has written to for longer than a reservation
    /// lasts. A failure is no reason to stop other maintenance.
    pub(crate) async fn sweep_staging(&self) {
        let age = Duration::from_secs(self.ttl_seconds.into()) + MARGIN;
        let removed = match &self.root {
            Some(root) => {
                let folder = root.join(FOLDER);
                let work = tokio::task::spawn_blocking(move || remove_files(&folder, age));
                work.await.map_err(Into::into).flatten()
            }
            None => self.remove_objects(age).await,
        };
        match removed {
            Ok(0) => {}
            Ok(files) => tracing::info!(files, "removed unfinished uploads"),
            Err(error) if !self.staging_failed.swap(true, Ordering::Relaxed) => {
                tracing::warn!(
                    "unfinished uploads were not removed: {}",
                    ph_wire::reason(&error)
                );
            }
            Err(_) => {}
        }
    }
    async fn remove_objects(&self, age: Duration) -> Result<usize> {
        let mut removed = 0;
        let mut objects = self.objects.list(Some(&Path::from(FOLDER)));
        while let Some(object) = objects.try_next().await? {
            if is_older(object.last_modified.into(), age) {
                self.objects.delete(&object.location).await?;
                removed += 1;
            }
        }
        Ok(removed)
    }
}

fn is_older(modified: SystemTime, age: Duration) -> bool {
    modified.elapsed().is_ok_and(|elapsed| elapsed > age)
}

/// The object store does not list its unfinished files, so read the folder.
fn remove_files(folder: &std::path::Path, age: Duration) -> Result<usize> {
    use std::io::ErrorKind::NotFound;
    let files = match std::fs::read_dir(folder) {
        Err(error) if error.kind() == NotFound => return Ok(0),
        files => files?,
    };
    let mut removed = 0;
    for file in files {
        let file = file?;
        let meta = match file.metadata() {
            // Its upload finished, or another server removed it.
            Err(error) if error.kind() == NotFound => continue,
            meta => meta?,
        };
        if meta.is_file() && is_older(meta.modified()?, age) {
            match std::fs::remove_file(file.path()) {
                Err(error) if error.kind() == NotFound => {}
                result => {
                    result?;
                    removed += 1;
                }
            }
        }
    }
    Ok(removed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Options, hash};
    use bytes::Bytes;
    use ph_sdk::Reactor;

    #[tokio::test]
    async fn a_sweep_removes_abandoned_files_and_keeps_running_uploads() -> Result<()> {
        let root = tempfile::tempdir()?;
        let folder = root.path().join(FOLDER);
        std::fs::create_dir(&folder)?;
        let reactor = Reactor::memory(ph_examples::registry()?)?;
        let mut service = Service::filesystem(reactor, root.path())?;
        service.ttl_seconds = 8;
        let age = |path: &std::path::Path, age: u64| -> Result<()> {
            let file = std::fs::File::options().write(true).open(path)?;
            Ok(file.set_modified(SystemTime::now() - Duration::from_secs(age))?)
        };
        for name in ["old", "old#1", "recent#1"] {
            std::fs::write(folder.join(name), b"part")?;
        }
        age(&folder.join("old"), 8 + 61)?;
        age(&folder.join("old#1"), 3600)?;
        // Not yet, because the clocks of two servers can differ.
        age(&folder.join("recent#1"), 9)?;

        let user = service.reactor.subject();
        let options = Options::new("video.bin", "application/octet-stream");
        let id = service.reserve(&user, options).await?.reservation_id;
        let (sender, blocks) = futures::channel::mpsc::unbounded();
        let running = service.clone();
        let upload = tokio::spawn(async move { running.upload(&user, &id, blocks).await });
        let block = Bytes::from(vec![7; 2 * 1024 * 1024]);
        sender.unbounded_send(Ok(block.clone()))?;
        let part = loop {
            let mut files = std::fs::read_dir(&folder)?.collect::<std::io::Result<Vec<_>>>()?;
            files.retain(|file| !file.file_name().to_string_lossy().contains("old"));
            files.retain(|file| file.file_name() != "recent#1");
            if let Some(file) = files.pop() {
                break file.path();
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        // As if nothing was written for an hour. The next small block marks it.
        age(&part, 3600)?;
        while is_older(part.metadata()?.modified()?, Duration::from_secs(600)) {
            sender.unbounded_send(Ok(Bytes::from_static(b"x")))?;
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        service.sweep().await?;
        for name in ["old", "old#1"] {
            assert!(!folder.join(name).exists(), "{name}");
        }
        assert!(folder.join("recent#1").exists());
        drop(sender);
        let upload = upload.await??;
        let (header, file) = service.get(&upload.hash).await?;
        let bytes = file.bytes().await?;
        assert_eq!(hash(&bytes), upload.hash);
        assert!(header.size_bytes > block.len() as u64);
        Ok(())
    }

    #[tokio::test]
    async fn a_store_without_a_folder_keeps_recent_objects() -> Result<()> {
        let service = Service::memory(Reactor::memory(ph_examples::registry()?)?);
        let path = Path::from("staging/upload");
        let objects = &service.objects;
        objects
            .put(&path, Bytes::from_static(b"part").into())
            .await?;
        service.sweep_staging().await;
        assert!(objects.head(&path).await.is_ok());
        assert_eq!(service.remove_objects(Duration::ZERO).await?, 1);
        assert!(objects.head(&path).await.is_err());
        Ok(())
    }
}
