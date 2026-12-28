//! Attachments in a folder of this computer.
use crate::{
    HEADER, Header, Service,
    archive::{IntegrityError, key, stream},
    blobs::{Blobs, Removed},
    objects::{FOLDER, Names, Objects, rest},
};
use anyhow::{Result, ensure};
use object_store::local::LocalFileSystem;
use ph_identity::private;
use ph_sdk::Reactor;
use ph_store::Commit;
use serde_json::json;
use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, SystemTime},
};

/// The uploads that have not finished.
#[derive(Clone)]
pub(crate) struct Folder(PathBuf);
impl Folder {
    /// Set the time of the last write to now.
    pub async fn mark(&self, name: &str) {
        let (folder, name) = (self.0.clone(), name.to_owned());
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
        let _ = ph_rt::spawn_blocking(mark).await;
    }
    pub async fn remove(&self, age: Duration) -> Result<Removed> {
        let folder = self.0.clone();
        ph_rt::spawn_blocking(move || remove_files(&folder, age)).await?
    }
}
/// A finished file is on the disk before the store knows it. Else a power
/// failure could leave an empty file that counts as available. On Windows this
/// writes only the bytes of the file, and not its new name in the folder.
fn on_disk(directory: &Path) -> Result<LocalFileSystem> {
    Ok(LocalFileSystem::new_with_prefix(directory)?.with_fsync(true))
}
impl Service {
    pub fn filesystem(reactor: Reactor, directory: impl AsRef<Path>) -> Result<Self> {
        let directory = directory.as_ref();
        private::create_folder(directory)?;
        private::warn_exposed(directory, "the attachments");
        let mut objects = Objects::new(Arc::new(on_disk(directory)?));
        objects.folder = Some(Folder(directory.join(FOLDER)));
        Ok(Self::over(reactor, Arc::new(objects)))
    }
    /// The files beside a backup, from a server of any kind. They have the name
    /// of their content, or the one that the store of the reactor knows.
    pub fn copied(reactor: Reactor, directory: &Path) -> Result<Self> {
        let mut objects = Objects::new(Arc::new(on_disk(directory)?));
        objects.names = Names::Stored;
        Ok(Self::over(reactor, Arc::new(objects)))
    }
    /// The path of this file in the folder, or `None` if nobody knows it.
    pub async fn path_of(&self, header: &Header) -> Result<Option<String>> {
        self.find_place(&header.hash).await
    }
    /// Take a file with its metadata from the store of another server. Returns
    /// false when this store has the attachment already.
    pub async fn adopt(&self, header: &Header, file: &Path) -> Result<bool> {
        let target = key(self, header)?;
        let store = self.reactor.store();
        let current = store.get(HEADER, &header.hash).await?;
        if current.value.is_some_and(|v| v["status"] == "available") {
            return Ok(false);
        }
        match self.blobs.open(&target, None).await? {
            // An earlier call stopped before it wrote the metadata.
            Some(found) => stream(found, header, None).await?,
            None => {
                let files = Objects::new(Arc::new(LocalFileSystem::new()));
                let file = object_store::path::Path::from_absolute_path(file)?;
                let source = files.open(file.as_ref(), None).await?;
                let source = source.ok_or(IntegrityError("the file does not exist"))?;
                self.store_verified(header, source).await?;
            }
        }
        ensure!(self.blobs.exists(&target).await?, "attachment store busy");
        let mut commit = Commit::default();
        self.recover(&mut commit, header).await?;
        self.start_again(&mut commit, &header.hash).await?;
        commit.guard(HEADER, &header.hash, current.revision).put(
            HEADER,
            &header.hash,
            json!(header),
        );
        store.commit(commit).await?;
        self.changed();
        Ok(true)
    }
}

/// The object store does not list its unfinished files, so read the folder.
fn remove_files(folder: &Path, age: Duration) -> Result<Removed> {
    use std::io::ErrorKind::NotFound;
    let files = match std::fs::read_dir(folder) {
        Err(error) if error.kind() == NotFound => return Ok(Removed::default()),
        files => files?,
    };
    let mut removed = Removed::default();
    for file in files {
        let file = file?;
        let meta = match file.metadata() {
            // Its upload finished, or another server removed it.
            Err(error) if error.kind() == NotFound => continue,
            meta => meta?,
        };
        if !meta.is_file() {
            continue;
        }
        if let Some(rest) = rest(meta.modified()?, age) {
            removed.keep(rest);
            continue;
        }
        match std::fs::remove_file(file.path()) {
            Err(error) if error.kind() == NotFound => {}
            result => {
                result?;
                removed.files += 1;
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
        while rest(part.metadata()?.modified()?, Duration::from_secs(600)).is_none() {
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
}
