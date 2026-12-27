//! Files in a folder or in a bucket that finds them by their content. Another
//! server can share both.
//!
//! An upload is written to a place of its own first. A server that is killed
//! leaves this file behind, and only the time of the last write tells whether
//! an upload still runs.
use crate::blobs::{Blobs, Opened, Removed, Writer};
#[cfg(feature = "native")]
use crate::folder::Folder;
use anyhow::Result;
use bytes::Bytes;
use futures::TryStreamExt;
use object_store::{
    Error::NotFound, GetOptions, ObjectStore, ObjectStoreExt, buffered::BufWriter, path::Path,
};
use ph_rt::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use std::{ops::Range, sync::Arc};
use tokio::io::AsyncWriteExt;

pub(crate) const FOLDER: &str = "staging";
/// The name of a file that is found by its content.
fn by_content(hash: &str) -> String {
    format!("content/{}/{hash}", &hash[..2])
}
/// The same in the layout of the TypeScript server for its bucket.
fn nested(hash: &str) -> String {
    format!("{}/{}/{hash}", &hash[..2], &hash[2..4])
}
/// The names that a file can have which a person copied from another server.
pub(crate) fn copied(hash: &str) -> [String; 2] {
    [by_content(hash), nested(hash)]
}
#[cfg(feature = "native")]
const FILE_BLOCK: usize = 1024 * 1024;
/// How often a slow upload marks its file as used.
const MARK: Duration = Duration::from_secs(5);

#[derive(Clone)]
pub(crate) struct Objects {
    pub store: Arc<dyn ObjectStore>,
    /// The folder of `store`, if the objects are files.
    #[cfg(feature = "native")]
    pub folder: Option<Folder>,
    pub names: Names,
}
#[derive(Clone, Copy)]
pub(crate) enum Names {
    Content,
    /// The layout of the TypeScript server for its bucket.
    #[cfg(feature = "s3")]
    Nested,
    /// The copy of a bucket whose names are in the store.
    #[cfg(feature = "native")]
    Stored,
}
impl Objects {
    pub fn new(store: Arc<dyn ObjectStore>) -> Self {
        Self {
            store,
            #[cfg(feature = "native")]
            folder: None,
            names: Names::Content,
        }
    }
    /// Ignores a file that is not there.
    async fn rename(&self, from: &str, to: &str) -> Result<()> {
        match self.store.rename(&from.into(), &to.into()).await {
            Ok(()) | Err(NotFound { .. }) => Ok(()),
            Err(error) => Err(error.into()),
        }
    }
    /// A file gets smaller blocks than the parts of an object store, so that
    /// its time follows the upload.
    fn writer(&self, path: Path) -> BufWriter {
        #[cfg(feature = "native")]
        if self.folder.is_some() {
            return BufWriter::with_capacity(self.store.clone(), path, FILE_BLOCK);
        }
        BufWriter::new(self.store.clone(), path)
    }
}
#[async_trait::async_trait]
impl Blobs for Objects {
    async fn begin(&self, _size: Option<u64>) -> Result<Box<dyn Writer>> {
        let name = uuid::Uuid::new_v4().to_string();
        let path = Path::from(format!("{FOLDER}/{name}"));
        Ok(Box::new(Staged {
            writer: self.writer(path.clone()),
            objects: self.clone(),
            path,
            #[cfg(feature = "native")]
            name,
            touched: Instant::now(),
        }))
    }
    async fn open(&self, name: &str, range: Option<Range<u64>>) -> Result<Option<Opened>> {
        let options = GetOptions::new().with_range(range);
        let object = match self.store.get_opts(&name.into(), options).await {
            Err(NotFound { .. }) => return Ok(None),
            object => object?,
        };
        let size = object.meta.size;
        let blocks = object.into_stream().map_err(Into::into);
        Ok(Some(Opened::new(size, blocks)))
    }
    async fn exists(&self, name: &str) -> Result<bool> {
        match self.store.head(&name.into()).await {
            Err(NotFound { .. }) => Ok(false),
            found => Ok(found.map(|_| true)?),
        }
    }
    async fn delete(&self, name: &str) -> Result<()> {
        match self.store.delete(&name.into()).await {
            Ok(()) | Err(NotFound { .. }) => Ok(()),
            Err(error) => Err(error.into()),
        }
    }
    fn place(&self, hash: &str) -> Option<String> {
        Some(match self.names {
            Names::Content => by_content(hash),
            #[cfg(feature = "s3")]
            Names::Nested => nested(hash),
            #[cfg(feature = "native")]
            Names::Stored => return None,
        })
    }
    async fn remove_unfinished(&self, age: Duration) -> Result<Removed> {
        #[cfg(feature = "native")]
        if let Some(folder) = &self.folder {
            return folder.remove(age).await;
        }
        let mut removed = Removed::default();
        let mut objects = self.store.list(Some(&Path::from(FOLDER)));
        while let Some(object) = objects.try_next().await? {
            let written = object.last_modified.timestamp_nanos_opt();
            let written = u64::try_from(written.unwrap_or_default())?;
            match rest(UNIX_EPOCH + Duration::from_nanos(written), age) {
                Some(rest) => removed.keep(rest),
                None => {
                    self.store.delete(&object.location).await?;
                    removed.files += 1;
                }
            }
        }
        Ok(removed)
    }
    fn aside(&self, name: &str) -> String {
        let hash = name.rsplit('/').next().unwrap_or(name);
        format!("removed/{hash}")
    }
    async fn put_aside(&self, name: &str) -> Result<()> {
        self.rename(name, &self.aside(name)).await
    }
    async fn put_back(&self, name: &str) -> Result<()> {
        match self.exists(name).await? {
            true => self.delete(&self.aside(name)).await,
            false => self.rename(&self.aside(name), name).await,
        }
    }
}
/// The time until a file is older than `age`, or None if it is.
pub(crate) fn rest(modified: SystemTime, age: Duration) -> Option<Duration> {
    age.checked_sub(modified.elapsed().unwrap_or_default())
}

struct Staged {
    objects: Objects,
    path: Path,
    writer: BufWriter,
    #[cfg(feature = "native")]
    name: String,
    touched: Instant,
}
impl Staged {
    /// The writer collects a block before it writes, so a slow upload can
    /// leave its file alone for long. Mark the file as used.
    async fn touch(&mut self) {
        if self.touched.elapsed() < MARK {
            return;
        }
        self.touched = Instant::now();
        #[cfg(feature = "native")]
        if let Some(folder) = &self.objects.folder {
            folder.mark(&self.name).await;
        }
    }
}
#[async_trait::async_trait]
impl Writer for Staged {
    async fn append(&mut self, block: Bytes) -> Result<()> {
        self.writer.put(block).await?;
        self.touch().await;
        Ok(())
    }
    async fn finish(mut self: Box<Self>, hash: &str) -> Result<String> {
        let place = self.objects.place(hash).unwrap_or_default();
        let done = async {
            self.writer.shutdown().await?;
            let target = Path::from(place.as_str());
            self.objects.store.rename(&self.path, &target).await?;
            anyhow::Ok(())
        };
        match done.await {
            Ok(()) => Ok(place),
            Err(error) => {
                self.abort().await;
                Err(error)
            }
        }
    }
    async fn abort(mut self: Box<Self>) {
        let _ = self.writer.abort().await;
        let _ = self.objects.store.delete(&self.path).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_store_without_a_folder_keeps_recent_objects() -> Result<()> {
        let objects = Objects::new(Arc::new(object_store::memory::InMemory::new()));
        let path = Path::from("staging/upload");
        let store = &objects.store;
        store.put(&path, Bytes::from_static(b"part").into()).await?;
        let hour = Duration::from_secs(3600);
        let kept = objects.remove_unfinished(hour).await?;
        assert!(kept.next.unwrap() > hour / 2);
        assert!(objects.exists("staging/upload").await?);
        assert_eq!(objects.remove_unfinished(Duration::ZERO).await?.files, 1);
        assert!(!objects.exists("staging/upload").await?);
        Ok(())
    }
}
