//! Files in a folder or in a bucket that finds them by their content. Another
//! server can share both.
//!
//! An upload is written to a place of its own first. A server that is killed
//! leaves this file behind, and only the time of the last write tells whether
//! an upload still runs.
#[cfg(feature = "native")]
use crate::folder::Folder;
use crate::{
    Error,
    blobs::{Blobs, Opened, Removed, Writer},
    parts::PART,
};
use anyhow::{Context, Result};
use bytes::Bytes;
use futures::TryStreamExt;
use object_store::{
    Error::{NotFound, PermissionDenied},
    GetOptions, ObjectStore, ObjectStoreExt,
    buffered::BufWriter,
    path::Path,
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
/// The parts of one upload that are on their way at the same time.
const PARTS: usize = 2;
/// How often a slow upload marks its file as used.
const MARK: Duration = Duration::from_secs(5);

#[derive(Clone)]
pub(crate) struct Objects {
    pub store: Arc<dyn ObjectStore>,
    /// The folder of `store`, if the objects are files.
    #[cfg(feature = "native")]
    pub folder: Option<Folder>,
    pub names: Names,
    /// Whether another service has the objects. Its errors can name the address
    /// and the credentials.
    pub bucket: bool,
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
            bucket: false,
        }
    }
    /// The error for others. That of a bucket only tells what kind it is, and
    /// only the log has this.
    fn failed(&self, error: impl Into<anyhow::Error>) -> anyhow::Error {
        let error = error.into();
        if !self.bucket {
            return error;
        }
        tracing::warn!("the bucket of the attachments failed: {}", kind(&error));
        Error::NoStorage.into()
    }
    /// The same for a list. Only a server that lists needs this right, so the
    /// error names it.
    fn unlisted(&self, error: object_store::Error) -> anyhow::Error {
        match error {
            PermissionDenied { .. } if self.bucket => anyhow::anyhow!(
                "the credentials of the bucket may not list its files. Permit s3:ListBucket for them"
            ),
            error => self.failed(error),
        }
    }
    /// Ignores a file that is not there.
    async fn rename(&self, from: &str, to: &str) -> Result<()> {
        match self.store.rename(&from.into(), &to.into()).await {
            Ok(()) | Err(NotFound { .. }) => Ok(()),
            Err(error) => Err(self.failed(error)),
        }
    }
    /// A file gets smaller blocks than the parts of an object store, so that
    /// its time follows the upload.
    fn writer(&self, path: Path) -> BufWriter {
        #[cfg(feature = "native")]
        if self.folder.is_some() {
            return BufWriter::with_capacity(self.store.clone(), path, FILE_BLOCK);
        }
        BufWriter::with_capacity(self.store.clone(), path, PART).with_max_concurrency(PARTS)
    }
}
#[async_trait::async_trait]
impl Blobs for Objects {
    async fn begin(&self, _size: Option<u64>) -> Result<Box<dyn Writer>> {
        let name = uuid::Uuid::new_v4().to_string();
        let path = Path::from(format!("{FOLDER}/{name}"));
        Ok(Box::new(Staged {
            writer: Some(self.writer(path.clone())),
            objects: self.clone(),
            path,
            #[cfg(feature = "native")]
            name,
            touched: Instant::now(),
        }))
    }
    fn collects(&self) -> bool {
        self.bucket
    }
    async fn open(&self, name: &str, range: Option<Range<u64>>) -> Result<Option<Opened>> {
        let options = GetOptions::new().with_range(range);
        let object = match self.store.get_opts(&name.into(), options).await {
            Err(NotFound { .. }) => return Ok(None),
            object => object.map_err(|error| self.failed(error))?,
        };
        let size = object.meta.size;
        let objects = self.clone();
        let blocks = object.into_stream();
        let blocks = blocks.map_err(move |error| objects.failed(error));
        Ok(Some(Opened::new(size, blocks)))
    }
    async fn size(&self, name: &str) -> Result<Option<u64>> {
        match self.store.head(&name.into()).await {
            Err(NotFound { .. }) => Ok(None),
            Err(error) => Err(self.failed(error)),
            Ok(file) => Ok(Some(file.size)),
        }
    }
    async fn delete(&self, name: &str) -> Result<()> {
        match self.store.delete(&name.into()).await {
            Ok(()) | Err(NotFound { .. }) => Ok(()),
            Err(error) => Err(self.failed(error)),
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
        while let Some(object) = objects.try_next().await.map_err(|e| self.unlisted(e))? {
            let written = object.last_modified.timestamp_nanos_opt();
            let written = u64::try_from(written.unwrap_or_default())?;
            match rest(UNIX_EPOCH + Duration::from_nanos(written), age) {
                Some(rest) => removed.keep(rest),
                None => {
                    self.delete(object.location.as_ref()).await?;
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
/// What the log can tell about an error of a bucket.
fn kind(error: &anyhow::Error) -> &'static str {
    use object_store::Error::Unauthenticated;
    #[cfg(feature = "s3")]
    if let Some(error) = error
        .chain()
        .find_map(|cause| cause.downcast_ref::<object_store::client::HttpError>())
    {
        use object_store::client::HttpErrorKind::{Connect, Timeout};
        return match error.kind() {
            Connect => "no connection",
            Timeout => "no answer in time",
            _ => "the exchange broke off",
        };
    }
    match error.downcast_ref() {
        Some(PermissionDenied { .. }) => "it does not permit the request",
        Some(Unauthenticated { .. }) => "it does not accept the credentials",
        Some(NotFound { .. }) => "the bucket or the file is missing",
        _ => "the request failed",
    }
}
/// The time until a file is older than `age`, or None if it is.
pub(crate) fn rest(modified: SystemTime, age: Duration) -> Option<Duration> {
    age.checked_sub(modified.elapsed().unwrap_or_default())
}

struct Staged {
    objects: Objects,
    path: Path,
    /// Nothing after the end.
    writer: Option<BufWriter>,
    #[cfg(feature = "native")]
    name: String,
    touched: Instant,
}
impl Staged {
    fn writer(&mut self) -> Result<&mut BufWriter> {
        self.writer.as_mut().context("the file has its end already")
    }
    /// Remove what the storage has. No list of a bucket shows the parts of an
    /// upload without an end.
    fn remove(&mut self) -> Option<ph_rt::JoinHandle<()>> {
        let mut writer = self.writer.take()?;
        let (store, path) = (self.objects.store.clone(), self.path.clone());
        Some(ph_rt::spawn(async move {
            // The end of a file goes on after it began.
            if writer.abort().await.is_err() {
                let _ = writer.shutdown().await;
            }
            let _ = store.delete(&path).await;
        }))
    }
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
        let written = self.writer()?.put(block).await;
        written.map_err(|error| self.objects.failed(error))?;
        self.touch().await;
        Ok(())
    }
    async fn finish(mut self: Box<Self>, hash: &str) -> Result<String> {
        let place = self.objects.place(hash).unwrap_or_default();
        let done = async {
            self.writer()?.shutdown().await?;
            let target = Path::from(place.as_str());
            self.objects.store.rename(&self.path, &target).await?;
            anyhow::Ok(())
        };
        match done.await {
            Ok(()) => {
                self.writer = None;
                Ok(place)
            }
            Err(error) => {
                let error = self.objects.failed(error);
                self.abort().await;
                Err(error)
            }
        }
    }
    async fn abort(mut self: Box<Self>) {
        if let Some(removal) = self.remove() {
            let _ = removal.await;
        }
    }
}
/// The caller can go away at any time.
impl Drop for Staged {
    fn drop(&mut self) {
        if self.objects.collects() && ph_rt::in_runtime() {
            self.remove();
        }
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
