//! Uploads that have not finished. A server that is killed leaves their files
//! behind, and another server can share the folder. So only the time of the
//! last write tells whether an upload still runs.
#[cfg(feature = "native")]
use crate::folder::Folder;
use crate::{ObjectStoreExt, Path, Service};
use anyhow::Result;
use futures::TryStreamExt;
use object_store::{ObjectStore, buffered::BufWriter};
use ph_rt::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use std::sync::atomic::Ordering;

pub(crate) const FOLDER: &str = "staging";
#[cfg(feature = "native")]
const FILE_BLOCK: usize = 1024 * 1024;
/// The clocks of two servers, or of a server and its storage, can differ.
const MARGIN: Duration = Duration::from_secs(60);

/// One upload on its way.
pub(crate) struct Staged {
    pub path: Path,
    #[cfg(feature = "native")]
    file: Option<(Folder, String)>,
    interval: Duration,
    touched: Instant,
}
impl Staged {
    /// The writer collects a block before it writes, so a slow upload can
    /// leave its file alone for long. Mark the file as used.
    pub async fn touch(&mut self) {
        if self.touched.elapsed() < self.interval {
            return;
        }
        self.touched = Instant::now();
        #[cfg(feature = "native")]
        if let Some((folder, name)) = &self.file {
            folder.mark(name).await;
        }
    }
}

impl Service {
    pub(crate) fn stage(&self) -> Staged {
        let name = uuid::Uuid::new_v4().to_string();
        Staged {
            path: Path::from(format!("{FOLDER}/{name}")),
            #[cfg(feature = "native")]
            file: self.folder.clone().map(|folder| (folder, name)),
            interval: Duration::from_secs(self.ttl_seconds.into()) / 4,
            touched: Instant::now(),
        }
    }
    /// A file gets smaller blocks than the parts of an object store, so that
    /// its time follows the upload.
    pub(crate) fn writer(&self, staged: &Staged) -> BufWriter {
        let (objects, path) = (self.objects.clone(), staged.path.clone());
        #[cfg(feature = "native")]
        if self.folder.is_some() {
            return BufWriter::with_capacity(objects, path, FILE_BLOCK);
        }
        BufWriter::new(objects, path)
    }
    /// Remove what no upload has written to for longer than a reservation
    /// lasts. Returns the time until the next of them has to go. A failure is no
    /// reason to stop other maintenance.
    pub(crate) async fn sweep_staging(&self) -> Option<Duration> {
        let age = Duration::from_secs(self.ttl_seconds.into()) + MARGIN;
        #[cfg(feature = "native")]
        let removed = match &self.folder {
            Some(folder) => folder.remove(age).await,
            None => self.remove_objects(age).await,
        };
        #[cfg(not(feature = "native"))]
        let removed = self.remove_objects(age).await;
        match removed {
            Ok(removed) => {
                if removed.files > 0 {
                    tracing::info!(files = removed.files, "removed unfinished uploads");
                }
                return removed.next;
            }
            Err(error) if !self.staging_failed.swap(true, Ordering::Relaxed) => {
                tracing::warn!(
                    "unfinished uploads were not removed: {}",
                    ph_wire::reason(&error)
                );
            }
            Err(_) => {}
        }
        None
    }
    async fn remove_objects(&self, age: Duration) -> Result<Removed> {
        let mut removed = Removed::default();
        let mut objects = self.objects.list(Some(&Path::from(FOLDER)));
        while let Some(object) = objects.try_next().await? {
            let written = object.last_modified.timestamp_nanos_opt();
            let written = u64::try_from(written.unwrap_or_default())?;
            match rest(UNIX_EPOCH + Duration::from_nanos(written), age) {
                Some(rest) => removed.keep(rest),
                None => {
                    self.objects.delete(&object.location).await?;
                    removed.files += 1;
                }
            }
        }
        Ok(removed)
    }
}

#[derive(Default)]
pub(crate) struct Removed {
    pub files: usize,
    /// The time until the next file gets too old.
    pub next: Option<Duration>,
}
impl Removed {
    pub fn keep(&mut self, rest: Duration) {
        self.next = self.next.into_iter().chain([rest]).min();
    }
}
/// The time until a file is older than `age`, or None if it is.
pub(crate) fn rest(modified: SystemTime, age: Duration) -> Option<Duration> {
    age.checked_sub(modified.elapsed().unwrap_or_default())
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use ph_sdk::Reactor;

    #[tokio::test]
    async fn a_store_without_a_folder_keeps_recent_objects() -> Result<()> {
        let service = Service::memory(Reactor::memory(ph_examples::registry()?)?);
        let path = Path::from("staging/upload");
        let objects = &service.objects;
        objects
            .put(&path, Bytes::from_static(b"part").into())
            .await?;
        let next = service.sweep_staging().await.unwrap();
        assert!(next > MARGIN);
        assert!(objects.head(&path).await.is_ok());
        assert_eq!(service.remove_objects(Duration::ZERO).await?.files, 1);
        assert!(objects.head(&path).await.is_err());
        Ok(())
    }
}
