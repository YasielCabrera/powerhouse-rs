//! Where the bytes of the files are. The service decides what is stored, for
//! whom and for how long. A form of this trait only keeps bytes under names.
use crate::validate_hash;
use anyhow::{Result, ensure};
use bytes::{Bytes, BytesMut};
use futures::{Stream, StreamExt, TryStreamExt, stream::BoxStream};
use ph_rt::time::SystemTime;
use std::{
    collections::BTreeMap,
    ops::Range,
    sync::{Mutex, MutexGuard, PoisonError},
    time::Duration,
};

/// A storage for files.
///
/// There are two kinds. One finds a file by its content, so several servers can
/// share it. The other one gives each upload a new name that nobody else has,
/// and the service keeps the name in its store. This is for a storage that
/// cannot rename a file, and for one that has to keep a file for a while after
/// its removal.
#[async_trait::async_trait]
pub trait Blobs: Send + Sync {
    /// Begin a file. Nobody can read it before [`Writer::finish`]. `size` is
    /// the number of bytes, if the uploader announced it.
    async fn begin(&self, size: Option<u64>) -> Result<Box<dyn Writer>>;
    /// Whether a [`Writer`] keeps large parts of a file in memory until another
    /// service has them. The memory for them is then limited for all uploads
    /// together.
    fn collects(&self) -> bool {
        false
    }
    /// The file with this name, or these bytes of it.
    async fn open(&self, name: &str, range: Option<Range<u64>>) -> Result<Option<Opened>>;
    /// The size of the file, without a read of it.
    async fn size(&self, name: &str) -> Result<Option<u64>>;
    async fn exists(&self, name: &str) -> Result<bool> {
        Ok(self.size(name).await?.is_some())
    }
    /// Without an error if the file is not there.
    async fn delete(&self, name: &str) -> Result<()>;
    /// Every file, in pages, for a storage with its own names. `after` is the
    /// end of the last page.
    async fn list(&self, after: Option<String>) -> Result<Listed> {
        let _ = after;
        Ok(Listed::default())
    }
    /// The name of the file with this content, if the storage finds it so.
    fn place(&self, hash: &str) -> Option<String> {
        let _ = hash;
        None
    }
    /// Remove what no unfinished upload has written to for this time.
    async fn remove_unfinished(&self, age: Duration) -> Result<Removed> {
        let _ = age;
        Ok(Removed::default())
    }

    // Another server can store the same content at any moment. So a file that
    // is found by its content first moves away and can return.
    /// Where a file waits for its removal.
    fn aside(&self, name: &str) -> String {
        name.to_owned()
    }
    async fn put_aside(&self, name: &str) -> Result<()> {
        let _ = name;
        Ok(())
    }
    async fn put_back(&self, name: &str) -> Result<()> {
        let _ = name;
        Ok(())
    }
}

/// A file on its way into the storage.
#[async_trait::async_trait]
pub trait Writer: Send {
    async fn append(&mut self, block: Bytes) -> Result<()>;
    /// Make the file readable, and tell its name. `hash` is the digest of the
    /// blocks. After an error nothing of the file remains.
    async fn finish(self: Box<Self>, hash: &str) -> Result<String>;
    async fn abort(self: Box<Self>);
}

/// The bytes of a stored file.
pub struct Opened {
    pub size: u64,
    blocks: BoxStream<'static, Result<Bytes>>,
}
impl Opened {
    /// `size` is the complete size of the file, also for a range of it.
    pub fn new(size: u64, blocks: impl Stream<Item = Result<Bytes>> + Send + 'static) -> Self {
        let blocks = blocks.boxed();
        Self { size, blocks }
    }
    pub fn into_stream(self) -> BoxStream<'static, Result<Bytes>> {
        self.blocks
    }
    /// All bytes at once, for a file that is known to be small.
    pub async fn bytes(self) -> Result<Bytes> {
        let blocks: Vec<_> = self.blocks.try_collect().await?;
        Ok(match <[Bytes; 1]>::try_from(blocks) {
            Ok([block]) => block,
            Err(blocks) => {
                let mut all = BytesMut::new();
                blocks.iter().for_each(|block| all.extend_from_slice(block));
                all.freeze()
            }
        })
    }
}

#[derive(Default)]
pub struct Listed {
    /// The names, and when each file was stored, in milliseconds since 1970.
    pub files: Vec<(String, u64)>,
    /// Where the next page begins, or nothing after the last one.
    pub after: Option<String>,
}

#[derive(Default)]
pub struct Removed {
    pub files: usize,
    /// The time until the next file gets too old.
    pub next: Option<Duration>,
}
impl Removed {
    pub fn keep(&mut self, rest: Duration) {
        self.next = self.next.into_iter().chain([rest]).min();
    }
}

/// Files in memory, each with a name of its own.
#[derive(Default)]
pub struct Memory(std::sync::Arc<Mutex<Files>>);
type Files = BTreeMap<String, (Bytes, u64)>;
impl Memory {
    /// Store a file as the host in front of a server does it.
    pub fn insert(&self, name: &str, data: Bytes) {
        let now = SystemTime::now().duration_since(ph_rt::time::UNIX_EPOCH);
        let now = now.unwrap_or_default().as_millis() as u64;
        self.files().insert(name.to_owned(), (data, now));
    }
    fn files(&self) -> MutexGuard<'_, Files> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
#[async_trait::async_trait]
impl Blobs for Memory {
    async fn begin(&self, _size: Option<u64>) -> Result<Box<dyn Writer>> {
        Ok(Box::new(Part {
            files: Self(self.0.clone()),
            data: BytesMut::new(),
        }))
    }
    async fn open(&self, name: &str, range: Option<Range<u64>>) -> Result<Option<Opened>> {
        let Some((data, _)) = self.files().get(name).cloned() else {
            return Ok(None);
        };
        let size = data.len() as u64;
        let range = range.unwrap_or(0..size);
        ensure!(
            range.start <= range.end && range.end <= size,
            "no such bytes"
        );
        let part = data.slice(range.start as usize..range.end as usize);
        let part = futures::stream::once(async { Ok(part) });
        Ok(Some(Opened::new(size, part)))
    }
    async fn size(&self, name: &str) -> Result<Option<u64>> {
        Ok(self.files().get(name).map(|(data, _)| data.len() as u64))
    }
    async fn delete(&self, name: &str) -> Result<()> {
        self.files().remove(name);
        Ok(())
    }
    async fn list(&self, after: Option<String>) -> Result<Listed> {
        let _ = after;
        let files = self.files();
        let files = files.iter().map(|(name, (_, at))| (name.clone(), *at));
        Ok(Listed {
            files: files.collect(),
            after: None,
        })
    }
}
struct Part {
    files: Memory,
    data: BytesMut,
}
#[async_trait::async_trait]
impl Writer for Part {
    async fn append(&mut self, block: Bytes) -> Result<()> {
        self.data.extend_from_slice(&block);
        Ok(())
    }
    async fn finish(self: Box<Self>, hash: &str) -> Result<String> {
        validate_hash(hash)?;
        let name = uuid::Uuid::new_v4().to_string();
        self.files.insert(&name, self.data.freeze());
        Ok(name)
    }
    async fn abort(self: Box<Self>) {}
}
