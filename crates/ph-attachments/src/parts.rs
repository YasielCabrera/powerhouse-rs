//! The memory for files on their way to another service, such as a bucket. The
//! service takes a file in large parts, and this server keeps each part until
//! the service has it. Many uploads together would need more than there is.
//!
//! A part takes all of its memory before its first block, so an upload that
//! waits has none, and a part that began can always become complete. While
//! others wait, a client has a limited time for it.
use crate::{Error, claims};
use anyhow::Result;
use bytes::{Bytes, BytesMut};
use ph_rt::time::{Instant, sleep, timeout};
use ph_sdk::Subject;
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex, OnceLock, PoisonError, Weak,
        atomic::{AtomicU64, AtomicUsize, Ordering::SeqCst},
    },
    time::Duration,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// S3 allows 10,000 parts, so smaller ones would limit the size of a file.
pub(crate) const PART: usize = 10 * 1024 * 1024;
/// So many more parts can go on while the shared memory is full.
const LAST: usize = 4;
/// The parts of one account that are in memory at the same time.
const PARTS_OF_ONE: usize = 4;
/// A smaller block can keep much more memory than it has bytes, so its bytes go
/// into a block of this size.
const BLOCK: usize = 64 * 1024;
/// The files from other servers that arrive at the same time.
const COPIES: usize = 2;
/// The MiB for one of them, so that it never waits for memory.
const COPY: u32 = ((PARTS_OF_ONE * PART) >> 20) as u32;
/// The time that a client has for a part while others wait. For a whole part,
/// this is a line with 280 kbit/s.
pub(crate) const PATIENCE: Duration = Duration::from_secs(5 * 60);
/// The same for the last places and for other servers, because there are few of
/// these places. 700 kbit/s.
const SHORT: Duration = Duration::from_secs(2 * 60);
/// How often somebody looks at the others.
pub(crate) const LOOK: Duration = Duration::from_millis(250);

/// Those that wait for a place, and the slow ones that leave theirs for them.
#[derive(Clone, Default)]
struct Line {
    waiting: Arc<AtomicUsize>,
    leaving: Arc<AtomicUsize>,
}
impl Line {
    fn wait(&self) -> InLine {
        self.waiting.fetch_add(1, SeqCst);
        InLine(self.waiting.clone())
    }
    /// Only as many leave as wait.
    fn leave(&self) -> Option<InLine> {
        let waiting = self.waiting.load(SeqCst);
        let more = |leaving| (leaving < waiting).then_some(leaving + 1);
        self.leaving.try_update(SeqCst, SeqCst, more).ok()?;
        Some(InLine(self.leaving.clone()))
    }
}
/// Counts until its end, also when that is a cancellation.
struct InLine(Arc<AtomicUsize>);
impl Drop for InLine {
    fn drop(&mut self) {
        self.0.fetch_sub(1, SeqCst);
    }
}

#[derive(Clone)]
pub(crate) struct Memory(Arc<Inner>);
struct Inner {
    /// In KiB.
    shared: Arc<Semaphore>,
    last: Arc<Semaphore>,
    /// The places of each account with an upload.
    accounts: Mutex<BTreeMap<String, Weak<Own>>>,
    taken: AtomicU64,
    /// The uploads that need memory which others have.
    line: Line,
    copies: Arc<Semaphore>,
    copies_line: Line,
}
struct Own {
    parts: Arc<Semaphore>,
    last: Arc<Semaphore>,
}
impl Memory {
    /// So many MiB for the uploads, at least one part.
    pub fn new(mib: u32) -> Self {
        Self::shared_by(mib, Default::default())
    }
    fn shared_by(mib: u32, line: Line) -> Self {
        let mib = (mib as usize).max(PART >> 20);
        Self(Arc::new(Inner {
            shared: Arc::new(Semaphore::new(mib * 1024)),
            last: Arc::new(Semaphore::new(LAST)),
            accounts: Mutex::default(),
            taken: AtomicU64::new(0),
            line,
            copies: Arc::new(Semaphore::new(COPIES)),
            copies_line: Default::default(),
        }))
    }
    /// For one upload. `length` is the size of its body if that is certain. On a
    /// server that is open for everybody, those without an account are no single
    /// person. They leave a place to the accounts.
    pub fn upload(&self, subject: &Subject, length: Option<u64>) -> Parts {
        let accounts = self.0.accounts.lock();
        let mut accounts = accounts.unwrap_or_else(PoisonError::into_inner);
        accounts.retain(|_, own| own.strong_count() > 0);
        let known = accounts.entry(claims::account(subject)).or_default();
        let own = known.upgrade().unwrap_or_else(|| {
            let (parts, last) = match subject.address.is_some() || subject.key.is_some() {
                true => (PARTS_OF_ONE, 1),
                false => (Semaphore::MAX_PERMITS, LAST - 1),
            };
            let own = Arc::new(Own {
                parts: Arc::new(Semaphore::new(parts)),
                last: Arc::new(Semaphore::new(last)),
            });
            *known = Arc::downgrade(&own);
            own
        });
        Parts {
            memory: self.clone(),
            own,
            small: BytesMut::new(),
            left: length,
            size: 0,
            place: None,
            slow: Duration::ZERO,
            copy: None,
        }
    }
    /// A place for a file from another server. That server ends a request that
    /// does not move, so ask for the file after this. Its parts never wait.
    pub async fn copy(&self, from: &str) -> Result<Copy> {
        let all = &self.0;
        let _waits = all.copies_line.wait();
        let mut place = std::pin::pin!(all.copies.clone().acquire_owned());
        let place = match timeout(Duration::from_secs(60), &mut place).await {
            Ok(place) => place?,
            Err(_) => {
                tracing::warn!("a file from {from} waits for the files from other servers");
                place.await?
            }
        };
        Ok(Copy {
            memory: Self::shared_by(COPY, all.copies_line.clone()),
            leaves: Arc::default(),
            _place: place,
        })
    }
    /// Goes up whenever some upload gets on.
    pub fn taken(&self) -> u64 {
        self.0.taken.load(SeqCst)
    }
}

/// The place of a file from another server, with memory of its own.
pub(crate) struct Copy {
    memory: Memory,
    leaves: Arc<OnceLock<InLine>>,
    _place: OwnedSemaphorePermit,
}
impl Copy {
    pub fn parts(&self, subject: &Subject) -> Parts {
        Parts {
            copy: Some(self.leaves.clone()),
            ..self.memory.upload(subject, None)
        }
    }
}

/// The memory of one upload.
pub(crate) struct Parts {
    memory: Memory,
    own: Arc<Own>,
    /// Small blocks that arrived last.
    small: BytesMut,
    /// The bytes that still come, if that is known.
    left: Option<u64>,
    /// The bytes of the part that is not complete, and its place.
    size: usize,
    place: Option<Arc<Place>>,
    /// How long this part waited for the client.
    slow: Duration,
    /// For a file from another server. Its place counts from the beginning.
    copy: Option<Arc<OnceLock<InLine>>>,
}
/// The memory of one part. Each of its blocks keeps it, and the account has it
/// until the last of them is gone.
struct Place {
    _own: Arc<Own>,
    _part: OwnedSemaphorePermit,
    _shared: Option<OwnedSemaphorePermit>,
    last: Option<[OwnedSemaphorePermit; 2]>,
    leaves: OnceLock<InLine>,
}
impl Parts {
    /// Wait for the next bytes of the client. It has a limited time while others
    /// wait for the place of this part.
    pub async fn next<T>(&mut self, next: impl Future<Output = T>) -> Result<T> {
        let (limit, leaves) = match (&self.copy, &self.place) {
            (Some(leaves), _) => (SHORT, &**leaves),
            (None, Some(place)) if place.last.is_some() => (SHORT, &place.leaves),
            (None, Some(place)) => (PATIENCE, &place.leaves),
            (None, None) => return Ok(next.await),
        };
        let left = limit.saturating_sub(self.slow);
        let late = async {
            sleep(left).await;
            loop {
                if let Some(leaving) = self.memory.0.line.leave() {
                    // It counts until the place is free.
                    let _ = leaves.set(leaving);
                    return;
                }
                sleep(LOOK).await;
            }
        };
        let began = Instant::now();
        let next = tokio::select! {
            biased;
            next = next => next,
            () = late => return Err(Error::TooSlow.into()),
        };
        self.slow += began.elapsed();
        Ok(next)
    }
    /// Take the next block for [`Parts::hold`] from these bytes. `None` when all
    /// of them are taken.
    pub fn split(&mut self, bytes: &mut Bytes) -> Option<Bytes> {
        let room = PART - self.size;
        if self.small.is_empty() && bytes.len() >= BLOCK {
            return Some(bytes.split_to(bytes.len().min(room)));
        }
        if bytes.is_empty() {
            return None;
        }
        let full = BLOCK.min(room);
        if self.small.is_empty() {
            self.small = BytesMut::with_capacity(full);
        }
        let more = bytes.len().min(full - self.small.len());
        self.small.extend_from_slice(&bytes.split_to(more));
        (self.small.len() == full).then(|| self.rest()).flatten()
    }
    /// The last block of the file.
    pub fn rest(&mut self) -> Option<Bytes> {
        let rest = std::mem::take(&mut self.small).freeze();
        (!rest.is_empty()).then_some(rest)
    }
    /// Give a block its memory. The first one of a part waits for the memory of
    /// the whole part, which stays until the last copy of its blocks is gone.
    pub async fn hold(&mut self, block: Bytes) -> Result<Bytes> {
        let all = &self.memory.0;
        let place = match &self.place {
            Some(place) => place.clone(),
            None => {
                let part = self.own.parts.clone().acquire_owned().await?;
                let left = self.left.unwrap_or(u64::MAX).max(block.len() as u64);
                let size = left.min(PART as u64).div_ceil(1024) as u32;
                let last = async {
                    let own = self.own.last.clone().acquire_owned().await?;
                    anyhow::Ok([own, all.last.clone().acquire_owned().await?])
                };
                let _waits = all.line.wait();
                let (shared, last) = tokio::select! {
                    biased;
                    memory = all.shared.clone().acquire_many_owned(size) => (Some(memory?), None),
                    last = last => (None, Some(last?)),
                };
                self.slow = Duration::ZERO;
                Arc::new(Place {
                    _own: self.own.clone(),
                    _part: part,
                    _shared: shared,
                    last,
                    leaves: OnceLock::new(),
                })
            }
        };
        all.taken.fetch_add(1, SeqCst);
        self.size += block.len();
        self.left = self
            .left
            .map(|left| left.saturating_sub(block.len() as u64));
        self.place = Some(place.clone());
        if self.size == PART {
            (self.size, self.place) = (0, None);
        }
        let held = Held {
            block,
            _place: place,
        };
        Ok(Bytes::from_owner(held))
    }
}
struct Held {
    block: Bytes,
    _place: Arc<Place>,
}
impl AsRef<[u8]> for Held {
    fn as_ref(&self) -> &[u8] {
        &self.block
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::pending;

    #[tokio::test(start_paused = true)]
    async fn a_slow_server_leaves_its_place_to_another() -> Result<()> {
        let (memory, user) = (Memory::new(80), Subject::default());
        let (one, two) = (memory.copy("one").await?, memory.copy("two").await?);
        let hour = Duration::from_secs(3600);
        let mut slow = one.parts(&user);
        // Nobody waits yet, and the bytes of this server come slowly.
        for _ in 0..60 {
            slow.next(sleep(Duration::from_secs(60))).await?;
        }
        let began = Instant::now();
        let third = memory.copy("three");
        let ends = async {
            let error = slow.next(pending::<()>()).await.unwrap_err();
            assert!(matches!(error.downcast_ref(), Some(Error::TooSlow)));
            drop(one);
        };
        let (third, ()) = tokio::join!(third, ends);
        assert!(began.elapsed() < SHORT);
        // The memory of a copy waits for nobody.
        let mut parts = third?.parts(&user);
        assert!(timeout(hour, parts.next(pending::<()>())).await.is_err());
        drop(two);
        Ok(())
    }
}
