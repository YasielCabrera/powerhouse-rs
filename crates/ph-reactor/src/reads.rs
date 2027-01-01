//! One read of a record for all who ask for it at the same time, with the work
//! that makes a value of it.
//!
//! A write wakes every subscriber, and each of them needs the same document
//! as it is now. A caller joins only a read that starts after its question, so
//! it never gets an answer that is older than one of its own. Whoever waits
//! moves the read on. A caller that stops in the middle, such as a subscriber
//! whose client reads slowly, holds up nobody.
use futures::{
    FutureExt,
    future::{BoxFuture, Either, Shared, WeakShared, select},
};
use ph_store::{Record, Result, Share};
use std::{
    collections::HashMap,
    pin::pin,
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicBool, Ordering::SeqCst},
    },
    time::Duration,
};

/// How long a caller waits for the read of another one. That one can have many
/// reads, and then this one is the last of them.
const PATIENCE: Duration = Duration::from_millis(100);

/// The third part is for the callers that do not wait behind the reads of others.
type Key = (&'static str, String, bool);

/// Shared, because the state of a document can be large.
type Reading<T> = BoxFuture<'static, Result<Arc<T>>>;
type Answer<T> = Shared<Reading<T>>;

struct Read<T: 'static> {
    share: Share,
    /// Whether it comes after a read of another caller.
    mixed: bool,
    started: Arc<AtomicBool>,
    /// Only the callers that wait for it keep it. A read without them has to
    /// give its connection back, or its place in the line for one.
    answer: WeakShared<Reading<T>>,
}
impl<T: Send + Sync + 'static> Read<T> {
    /// A read that starts when the one before it has ended.
    fn after(
        before: Option<(Answer<T>, Self)>,
        read: impl Future<Output = Result<T>> + Send + 'static,
    ) -> (Answer<T>, Self) {
        let share = Share::now();
        let mixed = before.as_ref();
        let mixed = mixed.is_some_and(|(_, b)| b.mixed || b.share != share);
        let started = Arc::new(AtomicBool::new(false));
        let starts = started.clone();
        let answer = async move {
            if let Some((before, _)) = before {
                let _ = before.await;
            }
            starts.store(true, SeqCst);
            read.await.map(Arc::new)
        };
        let answer = answer.boxed().shared();
        let read = Self {
            share,
            mixed,
            started,
            answer: answer.downgrade().expect("it has not ended"),
        };
        (answer, read)
    }
}
/// The callers that wait for a record, and the last read of it.
struct Slot<T: 'static> {
    callers: usize,
    last: Option<Read<T>>,
}
/// The slot of a record goes away with its last caller.
pub(crate) struct Reads<T: 'static = Record>(Mutex<HashMap<Key, Slot<T>>>);
impl<T> Default for Reads<T> {
    fn default() -> Self {
        Self(Mutex::default())
    }
}

struct Seat<'a, T: 'static>(&'a Reads<T>, Key);
impl<T> Drop for Seat<'_, T> {
    fn drop(&mut self) {
        let mut slots = self.0.slots();
        if let Some(slot) = slots.get_mut(&self.1) {
            slot.callers -= 1;
            if slot.callers == 0 {
                slots.remove(&self.1);
            }
        }
    }
}

impl<T> Reads<T> {
    fn slots(&self) -> MutexGuard<'_, HashMap<Key, Slot<T>>> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }
}
impl<T: Clone + Send + Sync + 'static> Reads<T> {
    /// `read` reads the record. It does not run if the caller joins another.
    pub async fn get<F: Future<Output = Result<T>> + Send + 'static>(
        &self,
        ns: &'static str,
        key: &str,
        read: impl Fn() -> F,
    ) -> Result<T> {
        let share = Share::now();
        let key = (ns, key.to_owned(), share.is_before_reads());
        let (seat, mut answer, of_others) = {
            let mut slots = self.slots();
            let slot = slots.entry(key.clone()).or_insert(Slot {
                callers: 0,
                last: None,
            });
            slot.callers += 1;
            let last = slot.last.take();
            let last = last.and_then(|last| Some((last.answer.upgrade()?, last)));
            let (answer, last) = match last {
                Some((answer, last)) if !last.started.load(SeqCst) => (answer, last),
                before => Read::after(before, read()),
            };
            let of_others = last.mixed || last.share != share;
            slot.last = Some(last);
            (Seat(self, key), answer, of_others)
        };
        let record = match of_others {
            true => match ph_rt::time::timeout(PATIENCE, &mut answer).await {
                Ok(record) => record?,
                // The first read goes on too. It can have a connection, or be
                // the next one to get it, and this read waits for that.
                Err(_) => match select(answer, pin!(read())).await {
                    Either::Left((record, _)) => record?,
                    Either::Right((record, _)) => return record,
                },
            },
            false => answer.await?,
        };
        // The last caller gets the record itself, and the others a copy.
        drop(seat);
        Ok(Arc::try_unwrap(record).unwrap_or_else(|record| T::clone(&record)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::{future::join_all, poll};
    use ph_store::StoreError;
    use std::{pin::Pin, sync::atomic::AtomicU64, task::Poll};
    use tokio::sync::Semaphore;

    /// A record whose reads end when the test allows it.
    struct Slow {
        reads: Reads,
        /// The revision of the record. Zero is a store that fails.
        revision: AtomicU64,
        started: AtomicU64,
        gate: Semaphore,
    }
    type Asked = Pin<Box<dyn Future<Output = Result<Record>>>>;
    impl Slow {
        fn new(revision: u64) -> Arc<Self> {
            Arc::new(Self {
                reads: Reads::default(),
                revision: revision.into(),
                started: 0.into(),
                gate: Semaphore::new(0),
            })
        }
        /// Callers that all asked once and now wait.
        async fn ask(self: &Arc<Self>, callers: usize) -> Vec<Asked> {
            let mut all = vec![];
            for _ in 0..callers {
                let slow = self.clone();
                let mut answer: Asked = Box::pin(async move {
                    let store = slow.clone();
                    let read = move || {
                        let store = store.clone();
                        async move {
                            store.started.fetch_add(1, SeqCst);
                            let revision = store.revision.load(SeqCst);
                            store.gate.acquire().await.unwrap().forget();
                            let failed = || StoreError::Backend("the connection broke".into());
                            let record = Record {
                                revision,
                                value: None,
                            };
                            (revision > 0).then_some(record).ok_or_else(failed)
                        }
                    };
                    slow.reads.get("test", "a", read).await
                });
                assert!(poll!(&mut answer).is_pending());
                all.push(answer);
            }
            all
        }
        fn finish(&self) -> u64 {
            assert!(self.reads.slots().is_empty());
            self.started.load(SeqCst)
        }
    }

    #[tokio::test]
    async fn an_answer_is_never_older_than_the_question() -> Result<()> {
        let slow = Slow::new(1);
        let early = slow.ask(50).await;
        slow.revision.store(2, SeqCst);
        // The first read is on its way, and its answer is the old one.
        let late = slow.ask(50).await;
        slow.gate.add_permits(100);
        for answer in join_all(late).await {
            assert_eq!(answer?.revision, 2);
        }
        assert_eq!(join_all(early).await.len(), 50);
        assert_eq!(slow.finish(), 2);
        Ok(())
    }

    /// The first caller has many reads, and this one is behind them.
    #[tokio::test(start_paused = true)]
    async fn a_caller_does_not_wait_for_all_reads_of_another() -> Result<()> {
        let slow = Slow::new(1);
        let first = Share::reads("a").hold(slow.ask(1)).await;
        let mut other = Share::reads("b").hold(slow.ask(1)).await.remove(0);
        let early = tokio::time::timeout(PATIENCE * 2, &mut other).await;
        assert!(early.is_err());
        assert_eq!(slow.started.load(SeqCst), 2);
        slow.gate.add_permits(2);
        assert_eq!(other.await?.revision, 1);
        drop(first);
        slow.finish();
        Ok(())
    }

    #[tokio::test]
    async fn a_caller_that_stops_holds_up_nobody() -> Result<()> {
        let slow = Slow::new(1);
        // One of these reads and one waits, and nobody moves them on.
        let stopped = slow.ask(2).await;
        let mut other = slow.ask(1).await.remove(0);
        slow.gate.add_permits(100);
        assert!(matches!(poll!(&mut other), Poll::Ready(Ok(_))));
        drop((stopped, other));
        slow.finish();
        // The same for callers that went away.
        let slow = Slow::new(1);
        drop(slow.ask(2).await);
        let other = slow.ask(1).await.remove(0);
        slow.gate.add_permits(100);
        other.await?;
        slow.finish();
        Ok(())
    }

    /// The read that a caller stops to wait for can be the first one in the line
    /// for a connection.
    #[tokio::test]
    async fn a_read_that_a_caller_left_keeps_no_connection() -> Result<()> {
        use ph_store::Store;
        let store = Arc::new(ph_store_sqlite::SqliteStore::memory().await?);
        let (reads, asked) = (Reads::default(), AtomicU64::new(0));
        let get = || {
            reads.get("test", "a", || {
                asked.fetch_add(1, SeqCst);
                let store = store.clone();
                async move { store.get("test", "a").await }
            })
        };
        // It has the only connection.
        let export = store.begin_export().await?;
        let mut first = Box::pin(Share::reads("a").hold(get()));
        assert!(poll!(&mut first).is_pending());
        let mut other = Box::pin(Share::reads("b").hold(get()));
        assert!(poll!(&mut other).is_pending());
        drop(first);
        while asked.load(SeqCst) < 3 {
            let step = Duration::from_millis(10);
            assert!(tokio::time::timeout(step, &mut other).await.is_err());
        }
        drop(export);
        let answer = tokio::time::timeout(Duration::from_secs(10), other).await;
        answer.expect("nobody moves the first read on")?;
        assert!(reads.slots().is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn everyone_who_waits_hears_of_a_failure() {
        let slow = Slow::new(0);
        let all = slow.ask(50).await;
        slow.gate.add_permits(100);
        for answer in join_all(all).await {
            assert!(matches!(answer, Err(StoreError::Backend(_))));
        }
        assert_eq!(slow.finish(), 2);
    }
}
