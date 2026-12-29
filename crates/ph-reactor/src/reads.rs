//! One read of a record for all who ask for it at the same time.
//!
//! A write wakes every subscriber, and each of them needs the same document
//! as it is now. A caller joins only a read that starts after its question, so
//! it never gets an answer that is older than one of its own. Whoever waits
//! moves the read on. A caller that stops in the middle, such as a subscriber
//! whose client reads slowly, holds up nobody.
use futures::{
    FutureExt,
    future::{BoxFuture, Shared},
};
use ph_store::{Record, Result};
use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicBool, Ordering::SeqCst},
    },
};

type Key = (&'static str, String);

#[derive(Clone)]
struct Read {
    started: Arc<AtomicBool>,
    /// Shared, because the state of a document can be large.
    answer: Shared<BoxFuture<'static, Result<Arc<Record>>>>,
}
impl Read {
    /// A read that starts when the one before it has ended.
    fn after(
        before: Option<Read>,
        read: impl Future<Output = Result<Record>> + Send + 'static,
    ) -> Self {
        let started = Arc::new(AtomicBool::new(false));
        let starts = started.clone();
        let answer = async move {
            if let Some(before) = before {
                let _ = before.answer.await;
            }
            starts.store(true, SeqCst);
            read.await.map(Arc::new)
        };
        Self {
            started,
            answer: answer.boxed().shared(),
        }
    }
}
/// The callers that wait for a record, and the last read of it.
#[derive(Default)]
struct Slot {
    callers: usize,
    last: Option<Read>,
}
/// The slot of a record goes away with its last caller.
#[derive(Default)]
pub(crate) struct Reads(Mutex<HashMap<Key, Slot>>);

struct Seat<'a>(&'a Reads, Key);
impl Drop for Seat<'_> {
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

impl Reads {
    fn slots(&self) -> MutexGuard<'_, HashMap<Key, Slot>> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }
    /// `read` reads the record. It does not run if the caller joins another.
    pub async fn get(
        &self,
        ns: &'static str,
        key: &str,
        read: impl Future<Output = Result<Record>> + Send + 'static,
    ) -> Result<Record> {
        let key = (ns, key.to_owned());
        let (seat, answer) = {
            let mut slots = self.slots();
            let slot = slots.entry(key.clone()).or_default();
            slot.callers += 1;
            let last = match slot.last.take() {
                Some(last) if !last.started.load(SeqCst) => last,
                before => Read::after(before, read),
            };
            let answer = last.answer.clone();
            slot.last = Some(last);
            (Seat(self, key), answer)
        };
        let record = answer.await?;
        // The last caller gets the record itself, and the others a copy.
        drop(seat);
        Ok(Arc::try_unwrap(record).unwrap_or_else(|record| Record::clone(&record)))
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
    type Answer = Pin<Box<dyn Future<Output = Result<Record>>>>;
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
        async fn ask(self: &Arc<Self>, callers: usize) -> Vec<Answer> {
            let mut all = vec![];
            for _ in 0..callers {
                let slow = self.clone();
                let mut answer: Answer = Box::pin(async move {
                    let store = slow.clone();
                    let read = async move {
                        store.started.fetch_add(1, SeqCst);
                        let revision = store.revision.load(SeqCst);
                        store.gate.acquire().await.unwrap().forget();
                        let failed = || StoreError::Backend("the connection broke".into());
                        let record = Record {
                            revision,
                            value: None,
                        };
                        (revision > 0).then_some(record).ok_or_else(failed)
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
