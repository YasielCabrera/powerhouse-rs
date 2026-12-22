//! The executor can work ahead of the durable state, if the store allows it.
//! Several jobs then need one write. Nobody else sees a commit before that
//! write: other readers use the durable state, and events wait for it here.
use crate::{Event, Reactor, State};
use anyhow::Result;
use std::{
    sync::{
        Mutex,
        atomic::{AtomicBool, Ordering::SeqCst},
    },
    time::Duration,
};
use web_time::Instant;

/// How much work one write can cover. A worker of a browser does nothing else
/// during this time, so it is short.
const TIME: Duration = Duration::from_millis(40);
const JOBS: usize = 32;
/// Subscribers run between two parts of a long list of events. Otherwise their
/// channel could overflow.
const EVENTS: usize = 64;

#[derive(Default)]
pub(crate) struct Unsettled {
    /// The jobs since the last write, and when the first of them began.
    group: tokio::sync::Mutex<Option<(Instant, usize)>>,
    events: Mutex<Vec<Event>>,
    publishing: AtomicBool,
}
impl Unsettled {
    pub(crate) fn publishing(&self) -> bool {
        self.publishing.load(SeqCst)
    }
    fn events(&self) -> std::sync::MutexGuard<'_, Vec<Event>> {
        self.events.lock().unwrap_or_else(|e| e.into_inner())
    }
}

impl Reactor {
    /// The handle for the executor. It must settle before it reports a result.
    pub(crate) fn ahead(&self) -> Self {
        // The index of the parents answers who may read a document, so it
        // follows the durable state only.
        let ahead = self.0.ahead.is_some() && self.0.parents.get().is_none();
        let state = if ahead { State::Ahead } else { State::Durable };
        Self(self.0.clone(), self.1.clone(), state)
    }
    pub(crate) fn durable(&self) -> Self {
        Self(self.0.clone(), self.1.clone(), State::Durable)
    }
    /// Wait until everything that this handle committed is durable.
    pub(crate) async fn settle(&self) -> Result<()> {
        if self.2 == State::Ahead {
            self.store().settle().await?;
        }
        Ok(())
    }
    /// Call this before each job. It waits after enough work for one write.
    /// Every executor waits then, so that readers and messages get their turn.
    pub(crate) async fn pace(&self) -> Result<()> {
        if self.2 == State::Durable {
            return Ok(());
        }
        let mut group = self.0.unsettled.group.lock().await;
        let (began, jobs) = group.unwrap_or_else(|| (Instant::now(), 0));
        if jobs >= JOBS || (jobs > 0 && began.elapsed() >= TIME) {
            self.settle().await?;
            *group = Some((Instant::now(), 1));
        } else {
            *group = Some((began, jobs + 1));
        }
        Ok(())
    }
    /// Events go out in their order, after the commits before them are durable.
    pub(crate) fn publish_settled(&self, event: Event) {
        self.0.unsettled.events().push(event);
        if self.0.unsettled.publishing.swap(true, SeqCst) {
            return;
        }
        let reactor = self.ahead();
        let task = async move {
            loop {
                let events = {
                    let mut events = reactor.0.unsettled.events();
                    if events.is_empty() {
                        // Under the lock, so that no event stays behind.
                        reactor.0.unsettled.publishing.store(false, SeqCst);
                        return;
                    }
                    std::mem::take(&mut *events)
                };
                if let Err(error) = reactor.settle().await {
                    // The store refuses all reads now, too.
                    tracing::error!(%error, "changes were not written");
                    continue;
                }
                for (n, event) in events.into_iter().enumerate() {
                    if n % EVENTS == EVENTS - 1 {
                        next_turn().await;
                    }
                    reactor.deliver(event);
                }
            }
        };
        #[cfg(not(target_arch = "wasm32"))]
        tokio::spawn(task);
        #[cfg(target_arch = "wasm32")]
        wasm_bindgen_futures::spawn_local(task);
    }
}

/// Lets the other tasks that are ready run first.
async fn next_turn() {
    let mut waited = false;
    std::future::poll_fn(|context| {
        if std::mem::replace(&mut waited, true) {
            return std::task::Poll::Ready(());
        }
        context.waker().wake_by_ref();
        std::task::Poll::Pending
    })
    .await
}
