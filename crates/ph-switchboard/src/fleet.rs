//! What the other servers with the same store changed while this one runs: the
//! installed packages, and the drives that `addRemoteDrive` connected.
use crate::{packages::Packages, remotes::RemoteDrives};
use anyhow::Result;
use ph_rt::{
    duty::{Budget, Duty, Next, Place},
    time::SystemTime,
};
use ph_runtime::PACKAGES;
use ph_store::{Store, changes};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, PoisonError},
};

/// The topic of `ph_store::changes` that moves with each connection.
pub(crate) const REMOTES: &str = "remotes";

/// The name of this work.
pub(crate) const OTHERS: &str = "powerhouse/other-servers";
/// Requests that follow each other this fast look at the store only once.
#[cfg(feature = "native")]
const FRESH: std::time::Duration = std::time::Duration::from_secs(1);
/// A package that cannot start here is not tried again with each request.
#[cfg(feature = "native")]
const FAILED: std::time::Duration = std::time::Duration::from_secs(30);

/// When the last look began, in the time of the day. That also counts while the
/// platform has this server frozen.
#[cfg_attr(not(feature = "native"), allow(dead_code))] // Only a request asks.
struct Look {
    began: SystemTime,
    failed: bool,
}

pub(crate) struct Others {
    store: Arc<dyn Store>,
    packages: Packages,
    remotes: Option<Arc<RemoteDrives>>,
    /// The revisions of the topics that this server has followed.
    seen: Mutex<BTreeMap<String, u64>>,
    looks: Arc<Looks>,
}
/// Who looks now, and how the last look went.
#[derive(Default)]
struct Looks {
    /// Held by the one that looks.
    turn: tokio::sync::Mutex<()>,
    /// The look of all requests that wait for one.
    #[cfg(feature = "native")]
    asked: ph_rt::Joint<(), ()>,
    last: Mutex<Option<Look>>,
}
#[cfg(feature = "native")]
impl Looks {
    /// Whether the last look is younger than `good`, or than `bad` if it failed.
    fn within(&self, good: std::time::Duration, bad: std::time::Duration) -> bool {
        let last = self.last.lock().unwrap_or_else(PoisonError::into_inner);
        last.as_ref().is_some_and(|look| {
            let limit = if look.failed { bad } else { good };
            look.began.elapsed().is_ok_and(|age| age < limit)
        })
    }
    /// See [`Others::learn`].
    async fn share<F>(self: &Arc<Self>, limit: std::time::Duration, look: impl Fn() -> F)
    where
        F: Future<Output = Result<()>> + Send + 'static,
    {
        // An installation that takes longer holds up only the first requests.
        if self.turn.try_lock().is_err() && !self.within(limit, limit) {
            return;
        }
        let work = || {
            let (looks, look) = (self.clone(), look());
            async move {
                let _turn = looks.turn.lock().await;
                if !looks.within(FRESH, FAILED)
                    && let Err(error) = looks.note(look).await
                {
                    tracing::warn!(target: crate::LOG, "a change of another server is not here yet: {error:#}");
                }
                Ok(())
            }
        };
        let look = self.asked.ask(|()| self.within(FRESH, FAILED), work);
        // What takes longer goes on without this caller.
        let _ = ph_rt::time::timeout(limit, look).await;
    }
}
impl Looks {
    /// The caller has the turn.
    async fn note(&self, look: impl Future<Output = Result<()>>) -> Result<()> {
        let note = |look| {
            let mut last = self.last.lock().unwrap_or_else(PoisonError::into_inner);
            *last = Some(look);
        };
        let began = SystemTime::now();
        note(Look {
            began,
            failed: false,
        });
        let result = look.await;
        let failed = result.is_err();
        note(Look { began, failed });
        result
    }
}
impl Others {
    /// None if only this server writes to the store.
    pub fn new(
        store: &Arc<dyn Store>,
        packages: &Packages,
        remotes: Option<&Arc<RemoteDrives>>,
    ) -> Option<Self> {
        store.shared()?;
        Some(Self {
            store: store.clone(),
            packages: packages.clone(),
            remotes: remotes.cloned(),
            seen: Mutex::default(),
            looks: Default::default(),
        })
    }
    /// Look at once, at most for `limit`, for a server that has no time between
    /// its requests. What takes longer goes on beside them.
    #[cfg(feature = "native")]
    pub async fn learn(self: &Arc<Self>, limit: std::time::Duration) {
        let look = || {
            let others = self.clone();
            async move { others.look().await }
        };
        self.looks.share(limit, look).await;
    }
    async fn follow(&self, topic: &str) -> Result<()> {
        match (topic, &self.remotes) {
            (PACKAGES, _) => self.packages.follow().await,
            (REMOTES, Some(remotes)) => remotes.follow().await,
            _ => Ok(()),
        }
    }
}
#[ph_rt::async_trait]
impl Duty for Others {
    fn name(&self) -> &str {
        OTHERS
    }
    fn place(&self) -> Place {
        Place::Process
    }
    async fn pass(&self, _: &Budget) -> Result<Next> {
        let _turn = self.looks.turn.lock().await;
        self.looks.note(self.look()).await?;
        Ok(Next::Change(None))
    }
}
impl Others {
    async fn look(&self) -> Result<()> {
        let topics = [PACKAGES, REMOTES];
        let rows = self.store.lookup(changes::NAMESPACE, &topics).await?;
        let mut result = Ok(());
        for topic in topics {
            let row = rows.iter().find(|row| row.key == topic);
            let revision = row.map_or(0, |row| row.revision);
            let seen = || self.seen.lock().unwrap_or_else(PoisonError::into_inner);
            if seen().get(topic) == Some(&revision) {
                continue;
            }
            match self.follow(topic).await {
                Ok(()) => {
                    seen().insert(topic.into(), revision);
                }
                // A package that cannot start here must not hold up a drive.
                Err(error) => result = result.and(Err(error)),
            }
        }
        result
    }
}

#[cfg(all(test, feature = "native"))]
mod tests {
    use super::*;
    use futures::{future::join_all, poll};
    use std::{
        pin::pin,
        sync::atomic::{AtomicUsize, Ordering::SeqCst},
        time::Duration,
    };
    use tokio::sync::Notify;

    #[tokio::test]
    async fn requests_that_wait_for_a_slow_look_share_one_task() {
        let tasks = tokio::runtime::Handle::current().metrics();
        let (looks, turn) = (Arc::new(Looks::default()), Arc::new(Notify::new()));
        let began = Arc::new(AtomicUsize::new(0));
        let ask = || {
            looks.share(Duration::from_secs(60), || {
                let (turn, began) = (turn.clone(), began.clone());
                async move {
                    began.fetch_add(1, SeqCst);
                    turn.notified().await;
                    anyhow::bail!("the store does not answer")
                }
            })
        };
        {
            let mut leaving = pin!(join_all((0..50).map(|_| ask())));
            assert!(poll!(&mut leaving).is_pending());
            while began.load(SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
        }
        let mut staying = pin!(join_all((0..50).map(|_| ask())));
        assert!(poll!(&mut staying).is_pending());
        assert_eq!(tasks.num_alive_tasks(), 1);
        turn.notify_one();
        staying.await;
        // It failed just now, so nobody tries it again at once.
        ask().await;
        assert_eq!(began.load(SeqCst), 1);
    }
}
