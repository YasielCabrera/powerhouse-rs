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
    /// Held by the one that looks.
    turn: tokio::sync::Mutex<()>,
    /// The look of all requests that wait for one.
    #[cfg(feature = "native")]
    asked: ph_rt::Joint<(), Arc<anyhow::Error>>,
    last: Mutex<Option<Look>>,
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
            turn: Default::default(),
            #[cfg(feature = "native")]
            asked: Default::default(),
            last: Mutex::default(),
        })
    }
    /// Look at once, at most for `limit`, for a server that has no time between
    /// its requests. What takes longer goes on beside them.
    #[cfg(feature = "native")]
    pub async fn learn(self: &Arc<Self>, limit: std::time::Duration) {
        // True until the last look is older than this.
        let within = |others: &Self, good, bad| {
            let last = others.last.lock().unwrap_or_else(PoisonError::into_inner);
            last.as_ref().is_some_and(|look| {
                let limit = if look.failed { bad } else { good };
                look.began.elapsed().is_ok_and(|age| age < limit)
            })
        };
        // An installation that takes longer holds up only the first requests.
        if self.turn.try_lock().is_err() && !within(self, limit, limit) {
            return;
        }
        let look = || {
            let others = self.clone();
            async move {
                let _turn = others.turn.lock().await;
                match within(&others, FRESH, FAILED) {
                    true => Ok(()),
                    false => others.look().await.map_err(Arc::new),
                }
            }
        };
        let look = self.asked.ask(|()| within(self, FRESH, FAILED), look);
        if let Ok(Ok(Err(error))) = ph_rt::time::timeout(limit, look).await {
            tracing::warn!(target: crate::LOG, "a change of another server is not here yet: {error:#}");
        }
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
        let _turn = self.turn.lock().await;
        self.look().await?;
        Ok(Next::Change(None))
    }
}
impl Others {
    async fn look(&self) -> Result<()> {
        let note = |look| {
            let mut last = self.last.lock().unwrap_or_else(PoisonError::into_inner);
            *last = Some(look);
        };
        let began = SystemTime::now();
        note(Look {
            began,
            failed: false,
        });
        let result = self.look_now().await;
        let failed = result.is_err();
        note(Look { began, failed });
        result
    }
    async fn look_now(&self) -> Result<()> {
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
