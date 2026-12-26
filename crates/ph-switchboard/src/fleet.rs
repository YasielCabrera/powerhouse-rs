//! What the other servers with the same store changed while this one runs: the
//! installed packages, and the drives that `addRemoteDrive` connected.
use crate::{packages::Packages, remotes::RemoteDrives};
use anyhow::Result;
use ph_rt::duty::{Budget, Duty, Next, Place};
use ph_runtime::PACKAGES;
use ph_store::{Store, changes};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, PoisonError},
};

/// The topic of `ph_store::changes` that moves with each connection.
pub(crate) const REMOTES: &str = "remotes";

pub(crate) struct Others {
    store: Arc<dyn Store>,
    packages: Packages,
    remotes: Option<Arc<RemoteDrives>>,
    /// The revisions of the topics that this server has followed.
    seen: Mutex<BTreeMap<String, u64>>,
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
        })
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
        "powerhouse/other-servers"
    }
    fn place(&self) -> Place {
        Place::Process
    }
    async fn pass(&self, _: &Budget) -> Result<Next> {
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
        result?;
        Ok(Next::Change(None))
    }
}
