//! A new build of the code of a processor goes on where the one before is.
use crate::{Commit, Result, Runner, json, processor::CHECKPOINTS};
use ph_rt::{
    async_trait,
    time::{Instant, sleep, timeout},
};
use ph_store::{Lease, StoreError};
use std::{sync::atomic::Ordering, time::Duration};
use tokio::sync::OwnedMutexGuard;

/// Tells which build of its code a processor runs, if servers with one store
/// can have different ones.
#[async_trait]
pub trait Installation: Send + Sync + 'static {
    fn build(&self) -> &str;
    /// Whether this build may deliver. Each step asks. If it takes a position
    /// over, `batch` also fails when this changes before the commit.
    async fn is_current(&self, batch: &mut Commit) -> Result<bool>;
}

/// What a processor does with the position that another revision of it left.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Succession {
    /// It does not run.
    Refuse,
    /// It goes on after the last operation.
    Continue,
    /// It clears what it derived, and gets every operation again.
    Rebuild,
}

/// The leases of the processors while a new build of their code is installed.
/// So no delivery of the old build is under way when the build changes.
#[derive(Default)]
pub struct Handover {
    taken: Vec<(Runner, Lease)>,
    old: Vec<Runner>,
    /// The old runners of this process would take the lease again.
    paused: Vec<OwnedMutexGuard<()>>,
}
/// A server that ends in between holds the processors up for this long.
const HELD: u64 = 60_000;
const LOOK: Duration = Duration::from_millis(20);

impl Handover {
    /// Wait until nobody delivers to these processors. One that is busy for
    /// longer than `limit` is left out. Its new build takes over by itself when
    /// that delivery has ended.
    pub async fn begin(old: &[Runner], new: &[Runner], limit: Duration) -> Result<Self> {
        let mut handover = Self {
            old: old.to_vec(),
            ..Default::default()
        };
        let end = Instant::now() + limit;
        for runner in new.iter().filter(|r| r.installation.is_some()) {
            if let Err(error) = handover.take(old, runner, end).await {
                handover.end(false).await;
                return Err(error);
            }
        }
        Ok(handover)
    }
    async fn take(&mut self, old: &[Runner], runner: &Runner, end: Instant) -> Result<()> {
        if !runner.load().await?.2 {
            return Ok(());
        }
        let left = || end.saturating_duration_since(Instant::now());
        for old in old.iter().filter(|old| old.name() == runner.name()) {
            match timeout(left(), old.exclusive.clone().lock_owned()).await {
                Ok(paused) => self.paused.push(paused),
                Err(_) => return Ok(()),
            }
        }
        loop {
            match runner.lease(HELD).await {
                Ok(lease) => {
                    self.taken.push((runner.clone(), lease));
                    return Ok(());
                }
                Err(error) if !error.is_conflict() => return Err(error.into()),
                Err(_) if left().is_zero() => return Ok(()),
                Err(_) => sleep(LOOK).await,
            }
        }
    }
    /// The change of the checkpoints. It belongs into the commit that installs
    /// the build.
    pub async fn changes(&mut self) -> Result<Commit> {
        let mut batch = Commit::default();
        for (runner, lease) in &mut self.taken {
            let store = runner.reactor.store();
            // The preparation of the commit can take long.
            *lease = match store.renew_lease(lease, HELD).await {
                Ok(lease) => lease,
                Err(StoreError::LeaseLost(_)) => continue,
                Err(error) => return Err(error.into()),
            };
            let (revision, mut checkpoint, _) = runner.load().await?;
            checkpoint.build = runner.build().map(str::to_owned);
            batch
                .fence(lease)
                .guard(CHECKPOINTS, runner.name(), revision)
                .put(CHECKPOINTS, runner.name(), json!(checkpoint));
        }
        Ok(batch)
    }
    /// Let the processors go on. If the build is `installed`, the old runners
    /// start no other delivery.
    pub async fn end(self, installed: bool) {
        for old in self.old.iter().filter(|_| installed) {
            old.retired.store(true, Ordering::Release);
        }
        for (runner, lease) in self.taken {
            if let Err(error) = runner.reactor.store().release_lease(&lease).await {
                tracing::debug!(processor = runner.name(), "the lease ends later: {error}");
            }
        }
    }
}
