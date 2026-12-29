//! What a processor keeps between two passes: its lease, and a position that
//! only the memory has. Without this, each edit costs a processor three
//! commits, also an edit that it does not want.
use crate::{
    Result, Runner,
    drives::lock,
    json,
    processor::{CHECKPOINTS, Checkpoint},
};
use anyhow::Context;
use ph_rt::duty::Moment;
use ph_store::{Commit, Lease, StoreError};
use ph_wire::Fault;
use std::{collections::BTreeSet, sync::Mutex, time::Duration};
use tokio::sync::OwnedMutexGuard;

/// How long an idle processor keeps them. A Worker sleeps between two requests,
/// so it gives them back after each pass.
const KEEP: Option<Duration> = match cfg!(target_arch = "wasm32") {
    true => None,
    false => Some(Duration::from_secs(5)),
};
/// An idle processor keeps no lease that lasts longer than this, in
/// milliseconds: after a crash, the next process has to wait for its end.
const SHORT: u64 = 60_000;
/// The pause before another look at the lease of another process. It can give
/// the lease back long before its end.
const LOOK: Duration = Duration::from_secs(5);
/// A commit that is there anyway also renews a lease of this age.
const FRESH: Duration = Duration::from_secs(3);
/// A handler begins only with a lease that is newer than this. The lease lasts
/// ten seconds longer than a handler can run.
const NEW: Duration = Duration::from_secs(5);

/// The lease of a processor, and a moment before the request that renewed it.
/// Who has the right to run handlers in this process also has this. A pass
/// takes the lease when it first needs it: no handler runs and nothing is
/// written without it.
#[derive(Default)]
pub(crate) struct Hold(Option<(Lease, Moment)>);
impl Drop for Hold {
    fn drop(&mut self) {
        self.lose();
    }
}
impl Hold {
    fn set(&mut self, lease: Lease, asked: Moment) {
        self.0 = Some((lease, asked));
    }
    /// The store does not have it any more.
    fn ended(&mut self) {
        self.0 = None;
    }
    /// The store refused it, or nobody uses it any more. The store can still
    /// have it, for example if this process could not write for a while.
    pub fn lose(&mut self) {
        if let Some((lease, _)) = self.0.take() {
            leave(&lease.owner);
        }
    }
    /// The batch fails without this lease.
    pub fn fence(&self, batch: &mut Commit) -> Result<()> {
        batch.fence(self.lease()?);
        Ok(())
    }
    fn lease(&self) -> Result<&Lease> {
        let (lease, _) = self.0.as_ref().context("a processor has no lease")?;
        Ok(lease)
    }
    pub fn is_empty(&self) -> bool {
        self.0.is_none()
    }
    fn is_older(&self, age: Duration) -> bool {
        let lease = self.0.as_ref();
        lease.is_some_and(|(_, since)| since.rest(age).is_zero())
    }
}

/// A position behind operations that the processor did not want. After a crash
/// it looks at them again, and does not want them again.
#[derive(Clone, Copy)]
struct Place {
    /// The revision of the checkpoint that it belongs to.
    revision: u64,
    ordinal: u64,
    purges_through: Option<u64>,
    since: Moment,
}
#[derive(Default)]
pub(crate) struct Rest {
    place: Option<Place>,
    /// The end of the last pass that left something here or in the `Hold`.
    since: Option<Moment>,
    /// What is left of the lease of another process, if this one could not get
    /// it the last time.
    other: Option<Duration>,
}

/// The owners of the leases that nobody gave back in this process, because a
/// pass or its runner went away in the middle.
static LEFT: Mutex<BTreeSet<String>> = Mutex::new(BTreeSet::new());
fn leave(owner: &str) {
    lock(&LEFT).insert(label(owner).to_owned());
}
/// The owner without the name of its instance, which a shared store adds.
fn label(owner: &str) -> &str {
    owner.split_once('@').map_or(owner, |(label, _)| label)
}
/// A new owner that asks for a lease. Without an answer the store can have the
/// lease anyway.
struct Asked(Option<String>);
impl Drop for Asked {
    fn drop(&mut self) {
        if let Some(owner) = &self.0 {
            leave(owner);
        }
    }
}

fn is_conflict(error: &anyhow::Error) -> bool {
    let error = error.downcast_ref::<StoreError>();
    error.is_some_and(StoreError::is_conflict)
}

impl Runner {
    fn lease_name(&self) -> String {
        format!("processor/{}", self.name())
    }
    pub(crate) async fn lease(&self, ttl: u64) -> ph_store::Result<Lease> {
        let owner = uuid::Uuid::new_v4().to_string();
        let mut asked = Asked(Some(owner.clone()));
        let taken = self.take(&owner, ttl).await;
        if taken
            .as_ref()
            .map_or_else(StoreError::is_conflict, |_| true)
        {
            asked.0 = None;
        }
        taken
    }
    async fn take(&self, owner: &str, ttl: u64) -> ph_store::Result<Lease> {
        let store = self.reactor.store();
        let name = self.lease_name();
        let mut taken = store.acquire_lease(&name, owner, ttl).await;
        let mut other = None;
        if taken.as_ref().is_err_and(StoreError::is_conflict) {
            match store.lease(&name).await? {
                Some(old) if lock(&LEFT).contains(label(&old.owner)) => {
                    match store.release_lease(&old).await {
                        // It ended just now.
                        Err(StoreError::LeaseLost(_)) => {}
                        released => released?,
                    }
                    lock(&LEFT).remove(label(&old.owner));
                    taken = store.acquire_lease(&name, owner, ttl).await;
                }
                // The lease of another process has to end by itself, because a
                // handler can still run there.
                Some(old) => {
                    let left = old.expires_at_ms.saturating_sub(store.now_ms().await?);
                    other = Some(Duration::from_millis(left));
                }
                None => {}
            }
        }
        let before = std::mem::replace(&mut lock(&self.rest).other, other);
        if let (None, Some(left)) = (before, other) {
            tracing::info!(
                processor = self.name(),
                ?left,
                "another process has the lease of this processor, or had it before a crash"
            );
        }
        taken
    }
    /// The time until the next pass, if this error of a pass says that another
    /// process has the lease.
    pub(crate) fn waits_for_other(&self, error: &anyhow::Error) -> Option<Duration> {
        let other = lock(&self.rest).other;
        other
            .filter(|_| is_conflict(error))
            .map(|left| left.min(LOOK))
    }
    /// The lease for a command of an operator. The error says when to try again.
    pub(crate) async fn command(&self) -> Result<Hold> {
        let taken = self.acquire().await;
        let left = match &taken {
            Err(error) if is_conflict(error) => lock(&self.rest).other,
            _ => None,
        };
        let Some(left) = left else { return taken };
        taken.context(Fault::SERVER_BUSY.because(format!(
            "another process runs the processor {}, or did so before a crash. Its lease ends in {} seconds if it does not renew it. Try again then",
            self.name(),
            left.as_millis().div_ceil(1000)
        )))
    }
    pub(crate) async fn acquire(&self) -> Result<Hold> {
        let mut hold = Hold::default();
        let asked = Moment::now();
        hold.set(self.lease(self.ttl()).await?, asked);
        Ok(hold)
    }
    /// Take the lease or keep it fresh, before a handler runs. `revision` is
    /// that of the checkpoint of this pass.
    pub(crate) async fn claim(&self, hold: &mut Hold, revision: u64) -> Result<()> {
        let new = hold.is_empty();
        self.renew(hold, NEW).await?;
        // A process that this one does not know about can have had the lease
        // since this pass read the checkpoint.
        if new {
            let store = self.reactor.store();
            let stored = store.get(CHECKPOINTS, self.name()).await?.revision;
            if stored != revision {
                let moved = format!("the position of the processor {}", self.name());
                return Err(StoreError::Conflict(moved).into());
            }
        }
        Ok(())
    }
    async fn renew(&self, hold: &mut Hold, age: Duration) -> Result<()> {
        let old = hold.is_older(age);
        match &hold.0 {
            Some((lease, _)) if old => {
                let store = self.reactor.store();
                let asked = Moment::now();
                let lease = store.renew_lease(lease, self.ttl()).await?;
                hold.set(lease, asked);
            }
            Some(_) => {}
            None => *hold = self.acquire().await?,
        }
        Ok(())
    }
    /// Keep the lease of a pass fresh that waits. The next page takes a new one
    /// if it is lost.
    pub(crate) async fn refresh(&self, hold: &mut Hold) {
        if hold.is_empty() {
            return;
        }
        let age = Duration::from_millis(self.ttl() / 3);
        if let Err(error) = self.renew(hold, age).await {
            match error.downcast_ref::<StoreError>() {
                Some(StoreError::LeaseLost(_)) => hold.lose(),
                // It can still be good, and each commit looks at it.
                _ => {
                    tracing::debug!(processor = self.name(), %error, "a lease was not renewed");
                }
            }
        }
    }
    pub(crate) async fn release(&self, mut hold: Hold) -> Result<()> {
        let Some((lease, _)) = &hold.0 else {
            return Ok(());
        };
        let store = self.reactor.store();
        match store.release_lease(lease).await {
            Err(StoreError::LeaseLost(_)) => {
                let name = self.lease_name();
                match store.lease(&name).await? {
                    None => {}
                    Some(now) if now.owner != lease.owner => {
                        return Err(StoreError::LeaseLost(name).into());
                    }
                    // A commit without an answer can have renewed it, or its
                    // time is over.
                    Some(now) => match store.release_lease(&now).await {
                        Err(StoreError::LeaseLost(lost)) if lost == name => {}
                        released => released?,
                    },
                }
            }
            released => released?,
        }
        hold.ended();
        Ok(())
    }

    /// Store the checkpoint together with a batch.
    pub(crate) async fn persist(
        &self,
        hold: &mut Hold,
        revision: &mut u64,
        checkpoint: &Checkpoint,
        batch: Commit,
    ) -> Result<()> {
        self.store_checkpoint(hold, revision, checkpoint, batch, false)
            .await
    }
    async fn store_checkpoint(
        &self,
        hold: &mut Hold,
        revision: &mut u64,
        checkpoint: &Checkpoint,
        mut batch: Commit,
        last: bool,
    ) -> Result<()> {
        self.renew(hold, NEW).await?;
        let store = self.reactor.store();
        let old = hold.is_older(FRESH);
        let asked = Moment::now();
        let lease = hold.lease()?;
        let mut renewed = None;
        if last {
            batch.release(lease);
        } else if old {
            let expires_at_ms = store.now_ms().await? + self.ttl();
            batch.renew(lease, expires_at_ms);
            renewed = Some(Lease {
                fence: lease.fence + 1,
                expires_at_ms,
                ..lease.clone()
            });
        } else {
            batch.fence(lease);
        }
        batch.guard(CHECKPOINTS, self.name(), *revision).put(
            CHECKPOINTS,
            self.name(),
            json!(checkpoint),
        );
        let receipt = store.commit(batch).await?;
        let stored = receipt.revisions.last();
        *revision = *stored.context("missing checkpoint revision")?;
        lock(&self.rest).place = None;
        match renewed {
            Some(lease) => hold.set(lease, asked),
            None if last => hold.ended(),
            None => {}
        }
        Ok(())
    }

    /// Go on to the position of this checkpoint, which has nothing else that is
    /// new. The store gets it with the next delivery or some seconds later.
    pub(crate) async fn move_on(
        &self,
        hold: &mut Hold,
        revision: &mut u64,
        checkpoint: &Checkpoint,
    ) -> Result<()> {
        let since = {
            let mut rest = lock(&self.rest);
            let known = rest.place.filter(|place| place.revision == *revision);
            let since = known.map_or_else(Moment::now, |place| place.since);
            rest.place = Some(Place {
                revision: *revision,
                ordinal: checkpoint.ordinal,
                purges_through: checkpoint.purges_through,
                since,
            });
            since
        };
        // Such operations can come without an end.
        if KEEP.is_some_and(|keep| since.rest(keep).is_zero()) {
            self.persist(hold, revision, checkpoint, Commit::default())
                .await?;
        }
        Ok(())
    }
    /// Add the position in memory to a checkpoint from the store.
    pub(crate) fn add_place(&self, revision: u64, checkpoint: &mut Checkpoint) {
        let place = lock(&self.rest).place;
        if let Some(place) = place.filter(|place| place.revision == revision) {
            checkpoint.ordinal = place.ordinal;
            checkpoint.purges_through = place.purges_through;
        }
    }

    /// A pass of a running program ended. If other processes share the store,
    /// they can want to run this processor or a command for it.
    pub(crate) async fn put_down(&self, hold: &mut Hold) -> Result<()> {
        let long = !hold.is_empty() && self.ttl() > SHORT;
        if KEEP.is_none() || self.reactor.store().shared().is_some() || long {
            return self.give_back(hold).await;
        }
        let mut rest = lock(&self.rest);
        rest.since = (!hold.is_empty() || rest.place.is_some()).then(Moment::now);
        Ok(())
    }
    /// Store the position and end the lease, in one commit.
    pub(crate) async fn give_back(&self, hold: &mut Hold) -> Result<()> {
        match self.store_place(hold).await {
            // The computer can have slept, so the lease ended before.
            Err(error) if matches!(error.downcast_ref(), Some(StoreError::LeaseLost(_))) => {
                hold.lose();
                self.store_place(hold).await?;
            }
            stored => stored?,
        }
        self.release(std::mem::take(hold)).await
    }
    async fn store_place(&self, hold: &mut Hold) -> Result<()> {
        let Some(place) = lock(&self.rest).place else {
            return Ok(());
        };
        let (mut revision, checkpoint, _) = self.load().await?;
        if revision != place.revision {
            // Another process went on from the stored one.
            lock(&self.rest).place = None;
            return Ok(());
        }
        let empty = Commit::default();
        let stored = self.store_checkpoint(hold, &mut revision, &checkpoint, empty, true);
        match stored.await {
            Err(error)
                if error
                    .downcast_ref::<StoreError>()
                    .is_some_and(StoreError::is_conflict) =>
            {
                lock(&self.rest).place = None;
            }
            stored => {
                stored?;
                lock(&self.sessions).stored(place.revision, revision);
            }
        }
        Ok(())
    }
    /// The time that is left until `give_back`. None if there is nothing.
    pub(crate) fn keeps_for(&self) -> Option<Duration> {
        lock(&self.rest)
            .since
            .zip(KEEP)
            .map(|(since, keep)| since.rest(keep))
    }
    /// Give everything back now, if no command does it.
    pub(crate) async fn end_rest(&self) -> Result<()> {
        if let Ok(mut hold) = self.exclusive.clone().try_lock_owned() {
            self.give_back(&mut hold).await?;
            lock(&self.rest).since = None;
        }
        Ok(())
    }
    /// The same for a command, which waits for the pass that is under way.
    pub(crate) async fn give_all_back(&self) -> OwnedMutexGuard<Hold> {
        let mut hold = self.exclusive.clone().lock_owned().await;
        if let Err(error) = self.give_back(&mut hold).await {
            tracing::debug!(processor = self.name(), %error, "the lease ends later");
            // The command takes it over.
            hold.lose();
        }
        hold
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::every::{Log, client, runner};
    use ph_sdk::{reactor::MemoryStore, system_models::DRIVE};
    use std::sync::Arc;

    /// The store refuses every write of a process that lost its place as the
    /// only writer. The lease is still there when the process can write again.
    #[tokio::test]
    async fn a_lease_that_this_process_lost_does_not_hold_it_up() -> Result<()> {
        let client = client(Arc::new(MemoryStore::default()))?;
        let runner = runner("every", client.reactor(), &Log::default())?;
        let mut hold = runner.acquire().await?;
        assert!(runner.acquire().await.is_err());
        hold.lose();
        runner.claim(&mut hold, 0).await?;
        drop(hold);
        let hold = runner.acquire().await?;
        runner.release(hold).await
    }

    /// Two servers with one database do not always know about each other.
    #[tokio::test]
    async fn a_pass_does_not_go_on_from_a_position_that_somebody_changed() -> Result<()> {
        let client = client(Arc::new(MemoryStore::default()))?;
        client.create_named(DRIVE, "One").await?;
        let runner = runner("every", client.reactor(), &Log::default())?;
        runner.step().await?;
        let (revision, ..) = runner.load().await?;
        runner.rewind(0).await?;
        let mut hold = Hold::default();
        let error = runner.claim(&mut hold, revision).await.unwrap_err();
        let error = error.downcast_ref::<StoreError>();
        assert!(error.is_some_and(StoreError::is_conflict), "{error:?}");
        // The next try reads the position with the lease.
        let (revision, ..) = runner.load().await?;
        runner.claim(&mut hold, revision).await?;
        runner.release(hold).await
    }

    /// The computer slept for longer than the lease lasts.
    #[tokio::test]
    async fn a_lease_that_is_over_goes_back_without_an_error() -> Result<()> {
        let client = client(Arc::new(MemoryStore::default()))?;
        let runner = runner("every", client.reactor(), &Log::default())?;
        let store = client.reactor().store();
        let mut hold = Hold::default();
        let lease = loop {
            match runner.lease(1).await {
                // It was over before the store had it.
                Err(StoreError::LeaseLost(_)) => {}
                lease => break lease?,
            }
        };
        hold.set(lease, Moment::now());
        let end = hold.lease()?.expires_at_ms;
        while store.now_ms().await? <= end {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert!(store.lease("processor/every").await?.is_some());
        runner.give_back(&mut hold).await?;
        assert!(hold.is_empty());
        // Another process got it meanwhile, and keeps it.
        let other = store.acquire_lease("processor/every", "other", 60_000);
        let other = other.await?;
        let refused = runner.rewind(0).await.unwrap_err();
        assert!(Fault::SERVER_BUSY.caused(&refused), "{refused:?}");
        let left = refused.to_string();
        let left = left.split("ends in ").nth(1).unwrap();
        let left: u64 = left.split(' ').next().unwrap().parse()?;
        assert!((1..=60).contains(&left), "{refused}");
        let before = Lease {
            owner: "before".into(),
            ..other.clone()
        };
        hold.set(before, Moment::now());
        assert!(runner.give_back(&mut hold).await.is_err());
        assert_eq!(store.lease("processor/every").await?, Some(other));
        Ok(())
    }
}
