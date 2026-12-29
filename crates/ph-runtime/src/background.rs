//! The work of a runtime that no request asks for.
use crate::{Reactor, Runtime, registry};
use anyhow::{Result, ensure};
use ph_identity::Authority;
use ph_reactor::{Pruning, Sweep, TakeOver};
use ph_rt::duty::{Budget, Duty, Next, Place};
use std::{
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};
use tokio::sync::watch;

/// The name in the log, which filters of operators use.
const LOG: &str = "ph_runtime";

impl Runtime {
    /// The background work of this runtime in passes. A host that called
    /// [`Runtime::assemble`] runs them, for example with `ph_rt::duty::run_all`
    /// or from an alarm. Empty after `Builder::open`, which does this itself,
    /// except with [`Role::Requests`](crate::Role::Requests). Then these wait
    /// for [`Crew::run_due`](crate::Crew::run_due).
    pub fn duties(&self) -> Vec<Arc<dyn Duty>> {
        self.duties.clone()
    }
    /// They hold the reactor and not the session, so they go on after a change
    /// of the account.
    pub(crate) fn background(&self) -> Vec<Arc<dyn Duty>> {
        let reactor = self.reactor();
        let mut duties: Vec<Arc<dyn Duty>> = vec![
            Arc::new(Receipts {
                reactor: reactor.clone(),
                place: Mutex::default(),
                sweep: Mutex::default(),
            }),
            Arc::new(Jobs {
                reactor: reactor.clone(),
                regained: Mutex::new(self.regained()),
            }),
        ];
        if self.unchecked {
            duties.push(Arc::new(Models {
                reactor: reactor.clone(),
                check: tokio::sync::Mutex::new(Some(Default::default())),
                examples: self.config.examples,
            }));
        }
        if reactor.crashes().is_some() {
            duties.push(Arc::new(Groups(reactor.clone())));
        }
        if reactor.store().shared().is_some() {
            duties.push(Arc::new(Left {
                reactor: reactor.clone(),
                seen: Mutex::default(),
            }));
            if self.config.role != crate::Role::Requests {
                duties.push(Arc::new(Stuck {
                    reactor: reactor.clone(),
                    seen: Mutex::default(),
                }));
            }
        }
        if let Some(authority) = &self.authority {
            duties.push(Arc::new(Kept(authority.clone())));
        }
        duties
    }
}

fn lock<T>(value: &Mutex<T>) -> MutexGuard<'_, T> {
    value.lock().unwrap_or_else(PoisonError::into_inner)
}

pub(crate) const RECEIPTS: &str = "powerhouse/receipts";
/// Deletes expired job receipts, and what the jobs of an earlier version left.
/// It also ends a purge whose program ended between two pages.
struct Receipts {
    reactor: Reactor,
    place: Mutex<(Pruning, usize)>,
    /// It stays at its end, so only the first round reads for it.
    sweep: Mutex<Sweep>,
}
impl Receipts {
    const INTERVAL: Duration = Duration::from_secs(60 * 60);
    /// After an error of the store in the middle of a purge.
    const RETRY: Duration = Duration::from_secs(60);

    /// False if the budget ended first.
    async fn purge(&self, budget: &Budget) -> Result<bool> {
        while self.reactor.store().purge_rest().await? {
            budget.item();
            budget.rows(500);
            if budget.spent() {
                return Ok(false);
            }
        }
        Ok(true)
    }
    /// False if the budget ended first.
    async fn sweep(&self, budget: &Budget) -> Result<bool> {
        let mut place = lock(&self.sweep).clone();
        while !place.is_done() {
            let rows = budget.page(256);
            self.reactor.sweep_page(&mut place, rows).await?;
            *lock(&self.sweep) = place.clone();
            budget.item();
            budget.rows(rows as usize);
            if budget.spent() {
                return Ok(false);
            }
        }
        Ok(true)
    }
}
#[ph_rt::async_trait]
impl Duty for Receipts {
    fn name(&self) -> &str {
        RECEIPTS
    }
    async fn pass(&self, budget: &Budget) -> Result<Next> {
        let mut pause = Self::INTERVAL;
        match self.purge(budget).await {
            Ok(false) => return Ok(Next::Now),
            Ok(true) => {}
            Err(e) => {
                tracing::warn!(target: LOG, "the rows of an erased document were not deleted: {e:#}");
                pause = Self::RETRY;
            }
        }
        match self.sweep(budget).await {
            Ok(false) => return Ok(Next::Now),
            Ok(true) => {}
            Err(e) => {
                tracing::warn!(target: LOG, "the keys of finished jobs were not removed: {e:#}");
            }
        }
        let (mut place, mut count) = std::mem::take(&mut *lock(&self.place));
        loop {
            let rows = budget.page(256);
            match self.reactor.prune_page(&mut place, rows).await {
                Ok(removed) => count += removed,
                Err(e) => {
                    tracing::warn!(target: LOG, "expired job receipts were not deleted: {e:#}");
                    break;
                }
            }
            if place.is_done() {
                break;
            }
            budget.item();
            budget.rows(rows as usize);
            if budget.spent() {
                *lock(&self.place) = (place, count);
                return Ok(Next::Now);
            }
        }
        if count > 0 {
            tracing::debug!(target: LOG, count, "deleted expired job receipts");
        }
        Ok(Next::after(pause))
    }
    async fn woken(&self) {
        self.reactor.purge_waits().await;
    }
}

/// Runs the jobs that a start left, or that an outage of the store interrupted.
/// Without them it only tells the host to wake up as long as a job of this
/// process waits for another attempt. A host that ended meanwhile goes on with
/// the job when it starts.
struct Jobs {
    reactor: Reactor,
    regained: Mutex<watch::Receiver<u64>>,
}
impl Jobs {
    const RETRY: Duration = Duration::from_secs(1);
    const LOOK: Duration = Duration::from_secs(5);
}
#[ph_rt::async_trait]
impl Duty for Jobs {
    fn name(&self) -> &str {
        "powerhouse/jobs"
    }
    fn place(&self) -> Place {
        Place::Process
    }
    async fn pass(&self, budget: &Budget) -> Result<Next> {
        // In one step, so that no other outage gets lost.
        let news = lock(&self.regained).borrow_and_update().has_changed();
        if news {
            self.reactor.recover_later().await;
            // A commit without an answer can have reached the store.
            self.reactor.growth().tell();
        }
        // A stop of the host must not wait for the writes of many documents.
        let stopped = || budget.stop().is_cancelled();
        let documents = budget.page(256);
        match self.reactor.recover_rest(documents, &stopped).await {
            Ok(true) => {}
            Ok(false) => {
                budget.item();
                return Ok(Next::Now);
            }
            Err(e) => {
                tracing::warn!(target: LOG, "accepted writes still wait after the start or an outage: {e:#}");
                return Ok(Next::after(Self::RETRY));
            }
        }
        Ok(match self.reactor.is_busy() {
            true => Next::change_within(Self::LOOK),
            false => Next::Change(None),
        })
    }
    async fn woken(&self) {
        let mut regained = lock(&self.regained).clone();
        if regained.changed().await.is_err() {
            // This host has no outages.
            std::future::pending().await
        }
    }
}

/// Reads what the check of the models at the start left. The next start then
/// finds the models of the whole log in one record.
struct Models {
    reactor: Reactor,
    /// `None` after the end.
    check: tokio::sync::Mutex<Option<ph_sdk::ModelCheck>>,
    examples: bool,
}
impl Models {
    const RETRY: Duration = Duration::from_secs(1);
}
#[ph_rt::async_trait]
impl Duty for Models {
    fn name(&self) -> &str {
        "powerhouse/models"
    }
    /// Each server tells its operator which models it lacks.
    fn place(&self) -> Place {
        Place::Process
    }
    async fn pass(&self, budget: &Budget) -> Result<Next> {
        let mut check = self.check.lock().await;
        while let Some(rest) = check.as_mut() {
            let rows = budget.page(1024);
            match rest.page(&self.reactor, rows).await {
                Ok(None) => {}
                Ok(Some(report)) => {
                    registry::log_missing(&report, self.examples);
                    *check = None;
                    break;
                }
                // Another server can write the same record at this moment.
                Err(e) => {
                    tracing::warn!(target: LOG, "the search for missing models did not go on: {e:#}");
                    return Ok(Next::after(Self::RETRY));
                }
            }
            budget.item();
            budget.rows(rows as usize);
            if budget.spent() {
                return Ok(Next::Now);
            }
        }
        Ok(Next::Change(None))
    }
}

/// Decides again about the documents that name a changed group. The reactor
/// does it alone, except for a host whose program can end at any time.
struct Groups(Reactor);
#[ph_rt::async_trait]
impl Duty for Groups {
    fn name(&self) -> &str {
        "powerhouse/groups"
    }
    async fn pass(&self, budget: &Budget) -> Result<Next> {
        budget.item();
        let stopped = || budget.stop().is_cancelled();
        // The host waits longer after each failure.
        ensure!(
            self.0.refresh_waiting(&stopped).await?,
            "documents wait for a group that changed, and one of them cannot be replayed now"
        );
        Ok(Next::Change(None))
    }
}

/// Goes on with the accepted writes of an instance that ended.
struct Left {
    reactor: Reactor,
    seen: Mutex<TakeOver>,
}
#[ph_rt::async_trait]
impl Duty for Left {
    fn name(&self) -> &str {
        "powerhouse/take-over"
    }
    async fn pass(&self, budget: &Budget) -> Result<Next> {
        budget.item();
        let mut seen = std::mem::take(&mut *lock(&self.seen));
        let waits = self.reactor.take_over(&mut seen).await;
        *lock(&self.seen) = seen;
        let pause = match waits {
            Ok(true) => 1,
            Ok(false) => 3,
            Err(e) => {
                tracing::warn!(target: LOG, "the writes of the other instances were not checked: {e:#}");
                3
            }
        };
        Ok(Next::after(Duration::from_secs(pause)))
    }
}

/// Goes on with the writes whose model the instance with [`Left`] lacks.
struct Stuck {
    reactor: Reactor,
    seen: Mutex<TakeOver>,
}
#[ph_rt::async_trait]
impl Duty for Stuck {
    fn name(&self) -> &str {
        "powerhouse/stuck-writes"
    }
    fn place(&self) -> Place {
        Place::Process
    }
    async fn pass(&self, budget: &Budget) -> Result<Next> {
        budget.item();
        let mut seen = std::mem::take(&mut *lock(&self.seen));
        let ran = self.reactor.run_stuck(&mut seen).await;
        *lock(&self.seen) = seen;
        ran?;
        Ok(Next::after(Duration::from_secs(5)))
    }
}

/// Writes the kept credentials that the store could not take before.
struct Kept(Authority);
#[ph_rt::async_trait]
impl Duty for Kept {
    fn name(&self) -> &str {
        "powerhouse/credentials"
    }
    fn place(&self) -> Place {
        Place::Process
    }
    async fn pass(&self, budget: &Budget) -> Result<Next> {
        budget.item();
        Ok(match self.0.flush().await {
            true => Next::Change(None),
            false => Next::after(Duration::from_secs(10)),
        })
    }
}
