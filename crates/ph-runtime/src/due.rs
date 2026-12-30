//! Background work for a limited time.
//!
//! A server with [`Role::Requests`](crate::Role::Requests) runs no duty,
//! because its platform can stop it between two requests. If no other server
//! does the work, somebody calls [`Crew::run_due`] again and again, such as the
//! timer of the platform. A call takes the duties that are due and that no
//! living server has, runs each one up to a limit, and gives it back. The store
//! has the times, so any server can answer the next call.
use crate::{
    Reactor,
    fleet::{self, ABSENT, Claim, Fleet, WAKE},
};
use anyhow::Result;
use futures::{FutureExt, StreamExt, stream::FuturesUnordered};
use ph_rt::{
    JoinHandle,
    duty::{Budget, CancellationToken, Duty, Holder, Next, Place},
};
use ph_store::{Commit, Store, changes};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    panic::AssertUnwindSafe,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{sync::Mutex, time::sleep};

/// When each duty is due. The key is its name.
const TIMES: &str = "runtime.due";
/// What one pass may do: documents, runs or files, and rows of the store.
const ITEMS: u64 = 100;
const ROWS: u64 = 2_000;
/// The passes of one duty in one call. More work waits for the next one.
const PASSES: usize = 100;
/// The pause after an error. It doubles with each further one.
const PAUSE: Duration = Duration::from_secs(10);
const LONGEST_PAUSE: Duration = Duration::from_secs(60 * 60);
/// The pause between two looks at the store during a call.
const LOOK: Duration = Duration::from_millis(500);
/// How long the jobs of the last passes may take.
const JOBS: Duration = Duration::from_secs(5);
/// The time of a duty that this server does not know stays for so long.
const KEPT: u64 = 7 * 24 * 60 * 60 * 1000;

/// What the store has about a duty.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
struct Time {
    /// Due at this time, in milliseconds since 1970.
    #[serde(skip_serializing_if = "Option::is_none")]
    at: Option<u64>,
    /// Also due when the log is not at this place any more.
    #[serde(skip_serializing_if = "Option::is_none")]
    log: Option<u64>,
    /// How often others called for it, see [`Crew::wake`].
    calls: u64,
    /// Errors in a row.
    failures: u32,
    ran: u64,
}
/// How far the store was before a pass.
#[derive(Clone, Default)]
struct Mark {
    log: u64,
    calls: BTreeMap<String, u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum DutyState {
    /// This call ran it.
    Ran,
    /// Another server or another call has it.
    Elsewhere,
    /// It was not due.
    Waiting,
}
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DutyReport {
    pub name: String,
    pub state: DutyState,
    pub passes: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// When it is due again, if a time decides that.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub due: Option<String>,
}
/// What a call of [`Crew::run_due`] did, and what it left.
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Report {
    /// Nothing is due now.
    pub done: bool,
    /// When the next work is due. Without it, the work waits for a change.
    pub next: Option<String>,
    pub duties: Vec<DutyReport>,
}

impl Report {
    fn busy(duties: &[Arc<dyn Duty>], now: u64) -> Self {
        let duties = duties.iter().map(|duty| DutyReport {
            name: duty.name().to_owned(),
            state: DutyState::Elsewhere,
            passes: 0,
            error: None,
            due: None,
        });
        Self {
            done: false,
            next: text(now),
            duties: duties.collect(),
        }
    }
}

/// The other servers, for one that answers requests. All clones are the same.
#[derive(Clone)]
pub struct Crew {
    fleet: Arc<Fleet>,
    reactor: Reactor,
    /// One call at a time.
    calls: Arc<Mutex<()>>,
    /// The duties that another server has to hear about.
    called: Arc<Mutex<BTreeSet<String>>>,
}
impl Crew {
    pub(crate) fn new(fleet: Arc<Fleet>, reactor: Reactor) -> Self {
        Self {
            fleet,
            reactor,
            calls: Arc::default(),
            called: Arc::default(),
        }
    }
    /// Wait until this server can write, at most for `limit`. The platform can
    /// freeze it for longer than its lease. It then comes back under a new
    /// name, which takes a few commits.
    pub async fn back(&self, limit: Duration) -> bool {
        self.fleet.store().back(limit).await
    }
    /// Whether somebody did the background work in the last minute.
    pub async fn has_worker(&self) -> Result<bool> {
        Ok(fleet::has_worker(self.fleet.store().backend.as_ref()).await?)
    }
    /// Tell the server that runs a duty about work that a request here made for
    /// it. Nothing is lost when this returns, so call it before the answer.
    /// False if the store did not take it. The next call tries it again.
    pub async fn wake(&self, duties: &[Arc<dyn Duty>]) -> bool {
        // A call that is still on its way holds this.
        let mut called = self.called.lock().await;
        let new = duties
            .iter()
            .filter(|duty| duty.place() == Place::Store && duty.woken().now_or_never().is_some());
        called.extend(new.map(|duty| duty.name().to_owned()));
        if called.is_empty() {
            return true;
        }
        let mut batch = Commit::default();
        for duty in &*called {
            batch.put(changes::NAMESPACE, format!("{WAKE}{duty}"), Value::Null);
        }
        match self.fleet.store().commit(batch).await {
            Ok(_) => {
                called.clear();
                true
            }
            Err(error) => {
                tracing::warn!("the background work was not called: {error}");
                false
            }
        }
    }
    /// Run what is due of these duties, and end soon after `time`. Two calls at
    /// the same time, also on two servers, never run the same duty together.
    /// Do not drop this. Cancel `stop` instead.
    pub async fn run_due(
        &self,
        duties: impl Fn() -> Vec<Arc<dyn Duty>> + Send + Sync,
        time: Duration,
        stop: &CancellationToken,
    ) -> Result<Report> {
        let Ok(call) = self.calls.try_lock() else {
            // The other call on this server does the work.
            let now = self.fleet.store().now_ms().await?;
            return Ok(Report::busy(&duties(), now));
        };
        let store = self.fleet.store().clone();
        let stop = stop.child_token();
        let mut round = Round {
            crew: self,
            began: millis(SystemTime::now()),
            times: stored(store.as_ref()).await?,
            seen: BTreeMap::new(),
            stop: stop.clone(),
        };
        let mut running = FuturesUnordered::new();
        let mut end = std::pin::pin!(sleep(time));
        let (mut all, mut result) = (vec![], Ok(()));
        loop {
            if !stop.is_cancelled() {
                all = duties();
                let changes = self.reactor.growth();
                all.retain(|duty| duty.place() == Place::Store && !changes.holds(&**duty));
                match round.begin(&all).await {
                    Ok(work) => running.extend(work),
                    // No pass may go on after this call, so wait for them.
                    Err(error) => {
                        result = Err(error);
                        stop.cancel();
                    }
                }
            }
            let jobs = !stop.is_cancelled() && self.reactor.is_busy();
            if running.is_empty() && !jobs {
                break;
            }
            tokio::select! {
                Some(ended) = running.next() => match ended {
                    Ok(ended) => round.end(ended),
                    Err(error) => {
                        result = Err(error.into());
                        stop.cancel();
                    }
                },
                () = &mut end, if !stop.is_cancelled() => stop.cancel(),
                () = sleep(LOOK) => {}
            }
        }
        self.reactor.settle_writes(JOBS).await;
        // The ones that this call heard of and could not run.
        self.wake(&[]).await;
        let report = match result {
            Ok(()) => round.finish(&all, store.as_ref()).await,
            Err(error) => Err(error),
        };
        drop(call);
        report
    }
}

fn millis(at: SystemTime) -> u64 {
    let time = at.duration_since(UNIX_EPOCH).unwrap_or_default();
    u64::try_from(time.as_nanos().div_ceil(1_000_000)).unwrap_or(u64::MAX)
}
fn text(at: u64) -> Option<String> {
    ph_wire::millis_iso(i64::try_from(at).ok()?).ok()
}
async fn stored(store: &dyn Store) -> Result<BTreeMap<String, Time>> {
    let mut times = BTreeMap::new();
    let mut after: Option<String> = None;
    loop {
        let page = store.scan(TIMES, "", after.as_deref(), 256).await?;
        let last = page.len() < 256;
        after = page.last().map(|row| row.key.clone());
        for row in page {
            // A time that cannot be read counts as none.
            times.insert(
                row.key,
                serde_json::from_value(row.value).unwrap_or_default(),
            );
        }
        if last {
            return Ok(times);
        }
    }
}

/// A duty that ran.
struct Ended {
    name: String,
    time: Time,
    passes: usize,
    error: Option<String>,
}
struct Seen {
    running: bool,
    elsewhere: bool,
    passes: usize,
    error: Option<String>,
}
struct Round<'a> {
    crew: &'a Crew,
    began: u64,
    times: BTreeMap<String, Time>,
    seen: BTreeMap<String, Seen>,
    stop: CancellationToken,
}
impl Round<'_> {
    async fn place(&self) -> Result<Mark> {
        let store = &self.crew.fleet.store().backend;
        let mut place = Mark::default();
        let mut after: Option<String> = None;
        loop {
            let page = store.scan(changes::NAMESPACE, "", after.as_deref(), 256);
            let page = page.await?;
            let last = page.len() < 256;
            after = page.last().map(|row| row.key.clone());
            for row in page {
                match row.key.strip_prefix(WAKE) {
                    Some(duty) => drop(place.calls.insert(duty.to_owned(), row.revision)),
                    // Some changes, such as a purge, add nothing to the log.
                    None => place.log += row.revision,
                }
            }
            if last {
                break;
            }
        }
        place.log += store.head().await?;
        Ok(place)
    }
    /// What becomes due after the call began waits for the next one. A duty
    /// with a short pause would otherwise keep this one busy to its end.
    fn is_due(&self, name: &str, place: &Mark) -> bool {
        let Some(time) = self.times.get(name) else {
            return true;
        };
        time.at.is_some_and(|at| at <= self.began)
            || time.log.is_some_and(|log| log != place.log)
            || place.calls.get(name).is_some_and(|n| *n != time.calls)
    }
    /// Take the duties that are due, and begin with them.
    async fn begin(&mut self, all: &[Arc<dyn Duty>]) -> Result<Vec<JoinHandle<Ended>>> {
        let place = self.place().await?;
        let mut due = vec![];
        for duty in all {
            let name = duty.name();
            let free = self
                .seen
                .get(name)
                .is_none_or(|seen| !seen.running && !seen.elsewhere && seen.passes < PASSES);
            if !free {
                continue;
            }
            // The duty of this server can know more than the store. It tells
            // that only once.
            let woken = duty.woken().now_or_never().is_some();
            if woken {
                self.crew.called.lock().await.insert(name.to_owned());
            }
            if woken || self.is_due(name, &place) {
                due.push(duty.clone());
            }
        }
        if due.is_empty() {
            return Ok(vec![]);
        }
        let names: Vec<_> = due.iter().map(|duty| duty.name().to_owned()).collect();
        let mut claims = self.crew.fleet.claim(&names).await?;
        let mut work = vec![];
        for (duty, name) in due.into_iter().zip(names) {
            let claim = claims.remove(&name);
            let seen = self.seen.entry(name.clone()).or_insert(Seen {
                running: false,
                elsewhere: false,
                passes: 0,
                error: None,
            });
            seen.running = claim.is_some();
            seen.elsewhere = claim.is_none();
            let Some(claim) = claim else { continue };
            self.crew.called.lock().await.remove(&name);
            let time = Time {
                log: Some(place.log),
                calls: place.calls.get(&name).copied().unwrap_or(0),
                failures: self.times.get(&name).map_or(0, |time| time.failures),
                ..Default::default()
            };
            let (fleet, stop) = (self.crew.fleet.clone(), self.stop.clone());
            // Each one goes on while the others wait for the store. It can hold
            // the lock that they need.
            work.push(ph_rt::spawn(run(duty, claim, fleet, time, stop)));
        }
        Ok(work)
    }
    fn end(&mut self, ended: Ended) {
        if let Some(seen) = self.seen.get_mut(&ended.name) {
            seen.running = false;
            seen.passes += ended.passes;
            seen.error = ended.error;
        }
        self.times.insert(ended.name, ended.time);
    }
    async fn finish(mut self, all: &[Arc<dyn Duty>], store: &dyn Store) -> Result<Report> {
        let place = self.place().await?;
        let now = store.now_ms().await?;
        let mut batch = Commit::default();
        // A call each minute can come a little late.
        fleet::note_worker(&mut batch, now, 2 * ABSENT);
        let known: BTreeSet<_> = all.iter().map(|duty| duty.name()).collect();
        for (name, time) in &self.times {
            if !known.contains(&**name) && time.ran + KEPT < now {
                batch.forget(TIMES, name);
            }
        }
        store.commit(batch).await?;

        // A server that ended in its call leaves work, but only for a moment.
        let elsewhere = self.seen.iter().filter(|(_, seen)| seen.elsewhere);
        let elsewhere: Vec<_> = elsewhere.map(|(name, _)| &**name).collect();
        let mut next = self.crew.fleet.blocked(&elsewhere).await?;
        let mut done = next.is_none();
        let mut duties = vec![];
        for name in known {
            let seen = self.seen.remove(name);
            let elsewhere = seen.as_ref().is_some_and(|seen| seen.elsewhere);
            let mut due = None;
            if !elsewhere {
                let time = self.times.get(name);
                due = time.and_then(|time| time.at);
                if self.is_due(name, &place) {
                    due = Some(now);
                }
                done &= due.is_none_or(|at| at > now);
                next = next.into_iter().chain(due).min();
            }
            duties.push(DutyReport {
                name: name.to_owned(),
                state: match &seen {
                    Some(_) if elsewhere => DutyState::Elsewhere,
                    Some(_) => DutyState::Ran,
                    None => DutyState::Waiting,
                },
                passes: seen.as_ref().map_or(0, |seen| seen.passes),
                error: seen.and_then(|seen| seen.error),
                due: due.and_then(text),
            });
        }
        Ok(Report {
            done: done && !self.crew.reactor.is_busy(),
            next: next.and_then(text),
            duties,
        })
    }
}

/// Run the passes of one duty until it has nothing to do, or until `stop`.
async fn run(
    duty: Arc<dyn Duty>,
    claim: Arc<Claim>,
    fleet: Arc<Fleet>,
    mut time: Time,
    stop: CancellationToken,
) -> Ended {
    let (mut passes, mut error) = (0, None);
    let name = duty.name().to_owned();
    let next = loop {
        passes += 1;
        let budget = Budget::new(ITEMS, ROWS).stopped_by(stop.clone());
        let pass = Holder::of(claim.clone()).hold(duty.pass(&budget));
        let pass = AssertUnwindSafe(pass).catch_unwind().await;
        let pass = pass.unwrap_or_else(|_| Err(anyhow::anyhow!("it panicked")));
        let ends = stop.is_cancelled() || claim.is_over() || passes >= PASSES;
        match pass {
            Ok(Next::Now) if !ends => tokio::task::yield_now().await,
            // The end of the call is no error of the duty.
            Err(_) if stop.is_cancelled() => break Next::Now,
            Err(reason) => {
                tracing::warn!(duty = name, "background work failed: {reason:#}");
                error = Some(ph_wire::reason(&reason));
                time.failures = time.failures.saturating_add(1);
                let factor = 1_u32.checked_shl(time.failures - 1).unwrap_or(u32::MAX);
                break Next::after(PAUSE.saturating_mul(factor).min(LONGEST_PAUSE));
            }
            Ok(next) => {
                if !ends && duty.settle(&stop).await && !stop.is_cancelled() {
                    continue;
                }
                time.failures = 0;
                break match stop.is_cancelled() {
                    // Something can have ended in the middle.
                    true => Next::Now,
                    false => next,
                };
            }
        }
    };
    // This server can freeze after the call, so nothing may go on here.
    let end = CancellationToken::new();
    end.cancel();
    duty.settle(&end).await;
    duty.idle();
    time.at = next.at().map(millis);
    if !matches!(next, Next::Change(_)) {
        time.log = None;
    }
    time.ran = millis(SystemTime::now());
    let mut last = Commit::default();
    last.put(TIMES, &name, json!(time));
    fleet.give_back(&claim, last).await;
    Ended {
        name,
        time,
        passes,
        error,
    }
}
