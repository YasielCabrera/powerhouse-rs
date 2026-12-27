//! Work on the whole store that an operator starts, such as a check of all
//! documents. It takes steps, and the store has one record with the place where
//! the next step goes on. So a server does it beside its requests, and goes on
//! with it after a restart. The commands of `ph-rs` take the same steps on the
//! store of a stopped server, and give the same report.
//!
//! A slow change of the form of the store is such work too, see
//! [`ph_store::Layout`]. Nobody starts it: the server does it as soon as
//! nothing else runs.
mod kinds;
use anyhow::{Context, Result, anyhow};
pub use kinds::{Check, Compact, Facts, KeyRotation, Rebuild, VaultRotation};
use ph_rt::{
    async_trait,
    duty::{Budget, Duty, Next},
    time::{Duration, sleep},
};
use ph_sdk::{Reactor, reactor::is_outage};
use ph_store::{Commit, Layout, StoreError};
use ph_wire::Fault;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicBool, Ordering::SeqCst},
    },
};
use tokio::sync::Notify;

const NAMESPACE: &str = "switchboard.maintenance";
const KEY: &str = "run";
/// After so many tries in a row that did not finish one step, the work stops.
const TRIES: u32 = 5;
/// How long a run waits after the first error of the database. Each more doubles
/// it.
const PAUSE: Duration = Duration::from_secs(1);
/// How long a server that shares its store waits without news. Another server
/// can end before it tells about new work.
const LOOK: Duration = Duration::from_secs(60 * 60);
/// How long a slow change waits before it looks at everything again. An earlier
/// server on the same store writes the old form until it ends.
const AGAIN: Duration = Duration::from_secs(5 * 60);

/// The work of each slow migration of the stores, with the name of the
/// migration.
pub fn changes(_: &Reactor) -> Vec<Arc<dyn Kind>> {
    vec![]
}

/// A kind of work.
#[async_trait]
pub trait Kind: Send + Sync {
    /// The name for the operator. A store can have it in its record.
    fn name(&self) -> &'static str;
    /// Do the next step, which is short, and leave a complete store. The host
    /// can end at any moment, and then this step runs again.
    async fn step(&self, work: &mut Work, budget: &Budget) -> Result<Step>;
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Step {
    /// More is to do, after this pause.
    More(Duration),
    Done,
}
impl Step {
    pub const NOW: Self = Self::More(Duration::ZERO);
}

/// How far one kind of work is.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Work {
    /// Where the next step goes on. Only the kind knows the form.
    pub place: Value,
    /// What it found or changed until now.
    pub report: Value,
    pub documents: u64,
}
/// A part of [`Work`], or the first one.
fn read<T: DeserializeOwned + Default>(value: &Value) -> Result<T> {
    if value.is_null() {
        return Ok(T::default());
    }
    serde_json::from_value(value.clone())
        .context("another version of the server began this work. Start it again")
}

/// Do all steps at once, for a store that no server uses.
pub async fn run(kind: &dyn Kind) -> Result<Value> {
    let mut work = Work::default();
    while let Step::More(pause) = kind.step(&mut work, &Budget::unlimited()).await? {
        if !pause.is_zero() {
            sleep(pause).await;
        }
    }
    Ok(work.report)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
enum State {
    Running,
    Done,
    Cancelled,
    Failed,
}
/// The record in the store.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Run {
    id: String,
    kind: String,
    state: State,
    started_at_utc_ms: i64,
    finished_at_utc_ms: Option<i64>,
    work: Work,
    /// Tries in a row that did not finish the next step.
    tries: u32,
    error: Option<String>,
}
impl Run {
    fn new(kind: &str) -> Self {
        Self {
            id: uuid::Uuid::new_v4().to_string(),
            kind: kind.into(),
            state: State::Running,
            started_at_utc_ms: now(),
            finished_at_utc_ms: None,
            work: Work::default(),
            tries: 0,
            error: None,
        }
    }
    fn end(&mut self, state: State) {
        self.state = state;
        self.finished_at_utc_ms = Some(now());
        self.work.place = Value::Null;
    }
    fn fail(&mut self, error: String) {
        tracing::warn!(kind = self.kind, "the maintenance failed: {error}");
        self.error = Some(error);
        self.end(State::Failed);
    }
    fn answer(&self) -> Value {
        json!({
            "id": self.id,
            "kind": self.kind,
            "state": self.state,
            "startedAtUtcMs": self.started_at_utc_ms,
            "finishedAtUtcMs": self.finished_at_utc_ms,
            "documents": self.work.documents,
            "report": if self.work.report.is_null() { json!({}) } else { self.work.report.clone() },
            "error": self.error,
        })
    }
}
fn now() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

/// Does the work that an operator starts over GraphQL.
#[derive(Clone)]
pub(crate) struct Service(Arc<Inner>);
struct Inner {
    reactor: Reactor,
    kinds: Vec<Box<dyn Kind>>,
    /// The slow changes, each with the name of its migration. A step can meet
    /// records that have the new form already.
    slow: Vec<Arc<dyn Kind>>,
    /// The slow changes that this process began. One that failed begins again
    /// with the next start.
    tried: Mutex<BTreeSet<String>>,
    /// This process has no slow change to do any more.
    settled: AtomicBool,
    wake: Notify,
    /// Nothing runs, so no commit is a reason to look at the record. Another
    /// server can change it if they share the store.
    idle: AtomicBool,
    shared: bool,
    /// The run whose last step came to its end in this process.
    begun: Mutex<Option<String>>,
}
impl Service {
    pub fn new(reactor: Reactor, kinds: Vec<Box<dyn Kind>>, slow: Vec<Arc<dyn Kind>>) -> Self {
        let shared = reactor.store().shared().is_some();
        Self(Arc::new(Inner {
            reactor,
            kinds,
            slow,
            tried: Mutex::default(),
            settled: AtomicBool::new(false),
            wake: Notify::new(),
            idle: AtomicBool::new(false),
            shared,
            begun: Mutex::default(),
        }))
    }
    async fn load(&self) -> Result<(u64, Option<Run>)> {
        let row = self.0.reactor.store().get(NAMESPACE, KEY).await?;
        let run = row.value.map(serde_json::from_value).transpose()?;
        Ok((row.revision, run))
    }
    async fn save(&self, revision: u64, run: &Run) -> Result<(), StoreError> {
        let mut batch = Commit::default();
        batch
            .guard(NAMESPACE, KEY, revision)
            .put(NAMESPACE, KEY, json!(run));
        self.0.reactor.store().commit(batch).await.map(drop)
    }
    fn begun(&self) -> std::sync::MutexGuard<'_, Option<String>> {
        self.0.begun.lock().unwrap_or_else(PoisonError::into_inner)
    }
    pub async fn current(&self) -> Result<Value> {
        Ok(self.load().await?.1.map_or(Value::Null, |run| run.answer()))
    }
    pub async fn start(&self, kind: &str) -> Result<Value> {
        let names: Vec<_> = self.0.kinds.iter().map(|kind| kind.name()).collect();
        if !names.contains(&kind) {
            let names = names.join(", ");
            return Err(Fault::BAD_USER_INPUT
                .because(format!(
                    "this server has no such maintenance. Use one of {names}"
                ))
                .into());
        }
        loop {
            let (revision, last) = self.load().await?;
            if let Some(run) = last.filter(|run| run.state == State::Running) {
                if run.kind == kind {
                    return Ok(run.answer());
                }
                return Err(Fault::BAD_USER_INPUT
                    .because(format!(
                        "the server does {} now. Wait for its end, or stop it with `ph-rs maintenance cancel`",
                        run.kind
                    ))
                    .into());
            }
            let run = Run::new(kind);
            match self.save(revision, &run).await {
                Err(error) if error.is_conflict() => continue,
                result => result?,
            }
            *self.begun() = Some(run.id.clone());
            self.0.idle.store(false, SeqCst);
            self.0.wake.notify_one();
            return Ok(run.answer());
        }
    }
    pub async fn cancel(&self) -> Result<Value> {
        loop {
            let (revision, run) = self.load().await?;
            let Some(mut run) = run else {
                return Ok(Value::Null);
            };
            if run.state == State::Running {
                run.end(State::Cancelled);
                match self.save(revision, &run).await {
                    Err(error) if error.is_conflict() => continue,
                    result => result?,
                }
            }
            return Ok(run.answer());
        }
    }
    /// The next slow change that the store waits for.
    async fn slow_change(&self) -> Result<Option<Run>> {
        if self.0.settled.load(SeqCst) {
            return Ok(None);
        }
        let (_, layout) = Layout::read(self.0.reactor.store().as_ref()).await?;
        let slow = layout.map(|layout| layout.slow).unwrap_or_default();
        let tried = self.0.tried.lock().unwrap_or_else(PoisonError::into_inner);
        // Without a kind it is the change of a later program that lets this one
        // use the store.
        let own = |name: &&String| self.0.slow.iter().any(|kind| kind.name() == **name);
        let next = slow.difference(&tried).find(own);
        if next.is_none() {
            self.0.settled.store(true, SeqCst);
        }
        Ok(next.map(|name| Run::new(name)))
    }
    /// Note that a slow change is complete. False if it has to begin again.
    async fn complete(&self, name: &str) -> Result<bool> {
        let store = self.0.reactor.store();
        let (revision, layout) = Layout::read(store.as_ref()).await?;
        let Some(mut layout) = layout else {
            return Ok(true);
        };
        let complete = layout.complete(name, self.0.slow.iter().map(|kind| kind.name()));
        let mut batch = Commit::default();
        store
            .commit(batch.layout(revision, &layout).clone())
            .await?;
        if !complete {
            // The others begin again too.
            let mut tried = self.0.tried.lock().unwrap_or_else(PoisonError::into_inner);
            tried.retain(|tried| tried == name);
            self.0.settled.store(false, SeqCst);
        }
        Ok(complete)
    }
    fn waits(&self) -> Next {
        if !self.0.settled.load(SeqCst) {
            return Next::Now;
        }
        match self.0.shared {
            true => Next::after(LOOK),
            false => Next::Change(None),
        }
    }
    async fn next(&self, mut revision: u64, mut run: Run, budget: &Budget) -> Result<Next> {
        let slow = self.0.slow.iter().find(|kind| kind.name() == run.kind);
        let own = self.0.kinds.iter().find(|kind| kind.name() == run.kind);
        if slow.is_some() {
            let mut tried = self.0.tried.lock().unwrap_or_else(PoisonError::into_inner);
            tried.insert(run.kind.clone());
        }
        let Some(kind) = slow.map(|kind| &**kind).or(own.map(|kind| &**kind)) else {
            let (_, layout) = Layout::read(self.0.reactor.store().as_ref()).await?;
            if layout.is_some_and(|layout| layout.slow.contains(&run.kind)) {
                // A later server began it, and goes on with it.
                self.0.settled.store(true, SeqCst);
                return Ok(self.waits());
            }
            run.fail(format!("this version of the server has no {}", run.kind));
            self.save(revision, &run).await?;
            return Ok(self.waits());
        };
        // This step may have begun before and not come to its end. It can be
        // what ended the server, or this task.
        if self.begun().as_ref() != Some(&run.id) {
            run.tries += 1;
            if run.tries > TRIES {
                run.fail(format!(
                    "the next step did not end {TRIES} times in a row, or it ended the server. The log of the server can tell why"
                ));
            }
            self.save(revision, &run).await?;
            if run.state != State::Running {
                return Ok(self.waits());
            }
            *self.begun() = Some(run.id.clone());
            let (now, stored) = self.load().await?;
            if stored.is_none_or(|stored| stored.id != run.id || stored.state != State::Running) {
                return Ok(Next::Now);
            }
            revision = now;
        }
        let mut work = run.work.clone();
        // A panic ends only this task, and then the next pass counts a try.
        self.begun().take();
        let mut result = kind.step(&mut work, budget).await;
        if slow.is_some() && matches!(result, Ok(Step::Done)) {
            result = match self.complete(&run.kind).await {
                Ok(true) => Ok(Step::Done),
                Ok(false) => {
                    work = Work::default();
                    Ok(Step::More(match self.0.shared {
                        true => AGAIN,
                        false => Duration::ZERO,
                    }))
                }
                Err(error) => Err(error),
            };
        }
        *self.begun() = Some(run.id.clone());
        let next = match result {
            Ok(step) => {
                (run.work, run.tries) = (work, 0);
                match step {
                    Step::More(pause) if pause.is_zero() => Next::Now,
                    Step::More(pause) => Next::after(pause),
                    Step::Done => {
                        run.end(State::Done);
                        self.waits()
                    }
                }
            }
            // The next pass, here or on another server, does the step again.
            Err(error) if budget.stop().is_cancelled() || !self.0.reactor.store().writable() => {
                return Err(error);
            }
            // The database was away, or people wrote all the time.
            Err(error) if passes(&error) && run.tries < TRIES => {
                tracing::warn!(
                    kind = run.kind,
                    "a step of the maintenance failed: {error:#}"
                );
                run.tries += 1;
                Next::after(PAUSE * (1 << (run.tries - 1)))
            }
            Err(error) => {
                run.fail(format!("{error:#}"));
                self.waits()
            }
        };
        self.save(revision, &run).await?;
        Ok(next)
    }
}
#[async_trait]
impl Duty for Service {
    fn name(&self) -> &str {
        NAMESPACE
    }
    async fn pass(&self, budget: &Budget) -> Result<Next> {
        budget.item();
        if self.0.idle.swap(true, SeqCst) && !self.0.shared {
            return Ok(self.waits());
        }
        let loaded = self.load().await;
        if let Ok((revision, run)) = &loaded
            && run.as_ref().is_none_or(|run| run.state != State::Running)
        {
            let next = self.slow_change().await.inspect_err(|_| {
                // The next pass has to look again.
                self.0.idle.store(false, SeqCst);
            })?;
            let Some(next) = next else {
                return Ok(self.waits());
            };
            tracing::info!(
                change = next.kind,
                "converting the store beside the requests"
            );
            self.0.idle.store(false, SeqCst);
            return match self.save(*revision, &next).await {
                // The operator, or another server, began something else.
                Err(error) if !error.is_conflict() => Err(error.into()),
                _ => Ok(Next::Now),
            };
        }
        self.0.idle.store(false, SeqCst);
        let (revision, Some(run)) = loaded? else {
            return Ok(self.waits());
        };
        match self.next(revision, run, budget).await {
            // The operator stopped it during the step.
            Err(error) if is_conflict(&error) => Ok(Next::Now),
            result => result,
        }
    }
    async fn woken(&self) {
        self.0.wake.notified().await;
    }
    /// See [`TRIES`].
    fn gives_up(&self) -> bool {
        true
    }
}
/// Whether the same step can work a little later.
fn passes(error: &anyhow::Error) -> bool {
    is_outage(error) || Fault::REACTOR_BUSY.caused(error)
}
fn is_conflict(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<StoreError>()
        .is_some_and(StoreError::is_conflict)
}

/// The report of a run that ended, from the answer of a server.
pub fn finished(run: &Value) -> Result<Value> {
    match run["state"].as_str() {
        Some("done") => Ok(run["report"].clone()),
        Some("cancelled") => Err(anyhow!("somebody stopped the work on the server")),
        _ => {
            let reason = run["error"]
                .as_str()
                .unwrap_or("the server gives no reason");
            Err(anyhow!("the work on the server failed: {reason}"))
        }
    }
}

#[cfg(test)]
mod tests;
