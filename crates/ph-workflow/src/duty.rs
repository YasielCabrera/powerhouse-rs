//! The background work of the engine: the runs with their schedules, the
//! triggers of pieces, and the clean-up. The store has everything that a pass
//! needs, so a server can end between any two of them.
use crate::{
    Drive, Engine, Result, Status, Workflow, documents::RECHECK, index::Indexing, journal::Expiry,
};
use futures::FutureExt;
use ph_extensions::Task;
use ph_rt::{
    duty::{Budget, CancellationToken, Duty, Next},
    time::{Instant, SystemTime},
};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    panic::AssertUnwindSafe,
    sync::{
        Arc, PoisonError,
        atomic::{AtomicBool, Ordering::SeqCst},
    },
    time::Duration,
};
use tokio::sync::{Mutex, Notify};

/// What became of a schedule or a callback, by its name, and when it is due
/// again.
pub(crate) type Outcome = (String, Result<Option<u64>>);

/// The time until work that has to wait for something else is tried again, and
/// the shortest time between two looks after changes of documents.
const SOON: Duration = Duration::from_secs(1);
/// Longest pause after repeated failures, such as an unreachable store.
const MAX_PAUSE: Duration = Duration::from_secs(30);
pub(crate) fn pause(failures: u32) -> Duration {
    Duration::from_millis(500)
        .saturating_mul(1 << failures.min(8))
        .min(MAX_PAUSE)
}

/// The name of the duty that executes the runs.
pub const DUTY: &str = "workflows";

#[ph_rt::async_trait]
impl Task for Engine {
    fn name(&self) -> &str {
        "workflows"
    }
    async fn run(&self, stop: CancellationToken) -> Result<()> {
        let documents = self.documents.as_ref();
        let changes = documents.map_or(&self.changes, |docs| docs.changes());
        ph_rt::duty::run_all(&self.duties(), changes, &stop).await
    }
    fn duties(&self) -> Vec<Arc<dyn Duty>> {
        vec![
            Arc::new(Runs {
                engine: self.clone(),
                state: Mutex::default(),
                ended: Arc::default(),
                woken: AtomicBool::new(false),
                dropped: CancellationToken::new(),
            }),
            Arc::new(Triggers {
                engine: self.clone(),
                state: Mutex::default(),
                woken: AtomicBool::new(false),
            }),
            Arc::new(Cleaning {
                engine: self.clone(),
                state: Mutex::default(),
            }),
        ]
    }
}

/// Holds back the looks after changes, which can come with each edit.
#[derive(Default)]
struct Pace {
    /// When the last whole look began.
    last: Option<Instant>,
    /// When the next one is due without a change.
    due: Option<Instant>,
    failures: u32,
}
impl Pace {
    /// How long a look that nobody asked for has to wait.
    fn early(&self) -> Option<Next> {
        let now = Instant::now();
        let wait = SOON.checked_sub(self.last?.elapsed())?;
        let due = self.due.map(|due| due.saturating_duration_since(now));
        let wait = due.map_or(wait, |due| wait.min(due));
        (!wait.is_zero()).then(|| Next::after(wait))
    }
    fn begins(&mut self) {
        self.last = Some(Instant::now());
        self.due = None;
    }
    fn succeeded(&mut self, wait: Option<Duration>) -> Next {
        self.failures = 0;
        self.due = wait.and_then(|wait| Instant::now().checked_add(wait));
        wait.map_or(Next::Change(None), Next::change_within)
    }
    /// No change brings the next look before the pause ends.
    fn failed(&mut self) -> Next {
        self.failures += 1;
        self.last = None;
        Next::after(pause(self.failures))
    }
}
/// The time until `due` by the clock of the store. What is late waits for
/// something else, so it does not come back at once.
fn wait(due: u64, now: u64) -> Duration {
    match due.checked_sub(now) {
        Some(0) | None => SOON,
        Some(wait) => Duration::from_millis(wait),
    }
}

/// Several servers can share a store. The news of a change can get lost between
/// them, so a duty then looks at everything again after this time.
const CHECK: Duration = Duration::from_secs(60);
/// When a duty last read everything that it otherwise remembers.
#[derive(Default)]
struct Checked(Option<Instant>);
impl Checked {
    /// Whether this look has to read everything.
    fn is_over(&mut self, engine: &Engine) -> bool {
        let shared = engine.store.shared().is_some();
        let fresh = |at: Instant| !shared || at.elapsed() < CHECK;
        let over = !self.0.is_some_and(fresh);
        if over {
            self.0 = Some(Instant::now());
        }
        over
    }
    /// The time until the next look, with the one that reads everything.
    fn limits(&self, engine: &Engine, wait: Option<Duration>) -> Option<Duration> {
        let at = self.0.filter(|_| engine.store.shared().is_some());
        let left = at.map(|at| CHECK.saturating_sub(at.elapsed()));
        wait.into_iter().chain(left).min()
    }
}

/// Starts the runs that are due, and executes them in tasks of their own. A
/// long step in one never holds up another.
struct Runs {
    engine: Engine,
    state: Mutex<State>,
    ended: Arc<Ended>,
    /// A command or an answer made work.
    woken: AtomicBool,
    /// Ends the tasks with this value. The next start goes on with their runs.
    dropped: CancellationToken,
}
impl Drop for Runs {
    fn drop(&mut self) {
        self.dropped.cancel();
    }
}
#[derive(Default)]
struct State {
    active: Active,
    round: Option<Round>,
    pace: Pace,
    slots: Slots,
}
/// When each schedule is due, so that a look does not read the others. Only a
/// new version of its workflow makes one due earlier.
#[derive(Default)]
struct Slots {
    known: BTreeMap<String, (Arc<Workflow>, u64)>,
    checked: Checked,
}
impl Slots {
    fn of(&self, flow: &str, engine: &Engine) -> Option<u64> {
        let (version, due) = self.known.get(flow)?;
        let now = engine.flow(flow)?;
        Arc::ptr_eq(version, &now).then_some(*due)
    }
}
/// The runs that ended since the last pass.
#[derive(Default)]
struct Ended {
    runs: std::sync::Mutex<Vec<(String, End)>>,
    news: Notify,
}
/// The status of a run, and when to look at it again if it waits for a place.
type End = std::thread::Result<Result<(Status, Option<Duration>)>>;
impl Ended {
    fn take(&self) -> Vec<(String, End)> {
        std::mem::take(&mut *self.runs.lock().unwrap_or_else(PoisonError::into_inner))
    }
    fn count(&self) -> usize {
        let runs = self.runs.lock().unwrap_or_else(PoisonError::into_inner);
        runs.len()
    }
}
/// One look at everything, which can need several passes.
struct Round {
    schedules: VecDeque<String>,
    parked: BTreeSet<String>,
    /// Where the next page of callbacks begins, until there is none.
    callbacks: Option<Option<String>>,
    began: Instant,
    /// When something is due that this look had to leave.
    next: Option<SystemTime>,
}
impl Round {
    fn again_after(&mut self, wait: Option<Duration>) {
        let at = wait.and_then(|wait| Next::after(wait).at());
        self.next = self.next.into_iter().chain(at).min();
    }
}
/// Runs that this process drives.
#[derive(Default)]
struct Active {
    /// With the number of wakes before each one started.
    running: BTreeMap<String, u64>,
    /// Each of them stops after its step when this is cancelled.
    stops: BTreeMap<String, CancellationToken>,
    wakes: u64,
    /// Nothing to do until this time, or until a slot is freed.
    held: BTreeMap<String, Instant>,
    /// Runs, schedules and callbacks, and when to try them again.
    failing: BTreeMap<String, (u32, Instant)>,
}

impl Runs {
    /// Begin what is due. None if the budget ended first.
    async fn look(&self, state: &mut State, budget: &Budget) -> Result<Option<Option<Duration>>> {
        let engine = &self.engine;
        let (active, slots) = (&mut state.active, &mut state.slots);
        let round = match &mut state.round {
            Some(round) => round,
            none => {
                engine.follow().await?;
                let mut round = Round {
                    schedules: VecDeque::new(),
                    parked: engine.parked().await?,
                    callbacks: Some(None),
                    began: Instant::now(),
                    next: None,
                };
                let docs = engine.documents.as_ref();
                let denied = docs.filter(|docs| !docs.denied().is_empty());
                round.again_after(denied.map(|_| RECHECK));
                if slots.checked.is_over(engine) {
                    slots.known.clear();
                }
                let flows = engine.scheduled();
                slots.known.retain(|flow, _| flows.contains(flow));
                let now = engine.store.now_ms().await?;
                for flow in flows {
                    match slots.of(&flow, engine).filter(|due| *due > now) {
                        // Who releases the workflow also wakes the runs.
                        Some(_) if round.parked.contains(&flow) => {}
                        Some(due) => round.again_after(Some(wait(due, now))),
                        None => round.schedules.push_back(flow),
                    }
                }
                none.insert(round)
            }
        };
        // A run that can't start, for example because the queue is full, must
        // not hold up the others or a cancellation that would make room.
        while let Some(flow) = round.schedules.pop_front() {
            let rests = |name: &str| active.rests(name);
            let version = engine.flow(&flow);
            if let Some(outcome) = engine.schedule_of(&flow, &round.parked, rests).await {
                if let (Some(version), Ok(Some(due))) = (version, &outcome.1) {
                    slots.known.insert(flow, (version, *due));
                }
                budget.item();
                budget.rows(1);
                let now = engine.store.now_ms().await?;
                round.again_after(active.note(outcome, now));
                if budget.spent() {
                    return Ok(None);
                }
            }
        }
        while let Some(after) = round.callbacks.take() {
            let limit = budget.page(128);
            let rests = |name: &str| active.rests(name);
            let told = engine.callbacks(after.clone(), limit, rests).await;
            let (told, next) = told.inspect_err(|_| round.callbacks = Some(after))?;
            round.callbacks = next.map(Some);
            let count = told.len();
            for outcome in told {
                budget.item();
                active.note(outcome, 0);
            }
            budget.rows(count);
            if count > 0 && budget.spent() {
                return Ok(None);
            }
        }
        let cancelled = engine.cancellations().await?;
        // One time for both looks, so that no run falls between them.
        let now = engine.store.now_ms().await?;
        let due = engine.due(&cancelled, now).await?;
        budget.rows(due.len());
        for id in due {
            // A cancelled run executes nothing, so it needs no free place.
            if active.running.len() >= engine.limits.max_parallel && !cancelled.contains(&id) {
                continue;
            }
            if active.rests(&id) || active.running.contains_key(&id) {
                continue;
            }
            if let Some(rest) = active.held_for(&id) {
                round.again_after(Some(rest));
                continue;
            }
            if budget.stop().is_cancelled() {
                break;
            }
            active.running.insert(id.clone(), active.wakes);
            let stop = budget.stop().child_token();
            active.stops.insert(id.clone(), stop.clone());
            self.start(id, stop);
            budget.item();
            if budget.spent() {
                return Ok(None);
            }
        }
        let due = engine.next_due(now).await?.map(|due| wait(due, now));
        round.again_after(due);
        let retry = active.next_try(round.began);
        round.again_after(retry.map(|at| at.saturating_duration_since(Instant::now())));
        let left = |at: SystemTime| at.duration_since(SystemTime::now()).unwrap_or_default();
        let mut wait = round.next.map(left);
        if !active.running.is_empty() {
            // The end of a run is news. If this host ends first, the run goes on
            // elsewhere when its lease is over.
            let lease = Duration::from_millis(engine.limits.lease_ms);
            wait = wait.into_iter().chain([lease]).min();
        }
        Ok(Some(slots.checked.limits(engine, wait)))
    }
    fn start(&self, id: String, stop: CancellationToken) {
        let (engine, ended) = (self.engine.clone(), self.ended.clone());
        let dropped = self.dropped.clone();
        let around = self.engine.around.clone();
        let task: Drive = Box::pin(async move {
            let work = async {
                let status = engine.drive_until(&id, &stop).await?;
                let rest = match status {
                    Status::Pending => Some(engine.rest_in_line(&id).await?),
                    _ => None,
                };
                Ok((status, rest))
            };
            let work = AssertUnwindSafe(work).catch_unwind();
            let Some(result) = dropped.run_until_cancelled(work).await else {
                return;
            };
            let mut runs = ended.runs.lock().unwrap_or_else(PoisonError::into_inner);
            runs.push((id, result));
            drop(runs);
            ended.news.notify_one();
        });
        ph_rt::spawn(match around {
            Some(around) => around(task),
            None => task,
        });
    }
}
#[ph_rt::async_trait]
impl Duty for Runs {
    fn name(&self) -> &str {
        DUTY
    }
    async fn pass(&self, budget: &Budget) -> Result<Next> {
        let mut state = self.state.lock().await;
        let state = &mut *state;
        let woken = self.woken.swap(false, SeqCst);
        if woken {
            state.active.held.clear();
            state.active.wakes += 1;
        }
        let ended = self.ended.take();
        let news = woken || !ended.is_empty() || state.round.is_some();
        for (id, result) in ended {
            state.active.finished(id, result);
        }
        if !news && let Some(next) = state.pace.early() {
            return Ok(next);
        }
        if state.round.is_none() {
            state.pace.begins();
        }
        let look = self.look(state, budget).await;
        if !matches!(look, Ok(None)) {
            state.round = None;
        }
        Ok(match look {
            Ok(None) => Next::Now,
            Ok(Some(wait)) => state.pace.succeeded(wait),
            Err(error) => {
                tracing::warn!(%error, "some workflow runs could not be started or continued");
                state.pace.failed()
            }
        })
    }
    async fn woken(&self) {
        tokio::select! {
            () = self.engine.wake.notified() => self.woken.store(true, SeqCst),
            () = self.ended.news.notified() => {}
        }
    }
    async fn settle(&self, stop: &CancellationToken) -> bool {
        let state = self.state.lock().await;
        let running = state.active.running.len();
        loop {
            // It must hear of a run that ends after the count.
            let mut news = std::pin::pin!(self.ended.news.notified());
            news.as_mut().enable();
            let ended = self.ended.count();
            if stop.is_cancelled() {
                let stops = state.active.stops.values();
                stops.for_each(CancellationToken::cancel);
                if ended >= running {
                    return false;
                }
            } else if running == 0 || ended > 0 {
                return running > 0;
            }
            tokio::select! {
                () = news => {}
                () = stop.cancelled(), if !stop.is_cancelled() => {}
                () = self.engine.wake.notified(), if !stop.is_cancelled() => {
                    self.woken.store(true, SeqCst);
                    return true;
                }
            }
        }
    }
    /// Each run stops after the step it is in.
    async fn close(&self) -> Result<()> {
        let mut state = self.state.lock().await;
        loop {
            for (id, _) in self.ended.take() {
                state.active.running.remove(&id);
                state.active.stops.remove(&id);
            }
            if state.active.running.is_empty() {
                return Ok(());
            }
            self.ended.news.notified().await;
        }
    }
}
impl Engine {
    /// How long a run waits for a place if nothing happens. Each free place is
    /// news. Only its deadline and another server that ended in the middle of
    /// the run say nothing.
    async fn rest_in_line(&self, id: &str) -> Result<Duration> {
        let lease = Duration::from_millis(self.limits.lease_ms);
        let Some(deadline) = self.state(id).await?.deadline else {
            return Ok(lease);
        };
        let now = self.store.now_ms().await?;
        Ok(wait(deadline, now).min(lease))
    }
}
impl Active {
    fn held_for(&self, id: &str) -> Option<Duration> {
        let rest = self.held.get(id)?.checked_duration_since(Instant::now())?;
        (!rest.is_zero()).then_some(rest)
    }
    /// It failed a moment ago.
    fn rests(&self, name: &str) -> bool {
        let failed = self.failing.get(name);
        failed.is_some_and(|(_, until)| *until > Instant::now())
    }
    /// When something is tried again that a look since `began` had to leave.
    fn next_try(&self, began: Instant) -> Option<Instant> {
        let times = self.failing.values().map(|(_, until)| *until);
        times.filter(|until| *until > began).min()
    }
    fn failed(&mut self, name: String) {
        let failures = self.failing.get(&name).map_or(1, |(n, _)| n + 1);
        self.failing
            .insert(name, (failures, Instant::now() + pause(failures)));
    }
    fn note(&mut self, (name, result): Outcome, now: u64) -> Option<Duration> {
        match result {
            Ok(due) => {
                self.failing.remove(&name);
                due.map(|due| wait(due, now))
            }
            Err(error) => {
                tracing::warn!(%error, "workflow {name} failed and is tried again later");
                self.failed(name);
                None
            }
        }
    }
    fn finished(&mut self, id: String, result: End) {
        let started = self.running.remove(&id);
        self.stops.remove(&id);
        match result {
            Ok(Ok((status, rest))) => {
                self.failing.remove(&id);
                // A place that got free after the run looked for one is news
                // for it.
                if !status.terminal() && (rest.is_none() || started == Some(self.wakes)) {
                    self.held.insert(id, Instant::now() + rest.unwrap_or(SOON));
                }
            }
            Ok(Err(error)) => {
                tracing::warn!(run = id, %error, "workflow run could not continue");
                self.failed(id);
            }
            Err(_) => tracing::error!(run = id, "a workflow run crashed"),
        }
    }
}

/// Polls the triggers of pieces and takes their deliveries.
struct Triggers {
    engine: Engine,
    state: Mutex<(Option<Serving>, Pace)>,
    woken: AtomicBool,
}
/// One look at all triggers.
#[derive(Default)]
pub(crate) struct Serving {
    /// Those that have something to do now.
    pub flows: VecDeque<String>,
    /// When the first of them is due again, by the clock of the store.
    pub due: Option<u64>,
    /// One of them has more to do at once.
    pub more: bool,
}
impl Triggers {
    async fn look(
        &self,
        serving: &mut Option<Serving>,
        budget: &Budget,
    ) -> Result<Option<Option<Duration>>> {
        let engine = Engine {
            ending: budget.stop().clone(),
            ..self.engine.clone()
        };
        let serving = match serving {
            Some(serving) => serving,
            none => none.insert(engine.serving().await?),
        };
        while !serving.flows.is_empty() {
            engine.serve_some(serving, budget).await?;
            if budget.spent() && !serving.flows.is_empty() {
                return Ok(None);
            }
        }
        if serving.more {
            return Ok(Some(Some(Duration::ZERO)));
        }
        let wait = match serving.due {
            Some(due) => Some(wait(due, engine.store.now_ms().await?)),
            None => None,
        };
        let check = engine.store.shared().map(|_| CHECK);
        Ok(Some(wait.into_iter().chain(check).min()))
    }
}
#[ph_rt::async_trait]
impl Duty for Triggers {
    fn name(&self) -> &str {
        "workflows/triggers"
    }
    async fn pass(&self, budget: &Budget) -> Result<Next> {
        let mut state = self.state.lock().await;
        let (serving, pace) = &mut *state;
        let news = self.woken.swap(false, SeqCst) || serving.is_some();
        if !news && let Some(next) = pace.early() {
            return Ok(next);
        }
        if serving.is_none() {
            pace.begins();
        }
        let look = self.look(serving, budget).await;
        if !matches!(look, Ok(None)) {
            *serving = None;
        }
        Ok(match look {
            Ok(None) => Next::Now,
            Ok(Some(wait)) => pace.succeeded(wait),
            Err(error) => {
                tracing::warn!(%error, "workflow triggers could not be read");
                pace.failed()
            }
        })
    }
    async fn woken(&self) {
        self.engine.sources_wake.notified().await;
        self.woken.store(true, SeqCst);
    }
}

/// Removes old runs, and what no run needs any more.
struct Cleaning {
    engine: Engine,
    state: Mutex<(Stage, u32)>,
}
#[derive(Default)]
enum Stage {
    #[default]
    Tidy,
    Index(Indexing),
    Expire(Box<Expiry>),
}
impl Cleaning {
    const INTERVAL: Duration = Duration::from_secs(3600);

    /// True after the last step.
    async fn step(&self, stage: &mut Stage, budget: &Budget) -> Result<bool> {
        let engine = &self.engine;
        budget.item();
        match stage {
            Stage::Tidy => {
                engine.tidy().await?;
                *stage = Stage::Index(Indexing::default());
            }
            Stage::Index(place) => {
                let rows = budget.page(256);
                budget.rows(rows as usize);
                if engine.index_some(place, rows).await? {
                    return Ok(false);
                }
                let Some(days) = engine.limits.retention_days.filter(|n| *n > 0) else {
                    return Ok(true);
                };
                let now = engine.store.now_ms().await?;
                let before = now.saturating_sub(u64::from(days) * 86_400_000);
                *stage = Stage::Expire(Box::new(engine.expiry(before).await?));
            }
            Stage::Expire(expiry) => {
                let rows = budget.page(256);
                budget.rows(rows as usize);
                return Ok(!engine.expire_some(expiry, rows).await?);
            }
        }
        Ok(false)
    }
}
#[ph_rt::async_trait]
impl Duty for Cleaning {
    fn name(&self) -> &str {
        "workflows/clean-up"
    }
    async fn pass(&self, budget: &Budget) -> Result<Next> {
        let mut state = self.state.lock().await;
        let (stage, failures) = &mut *state;
        loop {
            match self.step(stage, budget).await {
                Ok(false) if budget.spent() => return Ok(Next::Now),
                Ok(false) => {}
                Ok(true) => {
                    (*stage, *failures) = (Stage::Tidy, 0);
                    return Ok(Next::after(Self::INTERVAL));
                }
                Err(error) => {
                    *stage = Stage::Tidy;
                    *failures += 1;
                    tracing::warn!(%error, "old workflow runs could not be removed");
                    return Ok(Next::after(pause(*failures)));
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn what_a_look_leaves_has_a_time_or_is_free() {
        let mut active = Active::default();
        let began = Instant::now();
        active.failed("run".into());
        // Its pause can end before the look does.
        assert!(active.next_try(began).is_some());
        assert!(active.next_try(began + MAX_PAUSE).is_none());

        for (wakes, held) in [(0, true), (1, false)] {
            // A place got free after the run looked for one.
            let mut active = Active {
                wakes,
                ..Default::default()
            };
            active.running.insert("run".into(), 0);
            active.finished("run".into(), Ok(Ok((Status::Pending, Some(MAX_PAUSE)))));
            assert_eq!(active.held_for("run").is_some(), held);
        }
    }
}
