//! Process-local scheduling. Durable queues and revision guards remain the
//! authority when a second process takes over or a worker is cancelled.
use crate::{
    Attached, DocumentKey, Event, JobStatus, QUEUE, Reactor,
    executors::{Caller, Executor, Executors},
    jobs::{MAX_RETRY_DELAY, Queue},
    refusal::{has_no_room, is_short},
    wait,
};
use ph_model::Engine;
use ph_rt::time::Instant;
use ph_store::{Share, StoreError};
use ph_wire::Weight;
use serde::Serialize;
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    hash::{DefaultHasher, Hash, Hasher},
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
    time::Duration,
};
use tokio::sync::{
    AcquireError, Mutex as Gate, MutexGuard, Notify, OwnedSemaphorePermit, Semaphore, oneshot,
};

// No queues are stored in the lock table. The fixed number of stripes
// bounds memory even for a long-running server with many deleted keys. Two
// queues can share one, because nobody holds it for longer than a few reads and
// a commit.
const STRIPES: usize = 256;
/// The first pause of a worker after the store failed. Each one is twice as
/// long as the one before.
const RETRY: Duration = Duration::from_millis(100);
/// The longest pause while the disk of the store is full.
const FULL_DISK_DELAY: Duration = Duration::from_secs(1);
/// How long a run that found no room says something about the disk. The next one
/// comes earlier.
const FULL_DISK_NEWS: Duration = Duration::from_secs(5);
/// How often the log says that such a worker still waits.
const REPORT: Duration = Duration::from_secs(60);
fn stripe(key: &str) -> usize {
    let mut h = DefaultHasher::new();
    key.hash(&mut h);
    h.finish() as usize % STRIPES
}

/// A job whose end the store can have without an answer, or whose publication
/// failed. The next run of its document looks at it first.
#[derive(Clone)]
pub(crate) struct Unsure {
    pub id: String,
    /// The documents that this job can hold up.
    pub others: Vec<DocumentKey>,
    /// The new document that nobody can see yet.
    pub created: Option<String>,
}

/// The memory for work that goes on without its caller. A caller that goes away
/// also leaves its place at the server, so nothing else counts this work.
#[derive(Clone)]
pub struct Detached {
    places: Arc<Semaphore>,
    /// In KiB.
    most: u32,
}
impl Detached {
    pub fn new(bytes: usize) -> Self {
        let most = u32::try_from(bytes / 1024).unwrap_or(u32::MAX);
        // More than a semaphore can have in a browser.
        let most = most.clamp(1, 1 << 28);
        Self {
            places: Arc::new(Semaphore::new(most as usize)),
            most,
        }
    }
    /// Wait for the memory of `value`. A value that needs more than all of it
    /// goes on alone. Nobody may wait here for a second place with the first one.
    pub async fn place(&self, value: &impl Serialize) -> anyhow::Result<OwnedSemaphorePermit> {
        let size = Weight::measure(value)?.total() / 1024 + 1;
        let size = u32::try_from(size).unwrap_or(u32::MAX).min(self.most);
        Ok(self.places.clone().acquire_many_owned(size).await?)
    }
}

/// The newest time for each queue of a job.
type Newest = BTreeMap<String, i64>;

/// The work on a document, which one task has at a time.
struct Pending {
    /// Its queue got more jobs, so the task has to look again.
    again: bool,
    /// Whoever gave it its last job. Its turns are for all jobs of the document.
    caller: Caller,
    /// Those who get the work after that task, in their order.
    line: VecDeque<(Caller, oneshot::Sender<Flight>)>,
}

pub(crate) struct Scheduler {
    limit: usize,
    pub executors: Arc<Executors>,
    /// The executors that large jobs can have at once. Such a job can run for
    /// minutes, and the others stay free for the small ones.
    pub large: Arc<Semaphore>,
    reductions: Arc<Semaphore>,
    /// The places that the models of all engines can have together. An engine
    /// has one call at a time, and the others wait.
    engines: Part,
    /// The part of one engine, by its number, and whether the engine still is.
    parts: Mutex<BTreeMap<usize, (Weak<usize>, Part)>>,
    projection: Arc<Semaphore>,
    /// For the commits of new jobs whose callers can go away.
    pub detached: Detached,
    pending: Mutex<BTreeMap<DocumentKey, Pending>>,
    /// The numbers of the executors that work now.
    busy: Mutex<BTreeSet<usize>>,
    /// The jobs that run now. The store has them as pending, because a job
    /// that did not end starts again after a crash in both cases.
    running: Mutex<BTreeSet<String>>,
    /// The attempts to run a job without a queue. They have no time before they
    /// looked at the queues.
    direct: Mutex<BTreeMap<String, Newest>>,
    /// See `Unsure`. The jobs of a document are in their order.
    unsure: Mutex<BTreeMap<DocumentKey, Vec<Unsure>>>,
    /// The documents whose next job did not fit on the disk of the store, and
    /// when that was.
    full: Mutex<BTreeMap<DocumentKey, (Instant, StoreError)>>,
    /// The workers that wait for a store that failed.
    resting: AtomicUsize,
    queues: [Gate<()>; STRIPES],
    /// The jobs that somebody runs now, and who hears of their end. A job can
    /// run for minutes, so none waits for another one by chance.
    jobs: Mutex<BTreeMap<String, Arc<Notify>>>,
    merged: AtomicUsize,
    conflicts: AtomicUsize,
    /// See [`Attached`], by job.
    attached: Mutex<BTreeMap<String, Vec<Attached>>>,
}

#[derive(Clone, Copy, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkerStats {
    pub executors: usize,
    pub active: usize,
    /// The jobs that wait for an executor.
    pub waiting: usize,
    pub projection_worker: bool,
    pub projecting: bool,
    pub scheduled_keys: usize,
    pub coalesced: usize,
    pub conflicts: usize,
}

pub(crate) fn default_limit() -> usize {
    #[cfg(not(target_arch = "wasm32"))]
    {
        limit_for(std::thread::available_parallelism().map_or(1, usize::from))
    }
    #[cfg(target_arch = "wasm32")]
    {
        1
    }
}

/// A long job, such as an import, has one executor until its end. So there are at
/// least two, or every other edit waits for that job on a small computer.
#[cfg(not(target_arch = "wasm32"))]
fn limit_for(processors: usize) -> usize {
    processors.saturating_sub(2).clamp(2, 8)
}

/// Some of the places for reductions.
#[derive(Clone)]
struct Part {
    places: Arc<Semaphore>,
    /// A large job needs one of these too.
    large: Arc<Semaphore>,
}
impl Part {
    /// All places except for these, but at least one.
    fn of(limit: usize, others: usize) -> Self {
        let part = |all: usize| Arc::new(Semaphore::new(all.saturating_sub(others).max(1)));
        Self {
            places: part(limit),
            large: part(large_places(limit)),
        }
    }
}
/// What a reduction of an engine needs, in the order in which everybody waits
/// for it. A large job waits for its place among the large ones of all models
/// before `One`. So nobody waits for that with a place that small jobs need.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Step {
    LargeOfOne(usize),
    LargeOfAll,
    One(usize),
    All,
}
impl Step {
    pub fn is_large(self) -> bool {
        matches!(self, Self::LargeOfOne(_) | Self::LargeOfAll)
    }
}
fn large_places(limit: usize) -> usize {
    (limit / 2).max(1)
}

/// The right to run a job. See [`Scheduler::job`].
pub(crate) struct HeldJob<'a> {
    scheduler: &'a Scheduler,
    id: String,
}
impl Drop for HeldJob<'_> {
    fn drop(&mut self) {
        let end = self.scheduler.held_jobs().remove(&self.id);
        end.iter().for_each(|end| end.notify_waiters());
    }
}

impl Scheduler {
    pub fn attach(&self, job: &str, attached: Vec<Attached>) {
        let mut all = self.attached.lock().unwrap_or_else(|e| e.into_inner());
        all.insert(job.to_owned(), attached);
    }
    pub fn take_attached(&self, job: &str) -> Vec<Attached> {
        let mut all = self.attached.lock().unwrap_or_else(|e| e.into_inner());
        all.remove(job).unwrap_or_default()
    }
    /// `memory` is for the jobs whose commits go on without their callers. A
    /// quarter as much again is for the edits that wait for an executor.
    pub fn new(limit: usize, memory: usize) -> Arc<Self> {
        Arc::new(Self {
            limit,
            executors: Executors::new(limit, memory / 4),
            large: Arc::new(Semaphore::new(large_places(limit))),
            reductions: Arc::new(Semaphore::new(limit)),
            engines: Part::of(limit, 1),
            parts: Mutex::default(),
            pending: Mutex::default(),
            busy: Mutex::default(),
            running: Mutex::default(),
            direct: Mutex::default(),
            unsure: Mutex::default(),
            full: Mutex::default(),
            resting: AtomicUsize::new(0),
            projection: Arc::new(Semaphore::new(1)),
            detached: Detached::new(memory),
            queues: std::array::from_fn(|_| Gate::new(())),
            jobs: Mutex::default(),
            merged: AtomicUsize::new(0),
            conflicts: AtomicUsize::new(0),
            attached: Mutex::default(),
        })
    }
    /// The lowest free number, which metrics use as the name of the executor.
    pub fn worker(&self) -> Worker<'_> {
        let mut busy = self.busy.lock().unwrap_or_else(|e| e.into_inner());
        let number = (0..).find(|n| !busy.contains(n)).unwrap_or_default();
        busy.insert(number);
        Worker(number, self)
    }
    /// A place among the reductions.
    pub async fn reduction(&self) -> Result<OwnedSemaphorePermit, AcquireError> {
        self.reductions.clone().acquire_owned().await
    }
    /// Where a reduction of this engine needs a place. One place stays free for
    /// the models without an engine, and one more for the other engines, if
    /// there are enough.
    pub fn steps(&self, engine: &Engine, large: bool) -> BTreeMap<Step, Arc<Semaphore>> {
        let number = engine.number();
        let mut parts = self.parts.lock().unwrap_or_else(|e| e.into_inner());
        if !parts.contains_key(&number) {
            parts.retain(|_, (engine, _)| engine.strong_count() > 0);
        }
        let part = || (engine.life(), Part::of(self.limit, 2));
        let own = parts.entry(number).or_insert_with(part).1.clone();
        let all = self.engines.clone();
        let mut steps = BTreeMap::from([(Step::One(number), own.places), (Step::All, all.places)]);
        if large {
            steps.insert(Step::LargeOfOne(number), own.large);
            steps.insert(Step::LargeOfAll, all.large);
        }
        steps
    }
    /// The job runs until the result is dropped.
    pub fn run(&self, id: &str) -> Running<'_> {
        self.jobs_now().insert(id.to_owned());
        Running(id.to_owned(), self)
    }
    /// An attempt to run this job without a queue, until the result is dropped.
    pub fn direct(self: &Arc<Self>, id: &str) -> Direct {
        self.direct_now().insert(id.to_owned(), Newest::new());
        Direct(id.to_owned(), self.clone())
    }
    /// The newest time in the jobs that run now without this queue. The caller
    /// holds the queue.
    pub fn newest(&self, slot: &str) -> Option<i64> {
        let direct = self.direct_now();
        direct
            .values()
            .filter_map(|times| times.get(slot))
            .max()
            .copied()
    }
    /// Wait for the jobs that run without a queue. No queue shows them.
    pub async fn direct_ended(&self, goes_on: impl Fn() -> bool) {
        while self.has_direct() && goes_on() {
            wait(10).await;
        }
    }
    fn has_direct(&self) -> bool {
        !self.direct_now().is_empty()
    }
    fn direct_now(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, Newest>> {
        self.direct.lock().unwrap_or_else(|e| e.into_inner())
    }
    pub fn runs(&self, id: &str) -> bool {
        self.jobs_now().contains(id)
    }
    fn jobs_now(&self) -> std::sync::MutexGuard<'_, BTreeSet<String>> {
        self.running.lock().unwrap_or_else(|e| e.into_inner())
    }
    fn unsure_now(&self) -> std::sync::MutexGuard<'_, BTreeMap<DocumentKey, Vec<Unsure>>> {
        self.unsure.lock().unwrap_or_else(|e| e.into_inner())
    }
    pub fn unsure(&self, key: &DocumentKey, job: Unsure) {
        let mut unsure = self.unsure_now();
        let jobs = unsure.entry(key.clone()).or_default();
        if !jobs.iter().any(|other| other.id == job.id) {
            jobs.push(job);
        }
    }
    pub fn next_unsure(&self, key: &DocumentKey) -> Option<Unsure> {
        self.unsure_now().get(key)?.first().cloned()
    }
    pub fn sure(&self, key: &DocumentKey, id: &str) {
        let mut unsure = self.unsure_now();
        if let Some(jobs) = unsure.get_mut(key) {
            jobs.retain(|job| job.id != id);
            if jobs.is_empty() {
                unsure.remove(key);
            }
        }
    }
    fn no_room(&self) -> std::sync::MutexGuard<'_, BTreeMap<DocumentKey, (Instant, StoreError)>> {
        let mut full = self.full.lock().unwrap_or_else(|e| e.into_inner());
        full.retain(|_, (since, _)| since.elapsed() < FULL_DISK_NEWS);
        full
    }
    /// The queue of this document stopped. Remember it if the disk is full.
    pub fn note_failure(&self, key: &DocumentKey, error: &anyhow::Error) {
        if has_no_room(error)
            && let Some(error) = error.downcast_ref::<StoreError>()
        {
            let news = (Instant::now(), error.clone());
            self.no_room().insert(key.clone(), news);
        }
    }
    /// A job of this document ended, so the disk has room.
    pub fn note_end(&self, key: &DocumentKey) {
        self.no_room().remove(key);
    }
    /// Why the next job of this document waits, if the disk is full.
    pub fn is_full_for(&self, key: &DocumentKey) -> Option<StoreError> {
        self.no_room().get(key).map(|(_, error)| error.clone())
    }
    /// The same for any document. A job can wait behind one of another document.
    pub fn is_full(&self) -> Option<StoreError> {
        self.no_room()
            .values()
            .next()
            .map(|(_, error)| error.clone())
    }
    pub fn unsure_documents(&self) -> Vec<DocumentKey> {
        self.unsure_now().keys().cloned().collect()
    }
    /// For whom the worker of this document takes its next turn.
    pub fn caller(&self, key: &DocumentKey) -> Option<Caller> {
        let pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        pending.get(key).map(|asked| asked.caller.clone())
    }
    /// This caller gave the document a job.
    fn ask(&self, key: &DocumentKey, caller: &Caller) {
        let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(asked) = pending.get_mut(key) {
            asked.caller = caller.clone();
        }
    }
    /// Whether a worker of this process looks after this document now.
    pub fn follows(&self, key: &DocumentKey) -> bool {
        let pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        pending.contains_key(key)
    }
    /// Whether no worker of this process has something to do now.
    pub fn is_idle(&self) -> bool {
        let (documents, jobs) = self.now();
        documents.is_empty() && jobs.is_empty()
    }
    /// The documents and the jobs that workers of this process have now.
    fn now(&self) -> (Vec<DocumentKey>, BTreeSet<String>) {
        let pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        let keys = pending.keys().cloned().collect();
        drop(pending);
        let mut jobs = self.jobs_now().clone();
        jobs.extend(self.direct_now().keys().cloned());
        (keys, jobs)
    }
    pub fn conflict(&self) {
        self.conflicts.fetch_add(1, Relaxed);
    }
    fn held_jobs(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, Arc<Notify>>> {
        self.jobs.lock().unwrap_or_else(|e| e.into_inner())
    }
    /// The right to run this job, if nobody runs it now.
    pub fn job(&self, id: &str) -> Option<HeldJob<'_>> {
        let mut jobs = self.held_jobs();
        if jobs.contains_key(id) {
            return None;
        }
        jobs.insert(id.to_owned(), Arc::default());
        let id = id.to_owned();
        Some(HeldJob {
            scheduler: self,
            id,
        })
    }
    /// Wait until the one that runs this job is done. That can take long, so
    /// never do it with an executor. Another one can have the job after that.
    pub async fn job_ended(&self, id: &str) {
        let Some(end) = self.held_jobs().get(id).cloned() else {
            return;
        };
        let ended = end.notified();
        // It can have ended before this could hear of it.
        let runs = |now: &Arc<Notify>| Arc::ptr_eq(now, &end);
        if self.held_jobs().get(id).is_some_and(runs) {
            ended.await;
        }
    }
    /// Acquire all affected queues in a single global order. Never wait
    /// for another job or execute application code while holding these.
    pub async fn queues<'a>(&self, keys: impl Iterator<Item = &'a str>) -> Vec<MutexGuard<'_, ()>> {
        let indices = keys.map(stripe).collect::<BTreeSet<_>>();
        let mut guards = Vec::with_capacity(indices.len());
        for i in indices {
            guards.push(self.queues[i].lock().await);
        }
        guards
    }
    fn request(self: &Arc<Self>, key: &DocumentKey, caller: &Caller) -> Option<Flight> {
        let flight = self.only(key, caller);
        if flight.is_none() {
            self.merged.fetch_add(1, Relaxed);
        }
        flight
    }
    /// The work on this document, if nobody has it.
    pub fn only(self: &Arc<Self>, key: &DocumentKey, caller: &Caller) -> Option<Flight> {
        let mut requests = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(pending) = requests.get_mut(key) {
            // The worker may have just observed an empty queue. It must
            // check again, even if no further jobs are submitted.
            pending.again = true;
            return None;
        }
        Some(self.flight(&mut requests, key, caller))
    }
    fn flight(
        self: &Arc<Self>,
        requests: &mut BTreeMap<DocumentKey, Pending>,
        key: &DocumentKey,
        caller: &Caller,
    ) -> Flight {
        let pending = Pending {
            again: false,
            caller: caller.clone(),
            line: VecDeque::new(),
        };
        requests.insert(key.clone(), pending);
        Flight {
            pool: self.clone(),
            key: key.clone(),
            retired: false,
        }
    }
    /// The work on this document as soon as nobody else has it, after those who
    /// waited before. None after `limit`, or if too many edits of this size wait
    /// already. Never wait for it with an executor, or in a future that can go
    /// away: the work would then be lost.
    pub async fn after_others(
        self: &Arc<Self>,
        key: &DocumentKey,
        caller: &Caller,
        size: usize,
        limit: Duration,
    ) -> Option<Flight> {
        let start = Instant::now();
        let _memory = self.executors.memory(caller, size)?;
        loop {
            let (tell, mut told) = oneshot::channel();
            {
                let mut requests = self.pending.lock().unwrap_or_else(|e| e.into_inner());
                match requests.get_mut(key) {
                    None => return Some(self.flight(&mut requests, key, caller)),
                    Some(pending) => pending.line.push_back((caller.clone(), tell)),
                }
            }
            let left = limit.saturating_sub(start.elapsed());
            match ph_rt::time::timeout(left, &mut told).await {
                Ok(Ok(flight)) => return Some(flight),
                // The task that had it failed.
                Ok(Err(_)) => {}
                Err(_) => {
                    // It can come at the last moment.
                    told.close();
                    return told.try_recv().ok();
                }
            }
        }
    }
}

pub(crate) struct Worker<'a>(pub usize, &'a Scheduler);
impl Drop for Worker<'_> {
    fn drop(&mut self) {
        let mut busy = self.1.busy.lock().unwrap_or_else(|e| e.into_inner());
        busy.remove(&self.0);
    }
}

pub(crate) struct Running<'a>(String, &'a Scheduler);
impl Drop for Running<'_> {
    fn drop(&mut self) {
        self.1.jobs_now().remove(&self.0);
    }
}

pub(crate) struct Direct(String, Arc<Scheduler>);
impl Direct {
    /// The caller holds the queues of the job, and they are empty. So every
    /// later job follows.
    pub fn until(&self, newest: Newest) {
        self.1.direct_now().insert(self.0.clone(), newest);
    }
    /// The times of [`Self::until`]. A job with them is the first of its queues.
    pub fn newest(&self) -> Option<Newest> {
        let newest = self.1.direct_now().get(&self.0).cloned();
        newest.filter(|newest| !newest.is_empty())
    }
}
impl Drop for Direct {
    fn drop(&mut self) {
        self.1.direct_now().remove(&self.0);
    }
}

struct Resting(Arc<Scheduler>);
impl Resting {
    fn new(pool: &Arc<Scheduler>) -> Self {
        pool.resting.fetch_add(1, Relaxed);
        Self(pool.clone())
    }
}
impl Drop for Resting {
    fn drop(&mut self) {
        self.0.resting.fetch_sub(1, Relaxed);
    }
}

pub(crate) struct Flight {
    pool: Arc<Scheduler>,
    key: DocumentKey,
    retired: bool,
}
impl Flight {
    pub fn again(&mut self) -> bool {
        let mut requests = self.pool.pending.lock().unwrap_or_else(|e| e.into_inner());
        self.retired = true;
        let Some(pending) = requests.get_mut(&self.key) else {
            return false;
        };
        if std::mem::take(&mut pending.again) {
            self.retired = false;
            return true;
        }
        while let Some((caller, next)) = pending.line.pop_front() {
            let flight = Self {
                pool: self.pool.clone(),
                key: self.key.clone(),
                retired: false,
            };
            match next.send(flight) {
                Ok(()) => {
                    pending.caller = caller;
                    return false;
                }
                // Nobody waits there any more. Its end takes the lock too.
                Err(mut flight) => flight.retired = true,
            }
        }
        requests.remove(&self.key);
        false
    }
}
impl Drop for Flight {
    fn drop(&mut self) {
        if !self.retired {
            self.pool
                .pending
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&self.key);
        }
    }
}

impl Reactor {
    /// Whether this process has accepted work that did not end yet. It also
    /// counts a job and a changed group that wait for another attempt.
    pub fn is_busy(&self) -> bool {
        let pending = &self.0.scheduler.pending;
        !pending.lock().unwrap_or_else(|e| e.into_inner()).is_empty()
            || self.0.scheduler.has_direct()
            || self.0.refresh_waits.load(Relaxed)
            || self.0.refresh_retries.load(Relaxed)
    }
    /// The same without the documents that only wait for a store that failed.
    pub(crate) fn is_working(&self) -> bool {
        let pool = &self.0.scheduler;
        let pending = pool.pending.lock().unwrap_or_else(|e| e.into_inner());
        pending.len() > pool.resting.load(Relaxed)
            || self.0.refresh_waits.load(Relaxed)
            || self.0.refresh_retries.load(Relaxed)
    }
    /// Wait until the writes that this process works on now have ended, at most
    /// for `limit`. Later ones do not count, so the callers of a busy server do
    /// not hold each other up forever. False if one of them did not end. It is
    /// in the store, and any process can go on with it.
    pub async fn settle_writes(&self, limit: Duration) -> bool {
        let (keys, mut jobs) = self.0.scheduler.now();
        if keys.is_empty() && jobs.is_empty() {
            return true;
        }
        let settled = async {
            let slots: Vec<_> = keys.iter().map(DocumentKey::storage_key).collect();
            for slots in slots.chunks(256) {
                let slots: Vec<_> = slots.iter().map(String::as_str).collect();
                for entry in self.store().lookup(QUEUE, &slots).await? {
                    // The last one ends after all the others.
                    let mut queue: Queue = serde_json::from_value(entry.value)?;
                    jobs.extend(queue.jobs.pop_back());
                }
            }
            let mut events = self.0.events.subscribe();
            for id in jobs {
                let mut patience = crate::Patience::default();
                loop {
                    // One without a queue is in the store when it ends. It can
                    // end during the look, so this comes first.
                    let pool = &self.0.scheduler;
                    let runs = pool.runs(&id) || pool.direct_now().contains_key(&id);
                    let Some(job) = self.job(&id).await? else {
                        if !runs {
                            break;
                        }
                        crate::wake_on(&mut events, &mut patience, true, |_| true).await;
                        continue;
                    };
                    let readable = self.projections_enabled();
                    let done = job.status == JobStatus::Failed
                        || job.status == JobStatus::ReadReady
                        || !readable && job.status.written();
                    // Without a worker, the job waits for something else.
                    if done || !self.0.scheduler.follows(&job.key()) {
                        break;
                    }
                    crate::wake_on(
                        &mut events,
                        &mut patience,
                        true,
                        |event| matches!(event, Event::Job { id: other, .. } if *other == id),
                    )
                    .await;
                }
            }
            anyhow::Ok(())
        };
        matches!(ph_rt::time::timeout(limit, settled).await, Ok(Ok(())))
    }
    pub fn worker_stats(&self) -> WorkerStats {
        let pool = &self.0.scheduler;
        WorkerStats {
            executors: pool.limit,
            active: pool.executors.active(),
            waiting: pool.executors.waiting(),
            projection_worker: self.config().projection_worker,
            projecting: pool.projection.available_permits() == 0,
            scheduled_keys: pool.pending.lock().unwrap_or_else(|e| e.into_inner()).len(),
            coalesced: pool.merged.load(Relaxed),
            conflicts: pool.conflicts.load(Relaxed),
        }
    }
    /// Release the executor before publishing. Keep the originating
    /// document's worker waiting until its snapshot is visible so a fast
    /// successor cannot hide the first change. A crash leaves PROJECT intact.
    pub(crate) async fn publish_committed(
        &self,
        id: &str,
        executor: Executor,
    ) -> anyhow::Result<()> {
        if !self.config().projection_worker {
            return self.project(id).await;
        }
        drop(executor);
        let writer = self.0.scheduler.projection.clone().acquire_owned().await?;
        let r = self.clone();
        let id = id.to_owned();
        let (tx, rx) = tokio::sync::oneshot::channel();
        let task = async move {
            let _writer = writer;
            let _ = tx.send(r.project(&id).await);
        };
        ph_rt::spawn(Share::needed().hold(task));
        rx.await?
    }
    /// Go on with the accepted jobs of a document, after [`Reactor::run`] failed.
    pub fn resume(&self, key: &DocumentKey) {
        self.start(key.clone());
    }
    pub(crate) fn start(&self, key: DocumentKey) {
        let caller = Caller::now();
        self.0.scheduler.ask(&key, &caller);
        self.wake(key, &caller);
    }
    /// A job of this caller has ended, and one of this document can wait for that.
    pub(crate) fn wake(&self, key: DocumentKey, caller: &Caller) {
        if let Some(flight) = self.0.scheduler.request(&key, caller) {
            ph_rt::spawn(self.clone().work(flight));
        }
    }
    /// Run the queue of a document until nobody asks for it again.
    pub(crate) fn work(self, mut flight: Flight) -> impl Future<Output = ()> + use<> {
        // A pause must not keep a closed Reactor alive.
        let origin = (Arc::downgrade(&self.0), self.1.clone());
        let (mut reactor, key) = (self, flight.key.clone());
        Share::needed().hold(async move {
            let mut pause = RETRY;
            let mut told = Instant::now();
            loop {
                match reactor.run(&key).await {
                    Ok(_) => pause = RETRY,
                    // Without the right to write, the recovery after the outage
                    // does the rest.
                    Err(error) if is_short(&error) && reactor.store().writable() => {
                        let document = &key.document_id;
                        if pause == RETRY {
                            told = Instant::now();
                            tracing::warn!(%error, document, "the store failed, so the writes of a document wait and run again");
                        } else if told.elapsed() >= REPORT {
                            told = Instant::now();
                            tracing::error!(%error, document, "the writes of a document still wait, because the store fails each time");
                        }
                        let (state, answers) = (reactor.2, reactor.3.clone());
                        // Somebody makes room, and then callers wait for it.
                        let most = match has_no_room(&error) {
                            true => FULL_DISK_DELAY,
                            false => MAX_RETRY_DELAY,
                        };
                        pause = pause.min(most);
                        drop(reactor);
                        let resting = Resting::new(&flight.pool);
                        ph_rt::time::sleep(pause).await;
                        drop(resting);
                        let Some(inner) = origin.0.upgrade() else {
                            return;
                        };
                        reactor = Self(inner, origin.1.clone(), state, answers);
                        pause = (pause * 2).min(MAX_RETRY_DELAY);
                        continue;
                    }
                    Err(error) => {
                        tracing::error!(%error,"reactor worker stopped, durable input retained");
                    }
                }
                if !flight.again() {
                    break;
                }
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::FutureExt;

    #[test]
    fn a_long_job_leaves_an_executor_on_a_small_computer() {
        for (processors, executors) in [(1, 2), (3, 2), (4, 2), (6, 4), (64, 8)] {
            assert_eq!(limit_for(processors), executors);
        }
        assert_eq!(large_places(limit_for(1)), 1);
    }

    #[tokio::test]
    async fn work_without_a_caller_has_a_limit() {
        let detached = Detached::new(64 * 1024);
        let large = "x".repeat(40 * 1024);
        let place = |text: &str| {
            let (detached, text) = (detached.clone(), text.to_owned());
            async move { detached.place(&text).await.unwrap() }
        };
        let first = place(&large).await;
        let small = place("small").await;
        let mut second = Box::pin(place(&large));
        assert!(second.as_mut().now_or_never().is_none());
        drop(first);
        assert!(second.now_or_never().is_some());
        // Nobody waits for ever.
        drop(small);
        assert!(place(&large.repeat(2)).now_or_never().is_some());
    }

    /// The work also goes on if a task fails, or if somebody stopped waiting.
    #[tokio::test]
    async fn the_work_on_a_document_goes_to_the_one_that_waited_longest() {
        let pool = Scheduler::new(1, 1 << 20);
        let key = DocumentKey::main("one");
        let long = Duration::from_secs(60);
        let callers = ["b", "c", "d"].map(Caller::named);
        let first = pool.only(&key, &Caller::default()).unwrap();
        let now = pool.after_others(&key, &callers[0], 0, Duration::ZERO);
        assert!(now.await.is_none());
        // More than the memory of one caller.
        let large = pool.after_others(&key, &callers[0], 1 << 17, long);
        assert!(large.now_or_never().unwrap().is_none());
        let waiting = callers.each_ref();
        let mut waiting = waiting.map(|who| Box::pin(pool.after_others(&key, who, 0, long)));
        for one in &mut waiting {
            assert!(futures::poll!(one).is_pending());
        }
        let [second, third, fourth] = waiting;
        drop(first);
        // After a failure, the first one to look gets it.
        let mut now = third.await.unwrap();
        assert_eq!(pool.caller(&key).as_ref(), Some(&callers[1]));
        let mut second = second;
        assert!(futures::poll!(&mut second).is_pending());
        // The queue got more jobs, and they come first.
        assert!(pool.only(&key, &callers[1]).is_none());
        assert!(now.again());
        drop(second);
        let mut fourth = fourth;
        assert!(futures::poll!(&mut fourth).is_pending());
        assert!(!now.again());
        assert_eq!(pool.caller(&key).as_ref(), Some(&callers[2]));
        let mut last = fourth.await.unwrap();
        assert!(!last.again());
        assert!(!pool.follows(&key));
    }

    #[tokio::test]
    async fn a_job_waits_for_no_other_one() {
        let scheduler = Scheduler::new(2, 1024);
        let first = scheduler.job("0").unwrap();
        assert!(scheduler.job("0").is_none());
        for id in 1..=2 * STRIPES {
            assert!(scheduler.job(&id.to_string()).is_some(), "{id}");
        }
        assert_eq!(scheduler.held_jobs().len(), 1);
        // Several can wait, and none of them has the job after that.
        let mut waits = [(); 2].map(|()| Box::pin(scheduler.job_ended("0")));
        for wait in &mut waits {
            assert!(wait.now_or_never().is_none());
        }
        drop(first);
        for wait in waits {
            assert!(wait.now_or_never().is_some());
        }
        assert!(scheduler.job_ended("0").now_or_never().is_some());
        assert!(scheduler.job("0").is_some());
    }

    #[test]
    fn an_engine_that_ended_has_no_part() {
        let scheduler = Scheduler::new(8, 1024);
        let count = || scheduler.parts.lock().unwrap().len();
        let first = Engine::new();
        let steps = scheduler.steps(&first, true);
        let free: Vec<_> = steps
            .values()
            .map(|part| part.available_permits())
            .collect();
        // First the large jobs, of this engine and of all, and then every job.
        assert_eq!(free, [2, 3, 6, 7]);
        let second = Engine::new();
        scheduler.steps(&second, false);
        scheduler.steps(&first.clone(), false);
        assert_eq!(count(), 2);
        drop((first, second));
        scheduler.steps(&Engine::new(), false);
        assert_eq!(count(), 1);
    }
}
