//! Process-local scheduling. Durable queues and revision guards remain the
//! authority when a second process takes over or a worker is cancelled.
use crate::{
    DocumentKey, Event, JobStatus, QUEUE, Reactor,
    jobs::{MAX_RETRY_DELAY, Queue},
    refusal::is_short,
};
use ph_rt::time::Instant;
use serde::Serialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    hash::{DefaultHasher, Hash, Hasher},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
    time::Duration,
};
use tokio::sync::{AcquireError, Mutex as Gate, MutexGuard, OwnedSemaphorePermit, Semaphore};

// No queues are stored in the lock table. The fixed number of stripes
// bounds memory even for a long-running server with many deleted keys.
const STRIPES: usize = 256;
/// The first pause of a worker after the store failed. Each one is twice as
/// long as the one before.
const RETRY: Duration = Duration::from_millis(100);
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

pub(crate) struct Scheduler {
    limit: usize,
    pub permits: Semaphore,
    reductions: Arc<Semaphore>,
    projection: Arc<Semaphore>,
    pending: Mutex<BTreeMap<DocumentKey, bool>>,
    /// The numbers of the executors that work now.
    busy: Mutex<BTreeSet<usize>>,
    /// The jobs that run now. The store has them as pending, because a job
    /// that did not end starts again after a crash in both cases.
    running: Mutex<BTreeSet<String>>,
    /// See `Unsure`. The jobs of a document are in their order.
    unsure: Mutex<BTreeMap<DocumentKey, Vec<Unsure>>>,
    /// The workers that wait for a store that failed.
    resting: AtomicUsize,
    queues: [Gate<()>; STRIPES],
    jobs: [Gate<()>; STRIPES],
    merged: AtomicUsize,
    conflicts: AtomicUsize,
}

#[derive(Clone, Copy, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkerStats {
    pub executors: usize,
    pub active: usize,
    pub projection_worker: bool,
    pub projecting: bool,
    pub scheduled_keys: usize,
    pub coalesced: usize,
    pub conflicts: usize,
}

pub(crate) fn default_limit() -> usize {
    #[cfg(not(target_arch = "wasm32"))]
    {
        std::thread::available_parallelism()
            .map(usize::from)
            .unwrap_or(2)
            .saturating_sub(2)
            .clamp(1, 8)
    }
    #[cfg(target_arch = "wasm32")]
    {
        1
    }
}

impl Scheduler {
    pub fn new(limit: usize) -> Arc<Self> {
        Arc::new(Self {
            limit,
            permits: Semaphore::new(limit),
            reductions: Arc::new(Semaphore::new(limit)),
            pending: Mutex::default(),
            busy: Mutex::default(),
            running: Mutex::default(),
            unsure: Mutex::default(),
            resting: AtomicUsize::new(0),
            projection: Arc::new(Semaphore::new(1)),
            queues: std::array::from_fn(|_| Gate::new(())),
            jobs: std::array::from_fn(|_| Gate::new(())),
            merged: AtomicUsize::new(0),
            conflicts: AtomicUsize::new(0),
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
    /// The job runs until the result is dropped.
    pub fn run(&self, id: &str) -> Running<'_> {
        self.jobs_now().insert(id.to_owned());
        Running(id.to_owned(), self)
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
    pub fn unsure_documents(&self) -> Vec<DocumentKey> {
        self.unsure_now().keys().cloned().collect()
    }
    /// Whether a worker of this process looks after this document now.
    pub fn follows(&self, key: &DocumentKey) -> bool {
        let pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        pending.contains_key(key)
    }
    /// The documents and the jobs that workers of this process have now.
    fn now(&self) -> (Vec<DocumentKey>, BTreeSet<String>) {
        let pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        let keys = pending.keys().cloned().collect();
        drop(pending);
        (keys, self.jobs_now().clone())
    }
    pub fn conflict(&self) {
        self.conflicts.fetch_add(1, Relaxed);
    }
    pub async fn job(&self, id: &str) -> MutexGuard<'_, ()> {
        self.jobs[stripe(id)].lock().await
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
    fn request(self: &Arc<Self>, key: &DocumentKey) -> Option<Flight> {
        let mut requests = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(again) = requests.get_mut(key) {
            // The worker may have just observed an empty queue. It must
            // check again, even if no further jobs are submitted.
            *again = true;
            self.merged.fetch_add(1, Relaxed);
            return None;
        }
        requests.insert(key.clone(), false);
        Some(Flight {
            pool: self.clone(),
            key: key.clone(),
            retired: false,
        })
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

struct Flight {
    pool: Arc<Scheduler>,
    key: DocumentKey,
    retired: bool,
}
impl Flight {
    fn again(&mut self) -> bool {
        let mut requests = self.pool.pending.lock().unwrap_or_else(|e| e.into_inner());
        if requests.get_mut(&self.key).is_some_and(std::mem::take) {
            return true;
        }
        requests.remove(&self.key);
        self.retired = true;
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
                while let Some(job) = self.job(&id).await? {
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
            active: pool.limit - pool.permits.available_permits(),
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
        permit: tokio::sync::SemaphorePermit<'_>,
    ) -> anyhow::Result<()> {
        if !self.config().projection_worker {
            return self.project(id).await;
        }
        drop(permit);
        let writer = self.0.scheduler.projection.clone().acquire_owned().await?;
        let r = self.clone();
        let id = id.to_owned();
        let (tx, rx) = tokio::sync::oneshot::channel();
        let task = async move {
            let _writer = writer;
            let _ = tx.send(r.project(&id).await);
        };
        ph_rt::spawn(task);
        rx.await?
    }
    /// Go on with the accepted jobs of a document, after [`Reactor::run`] failed.
    pub fn resume(&self, key: &DocumentKey) {
        self.start(key.clone());
    }
    pub(crate) fn start(&self, key: DocumentKey) {
        let Some(mut flight) = self.0.scheduler.request(&key) else {
            return;
        };
        // A pause must not keep a closed Reactor alive.
        let origin = (Arc::downgrade(&self.0), self.1.clone());
        let mut reactor = self.clone();
        let worker = async move {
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
        };
        ph_rt::spawn(worker);
    }
}
