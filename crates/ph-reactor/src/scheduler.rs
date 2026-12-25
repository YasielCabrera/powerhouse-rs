//! Process-local scheduling. Durable queues and revision guards remain the
//! authority when a second process takes over or a worker is cancelled.
use crate::{DocumentKey, Reactor};
use serde::Serialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    hash::{DefaultHasher, Hash, Hasher},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
};
use tokio::sync::{Mutex as Gate, MutexGuard, Semaphore};

// No queues are stored in the lock table. The fixed number of stripes
// bounds memory even for a long-running server with many deleted keys.
const STRIPES: usize = 256;
fn stripe(key: &str) -> usize {
    let mut h = DefaultHasher::new();
    key.hash(&mut h);
    h.finish() as usize % STRIPES
}

pub(crate) struct Scheduler {
    limit: usize,
    pub permits: Semaphore,
    #[cfg(not(target_arch = "wasm32"))]
    reductions: Arc<Semaphore>,
    projection: Arc<Semaphore>,
    pending: Mutex<BTreeMap<DocumentKey, bool>>,
    /// The numbers of the executors that work now.
    busy: Mutex<BTreeSet<usize>>,
    /// The jobs that run now. The store has them as pending, because a job
    /// that did not end starts again after a crash in both cases.
    running: Mutex<BTreeSet<String>>,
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
            #[cfg(not(target_arch = "wasm32"))]
            reductions: Arc::new(Semaphore::new(limit)),
            pending: Mutex::default(),
            busy: Mutex::default(),
            running: Mutex::default(),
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
    /// Whether a worker of this process looks after this document now.
    pub fn follows(&self, key: &DocumentKey) -> bool {
        let pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        pending.contains_key(key)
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
    /// Native reducers and package hosts are synchronous. Run them away
    /// from network and storage tasks, even on a single-threaded runtime.
    /// The permit follows a cancelled request until its work actually ends.
    pub(crate) async fn compute<T: Send + 'static>(
        &self,
        work: impl FnOnce() -> anyhow::Result<T> + Send + 'static,
    ) -> anyhow::Result<T> {
        #[cfg(not(target_arch = "wasm32"))]
        if tokio::runtime::Handle::try_current().is_ok() {
            let ticket = self.0.scheduler.reductions.clone().acquire_owned().await?;
            return tokio::task::spawn_blocking(move || {
                let _ticket = ticket;
                work()
            })
            .await?;
        }
        work()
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
        #[cfg(not(target_arch = "wasm32"))]
        tokio::spawn(task);
        #[cfg(target_arch = "wasm32")]
        wasm_bindgen_futures::spawn_local(task);
        rx.await?
    }
    pub(crate) fn start(&self, key: DocumentKey) {
        let Some(mut flight) = self.0.scheduler.request(&key) else {
            return;
        };
        let reactor = self.clone();
        let worker = async move {
            loop {
                if let Err(error) = reactor.run(&key).await {
                    tracing::error!(%error,"reactor worker stopped, durable input retained");
                }
                if !flight.again() {
                    break;
                }
            }
        };
        #[cfg(not(target_arch = "wasm32"))]
        tokio::spawn(worker);
        #[cfg(target_arch = "wasm32")]
        wasm_bindgen_futures::spawn_local(worker);
    }
}
