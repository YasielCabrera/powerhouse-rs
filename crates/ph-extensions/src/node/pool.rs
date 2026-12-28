//! The processes of a workflow piece. A process works on one call at a time, as
//! in TypeScript. A call that does not end can only be stopped with its
//! process, and that must not cost another workflow its call.
use super::{Connection, Local, Worker};
use crate::Result;
use anyhow::bail;
use ph_sdk::CancellationToken;
use std::{
    sync::{Arc, Mutex, MutexGuard, Weak},
    time::Duration,
};
use tokio::{
    sync::{Notify, Semaphore, SemaphorePermit},
    time::Instant,
};

/// How long a process waits for its next call. The last one has the time of
/// every idle process.
const IDLE: Duration = Duration::from_secs(60);
/// More starts at once only slow each other down.
const STARTS: usize = 4;
/// Calls outside a run, such as the options of a field in the editor. Nothing
/// else limits them, and each needs a process.
const OUTSIDE: usize = 4;

struct Resting {
    connection: Arc<Connection>,
    since: Instant,
}
#[derive(Default)]
struct Processes {
    /// The one that worked last is at the end, and works next.
    idle: Vec<Resting>,
    /// They were told to end, and can still run for a moment.
    ending: Vec<CancellationToken>,
    /// Whether a task waits until the next one can end.
    watched: bool,
}
pub(super) struct Pool {
    processes: Mutex<Processes>,
    starts: Semaphore,
    outside: Semaphore,
    /// More than one process is idle.
    busy: Arc<Notify>,
}
impl Pool {
    pub fn new(first: Option<Arc<Connection>>) -> Self {
        let since = Instant::now();
        let idle = first.map(|connection| Resting { connection, since });
        Self {
            processes: Mutex::new(Processes {
                idle: idle.into_iter().collect(),
                ending: vec![],
                watched: false,
            }),
            starts: Semaphore::new(STARTS),
            outside: Semaphore::new(OUTSIDE),
            busy: Arc::default(),
        }
    }
    /// Wait for the turn of a call outside a run.
    pub async fn turn(&self) -> Result<SemaphorePermit<'_>> {
        Ok(self.outside.acquire().await?)
    }
    fn lock(&self) -> MutexGuard<'_, Processes> {
        self.processes.lock().unwrap_or_else(|e| e.into_inner())
    }
    fn take(&self) -> Option<Arc<Connection>> {
        let mut processes = self.lock();
        while let Some(resting) = processes.idle.pop() {
            if resting.connection.alive() {
                return Some(resting.connection);
            }
        }
        None
    }
    /// All processes without a call. The others end with their calls.
    pub fn drain(&self) -> Vec<Arc<Connection>> {
        let idle = std::mem::take(&mut self.lock().idle);
        idle.into_iter().map(|resting| resting.connection).collect()
    }
    /// End the processes that wait for too long. Returns when to look again.
    fn trim(&self, last: Option<Duration>) -> Option<Duration> {
        let mut processes = self.lock();
        while let Some(oldest) = processes.idle.first() {
            let limit = match (processes.idle.len(), last) {
                (1, None) => break,
                (1, Some(last)) => last,
                (_, last) => last.map_or(IDLE, |last| last.min(IDLE)),
            };
            let left = limit.saturating_sub(oldest.since.elapsed());
            if !left.is_zero() {
                return Some(left);
            }
            // Without its last handle, a process ends.
            processes.idle.remove(0);
        }
        processes.watched = false;
        None
    }
}
/// One task ends the idle processes of a piece, one after the other.
pub(super) fn watch(worker: &Arc<Worker>) {
    let mut processes = worker.pool.lock();
    let ends = processes.idle.len() > 1 || worker.options.idle.is_some();
    if processes.idle.is_empty() || !ends {
        return;
    }
    if processes.watched {
        // It may wait for the last process, which has more time.
        if processes.idle.len() > 1 {
            worker.pool.busy.notify_one();
        }
        return;
    }
    let Ok(runtime) = tokio::runtime::Handle::try_current() else {
        return;
    };
    processes.watched = true;
    let busy = worker.pool.busy.clone();
    let worker: Weak<Worker> = Arc::downgrade(worker);
    runtime.spawn(async move {
        while let Some(worker) = worker.upgrade() {
            let Some(wait) = worker.pool.trim(worker.options.idle) else {
                return;
            };
            drop(worker);
            tokio::select! {
                _ = tokio::time::sleep(wait) => {}
                _ = busy.notified() => {}
            }
        }
    });
}

/// A process of a piece for one call. It goes back if the call was answered,
/// and ends otherwise. It also ends when it is worn.
pub(super) struct Reserved {
    worker: Arc<Worker>,
    connection: Arc<Connection>,
}
impl Reserved {
    pub fn connection(&self) -> &Connection {
        &self.connection
    }
}
impl Drop for Reserved {
    fn drop(&mut self) {
        let pool = &self.worker.pool;
        let mut processes = pool.lock();
        if self.worker.closing.is_cancelled() || !self.connection.idle() {
            processes.ending.push(self.connection.end());
            return;
        }
        // Without its last handle, a process ends.
        if self.connection.worn(&self.worker.options) {
            return;
        }
        processes.idle.push(Resting {
            connection: self.connection.clone(),
            since: Instant::now(),
        });
        drop(processes);
        watch(&self.worker);
    }
}
impl Local {
    pub(super) async fn free_process(&self) -> Result<Reserved> {
        tokio::select! {
            connection = self.idle_process() => Ok(Reserved {
                worker: self.0.clone(),
                connection: connection?,
            }),
            _ = self.0.closing.cancelled() => bail!("extension has retired"),
        }
    }
    async fn idle_process(&self) -> Result<Arc<Connection>> {
        let pool = &self.0.pool;
        // The call that a process ended with must not work beside its next try.
        let ending = {
            let mut processes = pool.lock();
            processes.ending.retain(|ended| !ended.is_cancelled());
            processes.ending.clone()
        };
        for ended in ending {
            ended.cancelled().await;
        }
        if let Some(connection) = pool.take() {
            return Ok(connection);
        }
        let _turn = pool.starts.acquire().await?;
        match pool.take() {
            Some(connection) => Ok(connection),
            // It may describe itself with other values, such as a default with
            // the current time. TypeScript accepts that, too.
            None => Ok(self.restart().await?.0.0.clone()),
        }
    }
}
