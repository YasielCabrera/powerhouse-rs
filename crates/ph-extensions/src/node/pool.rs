//! The processes of a workflow piece. A process works on one call at a time, as
//! in TypeScript. A call that does not end can only be stopped with its
//! process, and that must not cost another workflow its call.
use super::{Connection, Node, Worker};
use crate::Result;
use anyhow::bail;
use ph_sdk::CancellationToken;
use std::{
    sync::{Arc, Mutex, MutexGuard, Weak},
    time::Duration,
};
use tokio::{
    sync::{Semaphore, SemaphorePermit},
    time::Instant,
};

/// How long a process waits for its next call. One of them stays for good.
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
}
pub(super) struct Pool {
    processes: Mutex<Processes>,
    starts: Semaphore,
    outside: Semaphore,
}
impl Pool {
    pub fn new(first: Option<Arc<Connection>>) -> Self {
        let since = Instant::now();
        let idle = first.map(|connection| Resting { connection, since });
        Self {
            processes: Mutex::new(Processes {
                idle: idle.into_iter().collect(),
                ending: vec![],
            }),
            starts: Semaphore::new(STARTS),
            outside: Semaphore::new(OUTSIDE),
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
    /// End the processes that a busy time left behind.
    fn trim(&self) {
        let mut processes = self.lock();
        let extra = processes.idle.len().saturating_sub(1);
        let old = processes.idle.iter().take(extra);
        let old = old.take_while(|resting| resting.since.elapsed() >= IDLE);
        let old = old.count();
        // Without its last handle, a process ends.
        processes.idle.drain(..old);
    }
}

/// A process of a piece for one call. It goes back if the call was answered,
/// and ends otherwise.
pub struct PieceProcess {
    worker: Arc<Worker>,
    connection: Arc<Connection>,
}
impl PieceProcess {
    pub(super) fn connection(&self) -> &Connection {
        &self.connection
    }
}
impl Drop for PieceProcess {
    fn drop(&mut self) {
        let pool = &self.worker.pool;
        let mut processes = pool.lock();
        if self.worker.closing.is_cancelled() || !self.connection.idle() {
            processes.ending.push(self.connection.end());
            return;
        }
        processes.idle.push(Resting {
            connection: self.connection.clone(),
            since: Instant::now(),
        });
        if processes.idle.len() > 1
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            let worker: Weak<Worker> = Arc::downgrade(&self.worker);
            runtime.spawn(async move {
                tokio::time::sleep(IDLE).await;
                if let Some(worker) = worker.upgrade() {
                    worker.pool.trim();
                }
            });
        }
    }
}
impl Node {
    /// Get a process for one call of a piece, before the time of the call
    /// counts. Nothing was sent yet, so a failure here is no lost answer.
    pub async fn reserve(&self) -> Result<PieceProcess> {
        tokio::select! {
            connection = self.free_process() => Ok(PieceProcess {
                worker: self.0.clone(),
                connection: connection?,
            }),
            _ = self.0.closing.cancelled() => bail!("extension has retired"),
        }
    }
    async fn free_process(&self) -> Result<Arc<Connection>> {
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
            None => Ok(self.restart().await?.0),
        }
    }
}
