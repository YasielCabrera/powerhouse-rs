use crate::Task;
use anyhow::{Result, ensure};
use ph_rt::duty::{CancellationToken, Duty};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};
mod passes;
use passes::Gate;
pub use passes::Passes;

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskStatus {
    pub running: bool,
    pub attempts: u64,
    pub failures: u64,
    /// Why the last run failed, without credentials and values of documents.
    pub last_failure: Option<String>,
    /// In milliseconds since 1970.
    pub last_failure_at: Option<i64>,
}
impl TaskStatus {
    fn failed(&mut self, error: String) {
        self.failures += 1;
        self.last_failure = Some(error);
        self.last_failure_at = ph_wire::parse_millis(&ph_wire::timestamp()).ok();
    }
}

/// Who does the work of the tasks.
#[derive(Clone)]
pub enum Background {
    /// This program, all the time.
    #[cfg(feature = "native")]
    Program,
    /// The host, which calls each pass.
    Host(Passes),
}
impl Background {
    /// What the host has to call.
    pub fn passes(&self) -> Option<&Passes> {
        match self {
            #[cfg(feature = "native")]
            Self::Program => None,
            Self::Host(passes) => Some(passes),
        }
    }
}

enum Worker {
    #[cfg(feature = "native")]
    Runs {
        handle: tokio::task::JoinHandle<()>,
        stop: CancellationToken,
    },
    Passes(Passes, Vec<Arc<Gate>>),
}
impl Worker {
    fn cancel(&self) {
        match self {
            #[cfg(feature = "native")]
            Self::Runs { stop, .. } => stop.cancel(),
            Self::Passes(_, gates) => gates.iter().for_each(|gate| gate.stop.cancel()),
        }
    }
    /// End the work where it is.
    fn abort(&self) {
        match self {
            #[cfg(feature = "native")]
            Self::Runs { handle, .. } => handle.abort(),
            Self::Passes(_, gates) => gates.iter().for_each(|gate| gate.abort.cancel()),
        }
    }
}

type States = BTreeMap<String, Arc<Mutex<TaskStatus>>>;
/// Read-only task status without handles or the ability to cancel workers.
#[derive(Default, Clone)]
pub struct Monitor(Arc<Mutex<States>>);
impl Monitor {
    fn states(&self) -> std::sync::MutexGuard<'_, States> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
    pub fn status(&self) -> BTreeMap<String, TaskStatus> {
        self.states()
            .iter()
            .filter_map(|(k, v)| Some((k.clone(), v.lock().ok()?.clone())))
            .collect()
    }
}

#[cfg(feature = "native")]
fn message(panic: &(dyn std::any::Any + Send)) -> String {
    let text = panic.downcast_ref::<&str>().copied();
    let text = text.or_else(|| panic.downcast_ref::<String>().map(String::as_str));
    ph_wire::redact(text.unwrap_or("no message"))
}

/// A delay between half of `millis` and all of it, as in TypeScript. Peers that
/// lost the same server do not come back to it together.
#[cfg(any(feature = "native", test))]
fn spread(millis: u64, random: u128) -> Duration {
    let half = millis / 2;
    Duration::from_millis(half + (random % u128::from(millis - half + 1)) as u64)
}

/// Run a task until its end, and again after each failure.
#[cfg(feature = "native")]
fn run(
    task: Arc<dyn Task>,
    view: Arc<Mutex<TaskStatus>>,
    held: Option<CancellationToken>,
) -> Worker {
    let stop = CancellationToken::new();
    let notify = stop.clone();
    let handle = tokio::spawn(async move {
        let mut failures = 0_u32;
        while !notify.is_cancelled() {
            if let Ok(mut v) = view.lock() {
                v.running = true;
                v.attempts += 1;
            }
            let started = tokio::time::Instant::now();
            let work = async {
                if let Some(released) = &held {
                    tokio::select! {biased;
                        _=notify.cancelled()=>return Ok(()),
                        _=released.cancelled()=>{}
                    }
                }
                task.run(notify.clone()).await
            };
            let work = std::panic::AssertUnwindSafe(work);
            let result = futures::FutureExt::catch_unwind(work).await;
            if let Ok(mut v) = view.lock() {
                v.running = false;
            }
            let (failure, error) = match result {
                Ok(Ok(())) => break,
                Ok(Err(error)) => ("failed", ph_wire::reason(&error)),
                Err(panic) => ("panicked", format!("panicked: {}", message(&*panic))),
            };
            if notify.is_cancelled() {
                break;
            }
            if let Ok(mut v) = view.lock() {
                v.failed(error.clone());
            }
            if started.elapsed() > Duration::from_secs(60) {
                failures = 0;
            }
            let backoff = spread(100 << failures.min(8), uuid::Uuid::new_v4().as_u128());
            failures = failures.saturating_add(1);
            tracing::warn!(
                task = task.name(),
                failure,
                error,
                ?backoff,
                "restarting worker"
            );
            tokio::select! {_=notify.cancelled()=>break,_=tokio::time::sleep(backoff)=>{}}
        }
    });
    Worker::Runs { handle, stop }
}

/// Jobs are independently restartable. A worker panic is isolated from
/// HTTP and sibling processors. Draining cancels work before the DB closes.
///
/// On a host that calls the work itself, the jobs are in [`Passes`] instead.
pub struct Supervisor {
    workers: BTreeMap<String, Worker>,
    monitor: Monitor,
    background: Background,
    /// Cancelled when the tasks may begin.
    held: Option<CancellationToken>,
}
#[cfg(feature = "native")]
impl Default for Supervisor {
    fn default() -> Self {
        Self::on(Background::Program)
    }
}
impl Supervisor {
    pub fn on(background: Background) -> Self {
        Self {
            workers: BTreeMap::new(),
            monitor: Monitor::default(),
            background,
            held: None,
        }
    }
    /// Its tasks wait for [`Supervisor::release`].
    #[must_use]
    pub fn held(mut self) -> Self {
        self.held = Some(CancellationToken::new());
        self
    }
    pub fn release(&self) {
        let Some(held) = self.held.as_ref().filter(|held| !held.is_cancelled()) else {
            return;
        };
        held.cancel();
        for worker in self.workers.values() {
            match worker {
                #[cfg(feature = "native")]
                Worker::Runs { .. } => {}
                Worker::Passes(passes, gates) => passes.add(gates),
            }
        }
    }
    /// Its jobs show up in the monitor of another supervisor.
    #[must_use]
    pub fn reporting_to(mut self, monitor: Monitor) -> Self {
        self.monitor = monitor;
        self
    }
    pub fn monitor(&self) -> Monitor {
        self.monitor.clone()
    }
    pub fn start(&mut self, task: impl Task) -> Result<()> {
        self.mount(Arc::new(task))
    }
    pub fn mount(&mut self, task: Arc<dyn Task>) -> Result<()> {
        let name = task.name().to_owned();
        ensure!(
            !name.trim().is_empty() && !self.workers.contains_key(&name),
            "duplicate or empty task '{name}'"
        );
        let status = Arc::new(Mutex::new(TaskStatus::default()));
        let worker = match &self.background {
            #[cfg(feature = "native")]
            Background::Program => run(task, status.clone(), self.held.clone()),
            Background::Host(passes) => {
                let gates = Gate::all(&*task, &status);
                if self.held.as_ref().is_none_or(|held| held.is_cancelled()) {
                    passes.add(&gates);
                }
                Worker::Passes(passes.clone(), gates)
            }
        };
        self.monitor.states().insert(name.clone(), status);
        self.workers.insert(name, worker);
        Ok(())
    }
    pub fn status(&self) -> BTreeMap<String, TaskStatus> {
        self.monitor.status()
    }
    pub async fn remove(&mut self, name: &str, timeout: Duration) -> Result<()> {
        let Some(worker) = self.workers.remove(name) else {
            return Ok(());
        };
        worker.cancel();
        self.monitor.states().remove(name);
        let drained = match worker {
            #[cfg(feature = "native")]
            Worker::Runs { mut handle, .. } => {
                match ph_rt::time::timeout(timeout, &mut handle).await {
                    Ok(ended) => {
                        ended?;
                        true
                    }
                    Err(_) => {
                        handle.abort();
                        let _ = handle.await;
                        false
                    }
                }
            }
            Worker::Passes(passes, gates) => {
                passes.forget(&gates);
                let closing = gates.iter().map(|gate| Duty::close(&**gate));
                let closed = ph_rt::sendable(futures::future::join_all(closing));
                match ph_rt::time::timeout(timeout, closed).await {
                    Ok(ended) => {
                        ended.into_iter().collect::<Result<()>>()?;
                        true
                    }
                    Err(_) => {
                        gates.iter().for_each(|gate| gate.abort.cancel());
                        false
                    }
                }
            }
        };
        ensure!(drained, "worker {name} did not drain");
        Ok(())
    }
    pub async fn stop(&mut self, timeout: Duration) -> Result<()> {
        self.workers.values().for_each(Worker::cancel);
        let deadline = ph_rt::time::Instant::now() + timeout;
        let mut failed = vec![];
        while let Some(k) = self.workers.keys().next().cloned() {
            let remaining = deadline.saturating_duration_since(ph_rt::time::Instant::now());
            if self.remove(&k, remaining).await.is_err() {
                failed.push(k);
            }
        }
        ensure!(failed.is_empty(), "workers did not drain: {failed:?}");
        Ok(())
    }
}
impl Drop for Supervisor {
    fn drop(&mut self) {
        self.monitor
            .states()
            .retain(|name, _| !self.workers.contains_key(name));
        for worker in self.workers.values() {
            worker.cancel();
            worker.abort();
            match worker {
                #[cfg(feature = "native")]
                Worker::Runs { .. } => {}
                Worker::Passes(passes, gates) => passes.forget(gates),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_retry_waits_between_half_of_the_delay_and_all_of_it() {
        let waits: std::collections::BTreeSet<_> =
            (0..1000).map(|random| spread(400, random)).collect();
        assert_eq!(waits.first(), Some(&Duration::from_millis(200)));
        assert_eq!(waits.last(), Some(&Duration::from_millis(400)));
        assert_eq!(waits.len(), 201);
    }
}
