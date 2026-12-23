use crate::{CancellationToken, Task};
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::task::JoinHandle;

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
struct Worker {
    handle: JoinHandle<()>,
    stop: CancellationToken,
}

type States = BTreeMap<String, Arc<Mutex<TaskStatus>>>;
/// Read-only task status without handles or the ability to cancel workers.
#[derive(Default, Clone)]
pub struct Monitor(Arc<Mutex<States>>);
impl Monitor {
    pub fn status(&self) -> BTreeMap<String, TaskStatus> {
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .filter_map(|(k, v)| Some((k.clone(), v.lock().ok()?.clone())))
            .collect()
    }
}

fn message(panic: &(dyn std::any::Any + Send)) -> String {
    let text = panic.downcast_ref::<&str>().copied();
    let text = text.or_else(|| panic.downcast_ref::<String>().map(String::as_str));
    ph_wire::redact(text.unwrap_or("no message"))
}

/// A delay between half of `millis` and all of it, as in TypeScript. Peers that
/// lost the same server do not come back to it together.
fn spread(millis: u64, random: u128) -> Duration {
    let half = millis / 2;
    Duration::from_millis(half + (random % u128::from(millis - half + 1)) as u64)
}

/// Jobs are independently restartable. A worker panic is isolated from
/// HTTP and sibling processors. Draining cancels work before the DB closes.
#[derive(Default)]
pub struct Supervisor {
    workers: BTreeMap<String, Worker>,
    monitor: Monitor,
}
impl Supervisor {
    /// Jobs that show up in the monitor of another supervisor.
    pub fn reporting_to(monitor: Monitor) -> Self {
        Self {
            workers: BTreeMap::new(),
            monitor,
        }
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
        let stop = CancellationToken::new();
        let notify = stop.clone();
        let status = Arc::new(Mutex::new(TaskStatus::default()));
        let view = status.clone();
        let handle = tokio::spawn(async move {
            let mut failures = 0_u32;
            while !notify.is_cancelled() {
                if let Ok(mut v) = view.lock() {
                    v.running = true;
                    v.attempts += 1;
                }
                let started = tokio::time::Instant::now();
                let result = futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(
                    task.run(notify.clone()),
                ))
                .await;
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
                    v.failures += 1;
                    v.last_failure = Some(error.clone());
                    v.last_failure_at = ph_wire::parse_millis(&ph_wire::timestamp()).ok();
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
        self.monitor
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(name.clone(), status);
        self.workers.insert(name, Worker { handle, stop });
        Ok(())
    }
    pub fn status(&self) -> BTreeMap<String, TaskStatus> {
        self.monitor.status()
    }
    pub async fn remove(&mut self, name: &str, timeout: Duration) -> Result<()> {
        let Some(mut w) = self.workers.remove(name) else {
            return Ok(());
        };
        w.stop.cancel();
        self.monitor
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(name);
        match tokio::time::timeout(timeout, &mut w.handle).await {
            Ok(res) => {
                res?;
                Ok(())
            }
            Err(_) => {
                w.handle.abort();
                let _ = w.handle.await;
                anyhow::bail!("worker {name} did not drain")
            }
        }
    }
    pub async fn stop(&mut self, timeout: Duration) -> Result<()> {
        for w in self.workers.values() {
            w.stop.cancel();
        }
        let deadline = tokio::time::Instant::now() + timeout;
        let mut failed = vec![];
        while let Some(k) = self.workers.keys().next().cloned() {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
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
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|name, _| !self.workers.contains_key(name));
        for worker in self.workers.values() {
            worker.stop.cancel();
            worker.handle.abort();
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
