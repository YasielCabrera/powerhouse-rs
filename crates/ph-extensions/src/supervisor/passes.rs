//! The work of the tasks on a host that sleeps between two requests.
use super::TaskStatus;
use crate::Task;
use anyhow::Result;
use ph_rt::duty::{Budget, CancellationToken, Changes, Duty, Next, Place};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

/// The duties that the host has to call now. All clones are the same.
#[derive(Clone, Default)]
pub struct Passes {
    gates: Arc<Mutex<Vec<Arc<Gate>>>>,
    changes: Changes,
}
impl Passes {
    fn gates(&self) -> MutexGuard<'_, Vec<Arc<Gate>>> {
        self.gates.lock().unwrap_or_else(PoisonError::into_inner)
    }
    pub fn duties(&self) -> Vec<Arc<dyn Duty>> {
        self.gates().iter().map(|gate| gate.clone() as _).collect()
    }
    /// Tells when a duty came or went. Ask for [`Passes::duties`] again then.
    /// The ones that stay are the same objects, with the same names.
    pub fn changes(&self) -> &Changes {
        &self.changes
    }
    pub(super) fn add(&self, new: &[Arc<Gate>]) {
        if !new.is_empty() {
            self.gates().extend(new.iter().cloned());
            self.changes.tell();
        }
    }
    pub(super) fn forget(&self, gone: &[Arc<Gate>]) {
        if !gone.is_empty() {
            let stays = |gate: &Arc<Gate>| !gone.iter().any(|other| Arc::ptr_eq(gate, other));
            self.gates().retain(stays);
            self.changes.tell();
        }
    }
}
/// A duty that somebody can take away while the host still has it. A pass that
/// comes later does nothing.
pub(super) struct Gate {
    duty: Arc<dyn Duty>,
    task: String,
    status: Arc<Mutex<TaskStatus>>,
    /// Cancelled when the work has to end. Work that outlives its pass, such
    /// as the run of a workflow, sees this too.
    pub stop: CancellationToken,
    /// Cancelled when nobody waits for a pass any more.
    pub abort: CancellationToken,
    /// Held by a pass. Whether the duty was closed.
    closed: tokio::sync::Mutex<bool>,
}
impl Gate {
    /// The duties of a task.
    pub fn all(task: &dyn Task, status: &Arc<Mutex<TaskStatus>>) -> Vec<Arc<Self>> {
        let gate = |duty| {
            Arc::new(Self {
                duty,
                task: task.name().to_owned(),
                status: status.clone(),
                stop: CancellationToken::new(),
                abort: CancellationToken::new(),
                closed: Default::default(),
            })
        };
        task.duties().into_iter().map(gate).collect()
    }
    fn status(&self, change: impl FnOnce(&mut TaskStatus)) {
        change(&mut self.status.lock().unwrap_or_else(PoisonError::into_inner));
    }
}
#[ph_rt::async_trait]
impl Duty for Gate {
    fn name(&self) -> &str {
        self.duty.name()
    }
    fn place(&self) -> Place {
        self.duty.place()
    }
    async fn pass(&self, budget: &Budget) -> Result<Next> {
        let closed = self.closed.lock().await;
        if *closed || self.stop.is_cancelled() {
            return Ok(Next::Change(None));
        }
        self.status(|status| {
            // Like a task that runs all the time: a new attempt follows only
            // after a failure.
            status.attempts += u64::from(!status.running);
            status.running = true;
        });
        let stop = self.stop.child_token();
        let host = budget.stop();
        if host.is_cancelled() {
            stop.cancel();
        }
        let budget = budget.ended_by(stop.clone());
        let pass = self.duty.pass(&budget);
        tokio::pin!(pass);
        let next = loop {
            tokio::select! {
                biased;
                () = self.abort.cancelled() => return Ok(Next::Change(None)),
                next = &mut pass => break next,
                () = host.cancelled(), if !stop.is_cancelled() => stop.cancel(),
            }
        };
        match next {
            Err(_) if self.stop.is_cancelled() => Ok(Next::Change(None)),
            Err(error) if !stop.is_cancelled() => {
                let reason = ph_wire::reason(&error);
                tracing::warn!(task = self.task, error = reason, "background work failed");
                self.status(|status| {
                    status.running = false;
                    status.failed(reason);
                });
                Err(error)
            }
            next => next,
        }
    }
    async fn woken(&self) {
        tokio::select! {
            () = self.duty.woken() => {}
            () = self.stop.cancelled() => std::future::pending().await,
        }
    }
    async fn settle(&self, stop: &CancellationToken) -> bool {
        let closed = self.closed.lock().await;
        if *closed {
            return false;
        }
        tokio::select! {
            biased;
            () = self.abort.cancelled() => false,
            // `close` waits for the rest.
            () = self.stop.cancelled() => false,
            more = self.duty.settle(stop) => more,
        }
    }
    fn idle(&self) {
        self.duty.idle();
    }
    /// Waits for a pass that runs.
    async fn close(&self) -> Result<()> {
        self.stop.cancel();
        let mut closed = self.closed.lock().await;
        if std::mem::replace(&mut *closed, true) {
            return Ok(());
        }
        self.duty.close().await
    }
}
