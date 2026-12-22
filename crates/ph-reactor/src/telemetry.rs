//! Synchronous observation of *committed* lifecycle events. A subscriber
//! receives no payloads or credentials. It must enqueue its own network I/O.
use crate::{JobStatus, Reactor};
use std::time::Duration;

#[derive(Clone, Copy, Debug)]
#[non_exhaustive]
pub enum Observation<'a> {
    SignatureRefused {
        path: &'static str,
        code: &'static str,
        scheme: &'static str,
    },
    /// Temporary correlation handle only. Never use an ID as a metric label.
    Job {
        id: &'a str,
        status: JobStatus,
    },
    /// One attempt of a job.
    Executed {
        id: &'a str,
        /// The executor that ran it, from 0.
        worker: usize,
        duration: Duration,
        operations: usize,
        failed: bool,
    },
    Published {
        id: &'a str,
        duration: Duration,
        /// The time to announce the changes after the commit.
        emit: Duration,
        operations: usize,
    },
    DeadLetter {
        remote: &'a str,
    },
    Processor {
        name: &'a str,
        duration: Duration,
        operations: usize,
        success: bool,
        replay: bool,
    },
}
pub trait Observer: std::fmt::Debug + Send + Sync + 'static {
    fn record(&self, event: Observation<'_>);
}
impl Reactor {
    pub fn observe(&self, value: Observation<'_>) {
        if let Some(sink) = &self.0.config.observer
            && std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| sink.record(value)))
                .is_err()
        {
            tracing::error!("Reactor observer failed");
        }
    }
}
