//! Synchronous observation of *committed* lifecycle events. A subscriber
//! receives no payloads or credentials. It must enqueue its own network I/O.
use crate::{JobStatus, Reactor};
use std::time::Duration;

#[derive(Clone, Copy, Debug)]
#[non_exhaustive]
pub enum Observation<'a> {
    Event(&'static str),
    SignatureRefused {
        path: &'static str,
        code: &'static str,
    },
    /// Temporary correlation handle only. Never use an ID as a metric label.
    Job {
        id: &'a str,
        status: JobStatus,
    },
    Executed {
        id: &'a str,
        duration: Duration,
        operations: usize,
        failed: bool,
    },
    Published {
        id: &'a str,
        duration: Duration,
        operations: usize,
    },
    DeadLetters(usize),
    Processor {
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
