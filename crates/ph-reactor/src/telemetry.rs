//! Synchronous observation of *committed* lifecycle events. A subscriber
//! receives no payloads or credentials. It must enqueue its own network I/O.
use crate::{JobStatus, Reactor};
use std::{sync::Arc, time::Duration};

#[derive(Clone, Copy, Debug)]
#[non_exhaustive]
pub enum Observation<'a> {
    SignatureRefused {
        path: &'static str,
        code: &'static str,
        scheme: &'static str,
    },
    /// The caller of this job waits while it runs. The other reports about it
    /// follow when the store has it.
    Begun {
        id: &'a str,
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
        /// The name of the remote here, or `client` for a channel that a client
        /// opened.
        remote: &'a str,
    },
    Processor {
        name: &'a str,
        duration: Duration,
        operations: usize,
        success: bool,
        replay: bool,
    },
    /// One leg of a workflow run ended or paused.
    WorkflowRun {
        status: &'static str,
        trigger: &'a str,
        duration: Duration,
    },
    /// One attempt of a workflow step.
    WorkflowStep {
        piece: &'a str,
        succeeded: bool,
        duration: Duration,
    },
    WorkflowPhase {
        phase: &'static str,
        duration: Duration,
    },
    Failure(Failure<'a>),
}
/// A failure that an operator should look at. The names come from schemas,
/// packages and settings, never from a request or a document. The text of the
/// error is only in the log, because it can have both.
#[derive(Clone, Copy, Debug)]
#[non_exhaustive]
pub enum Failure<'a> {
    /// A resolver failed with an error that is not for its client.
    Resolver {
        graph: &'a str,
        package: Option<&'a str>,
        parent: &'a str,
        field: &'a str,
    },
    /// An HTTP route of a package failed.
    Route { package: &'a str },
    /// A process of package code ended although nobody stopped it.
    Worker { package: &'a str, part: &'a str },
}
pub trait Observer: std::fmt::Debug + Send + Sync + 'static {
    fn record(&self, event: Observation<'_>);
}
/// Several observers of one Reactor.
impl Observer for Vec<Arc<dyn Observer>> {
    fn record(&self, event: Observation<'_>) {
        for observer in self {
            notify(observer.as_ref(), event);
        }
    }
}
/// An observer that panics must not stop the work that it observes.
pub fn notify(observer: &dyn Observer, event: Observation<'_>) {
    let record = std::panic::AssertUnwindSafe(|| observer.record(event));
    if std::panic::catch_unwind(record).is_err() {
        tracing::error!("Reactor observer failed");
    }
}
impl Reactor {
    pub fn observe(&self, value: Observation<'_>) {
        if let Some(observer) = &self.0.config.observer {
            notify(observer.as_ref(), value);
        }
    }
}
