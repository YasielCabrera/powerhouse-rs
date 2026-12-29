//! The metrics and traces of one Reactor and its server. An exporter gives the
//! instruments and the tracer.
use crate::{
    Options,
    metrics::{Metrics, Workflows, consumer, ms, pool, truth},
};
use anyhow::Result;
use opentelemetry::{
    Context, KeyValue,
    metrics::Meter,
    trace::{Span, Status, Tracer},
};
use ph_extensions::Runner;
use ph_reactor::{JobStatus, Observation, Observer, Reactor};
use ph_rt::time::Instant;
use ph_store::PoolObserver;
use ph_sync::SyncManager;
use ph_workflow::Engine;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

/// What an exporter needs of its tracer.
pub trait Traces: Tracer<Span: Span + Send + Sync + 'static> + Send + Sync + 'static {}
impl<T: Tracer<Span: Span + Send + Sync + 'static> + Send + Sync + 'static> Traces for T {}

struct Life {
    parent: Context,
    started: Instant,
    written: Option<Instant>,
}
/// Which requests of a caller with a trace are recorded.
pub(crate) struct Callers {
    ratio: f64,
    trusted: bool,
}
impl Callers {
    pub(crate) fn new(options: &Options) -> Self {
        Self {
            ratio: options.sample_ratio,
            trusted: options.trust_callers,
        }
    }
    /// `wanted` is the flag of the caller. The caller also chose the ID of the
    /// trace, so a random number decides and not the ID.
    pub(crate) fn samples(&self, wanted: bool) -> bool {
        if self.trusted {
            return wanted;
        }
        let mut bytes = [0; 8];
        getrandom::getrandom(&mut bytes).is_ok() && takes(u64::from_be_bytes(bytes), self.ratio)
    }
}
/// Whether a random number is in this part of all numbers.
pub(crate) fn takes(number: u64, ratio: f64) -> bool {
    ratio >= 1. || (number >> 1) < (ratio * (1u64 << 63) as f64) as u64
}

/// Turns the observations of a Reactor into metrics and spans.
pub struct Record<T> {
    pub(crate) metrics: Metrics,
    workflows: Workflows,
    pub(crate) tracer: T,
    pub(crate) callers: Callers,
    jobs: Mutex<HashMap<String, Life>>,
}
impl<T> std::fmt::Debug for Record<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ReactorTelemetry")
    }
}
impl<T: Traces> Record<T> {
    /// `meter` gives the instruments of a library with this name.
    pub(crate) fn new(meter: impl Fn(&'static str) -> Meter, tracer: T, callers: Callers) -> Self {
        Self {
            metrics: Metrics::new(&meter("@powerhousedao/reactor")),
            workflows: Workflows::new(&meter("reactor-workflow")),
            tracer,
            callers,
            jobs: Default::default(),
        }
    }
    fn jobs(&self) -> std::sync::MutexGuard<'_, HashMap<String, Life>> {
        self.jobs.lock().unwrap_or_else(|e| e.into_inner())
    }
    /// The first report of a job has its start and the request that caused it.
    fn begin(&self, id: &str) {
        let mut jobs = self.jobs();
        // Bounded correlation state. Recovery never fabricates a missing
        // in-process duration for a pre-restart admission.
        if jobs.len() >= 16384 {
            jobs.retain(|_, j| j.started.elapsed() < Duration::from_secs(300))
        }
        if jobs.len() < 16384 {
            jobs.entry(id.to_owned()).or_insert_with(|| Life {
                parent: Context::current(),
                started: Instant::now(),
                written: None,
            });
        }
    }
    fn span(
        &self,
        name: &'static str,
        parent: &Context,
        duration: Duration,
        count: usize,
        failed: bool,
    ) {
        // The clock of `std` panics in WebAssembly.
        let end = opentelemetry::time::now();
        let mut span = self
            .tracer
            .span_builder(name)
            .with_start_time(end.checked_sub(duration).unwrap_or(end))
            .with_attributes([KeyValue::new("reactor.operations", count as i64)])
            .start_with_context(&self.tracer, parent);
        if failed {
            span.set_status(Status::error("job failed"))
        }
        span.end_with_timestamp(end);
    }
}
impl<T: Traces> PoolObserver for Record<T> {
    fn acquired(&self, elapsed: Duration) {
        self.metrics.acquire.record(ms(elapsed), &pool())
    }
}
impl<T: Traces> Observer for Record<T> {
    fn record(&self, event: Observation<'_>) {
        let m = &self.metrics;
        match event {
            Observation::SignatureRefused { path, code, scheme } => {
                let labels = [
                    KeyValue::new("scheme", scheme),
                    KeyValue::new("path", path),
                    KeyValue::new("code", code),
                ];
                m.refusals.add(1, &labels);
                m.event("SIGNATURE_REFUSED");
            }
            Observation::Begun { id } => self.begin(id),
            Observation::Job { id, status } => match status {
                JobStatus::Pending => {
                    m.enqueued.add(1, &[]);
                    m.event("JOB_PENDING");
                    self.begin(id);
                }
                JobStatus::Running => {
                    m.dequeued.add(1, &[]);
                    m.event("JOB_RUNNING");
                }
                JobStatus::WriteReady => {
                    m.event("JOB_WRITE_READY");
                    if let Some(job) = self.jobs().get_mut(id) {
                        job.written = Some(Instant::now())
                    }
                }
                JobStatus::Failed | JobStatus::ReadReady => {
                    let failed = status == JobStatus::Failed;
                    let job = self.jobs().remove(id);
                    let success = [KeyValue::new("job.success", truth(!failed))];
                    if let Some(job) = &job {
                        m.total.record(ms(job.started.elapsed()), &success);
                    }
                    if failed {
                        m.failed.add(1, &[]);
                        m.event("JOB_FAILED");
                    } else {
                        if let Some(written) = job.and_then(|job| job.written) {
                            m.index.record(ms(written.elapsed()), &[]);
                        }
                        m.completed.add(1, &[]);
                        m.event("JOB_READ_READY");
                    }
                }
            },
            Observation::Executed {
                id,
                worker,
                duration,
                operations,
                failed,
            } => {
                let tags = [
                    KeyValue::new("job.success", truth(!failed)),
                    KeyValue::new("worker.id", format!("in-process-{worker}")),
                ];
                m.execution.record(ms(duration), &tags);
                m.processed.add(1, &tags);
                if failed {
                    m.event("EXECUTOR_JOB_FAILED");
                } else {
                    m.generated.add(operations as u64, &[]);
                    m.event("EXECUTOR_JOB_COMPLETED");
                }
                let parent = self
                    .jobs()
                    .get(id)
                    .map(|j| j.parent.clone())
                    .unwrap_or_default();
                self.span(
                    "reactor.executor.job",
                    &parent,
                    duration,
                    operations,
                    failed,
                )
            }
            Observation::Published {
                id,
                duration,
                emit,
                operations,
            } => {
                let (parent, delay) = self
                    .jobs()
                    .get(id)
                    .map(|j| (j.parent.clone(), j.written.map(|t| t.elapsed())))
                    .unwrap_or_default();
                m.published(delay, duration, emit, operations);
                self.span(
                    "reactor.readmodel.index",
                    &parent,
                    duration,
                    operations,
                    false,
                )
            }
            Observation::DeadLetter { remote } => {
                let remote = KeyValue::new("remote.name", remote.to_owned());
                m.dead_letters.add(1, &[remote]);
                m.event("DEAD_LETTER_ADDED");
            }
            // A processor also looks for operations when there are none.
            Observation::Processor {
                operations: 0,
                success: true,
                ..
            } => {}
            Observation::Processor {
                name,
                duration,
                operations,
                success,
                replay,
            } => {
                if replay {
                    m.swept(name, duration, operations, success)
                } else {
                    m.processed(duration, success)
                }
            }
            Observation::WorkflowRun {
                status,
                trigger,
                duration,
            } => {
                // The other part of a piece trigger is the name of a package.
                let kind = trigger.split(':').next().unwrap_or_default().to_owned();
                let tags = [
                    KeyValue::new("run.status", status),
                    KeyValue::new("trigger.kind", kind),
                ];
                self.workflows.runs.add(1, &tags);
                self.workflows.run.record(ms(duration), &tags);
            }
            Observation::WorkflowStep {
                piece,
                succeeded,
                duration,
            } => {
                let status = if succeeded { "SUCCEEDED" } else { "FAILED" };
                let tags = [
                    KeyValue::new("piece.name", piece.to_owned()),
                    KeyValue::new("step.status", status),
                ];
                self.workflows.step.record(ms(duration), &tags);
            }
            Observation::WorkflowPhase { phase, duration } => {
                let tags = [KeyValue::new("phase", phase)];
                self.workflows.phase.record(ms(duration), &tags);
            }
            _ => {}
        }
    }
}
impl<T: Traces> Record<T> {
    /// Observe the connections of this store.
    pub fn attach_pool(self: &Arc<Self>, reactor: &Reactor) {
        let observer: Arc<dyn PoolObserver> = self.clone();
        reactor.store().observe_pool(Arc::downgrade(&observer));
    }
    /// Read the values that nobody reports. `sync` has to be the one that the
    /// server works with, because it counts the remotes in memory.
    pub async fn sample(
        &self,
        sync: &SyncManager,
        runners: &[Runner],
        workflows: Option<&Engine>,
    ) -> Result<()> {
        if let Some(engine) = workflows {
            let counts = engine.counts().await?;
            let m = &self.workflows;
            m.in_flight.record(counts.in_flight as u64, &[]);
            m.waiting.record(counts.waiting as u64, &[]);
            m.suspended.record(counts.suspended as u64, &[]);
        }
        let m = &self.metrics;
        let reactor = sync.reactor();
        let store = reactor.store();
        if let Some(s) = store.pool_stats() {
            m.pool.record(s.size.into(), &pool());
            m.idle.record(s.idle as u64, &pool());
            m.waiting.record(s.waiting as u64, &pool());
        }
        let head = store.head().await?;
        let queue = reactor.queue_page(0).await?;
        m.depth.record(queue.total_pending as u64, &[]);
        m.active.record(queue.total_executing as u64, &[]);
        let written = self.jobs().values().filter(|j| j.written.is_some()).count();
        m.chain.record(written as u64, &[]);
        let remotes = sync.totals().await?.remotes;
        m.remotes.record(remotes as u64, &[]);
        m.head.record(head, &[]);
        // The store advances its head in the transaction of a write, so only
        // operations that no reader sees yet are between it and this ordinal.
        let settled = reactor.settled_through(head).await?;
        for r in runners {
            let lag = settled.saturating_sub(r.lowest().await?);
            m.consumer.record(lag, &consumer(r.name()));
        }
        m.settled.record(settled, &[]);
        m.lag.record(head - settled, &[]);
        Ok(())
    }
}
