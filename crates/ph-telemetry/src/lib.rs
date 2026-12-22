//! Opt-in, per-instance OpenTelemetry for Reactor, Switchboard and native apps.
//! No process-global providers. A trace contains operation classes, timings
//! and counts. Document identifiers, actors, jobs and payloads never leave it.
mod errors;
mod metrics;
mod provider;
mod server;
use anyhow::Result;
pub use errors::{ErrorReports, Reporter};
use metrics::{Metrics, Workflows, consumer, ms, pool, truth};
use opentelemetry::{
    Context, KeyValue,
    metrics::MeterProvider,
    trace::{Span, Status, Tracer, TracerProvider},
};
use opentelemetry_sdk::trace::SdkTracer;
use ph_extensions::{CancellationToken, Runner, Task, async_trait};
use ph_reactor::{JobStatus, Observation, Observer, Reactor};
use ph_store::PoolObserver;
use ph_sync::{Role, SyncManager};
use ph_workflow::Engine;
pub use provider::Options;
use provider::Providers;
use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant, SystemTime},
};

struct Life {
    parent: Context,
    started: Instant,
    written: Option<Instant>,
}
struct Record {
    metrics: Metrics,
    workflows: Workflows,
    tracer: SdkTracer,
    jobs: Mutex<HashMap<String, Life>>,
}
impl std::fmt::Debug for Record {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ReactorTelemetry")
    }
}
impl Record {
    fn jobs(&self) -> std::sync::MutexGuard<'_, HashMap<String, Life>> {
        self.jobs.lock().unwrap_or_else(|e| e.into_inner())
    }
    fn span(
        &self,
        name: &'static str,
        parent: &Context,
        duration: Duration,
        count: usize,
        failed: bool,
    ) {
        let end = SystemTime::now();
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
impl PoolObserver for Record {
    fn acquired(&self, elapsed: Duration) {
        self.metrics.acquire.record(ms(elapsed), &pool())
    }
}
impl Observer for Record {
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
            Observation::Job { id, status } => match status {
                JobStatus::Pending => {
                    m.enqueued.add(1, &[]);
                    m.event("JOB_PENDING");
                    let mut jobs = self.jobs();
                    // Bounded correlation state. Recovery never fabricates a
                    // missing in-process duration for a pre-restart admission.
                    if jobs.len() >= 16384 {
                        jobs.retain(|_, j| j.started.elapsed() < Duration::from_secs(300))
                    }
                    if jobs.len() < 16384 {
                        jobs.insert(
                            id.to_owned(),
                            Life {
                                parent: Context::current(),
                                started: Instant::now(),
                                written: None,
                            },
                        );
                    }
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

#[derive(Clone)]
pub struct Telemetry {
    providers: Arc<Providers>,
    record: Arc<Record>,
    interval: Duration,
    stopped: Arc<AtomicBool>,
}

impl Telemetry {
    pub async fn open(options: Options) -> Result<Self> {
        let interval = Duration::from_millis(options.interval_ms);
        let providers =
            Arc::new(tokio::task::spawn_blocking(move || Providers::new(&options)).await??);
        let record = Arc::new(Record {
            metrics: Metrics::new(&providers.metrics.meter("@powerhousedao/reactor")),
            workflows: Workflows::new(&providers.metrics.meter("reactor-workflow")),
            tracer: providers.traces.tracer("powerhouse.reactor"),
            jobs: Default::default(),
        });
        Ok(Self {
            providers,
            record,
            interval,
            stopped: Default::default(),
        })
    }
    pub fn observer(&self) -> Arc<dyn Observer> {
        self.record.clone()
    }
    pub fn attach_pool(&self, reactor: &Reactor) {
        let observer: Arc<dyn PoolObserver> = self.record.clone();
        reactor.store().observe_pool(Arc::downgrade(&observer));
    }
    pub async fn sample(
        &self,
        reactor: &Reactor,
        runners: &[Runner],
        workflows: Option<&Engine>,
    ) -> Result<()> {
        if let Some(engine) = workflows {
            let counts = engine.counts().await?;
            let m = &self.record.workflows;
            m.in_flight.record(counts.in_flight as u64, &[]);
            m.waiting.record(counts.waiting as u64, &[]);
            m.suspended.record(counts.suspended as u64, &[]);
        }
        let m = &self.record.metrics;
        let store = reactor.store();
        if let Some(s) = store.pool_stats() {
            m.pool.record(s.size.into(), &pool());
            m.idle.record(s.idle as u64, &pool());
            m.waiting.record(s.waiting as u64, &pool());
        }
        let head = store.head().await?;
        let queue = reactor.queue_state().await?;
        m.depth.record(queue.total_pending as u64, &[]);
        m.active.record(queue.total_executing as u64, &[]);
        let written = self
            .record
            .jobs()
            .values()
            .filter(|j| j.written.is_some())
            .count();
        m.chain.record(written as u64, &[]);
        let remote_count = SyncManager::new(reactor.clone())
            .channels()
            .await?
            .iter()
            .filter(|c| c.role == Role::Request)
            .count();
        m.remotes.record(remote_count as u64, &[]);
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
    pub fn sampler(
        &self,
        reactor: Reactor,
        runners: impl Fn() -> Vec<Runner> + Send + Sync + 'static,
        workflows: Option<Engine>,
    ) -> impl Task {
        self.attach_pool(&reactor);
        Sampler {
            telemetry: self.clone(),
            reactor,
            runners,
            workflows,
        }
    }
    pub async fn flush(&self) -> Result<()> {
        let providers = self.providers.clone();
        tokio::task::spawn_blocking(move || {
            providers.traces.force_flush()?;
            providers.metrics.force_flush()?;
            Ok(())
        })
        .await?
    }
    pub async fn close(&self) -> Result<()> {
        if self.stopped.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        let providers = self.providers.clone();
        tokio::task::spawn_blocking(move || providers.close()).await?
    }
}

struct Sampler<F> {
    telemetry: Telemetry,
    reactor: Reactor,
    runners: F,
    workflows: Option<Engine>,
}
#[async_trait]
impl<F: Fn() -> Vec<Runner> + Send + Sync + 'static> Task for Sampler<F> {
    fn name(&self) -> &str {
        "switchboard.telemetry"
    }
    async fn run(&self, stop: CancellationToken) -> Result<()> {
        let mut interval = tokio::time::interval(self.telemetry.interval);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _=stop.cancelled()=>return Ok(()),
                _=interval.tick()=>self.telemetry.sample(&self.reactor, &(self.runners)(), self.workflows.as_ref()).await?
            }
        }
    }
}
