//! Opt-in, per-instance OpenTelemetry for Reactor, Switchboard and native apps.
//! No process-global providers. A trace contains operation classes, timings
//! and counts. Document identifiers, actors, jobs and payloads never leave it.
mod metrics;
mod provider;
mod server;
use anyhow::Result;
use metrics::{Metrics, ms};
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
        self.metrics.acquire.record(ms(elapsed), &[])
    }
}
impl Observer for Record {
    fn record(&self, event: Observation<'_>) {
        let m = &self.metrics;
        match event {
            Observation::Event(kind) => m.events.add(1, &[KeyValue::new("event.type", kind)]),
            Observation::SignatureRefused { path, code } => m.refusals.add(
                1,
                &[KeyValue::new("path", path), KeyValue::new("code", code)],
            ),
            Observation::Job { id, status } => match status {
                JobStatus::Pending => {
                    m.enqueued.add(1, &[]);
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
                JobStatus::Running => m.dequeued.add(1, &[]),
                JobStatus::WriteReady => {
                    m.completed.add(1, &[]);
                    if let Some(job) = self.jobs().get_mut(id) {
                        job.written = Some(Instant::now())
                    }
                }
                JobStatus::Failed | JobStatus::ReadReady => {
                    let failed = status == JobStatus::Failed;
                    if failed {
                        m.failed.add(1, &[])
                    }
                    let job = self.jobs().remove(id);
                    if let Some(job) = job {
                        m.total.record(
                            ms(job.started.elapsed()),
                            &[KeyValue::new("success", !failed)],
                        )
                    }
                }
            },
            Observation::Executed {
                id,
                duration,
                operations,
                failed,
            } => {
                let tags = [KeyValue::new("success", !failed)];
                m.execution.record(ms(duration), &tags);
                m.processed.add(1, &tags);
                m.generated.add(operations as u64, &[]);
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
                operations,
            } => {
                let (parent, delay) = self
                    .jobs()
                    .get(id)
                    .map(|j| (j.parent.clone(), j.written.map(|t| t.elapsed())))
                    .unwrap_or_default();
                m.publish(delay, duration, operations);
                self.span(
                    "reactor.readmodel.index",
                    &parent,
                    duration,
                    operations,
                    false,
                )
            }
            Observation::DeadLetters(n) => m.dead_letters.add(n as u64, &[]),
            Observation::Processor {
                duration,
                operations,
                success,
                replay: true,
            } => {
                m.sweep.record(ms(duration), &[]);
                if success {
                    m.replayed.add(operations as u64, &[])
                } else {
                    m.failures.add(1, &[])
                }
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
            metrics: Metrics::new(&providers.metrics.meter("powerhouse.reactor")),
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
    pub async fn sample(&self, reactor: &Reactor, runners: &[Runner]) -> Result<()> {
        let m = &self.record.metrics;
        let store = reactor.store();
        if let Some(s) = store.pool_stats() {
            m.pool.record(s.size.into(), &[]);
            m.idle.record(s.idle as u64, &[]);
            m.waiting.record(s.waiting as u64, &[]);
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
        // The store allocates ordinals and advances the visible head in
        // the same fenced transaction. No reserved uncommitted ordinals
        // can create a hole. Consumer lag is a separate measurement.
        for r in runners {
            let n = r.checkpoint().await?.ordinal;
            m.consumer.record(
                head.saturating_sub(n),
                &[KeyValue::new("consumer", r.name().to_owned())],
            );
        }
        m.settled.record(head, &[]);
        m.lag.record(0, &[]);
        Ok(())
    }
    pub fn sampler(
        &self,
        reactor: Reactor,
        runners: impl Fn() -> Vec<Runner> + Send + Sync + 'static,
    ) -> impl Task {
        self.attach_pool(&reactor);
        Sampler {
            telemetry: self.clone(),
            reactor,
            runners,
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
                _=interval.tick()=>self.telemetry.sample(&self.reactor,&(self.runners)()).await?
            }
        }
    }
}
