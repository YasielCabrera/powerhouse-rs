//! The exporters of a program, with threads of their own.
use crate::{Options, Record, provider::Providers, record::Callers};
use anyhow::Result;
use opentelemetry::{metrics::MeterProvider, trace::TracerProvider};
use opentelemetry_sdk::trace::SdkTracer;
use ph_extensions::{Duties, Runner, Task, async_trait};
use ph_reactor::Observer;
use ph_rt::duty::{Budget, Duty, Next};
use ph_sync::SyncManager;
use ph_workflow::Engine;
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

#[derive(Clone)]
pub struct Telemetry {
    providers: Arc<Providers>,
    record: Arc<Record<SdkTracer>>,
    interval: Duration,
    /// False if this server sends traces only.
    metrics: bool,
    stopped: Arc<AtomicBool>,
}

impl Telemetry {
    pub async fn open(options: Options) -> Result<Self> {
        let interval = Duration::from_millis(options.interval_ms);
        let metrics = options.metrics;
        let callers = Callers::new(&options);
        let providers =
            Arc::new(tokio::task::spawn_blocking(move || Providers::new(&options)).await??);
        let tracer = providers.traces.tracer("powerhouse.reactor");
        let meter = |name| providers.metrics.meter(name);
        let record = Arc::new(Record::new(meter, tracer, callers));
        Ok(Self {
            providers,
            record,
            interval,
            metrics,
            stopped: Default::default(),
        })
    }
    pub fn observer(&self) -> Arc<dyn Observer> {
        self.record.clone()
    }
    pub fn record(&self) -> &Arc<Record<SdkTracer>> {
        &self.record
    }
    /// Reads the values that nobody reports before each export. None if this
    /// server sends traces only.
    pub fn sampler(
        &self,
        sync: SyncManager,
        runners: impl Fn() -> Vec<Runner> + Send + Sync + 'static,
        workflows: Option<Engine>,
    ) -> Option<impl Task> {
        if !self.metrics {
            return None;
        }
        self.record.attach_pool(sync.reactor());
        let changes = sync.reactor().growth().clone();
        let sampler = Sampler {
            telemetry: self.clone(),
            sync,
            runners,
            workflows,
        };
        Some(Duties::one(sampler, &changes))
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
        let (traces, metrics) = (self.providers.clone(), self.providers.clone());
        // At the same time, because each one can wait for a collector.
        let (traces, metrics) = tokio::try_join!(
            tokio::task::spawn_blocking(move || traces.close_traces()),
            tokio::task::spawn_blocking(move || metrics.close_metrics())
        )?;
        traces.and(metrics)
    }
}

struct Sampler<F> {
    telemetry: Telemetry,
    sync: SyncManager,
    runners: F,
    workflows: Option<Engine>,
}
#[async_trait]
impl<F: Fn() -> Vec<Runner> + Send + Sync + 'static> Duty for Sampler<F> {
    fn name(&self) -> &str {
        "switchboard.telemetry"
    }
    async fn pass(&self, budget: &Budget) -> Result<Next> {
        let runners = (self.runners)();
        let record = self.telemetry.record();
        record
            .sample(&self.sync, &runners, self.workflows.as_ref())
            .await?;
        budget.item();
        Ok(Next::after(self.telemetry.interval))
    }
}
