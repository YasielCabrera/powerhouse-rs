use opentelemetry::{
    KeyValue,
    metrics::{Counter, Gauge, Histogram, Meter},
};
use std::time::Duration;

pub(super) fn ms(d: Duration) -> f64 {
    d.as_secs_f64() * 1000.
}

macro_rules! instruments{
    ($set:ident;$($field:ident:$ty:ty,$builder:ident,$name:literal,$unit:literal;)+)=>{
        pub(super) struct $set{
            $(pub $field:$ty,)+
        }
        impl $set{
            pub fn new(meter:&Meter)->Self{
                Self{$($field:meter.$builder($name).with_unit($unit).build(),)+}
            }
        }
    }
}
instruments! {
    Metrics;
    enqueued:Counter<u64>,u64_counter,"reactor.queue.jobs.enqueued","{job}";
    dequeued:Counter<u64>,u64_counter,"reactor.queue.jobs.dequeued","{job}";
    completed:Counter<u64>,u64_counter,"reactor.queue.jobs.completed","{job}";
    failed:Counter<u64>,u64_counter,"reactor.queue.jobs.failed","{job}";
    depth:Gauge<u64>,u64_gauge,"reactor.queue.depth","{job}";
    execution:Histogram<f64>,f64_histogram,"reactor.executor.job.duration","ms";
    active:Gauge<u64>,u64_gauge,"reactor.executor.active_jobs","{job}";
    processed:Counter<u64>,u64_counter,"reactor.executor.processed","{job}";
    generated:Counter<u64>,u64_counter,"reactor.executor.operations_generated","{operation}";
    total:Histogram<f64>,f64_histogram,"reactor.job.total.duration","ms";
    index:Histogram<f64>,f64_histogram,"reactor.readmodel.index.duration","ms";
    chain:Gauge<u64>,u64_gauge,"reactor.readmodel.coordinator.chain_depth","{chain}";
    stage:Histogram<f64>,f64_histogram,"reactor.readmodel.coordinator.stage.duration","ms";
    indexing:Histogram<f64>,f64_histogram,"reactor.readmodel.indexing.duration","ms";
    batch:Histogram<u64>,u64_histogram,"reactor.readmodel.coordinator.batch.size","{operation}";
    wait:Histogram<f64>,f64_histogram,"reactor.readmodel.coordinator.chain.wait_duration","ms";
    acquire:Histogram<f64>,f64_histogram,"reactor.db.pool.acquire.wait_duration","ms";
    pool:Gauge<u64>,u64_gauge,"reactor.db.pool.size","{connection}";
    idle:Gauge<u64>,u64_gauge,"reactor.db.pool.idle","{connection}";
    waiting:Gauge<u64>,u64_gauge,"reactor.db.pool.waiting","{request}";
    events:Counter<u64>,u64_counter,"reactor.eventbus.events.emitted","{event}";
    remotes:Gauge<u64>,u64_gauge,"reactor.sync.remotes","{remote}";
    dead_letters:Counter<u64>,u64_counter,"reactor.sync.dead_letters.added","{operation}";
    head:Gauge<u64>,u64_gauge,"reactor.catchup.sequence_head","{ordinal}";
    settled:Gauge<u64>,u64_gauge,"reactor.catchup.settled_through","{ordinal}";
    lag:Gauge<u64>,u64_gauge,"reactor.catchup.settle_lag","{ordinal}";
    consumer:Gauge<u64>,u64_gauge,"reactor.catchup.consumer_lag","{ordinal}";
    sweep:Histogram<f64>,f64_histogram,"reactor.catchup.sweep.duration","ms";
    replayed:Counter<u64>,u64_counter,"reactor.catchup.sweep.replayed","{operation}";
    failures:Counter<u64>,u64_counter,"reactor.catchup.sweep.failures","{sweep}";
    refusals:Counter<u64>,u64_counter,"reactor.signature.refusals","{operation}";
    request:Histogram<f64>,f64_histogram,"http.server.request.duration","s";
}
instruments! {
    Workflows;
    runs:Counter<u64>,u64_counter,"workflow.runs","{run}";
    run:Histogram<f64>,f64_histogram,"workflow.run.duration","ms";
    step:Histogram<f64>,f64_histogram,"workflow.step.duration","ms";
    phase:Histogram<f64>,f64_histogram,"workflow.phase.duration","ms";
    in_flight:Gauge<u64>,u64_gauge,"workflow.runs.in_flight","{run}";
    waiting:Gauge<u64>,u64_gauge,"workflow.runs.waiting","{run}";
    suspended:Gauge<u64>,u64_gauge,"workflow.runs.suspended","{run}";
}

/// The label names and values are those of the TypeScript package
/// `opentelemetry-instrumentation-reactor`, so that its dashboards work.
pub(super) fn truth(value: bool) -> &'static str {
    if value { "true" } else { "false" }
}
/// The connections of the server. TypeScript hosts choose this name.
pub(super) fn pool() -> [KeyValue; 1] {
    [KeyValue::new("pool", "host")]
}

impl Metrics {
    pub(super) fn event(&self, kind: &'static str) {
        self.events.add(1, &[KeyValue::new("event.type", kind)]);
    }
    fn stage(&self, stage: &'static str, elapsed: Duration) {
        self.stage
            .record(ms(elapsed), &[KeyValue::new("stage", stage)]);
    }
    fn indexed(&self, name: &'static str, stage: &'static str, elapsed: Duration, success: bool) {
        self.stage(stage, elapsed);
        let labels = [
            KeyValue::new("read_model.name", name),
            KeyValue::new("stage", stage),
            KeyValue::new("indexing.success", truth(success)),
        ];
        self.indexing.record(ms(elapsed), &labels);
        self.event("READMODEL_INDEXED");
    }
    /// The documents and their links are one read model here.
    pub(super) fn published(
        &self,
        delay: Option<Duration>,
        elapsed: Duration,
        emit: Duration,
        operations: usize,
    ) {
        self.indexed("document-view", "pre_ready", elapsed, true);
        self.stage("emit", emit);
        self.batch.record(operations as u64, &[]);
        if let Some(delay) = delay {
            let wait = delay.saturating_sub(elapsed + emit);
            self.wait.record(ms(wait), &[]);
        }
        self.event("READMODEL_BATCH_COMPLETED");
    }
    /// A processor got new operations.
    pub(super) fn processed(&self, elapsed: Duration, success: bool) {
        self.indexed("processor-manager", "post_ready", elapsed, success);
    }
    /// A processor caught up with operations that it had missed.
    pub(super) fn swept(&self, name: &str, elapsed: Duration, operations: usize, success: bool) {
        let labels = consumer(name);
        self.sweep.record(ms(elapsed), &labels);
        if operations > 0 {
            self.replayed.add(operations as u64, &labels);
        }
        if !success {
            self.failures.add(1, &labels);
        }
        self.event("CATCHUP_SWEPT");
    }
}
pub(super) fn consumer(name: &str) -> [KeyValue; 2] {
    [
        KeyValue::new("consumer", name.to_owned()),
        KeyValue::new("thread", "host"),
    ]
}
