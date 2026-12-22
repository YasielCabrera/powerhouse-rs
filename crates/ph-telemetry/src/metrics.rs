use opentelemetry::{
    KeyValue,
    metrics::{Counter, Gauge, Histogram, Meter},
};
use std::time::Duration;

pub(super) fn ms(d: Duration) -> f64 {
    d.as_secs_f64() * 1000.
}

macro_rules! instruments{
    ($($field:ident:$ty:ty,$builder:ident,$name:literal,$unit:literal;)+)=>{
        pub(super) struct Metrics{
            $(pub $field:$ty,)+
        }
        impl Metrics{
            pub fn new(meter:&Meter)->Self{
                Self{$($field:meter.$builder($name).with_unit($unit).build(),)+}
            }
        }
    }
}
instruments! {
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
impl Metrics {
    pub(super) fn publish(&self, delay: Option<Duration>, elapsed: Duration, operations: usize) {
        // The Rust read model publishes in one transaction. The index stage
        // and full indexing interval therefore refer to the same work.
        let tag = [KeyValue::new("stage", "document")];
        self.index.record(ms(elapsed), &tag);
        self.indexing.record(ms(elapsed), &[]);
        self.stage.record(ms(elapsed), &tag);
        self.batch.record(operations as u64, &[]);
        if let Some(d) = delay {
            self.wait.record(ms(d.saturating_sub(elapsed)), &[]);
        }
    }
}
