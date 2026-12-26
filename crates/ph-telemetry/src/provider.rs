//! Explicit, instance-scoped OTLP/HTTP providers. The batch exporters and
//! their blocking HTTP client are constructed and drained off the async host.
use crate::Options;
use anyhow::Result;
use opentelemetry::KeyValue;
use opentelemetry_otlp::{MetricExporter, Protocol, SpanExporter, WithExportConfig};
use opentelemetry_sdk::{
    Resource,
    metrics::{PeriodicReader, SdkMeterProvider},
    trace::{Sampler, SdkTracerProvider},
};
use std::time::Duration;

pub(super) struct Providers {
    pub metrics: SdkMeterProvider,
    pub traces: SdkTracerProvider,
    pub timeout: Duration,
}
impl Providers {
    pub fn new(options: &Options) -> Result<Self> {
        options.validate()?;
        let endpoint = options.endpoint.trim_end_matches('/');
        let timeout = Duration::from_millis(options.timeout_ms);
        let attributes = options.attributes.iter();
        let resource = Resource::builder_empty()
            .with_attributes(attributes.map(|(k, v)| KeyValue::new(k.clone(), v.clone())))
            .with_service_name(options.service_name.clone())
            .with_attribute(KeyValue::new("service.version", env!("CARGO_PKG_VERSION")))
            .build();
        let traces = options
            .traces_endpoint
            .clone()
            .unwrap_or_else(|| format!("{endpoint}/v1/traces"));
        ph_http::use_ring();
        let spans = SpanExporter::builder()
            .with_http()
            .with_protocol(Protocol::HttpBinary)
            .with_endpoint(traces)
            .with_timeout(timeout)
            .build()?;
        let mut metrics = SdkMeterProvider::builder().with_resource(resource.clone());
        if options.metrics {
            let exporter = MetricExporter::builder()
                .with_http()
                .with_protocol(Protocol::HttpBinary)
                .with_endpoint(format!("{endpoint}/v1/metrics"))
                .with_timeout(timeout)
                .build()?;
            let reader = PeriodicReader::builder(exporter)
                .with_interval(Duration::from_millis(options.interval_ms))
                .build();
            metrics = metrics.with_reader(reader);
        }
        let metrics = metrics.build();
        let traces = SdkTracerProvider::builder()
            .with_resource(resource)
            .with_sampler(Sampler::ParentBased(Box::new(Sampler::TraceIdRatioBased(
                options.sample_ratio,
            ))))
            .with_batch_exporter(spans)
            .build();
        Ok(Self {
            metrics,
            traces,
            timeout,
        })
    }
    pub fn close(&self) -> Result<()> {
        let timeout = self.timeout + Duration::from_secs(1);
        let a = self.traces.shutdown_with_timeout(timeout);
        let b = self.metrics.shutdown_with_timeout(timeout);
        a?;
        b?;
        Ok(())
    }
}
