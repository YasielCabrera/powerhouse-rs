//! Explicit, instance-scoped OTLP/HTTP providers. The batch exporters and
//! their blocking HTTP client are constructed and drained off the async host.
use anyhow::{Result, ensure};
use opentelemetry::KeyValue;
use opentelemetry_otlp::{MetricExporter, Protocol, SpanExporter, WithExportConfig};
use opentelemetry_sdk::{
    Resource,
    metrics::{PeriodicReader, SdkMeterProvider},
    trace::{Sampler, SdkTracerProvider},
};
use serde::{Deserialize, Serialize};
use std::time::Duration;

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct Options {
    /// Collector base URL. Per-signal OTLP paths are appended here.
    pub endpoint: String,
    pub service_name: String,
    pub interval_ms: u64,
    pub timeout_ms: u64,
    pub sample_ratio: f64,
}
impl Default for Options {
    fn default() -> Self {
        Self {
            endpoint: "http://127.0.0.1:4318".into(),
            service_name: "powerhouse-rs".into(),
            interval_ms: 15000,
            timeout_ms: 3000,
            sample_ratio: 1.,
        }
    }
}
impl Options {
    pub fn validate(&self) -> Result<()> {
        let url = url::Url::parse(&self.endpoint)?;
        ensure!(
            matches!(url.scheme(), "http" | "https")
                && url.host().is_some()
                && url.query().is_none()
                && url.fragment().is_none()
                && url.username().is_empty()
                && url.password().is_none(),
            "use a collector base URL without credentials, query or fragment"
        );
        ensure!(
            (100..=3600000).contains(&self.interval_ms) && (100..=30000).contains(&self.timeout_ms),
            "invalid telemetry interval or timeout"
        );
        ensure!(
            (0.0..=1.0).contains(&self.sample_ratio),
            "trace sampling ratio must be from zero to one"
        );
        ensure!(
            !self.service_name.trim().is_empty() && self.service_name.len() <= 128,
            "invalid telemetry service name"
        );
        Ok(())
    }
}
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
        let resource = Resource::builder_empty()
            .with_service_name(options.service_name.clone())
            .with_attribute(KeyValue::new("service.version", env!("CARGO_PKG_VERSION")))
            .build();
        let metrics = MetricExporter::builder()
            .with_http()
            .with_protocol(Protocol::HttpBinary)
            .with_endpoint(format!("{endpoint}/v1/metrics"))
            .with_timeout(timeout)
            .build()?;
        let spans = SpanExporter::builder()
            .with_http()
            .with_protocol(Protocol::HttpBinary)
            .with_endpoint(format!("{endpoint}/v1/traces"))
            .with_timeout(timeout)
            .build()?;
        let reader = PeriodicReader::builder(metrics)
            .with_interval(Duration::from_millis(options.interval_ms))
            .build();
        let metrics = SdkMeterProvider::builder()
            .with_resource(resource.clone())
            .with_reader(reader)
            .build();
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
