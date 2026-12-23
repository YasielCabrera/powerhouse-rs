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
use std::{collections::BTreeMap, time::Duration};

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct Options {
    /// Collector base URL. Per-signal OTLP paths are appended here.
    pub endpoint: String,
    /// The full URL for traces, if they go to another collector.
    pub traces_endpoint: Option<String>,
    /// False sends traces only.
    pub metrics: bool,
    /// The name of this server in the exported data.
    pub service_name: String,
    /// The time between two exports of metrics.
    pub interval_ms: u64,
    /// The time for one export.
    pub timeout_ms: u64,
    /// The part of the traces to send, from 0 to 1.
    pub sample_ratio: f64,
    /// Describe this server in all exported data, such as `tenant.id`.
    pub attributes: BTreeMap<String, String>,
}
impl Default for Options {
    fn default() -> Self {
        Self {
            endpoint: "http://127.0.0.1:4318".into(),
            traces_endpoint: None,
            metrics: true,
            service_name: "powerhouse-rs".into(),
            interval_ms: 15000,
            timeout_ms: 3000,
            sample_ratio: 1.,
            attributes: Default::default(),
        }
    }
}
impl Options {
    pub fn validate(&self) -> Result<()> {
        for endpoint in std::iter::once(&self.endpoint).chain(&self.traces_endpoint) {
            let url = url::Url::parse(endpoint)?;
            ensure!(
                matches!(url.scheme(), "http" | "https")
                    && url.host().is_some()
                    && url.query().is_none()
                    && url.fragment().is_none()
                    && url.username().is_empty()
                    && url.password().is_none(),
                "use a collector URL without credentials, query or fragment"
            );
        }
        ensure!(
            self.attributes.len() <= 64
                && self
                    .attributes
                    .iter()
                    .all(|(k, v)| (1..=128).contains(&k.len()) && v.len() <= 1024),
            "telemetry has too many attributes, or one is too long"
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
