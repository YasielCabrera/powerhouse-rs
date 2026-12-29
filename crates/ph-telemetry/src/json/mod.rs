//! The exporters of a host without threads: OTLP and the Sentry protocol as
//! JSON over [`ph_http::Client`]. Nothing here has a timer. The host calls
//! `send` when it is awake, and `has_news` says whether that is of use.
//!
//! The metrics have delta temporality: each export has only what happened since
//! the export before it. A host that often starts again has no total to give.
mod errors;
mod metrics;
#[cfg(test)]
mod tests;
mod traces;
use crate::{Options, Record, record::Callers};
use anyhow::Result;
pub use errors::Reporter;
use metrics::Metrics;
use opentelemetry::{Array, KeyValue, Value, metrics::Meter};
use ph_http::{Client, Request, StatusCode, Url};
use ph_reactor::Observer;
use ph_sync::SyncManager;
use ph_workflow::Engine;
use serde_json::{Value as Json, json};
use std::{
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, SystemTime},
};
use traces::Spans;

/// The most spans in one request, as in the libraries of OpenTelemetry.
const SPANS: usize = 512;

/// Sends the metrics and traces of one server to an OpenTelemetry collector.
pub struct Exporter {
    record: Arc<Record<traces::Tracer>>,
    metrics: Metrics,
    spans: Arc<Spans>,
    client: Arc<dyn Client>,
    traces_to: Url,
    /// Absent if this server sends traces only.
    metrics_to: Option<Url>,
    /// Describes this server in each request.
    resource: Json,
    /// The time between two exports.
    pub interval: Duration,
    trouble: Trouble,
}
impl std::fmt::Debug for Exporter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Exporter")
    }
}
impl Exporter {
    pub fn open(options: &Options) -> Result<Self> {
        options.validate()?;
        let base = options.endpoint.trim_end_matches('/');
        let traces_to = match &options.traces_endpoint {
            Some(address) => address.parse()?,
            None => format!("{base}/v1/traces").parse()?,
        };
        let metrics_to = options
            .metrics
            .then(|| format!("{base}/v1/metrics").parse());
        let given = options.attributes.iter();
        let mut resource: Vec<_> = given
            .filter(|(name, _)| !matches!(name.as_str(), "service.name" | "service.version"))
            .map(|(name, value)| KeyValue::new(name.clone(), value.clone()))
            .collect();
        resource.push(KeyValue::new("service.name", options.service_name.clone()));
        resource.push(KeyValue::new("service.version", env!("CARGO_PKG_VERSION")));
        let metrics = Metrics::default();
        let spans = Arc::new(Spans::default());
        let tracer = traces::Tracer::new(spans.clone(), options.sample_ratio);
        let meter = |name| match options.metrics {
            true => metrics.meter(name),
            false => metrics::nothing(),
        };
        let timeout = Duration::from_millis(options.timeout_ms);
        Ok(Self {
            record: Arc::new(Record::new(meter, tracer, Callers::new(options))),
            client: ph_http::open(ph_http::Options::within(timeout))?,
            traces_to,
            metrics_to: metrics_to.transpose()?,
            resource: json!({ "attributes": attributes(&resource) }),
            interval: Duration::from_millis(options.interval_ms),
            trouble: Trouble::new("the telemetry"),
            metrics,
            spans,
        })
    }
    pub fn observer(&self) -> Arc<dyn Observer> {
        self.record.clone()
    }
    pub fn record(&self) -> &Arc<Record<traces::Tracer>> {
        &self.record
    }
    /// The instruments of the host with this name.
    pub fn meter(&self, name: &'static str) -> Meter {
        match self.metrics_to {
            Some(_) => self.metrics.meter(name),
            None => metrics::nothing(),
        }
    }
    /// Whether something happened since the last `send`. The value of a gauge
    /// is no news, because `send` itself can change one.
    pub fn has_news(&self) -> bool {
        self.metrics.has_news() || self.spans.has_news()
    }
    /// Send what there is. A collector that does not answer costs nothing but a
    /// warning: the data waits for the next call, up to a limit.
    pub async fn send(&self, sync: &SyncManager, workflows: Option<&Engine>) {
        if self.metrics_to.is_some()
            && let Err(error) = self.record.sample(sync, &[], workflows).await
        {
            tracing::warn!("some values of the telemetry are missing: {error:#}");
        }
        self.export().await;
    }
    async fn export(&self) {
        let mut spans = self.spans.take();
        while !spans.is_empty() {
            let rest = spans.split_off(spans.len().min(SPANS));
            let body = json!({ "resourceSpans": [{
                "resource": self.resource,
                "scopeSpans": [{
                    "scope": { "name": traces::SCOPE },
                    "spans": spans.iter().map(traces::Data::json).collect::<Vec<_>>(),
                }],
            }] });
            if self.post(&self.traces_to, &body).await == Outcome::Later {
                spans.extend(rest);
                self.spans.give_back(spans);
                break;
            }
            spans = rest;
        }
        let Some(to) = &self.metrics_to else {
            return;
        };
        let Some(batch) = self.metrics.take() else {
            return;
        };
        let body = json!({ "resourceMetrics": [{
            "resource": self.resource,
            "scopeMetrics": batch.json(opentelemetry::time::now()),
        }] });
        if self.post(to, &body).await == Outcome::Later {
            self.metrics.give_back(batch);
        }
    }
    async fn post(&self, to: &Url, body: &Json) -> Outcome {
        let outcome = async {
            let answer = self.client.send(Request::post(to.clone()).json(body)?);
            Ok(answer.await?.status)
        };
        self.trouble.judge(outcome.await)
    }
}

#[derive(Debug, PartialEq)]
enum Outcome {
    Done,
    /// The service can take the same data later.
    Later,
    /// It will never take it.
    Refused,
}
/// Warns once until the service works again.
struct Trouble {
    what: &'static str,
    now: AtomicBool,
}
impl Trouble {
    fn new(what: &'static str) -> Self {
        let now = AtomicBool::new(false);
        Self { what, now }
    }
    fn judge(&self, answer: Result<StatusCode, ph_http::Error>) -> Outcome {
        let (outcome, why) = match answer {
            Ok(status) if status.is_success() => {
                self.now.store(false, Ordering::Relaxed);
                return Outcome::Done;
            }
            Ok(status) => {
                let later = status.is_server_error()
                    || matches!(
                        status,
                        StatusCode::TOO_MANY_REQUESTS | StatusCode::REQUEST_TIMEOUT
                    );
                let outcome = if later {
                    Outcome::Later
                } else {
                    Outcome::Refused
                };
                (
                    outcome,
                    format!("the service answered with status {status}"),
                )
            }
            Err(error) if error.is_outage() => (Outcome::Later, error.to_string()),
            Err(error) => (Outcome::Refused, error.to_string()),
        };
        if !self.now.swap(true, Ordering::Relaxed) {
            tracing::warn!("{} did not arrive: {why}", self.what);
        }
        outcome
    }
}

fn lock<T>(value: &Mutex<T>) -> MutexGuard<'_, T> {
    value.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The JSON form of OTLP has 64-bit integers as text.
fn nanos(time: SystemTime) -> String {
    let since = time.duration_since(SystemTime::UNIX_EPOCH);
    since.unwrap_or_default().as_nanos().to_string()
}
fn attributes(list: &[KeyValue]) -> Json {
    let list = list.iter();
    list.map(|one| json!({ "key": one.key.as_str(), "value": value(&one.value) }))
        .collect()
}
fn value(value: &Value) -> Json {
    fn list<T: Clone>(items: &[T], of: impl Fn(T) -> Value) -> Json {
        let items = items.iter().cloned();
        let items: Vec<_> = items.map(|item| self::value(&of(item))).collect();
        json!({ "arrayValue": { "values": items } })
    }
    match value {
        Value::Bool(it) => json!({ "boolValue": it }),
        Value::I64(it) => json!({ "intValue": it.to_string() }),
        Value::F64(it) => json!({ "doubleValue": it }),
        Value::Array(Array::Bool(items)) => list(items, Value::Bool),
        Value::Array(Array::I64(items)) => list(items, Value::I64),
        Value::Array(Array::F64(items)) => list(items, Value::F64),
        Value::Array(Array::String(items)) => list(items, Value::String),
        other => json!({ "stringValue": other.as_str() }),
    }
}
