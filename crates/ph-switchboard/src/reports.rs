//! What a host without threads tells about its server: metrics and traces for
//! a collector, an event for each failure, and counters that outlive the
//! program. The host decides when, because only it knows how long it is awake.
use crate::{
    Config,
    metrics::{Counts, Totals},
};
use anyhow::Result;
use axum::{
    Router,
    extract::{MatchedPath, Request},
    middleware::{self, Next},
    response::Response,
};
use ph_attachments::Report;
use ph_sdk::reactor::Observer;
use ph_sync::SyncManager;
use ph_telemetry::json::{Exporter, Reporter};
use ph_workflow::Engine;
use prometheus_client::{
    collector::Collector,
    encoding::{DescriptorEncoder, EncodeMetric},
    metrics::{counter::ConstCounter, gauge::ConstGauge},
};
use std::{
    sync::{Arc, OnceLock},
    time::Duration,
};

/// A number of the host for `/metrics` and for the collector.
#[derive(Clone, Copy, Debug)]
pub struct Number {
    pub name: &'static str,
    pub help: &'static str,
    /// Whether it only grows.
    pub counts: bool,
    pub value: f64,
}
type Read = dyn Fn() -> Vec<Number> + Send + Sync;

#[derive(Clone)]
pub struct Reports(Arc<Inner>);
struct Inner {
    exporter: Option<Exporter>,
    reporter: Option<Arc<Reporter>>,
    /// Absent if the server has no `/metrics`.
    counts: Option<Counts>,
    numbers: Numbers,
    /// Set when the services are complete.
    of: OnceLock<(SyncManager, Option<Engine>)>,
}
#[derive(Clone)]
pub(crate) struct Numbers(Arc<Read>);
impl std::fmt::Debug for Numbers {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Numbers")
    }
}
impl Collector for Numbers {
    fn encode(&self, mut encoder: DescriptorEncoder<'_>) -> Result<(), std::fmt::Error> {
        for one in (self.0)() {
            let (name, help, value) = (one.name, one.help, one.value);
            let metric: &dyn EncodeMetric = match one.counts {
                true => &ConstCounter::new(value),
                false => &ConstGauge::new(value),
            };
            let kind = metric.metric_type();
            metric.encode(encoder.encode_descriptor(name, help, None, kind)?)?;
        }
        Ok(())
    }
}
impl Reports {
    /// `numbers` is asked each time.
    pub fn open(
        config: &Config,
        numbers: impl Fn() -> Vec<Number> + Send + Sync + 'static,
    ) -> Result<Self> {
        let exporter = config.telemetry.as_ref().map(Exporter::open).transpose()?;
        let reporter = config.error_reports.clone().map(Reporter::open);
        Ok(Self(Arc::new(Inner {
            exporter,
            reporter: reporter.transpose()?.map(Arc::new),
            counts: config.server.metrics.then(Counts::default),
            numbers: Numbers(Arc::new(numbers)),
            of: OnceLock::new(),
        })))
    }
    /// The Reactor of the server needs it from its start on.
    pub fn observer(&self) -> Arc<dyn Observer> {
        let mut all: Vec<Arc<dyn Observer>> = vec![];
        all.extend(self.0.exporter.iter().map(Exporter::observer));
        all.extend(self.0.reporter.clone().map(|reporter| reporter as _));
        all.extend(self.0.counts.clone().map(|counts| Arc::new(counts) as _));
        Arc::new(all)
    }
    pub(crate) fn counts(&self) -> Option<Counts> {
        self.0.counts.clone()
    }
    pub(crate) fn numbers(&self) -> Numbers {
        self.0.numbers.clone()
    }

    /// Whether somebody asks for the numbers and the counters.
    pub fn needs_numbers(&self) -> bool {
        self.0.counts.is_some() || self.0.exporter.is_some()
    }
    /// What `/metrics` counted, for the host to keep. None without `/metrics`.
    pub fn totals(&self) -> Option<Totals> {
        self.0.counts.as_ref().map(Counts::totals)
    }
    /// Go on from what an earlier program counted. Call this once.
    pub fn restore(&self, earlier: &Totals) {
        if let Some(counts) = &self.0.counts {
            counts.restore(earlier);
        }
    }

    /// The earlier program of this server ended with this panic.
    pub fn panicked(&self, text: &str) {
        if let Some(reporter) = &self.0.reporter {
            reporter.panicked(text);
        }
    }
    /// Whether a failure waits for [`Reports::send_events`].
    pub fn has_events(&self) -> bool {
        self.0.reporter.as_ref().is_some_and(|r| r.has_news())
    }
    pub async fn send_events(&self) {
        if let Some(reporter) = &self.0.reporter {
            reporter.send().await;
        }
    }

    /// The time between two exports, if something happened since the last one.
    pub fn telemetry_waits(&self) -> Option<Duration> {
        let exporter = self.0.exporter.as_ref()?;
        exporter.has_news().then_some(exporter.interval)
    }
    /// Does nothing before [`Services::build`](crate::Services::build) is done.
    pub async fn send_telemetry(&self) {
        let (Some(exporter), Some((sync, workflows))) = (&self.0.exporter, self.0.of.get()) else {
            return;
        };
        let meter = exporter.meter("powerhouse");
        for one in (self.0.numbers.0)() {
            meter.f64_gauge(one.name).build().record(one.value, &[]);
        }
        exporter.send(sync, workflows.as_ref()).await;
    }

    /// Observe the requests of this router, and take the values of the others.
    pub(crate) fn follow(&self, router: Router, sync: &SyncManager, of: Option<Engine>) -> Router {
        let _ = self.0.of.set((sync.clone(), of));
        let Some(exporter) = &self.0.exporter else {
            return router;
        };
        exporter.record().attach_pool(sync.reactor());
        let record = exporter.record().clone();
        router.layer(middleware::from_fn(move |req: Request, next: Next| {
            let record = record.clone();
            async move {
                if repeats(&req) {
                    return next.run(req).await;
                }
                let (method, headers) = origin(&req);
                record.request(&method, &headers, next.run(req)).await
            }
        }))
    }
}
impl std::fmt::Debug for Reports {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Reports")
    }
}

/// What the span of a request takes from it.
pub(crate) fn origin(req: &Request) -> (axum::http::Method, axum::http::HeaderMap) {
    let mut headers = axum::http::HeaderMap::new();
    if let Some(parent) = req.headers().get("traceparent") {
        headers.insert("traceparent", parent.clone());
    }
    (req.method().clone(), headers)
}
/// The host in front tells how an upload goes on. The request of the client was
/// counted when the host asked for the order.
pub(crate) fn repeats(req: &Request) -> bool {
    let report = req.extensions().get::<Report>();
    report.is_some_and(|report| !matches!(report, Report::Ask { .. }))
}

/// The pattern of the route that answered, as an extension of the answer. A
/// host can log it, because the path itself can have the secret of a webhook.
#[derive(Clone, Debug)]
pub struct Route(MatchedPath);
impl Route {
    pub fn pattern(&self) -> &str {
        self.0.as_str()
    }
}
pub(crate) async fn name_route(req: Request, next: Next) -> Response {
    let route = req.extensions().get::<MatchedPath>().cloned();
    let mut answer = next.run(req).await;
    if let Some(route) = route {
        answer.extensions_mut().insert(Route(route));
    }
    answer
}
