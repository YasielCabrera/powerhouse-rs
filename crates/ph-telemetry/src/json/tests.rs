use super::*;
use crate::ErrorReports;
use axum::{
    Router,
    extract::State,
    http::{HeaderMap, Uri},
};
use opentelemetry::{
    Context,
    trace::{
        Span as _, SpanContext, SpanId, SpanKind, Status, TraceContextExt, TraceFlags, TraceId,
        Tracer as _,
    },
};
use ph_reactor::{Failure, Observation};
use std::collections::VecDeque;

/// Keeps the requests, and answers with the given statuses and then with 200.
#[derive(Clone, Default)]
struct Service(Arc<Mutex<Seen>>);
#[derive(Default)]
struct Seen {
    got: Vec<(String, String, String)>,
    answers: VecDeque<u16>,
}
impl Service {
    async fn start() -> (Self, String) {
        let service = Self::default();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let routes = Router::new()
            .fallback(Self::take)
            .with_state(service.clone());
        tokio::spawn(async move { axum::serve(listener, routes).await });
        (service, address.to_string())
    }
    async fn take(
        State(service): State<Self>,
        to: Uri,
        headers: HeaderMap,
        body: String,
    ) -> StatusCode {
        let auth = headers.get("x-sentry-auth");
        let auth = auth.map_or("", |value| value.to_str().unwrap()).to_owned();
        let mut seen = lock(&service.0);
        seen.got.push((to.path().to_owned(), auth, body));
        StatusCode::from_u16(seen.answers.pop_front().unwrap_or(200)).unwrap()
    }
    fn answers(&self, list: &[u16]) {
        lock(&self.0).answers.extend(list);
    }
    fn got(&self) -> Vec<(String, String, String)> {
        std::mem::take(&mut lock(&self.0).got)
    }
    /// The bodies for this path since the last call.
    fn json(&self, path: &str) -> Vec<Json> {
        let got = self.got().into_iter().filter(|(to, ..)| to == path);
        got.map(|(.., body)| serde_json::from_str(&body).unwrap())
            .collect()
    }
}
async fn exporter(change: impl FnOnce(&mut Options)) -> (Exporter, Service) {
    let (service, address) = Service::start().await;
    let mut options = Options {
        endpoint: format!("http://{address}/otlp/"),
        attributes: [("tenant.id".into(), "one".into())].into(),
        ..Default::default()
    };
    change(&mut options);
    (Exporter::open(&options).unwrap(), service)
}
const METRICS: &str = "/otlp/v1/metrics";
const TRACES: &str = "/otlp/v1/traces";

/// The metric with this name, if a request has it.
fn metric(body: &Json, name: &str) -> Option<Json> {
    let scopes = body["resourceMetrics"][0]["scopeMetrics"].as_array()?;
    let mut all = scopes.iter().flat_map(|s| s["metrics"].as_array().unwrap());
    all.find(|metric| metric["name"] == name).cloned()
}

#[tokio::test]
async fn metrics_have_the_json_form_of_the_protocol() {
    let (exporter, service) = exporter(|_| ()).await;
    let meter = exporter.meter("test");
    let label = |value: &'static str| [KeyValue::new("kind", value)];
    meter.f64_gauge("size").build().record(1.5, &[]);
    assert!(!exporter.has_news(), "a gauge is no reason to send");
    let jobs = meter.u64_counter("jobs").with_unit("{job}").build();
    jobs.add(2, &label("a"));
    jobs.add(3, &label("a"));
    let time = meter.f64_histogram("time").with_unit("ms").build();
    for ms in [5., 6., 20000.] {
        time.record(ms, &[]);
    }
    assert!(exporter.has_news());
    exporter.export().await;
    assert!(!exporter.has_news());

    let mut bodies = service.json(METRICS);
    let body = bodies.pop().unwrap();
    assert!(bodies.is_empty());
    let text = |key: &str, value: &str| json!({ "key": key, "value": { "stringValue": value } });
    let resource = &body["resourceMetrics"][0]["resource"]["attributes"];
    let version = text("service.version", env!("CARGO_PKG_VERSION"));
    let name = text("service.name", "switchboard");
    assert_eq!(*resource, json!([text("tenant.id", "one"), name, version]));

    let mut jobs = metric(&body, "jobs").unwrap();
    let point = &mut jobs["sum"]["dataPoints"][0];
    let [from, to] = ["startTimeUnixNano", "timeUnixNano"]
        .map(|key| point[key].take().as_str().unwrap().parse::<u64>().unwrap());
    assert!(
        from <= to && from > 1_700_000_000_000_000_000,
        "{from} {to}"
    );
    let expected = json!({
        "name": "jobs", "unit": "{job}", "sum": {
            "aggregationTemporality": 1, "isMonotonic": true, "dataPoints": [{
                "attributes": [text("kind", "a")], "asInt": "5",
                "startTimeUnixNano": null, "timeUnixNano": null,
            }],
        },
    });
    assert_eq!(jobs, expected);
    let time = metric(&body, "time").unwrap();
    let point = &time["histogram"]["dataPoints"][0];
    assert_eq!(time["histogram"]["aggregationTemporality"], 1);
    assert_eq!(
        (&point["count"], &point["sum"]),
        (&json!("3"), &json!(20011.))
    );
    let parts = json!([
        "0", "1", "1", "0", "0", "0", "0", "0", "0", "0", "0", "0", "0", "0", "0", "1"
    ]);
    assert_eq!(point["bucketCounts"], parts);
    assert_eq!(point["explicitBounds"].as_array().unwrap().len(), 15);
    let size = metric(&body, "size").unwrap();
    assert_eq!(size["gauge"]["dataPoints"][0]["asDouble"], 1.5);

    // Each export has only what is new.
    exporter.export().await;
    assert!(service.json(METRICS).is_empty());
}

#[tokio::test]
async fn nothing_is_lost_or_sent_twice_when_the_collector_fails() {
    let (exporter, service) = exporter(|_| ()).await;
    let jobs = exporter.meter("test").u64_counter("jobs").build();
    let times = exporter.meter("test").u64_histogram("times").build();
    let count = |body: &Json| {
        let jobs = metric(body, "jobs").unwrap();
        let times = metric(body, "times").unwrap();
        let of = |kind: &Json, key: &str| kind["dataPoints"][0][key].clone();
        (of(&jobs["sum"], "asInt"), of(&times["histogram"], "count"))
    };
    let work = || {
        jobs.add(1, &[]);
        times.record(1, &[]);
        drop(exporter.record().tracer.start("work"));
    };
    service.answers(&[503, 429]);
    work();
    exporter.export().await;
    assert_eq!(service.got().len(), 2);
    assert!(
        !exporter.has_news(),
        "only new data is a reason to try again"
    );
    work();
    exporter.export().await;
    let (mut metrics, mut spans) = (vec![], 0);
    for (to, _, body) in service.got() {
        let body: Json = serde_json::from_str(&body).unwrap();
        match to == TRACES {
            true => {
                let list = &body["resourceSpans"][0]["scopeSpans"][0]["spans"];
                spans += list.as_array().unwrap().len();
            }
            false => metrics.push(count(&body)),
        }
    }
    assert_eq!((metrics, spans), (vec![(json!("2"), json!("2"))], 2));

    // It never takes this data, so the data does not wait.
    service.answers(&[400, 400]);
    work();
    exporter.export().await;
    service.got();
    work();
    exporter.export().await;
    let last = service.json(METRICS);
    assert_eq!(count(&last[0]), (json!("1"), json!("1")));
}

#[tokio::test]
async fn an_instrument_has_a_limit_of_labels() {
    let (exporter, service) = exporter(|_| ()).await;
    let jobs = exporter.meter("test").u64_counter("jobs").build();
    for number in 0..1500 {
        jobs.add(1, &[KeyValue::new("number", number)]);
    }
    exporter.export().await;
    let body = &service.json(METRICS)[0];
    let points = metric(body, "jobs").unwrap()["sum"]["dataPoints"].take();
    let points = points.as_array().unwrap();
    assert_eq!(points.len(), 1001);
    let rest = points
        .iter()
        .find(|p| p["attributes"][0]["key"] == "otel.metric.overflow");
    assert_eq!(rest.unwrap()["asInt"], "500");
}

#[tokio::test]
async fn spans_have_the_json_form_of_the_protocol() {
    let (exporter, service) = exporter(|o| o.metrics = false).await;
    exporter
        .meter("test")
        .u64_counter("jobs")
        .build()
        .add(1, &[]);
    assert!(!exporter.has_news(), "this server sends no metrics");
    let tracer = &exporter.record().tracer;
    let outer = tracer
        .span_builder("outer")
        .with_kind(SpanKind::Server)
        .start(tracer);
    let ids = outer.span_context().clone();
    let context = Context::new().with_span(outer);
    let mut inner = tracer.start_with_context("inner", &context);
    inner.set_attribute(KeyValue::new("count", 3));
    inner.set_status(Status::error("job failed"));
    inner.end();
    // A span ends with the last one that has it.
    drop(context);
    exporter.export().await;

    let got = service.json(TRACES);
    let spans = &got[0]["resourceSpans"][0]["scopeSpans"][0]["spans"];
    let (inner, outer) = (&spans[0], &spans[1]);
    assert_eq!(outer["traceId"], ids.trace_id().to_string());
    assert_eq!(outer["spanId"], ids.span_id().to_string());
    assert_eq!((&outer["kind"], &outer["status"]), (&json!(2), &json!({})));
    assert_eq!(outer.get("parentSpanId"), None);
    assert_eq!(inner["parentSpanId"], outer["spanId"]);
    assert_eq!(inner["traceId"], outer["traceId"]);
    assert_eq!(
        inner["status"],
        json!({ "code": 2, "message": "job failed" })
    );
    let count = json!([{ "key": "count", "value": { "intValue": "3" } }]);
    assert_eq!(inner["attributes"], count);
    assert!(inner["startTimeUnixNano"].is_string() && inner["endTimeUnixNano"].is_string());
}

#[tokio::test]
async fn the_caller_decides_about_its_trace() {
    let (exporter, service) = exporter(|o| o.sample_ratio = 0.).await;
    let tracer = &exporter.record().tracer;
    drop(tracer.start("own"));
    let parent = |trace: u128, flags| {
        let trace = TraceId::from_bytes(trace.to_be_bytes());
        let id = SpanId::from_bytes([1; 8]);
        let parent = SpanContext::new(trace, id, flags, true, Default::default());
        Context::new().with_remote_span_context(parent)
    };
    drop(tracer.start_with_context("left out", &parent(1, TraceFlags::NOT_SAMPLED)));
    assert!(!exporter.has_news());
    drop(tracer.start_with_context("wanted", &parent(2, TraceFlags::SAMPLED)));
    exporter.export().await;
    let got = service.json(TRACES);
    let spans = &got[0]["resourceSpans"][0]["scopeSpans"][0]["spans"];
    assert_eq!(spans.as_array().unwrap().len(), 1);
    assert_eq!(spans[0]["name"], "wanted");
    assert_eq!(spans[0]["parentSpanId"], "01".repeat(8));
}

#[tokio::test]
async fn only_a_trusted_caller_decides_whether_its_request_is_recorded() {
    let trace = "4bf92f3577b34da6a3ce929d0e0e4736";
    let ask = async |exporter: &Exporter, flag| {
        let headers = [(
            http::HeaderName::from_static("traceparent"),
            format!("00-{trace}-00f067aa0ba902b7-{flag}")
                .parse()
                .unwrap(),
        )];
        let headers = headers.into_iter().collect();
        let answer = async { http::Response::new(()) };
        let record = exporter.record();
        record.request(&http::Method::GET, &headers, answer).await;
    };
    for (ratio, trusted, flag, recorded) in [
        (0., false, "01", false),
        (1., false, "00", true),
        (0., true, "01", true),
        (1., true, "00", false),
    ] {
        let (exporter, service) = exporter(|options| {
            options.sample_ratio = ratio;
            options.trust_callers = trusted;
        })
        .await;
        ask(&exporter, flag).await;
        let found = exporter.spans.has_news();
        assert_eq!(found, recorded, "{ratio} {trusted} {flag}");
        if recorded {
            exporter.export().await;
            let got = service.json(TRACES);
            let span = &got[0]["resourceSpans"][0]["scopeSpans"][0]["spans"][0];
            assert_eq!(span["traceId"], trace);
        }
    }
    // The caller cannot choose a trace that is always in the part.
    let (exporter, _) = exporter(|options| options.sample_ratio = 0.5).await;
    for _ in 0..200 {
        ask(&exporter, "01").await;
    }
    let recorded = exporter.spans.take().len();
    assert!((50..150).contains(&recorded), "{recorded}");
}

#[tokio::test]
async fn an_event_has_the_place_and_never_the_message() {
    let (service, address) = Service::start().await;
    let reporter = Reporter::open(ErrorReports {
        dsn: format!("http://key@{address}/sentry/7"),
        environment: Some("test".into()),
        release: None,
    })
    .unwrap();
    assert!(!reporter.has_news());
    reporter.panicked("panicked at /home/a/crates/ph-api/src/http.rs:12:5:\na secret");
    reporter.panicked("RangeError: a secret");
    reporter.record(Observation::Failure(Failure::Route { package: "@a/b" }));
    assert!(reporter.has_news());
    service.answers(&[200, 503]);
    reporter.send().await;
    assert!(!reporter.has_news());
    // The service gets a pause after its error.
    reporter.send().await;
    assert_eq!(lock(&service.0).got.len(), 2);
    *lock(&reporter.pause) = None;
    reporter.send().await;
    let got = service.got();
    let mut messages = vec![];
    for (to, auth, body) in &got {
        assert_eq!(to, "/sentry/api/7/envelope/");
        assert!(auth.starts_with("Sentry ") && auth.ends_with("sentry_key=key"));
        assert!(!body.contains("a secret"), "{body}");
        let lines: Vec<_> = body.lines().collect();
        let [head, item, event] = lines[..] else {
            panic!("{body}")
        };
        let [head, item, json] =
            [head, item, event].map(|line| serde_json::from_str::<Json>(line).unwrap());
        assert_eq!(head["event_id"], json["event_id"]);
        assert_eq!(item, json!({ "type": "event", "length": event.len() }));
        assert_eq!(json["environment"], "test");
        messages.push((json["message"].clone(), json["tags"].clone()));
    }
    let panic = json!({ "kind": "panic", "place": "ph-api/src/http.rs:12" });
    let trap = json!({ "kind": "trap" });
    let expected = [
        (json!("The server panicked"), panic),
        (json!("The server ended with an error"), trap),
        (
            json!("An HTTP route of @a/b failed"),
            json!({ "kind": "route", "package": "@a/b" }),
        ),
    ];
    // The service refused the second one the first time.
    let order = [0, 1, 1, 2].map(|n: usize| expected[n].clone());
    assert_eq!(messages, order);
}

#[test]
fn a_wrong_address_does_not_show_its_key() {
    for dsn in [
        "key@host/1",
        "https://host/1",
        "https://key@host/",
        "ftp://key@host/1",
    ] {
        let options = ErrorReports {
            dsn: dsn.into(),
            ..Default::default()
        };
        let error = format!("{:#}", Reporter::open(options).unwrap_err());
        assert_eq!(error, "SENTRY_DSN is not a valid address");
    }
}
