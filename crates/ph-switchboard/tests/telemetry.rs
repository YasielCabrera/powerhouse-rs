use anyhow::{Context, Result, ensure};
use axum::{
    Router,
    body::Bytes,
    extract::{Path, State},
    routing::post,
};
use opentelemetry_proto::tonic::{
    collector::{metrics::v1::ExportMetricsServiceRequest, trace::v1::ExportTraceServiceRequest},
    common::v1::any_value,
    metrics::v1::{Gauge, NumberDataPoint, Sum, metric::Data, number_data_point::Value},
};
use ph_processors::{Delivery, Processor};
use ph_sdk::reactor::{JobStatus, Observation};
use ph_store::Commit;
use ph_switchboard::{Config, Switchboard};
use prost::Message;
use serde_json::Value as Json;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
    time::Duration,
};

type Payloads = Arc<Mutex<Vec<(String, Bytes)>>>;
async fn accept(
    State(log): State<Payloads>,
    Path(signal): Path<String>,
    data: Bytes,
) -> ([(&'static str, &'static str); 1], &'static [u8]) {
    log.lock().unwrap().push((signal, data));
    ([("content-type", "application/x-protobuf")], &[])
}

#[test]
fn exporting_is_explicit_and_config_is_validated() -> Result<()> {
    let mut cfg = Config::default();
    assert!(cfg.telemetry.is_none());
    cfg.apply_environment(|name| match name {
        "PH_OTEL_ENDPOINT" => Some("http://127.0.0.1:4318/base/".into()),
        "OTEL_SERVICE_NAME" => Some("local-lab".into()),
        _ => None,
    })?;
    assert_eq!(cfg.telemetry.as_ref().unwrap().service_name, "local-lab");
    cfg.validate()?;
    cfg.telemetry.as_mut().unwrap().endpoint = "http://user:pwd@host".into();
    assert!(cfg.validate().is_err());
    cfg.apply_environment(|k| (k == "OTEL_SDK_DISABLED").then(|| "true".into()))?;
    assert!(cfg.telemetry.is_none());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn binary_otlp_exports_post_commit_metrics_and_related_spans_with_no_document_data()
-> Result<()> {
    let log = Payloads::default();
    let collector = Router::new()
        .route("/collector/v1/{signal}", post(accept))
        .with_state(log.clone());
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = format!("http://{}/collector/", socket.local_addr()?);
    let listener = tokio::spawn(async move { axum::serve(socket, collector).await });
    let tmp = tempfile::tempdir()?;
    let mut config = Config::default();
    config.node.examples = true;
    config.server.port = 0;
    config.node.data_dir = tmp.path().to_owned();
    config.telemetry = Some(ph_telemetry::Options {
        endpoint,
        interval_ms: 60000,
        service_name: "lab-instance".into(),
        ..Default::default()
    });
    let sb = Switchboard::start(config).await?;
    let trace = "0123456789abcdef0011223344556677";
    let parent = "9876543210abcdef";
    let result:serde_json::Value=reqwest::Client::new().post(format!("{}/graphql?test=private-path",sb.url()))
        .header("traceparent",format!("00-{trace}-{parent}-01"))
        .header("baggage","account=private-user")
        .header("cookie","session=private-cookie")
        .json(&serde_json::json!({"query":r#"mutation{Sprint{createDocument(name:"private-canary"){id}}}"#}))
        .send().await?.error_for_status()?.json().await?;
    let id = result["data"]["Sprint"]["createDocument"]["id"]
        .as_str()
        .with_context(|| format!("failed to create {result}"))?;
    let telemetry = sb.app.telemetry.as_ref().context("telemetry")?;
    telemetry
        .sample(sb.app.runtime.reactor(), &sb.app.processors)
        .await?;
    telemetry.flush().await?;
    sb.stop().await?;
    listener.abort();
    let _ = listener.await;
    let mut names = BTreeSet::new();
    let mut spans = vec![];
    for (kind, bytes) in log.lock().unwrap().iter() {
        let payload = String::from_utf8_lossy(bytes);
        for private in [
            "private-path",
            "private-user",
            "private-cookie",
            "private-canary",
            id,
        ] {
            ensure!(!payload.contains(private), "private data in telemetry")
        }
        assert!(payload.contains("lab-instance"));
        match kind.as_str() {
            "metrics" => {
                for r in ExportMetricsServiceRequest::decode(bytes.clone())?.resource_metrics {
                    for scope in r.scope_metrics {
                        for metric in scope.metrics {
                            names.insert(metric.name);
                        }
                    }
                }
            }
            "traces" => {
                for r in ExportTraceServiceRequest::decode(bytes.clone())?.resource_spans {
                    for scope in r.scope_spans {
                        spans.extend(scope.spans)
                    }
                }
            }
            _ => anyhow::bail!("unknown signal"),
        }
    }
    for name in [
        "reactor.queue.jobs.enqueued",
        "reactor.queue.jobs.completed",
        "reactor.executor.operations_generated",
        "reactor.readmodel.index.duration",
        "reactor.job.total.duration",
        "reactor.db.pool.size",
        "reactor.db.pool.acquire.wait_duration",
        "reactor.catchup.sequence_head",
        "http.server.request.duration",
    ] {
        ensure!(names.contains(name), "missing {name}, got {names:?}");
    }
    let http = spans
        .iter()
        .find(|s| s.name == "POST switchboard")
        .context("missing HTTP span")?;
    assert_eq!(hex::encode(&http.trace_id), trace);
    assert_eq!(hex::encode(&http.parent_span_id), parent);
    for name in ["reactor.executor.job", "reactor.readmodel.index"] {
        let span = spans.iter().find(|s| s.name == name).context(name)?;
        assert_eq!(hex::encode(&span.trace_id), trace);
        assert_eq!(span.parent_span_id, http.span_id);
        assert!(span.end_time_unix_nano >= span.start_time_unix_nano);
    }
    Ok(())
}

/// A client signs an action again, and another one changes a signed action.
/// The refusal names TypeScript's code in the answer and in the metric.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_refused_signature_has_its_code_in_the_answer_and_in_the_metric() -> Result<()> {
    let log = Payloads::default();
    let collector = Router::new()
        .route("/v1/{signal}", post(accept))
        .with_state(log.clone());
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = format!("http://{}/", socket.local_addr()?);
    let listener = tokio::spawn(async move { axum::serve(socket, collector).await });
    let mut config = Config::default();
    config.node.examples = true;
    config.node.memory = true;
    config.server.port = 0;
    config.telemetry = Some(ph_telemetry::Options {
        endpoint,
        interval_ms: 60000,
        ..Default::default()
    });
    let sb = Switchboard::start(config).await?;
    let document = sb
        .app
        .runtime
        .client
        .create_named("lab/sprint", "Signed")
        .await?;
    let id = document.header.id.clone();
    let signer = ph_signing::Identity::ephemeral();
    // Sign again after the first signature, as the TypeScript clients do.
    let signed = |goal: &str, times: usize| -> Result<ph_wire::Action> {
        let mut action = ph_wire::Action::new("SET_GOAL", serde_json::json!({"goal":goal}));
        let mut signatures = vec![];
        for _ in 0..times {
            signer.sign(&id, &mut action, "")?;
            let context = action.context.as_ref().context("signer")?;
            signatures.push(context["signer"]["signatures"][0].clone());
        }
        action.context.as_mut().context("signer")?["signer"]["signatures"] = signatures.into();
        Ok(action)
    };
    let execute = |action: ph_wire::Action| {
        let query = "mutation($id:String!,$actions:[JSONObject!]!){mutateDocument(documentIdentifier:$id,actions:$actions){id}}";
        let body = serde_json::json!({"query":query,"variables":{"id":id,"actions":[action]}});
        let request = reqwest::Client::new()
            .post(format!("{}/graphql/r", sb.url()))
            .json(&body);
        async move { anyhow::Ok(request.send().await?.json::<serde_json::Value>().await?) }
    };
    for (goal, times) in [
        ("once", 1),
        ("twice", 2),
        ("most", ph_signing::MAX_SIGNATURES),
    ] {
        let answer = execute(signed(goal, times)?).await?;
        ensure!(answer["errors"].is_null(), "{answer}");
        let document = sb
            .app
            .runtime
            .client
            .read()
            .require(&document.key())
            .await?;
        assert_eq!(document.state["global"]["goal"], goal);
    }
    let mut changed = signed("changed", 2)?;
    changed.input["goal"] = "forged".into();
    let long = signed("long", ph_signing::MAX_SIGNATURES + 1)?;
    for (action, code) in [(changed, "HASH_MISMATCH"), (long, "MALFORMED_TUPLE")] {
        let answer = execute(action).await?;
        let error = &answer["errors"][0];
        assert_eq!(error["extensions"]["code"], "InvalidSignatureError");
        let message = error["message"].as_str().context("message")?;
        ensure!(message.contains(&format!("[{code}]")), "{message}");
    }
    let telemetry = sb.app.telemetry.as_ref().context("telemetry")?;
    telemetry.flush().await?;
    sb.stop().await?;
    listener.abort();
    let payloads = log.lock().unwrap();
    let metric = payloads
        .iter()
        .map(|(_, bytes)| String::from_utf8_lossy(bytes))
        .find(|payload| payload.contains("reactor.signature.refusals"))
        .context("missing refusal metric")?;
    for label in [
        "HASH_MISMATCH",
        "MALFORMED_TUPLE",
        "mutation",
        "scheme",
        "v2",
    ] {
        ensure!(metric.contains(label), "missing {label}");
    }
    Ok(())
}

struct Exported {
    unit: String,
    labels: BTreeMap<String, BTreeSet<String>>,
    /// The value of a gauge without labels.
    value: Option<i64>,
}
/// The metrics of the last export, without those of another meter.
fn exported(log: &Payloads) -> Result<BTreeMap<String, Exported>> {
    let mut found = BTreeMap::new();
    let payloads = log.lock().unwrap();
    let last = payloads.iter().rev().find(|(kind, _)| kind == "metrics");
    let (_, bytes) = last.context("no metrics")?;
    let export = ExportMetricsServiceRequest::decode(bytes.clone())?;
    let scopes = export.resource_metrics.into_iter();
    for scope in scopes.flat_map(|resource| resource.scope_metrics) {
        let meter = scope.scope.context("no meter")?.name;
        assert_eq!(meter, "@powerhousedao/reactor");
        for metric in scope.metrics {
            let mut value = None;
            let points: Vec<_> = match metric.data.context("no data")? {
                Data::Gauge(Gauge { data_points }) | Data::Sum(Sum { data_points, .. }) => {
                    if let Some(NumberDataPoint {
                        value: Some(Value::AsInt(number)),
                        ..
                    }) = data_points.first()
                    {
                        value = Some(*number);
                    }
                    data_points.into_iter().map(|p| p.attributes).collect()
                }
                Data::Histogram(h) => h.data_points.into_iter().map(|p| p.attributes).collect(),
                other => anyhow::bail!("{other:?}"),
            };
            let mut labels = BTreeMap::<_, BTreeSet<_>>::new();
            for label in points.into_iter().flatten() {
                let any = label.value.and_then(|any| any.value);
                let Some(any_value::Value::StringValue(text)) = any else {
                    anyhow::bail!("{} of {} is not a text", label.key, metric.name);
                };
                labels.entry(label.key).or_default().insert(text);
            }
            let unit = metric.unit;
            found.insert(
                metric.name,
                Exported {
                    unit,
                    labels,
                    value,
                },
            );
        }
    }
    Ok(found)
}

struct Reader;
#[async_trait::async_trait]
impl Processor for Reader {
    fn name(&self) -> &str {
        "reader"
    }
    async fn process(&self, _: &Delivery, _: &mut Json, _: &mut Commit) -> Result<()> {
        Ok(())
    }
}

/// `interop/metric-labels.mjs` records the names and labels of TypeScript.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_dashboard_for_typescript_finds_the_same_metrics_and_labels() -> Result<()> {
    let log = Payloads::default();
    let collector = Router::new()
        .route("/v1/{signal}", post(accept))
        .with_state(log.clone());
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = format!("http://{}/", socket.local_addr()?);
    let listener = tokio::spawn(async move { axum::serve(socket, collector).await });
    let data = tempfile::tempdir()?;
    let mut config = Config::default();
    config.node.examples = true;
    config.node.data_dir = data.path().to_owned();
    config.server.port = 0;
    config.telemetry = Some(ph_telemetry::Options {
        endpoint,
        interval_ms: 60000,
        ..Default::default()
    });
    let builder = ph_switchboard::Builder::new(config).processor(Reader);
    let sb = builder.start().await?;
    let telemetry = sb.app.telemetry.as_ref().context("telemetry")?;
    let reactor = sb.app.runtime.reactor();
    let sample = async || -> Result<_> {
        telemetry.sample(reactor, &sb.app.processors).await?;
        telemetry.flush().await?;
        exported(&log)
    };
    let value = |found: &BTreeMap<String, Exported>, name: &str| found[name].value;

    // Readers do not see this write yet.
    reactor.pause_projections();
    let sprint = ph_sdk::Creation::default();
    let write = reactor.create(ph_examples::SPRINT, sprint).await?;
    write.written().await?;
    let found = sample().await?;
    ensure!(value(&found, "reactor.catchup.settle_lag") > Some(0));
    ensure!(!found.contains_key("reactor.queue.jobs.completed"));

    reactor.resume_projections().await?;
    write.readable().await?;
    let reader = &sb.app.processors[0];
    let caught_up = async {
        while reader.lowest().await? < reactor.store().head().await? {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        anyhow::Ok(())
    };
    tokio::time::timeout(Duration::from_secs(20), caught_up).await??;
    // What did not happen during this write.
    let observer = telemetry.observer();
    let duration = Duration::from_millis(1);
    observer.record(Observation::Executed {
        id: "a",
        worker: 0,
        duration,
        operations: 0,
        failed: true,
    });
    for status in [JobStatus::Pending, JobStatus::Failed] {
        observer.record(Observation::Job { id: "a", status });
    }
    for (success, replay) in [(true, true), (false, true), (true, false), (false, false)] {
        observer.record(Observation::Processor {
            name: "reader",
            duration,
            operations: 1,
            success,
            replay,
        });
    }
    observer.record(Observation::DeadLetter { remote: "peer" });
    observer.record(Observation::SignatureRefused {
        path: "mutation",
        code: "HASH_MISMATCH",
        scheme: "v2",
    });

    let found = sample().await?;
    assert_eq!(value(&found, "reactor.catchup.settle_lag"), Some(0));
    assert_eq!(value(&found, "reactor.queue.jobs.completed"), Some(1));
    let recorded: Json = serde_json::from_str(include_str!("fixtures/metrics.json"))?;
    let expected = recorded["metrics"].as_object().context("metrics")?;
    let names: BTreeSet<_> = expected.keys().map(String::as_str).collect();
    assert_eq!(
        found.keys().map(String::as_str).collect::<BTreeSet<_>>(),
        names
    );
    for (name, metric) in &found {
        let expected = &expected[name];
        assert_eq!(metric.unit, expected["unit"], "{name}");
        let labels = expected["labels"].as_object().context("labels")?;
        let keys: BTreeSet<_> = labels.keys().collect();
        assert_eq!(
            metric.labels.keys().collect::<BTreeSet<_>>(),
            keys,
            "{name}"
        );
        for (key, values) in &metric.labels {
            let typescript: BTreeSet<String> = serde_json::from_value(labels[key].clone())?;
            // Without values, each host chooses its own.
            if !typescript.is_empty() {
                assert_eq!(*values, typescript, "{key} of {name}");
            }
        }
    }
    sb.stop().await?;
    listener.abort();
    Ok(())
}
