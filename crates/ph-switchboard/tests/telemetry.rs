use anyhow::{Context, Result, ensure};
use axum::{
    Router,
    body::Bytes,
    extract::{Path, State},
    routing::post,
};
use opentelemetry_proto::tonic::collector::{
    metrics::v1::ExportMetricsServiceRequest, trace::v1::ExportTraceServiceRequest,
};
use ph_switchboard::{Config, Switchboard};
use prost::Message;
use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex},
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
    for label in ["HASH_MISMATCH", "MALFORMED_TUPLE", "mutation"] {
        ensure!(metric.contains(label), "missing {label}");
    }
    Ok(())
}
