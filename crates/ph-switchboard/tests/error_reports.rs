//! A local collector stands in for a service with the Sentry protocol.
use anyhow::{Context, Result, ensure};
use axum::{Router, extract::State, routing::post};
use ph_switchboard::{Config, Switchboard};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
#[path = "support/probe.rs"]
mod probe;
use probe::{Probe, until};

const SECRET: &str = "s3cret-of-the-package";

#[derive(Clone, Default)]
struct Collector(Arc<Mutex<Vec<String>>>);
impl Collector {
    /// Returns the address for `SENTRY_DSN`.
    async fn serve(&self) -> Result<String> {
        let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let address = format!("http://public-key@{}/7", socket.local_addr()?);
        let accept = |State(log): State<Collector>, body: String| async move {
            log.0.lock().unwrap().push(body);
            "{}"
        };
        let app = Router::new()
            .route("/api/7/envelope/", post(accept))
            .with_state(self.clone());
        tokio::spawn(async move { axum::serve(socket, app).await });
        Ok(address)
    }
    fn text(&self) -> String {
        self.0.lock().unwrap().concat()
    }
    /// An envelope has a header, then the header and the body of each item.
    fn events(&self) -> Vec<Value> {
        let text = self.text();
        let lines = text.lines().filter_map(|l| serde_json::from_str(l).ok());
        lines.filter(|v: &Value| v["tags"].is_object()).collect()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failure_is_reported_once_without_its_text() -> Result<()> {
    let collector = Collector::default();
    let mut probe = Probe::new()?;
    probe.package("@team/probe", &[("subgraph", "Probe")])?;
    probe.package("@team/route", &[("subgraph", "BadRoute")])?;
    probe.settings["extensionEnvironment"] =
        json!({"@team/probe": ["PROBE_SECRET"], "@team/route": ["PROBE_SECRET"]});
    probe.env("PROBE_SECRET", SECRET);
    probe.env("SENTRY_DSN", &collector.serve().await?);
    probe.env("SENTRY_ENV", "staging");
    probe.env("SENTRY_RELEASE", "team@7");
    let server = probe.start()?;
    let fail = |action: &str, input: &str| {
        let query = format!(r#"{{teamprobe(action:"{action}",input:"{input}")}}"#);
        let server = &server;
        async move {
            let answer = server.post(&query, &[]).await?;
            ensure!(answer["errors"].is_array(), "{answer}");
            anyhow::Ok(())
        }
    };
    // These are answers for the client, not failures of the server.
    fail("raise", "forbidden").await?;
    fail("raise", "budget").await?;
    // TypeScript gives these the code of a failure, but the client caused them.
    for query in [
        "{findDocuments(search:{}){cursor}}",
        r#"mutation{mutateDocument(documentIdentifier:"none",actions:[]){id}}"#,
    ] {
        let answer = server.post(query, &[]).await?;
        let code = &answer["errors"][0]["extensions"]["code"];
        ensure!(code == "INTERNAL_SERVER_ERROR", "{answer}");
    }
    fail("fail", "PROBE_SECRET").await?;
    until("no report of the resolver", || {
        collector.events().len() == 1
    })
    .await
    .with_context(|| server.log())?;
    let route = format!("{}/api/@team/route/bad", server.url());
    ensure!(reqwest::get(route).await?.status() == 500);
    until("no report of the route", || collector.events().len() == 2).await?;
    // The request that waits for the process fails with it.
    fail("crash", "a private note").await?;
    until("no report of the process", || collector.events().len() >= 3).await?;
    // The ID is logged after the report is on its way.
    let last = || {
        Some(
            collector.events().last()?["event_id"]
                .as_str()?
                .replace('-', ""),
        )
    };
    until("the log has no ID", || {
        last().is_some_and(|id| server.log().contains(&id))
    })
    .await?;
    let log = server.log();
    server.stop()?;

    let events = collector.events();
    let [resolver, route, worker] = &events[..] else {
        anyhow::bail!("expected three events, got {events:#?}")
    };
    let expected = json!({"kind": "resolver", "subgraph": "teamprobeProbe",
        "package": "@team/probe", "type": "Query", "field": "teamprobe"});
    for (name, value) in expected.as_object().context("tags")? {
        ensure!(resolver["tags"][name] == *value, "{name}: {resolver}");
    }
    ensure!(route["tags"]["kind"] == "route", "{route}");
    ensure!(route["tags"]["package"] == "@team/route", "{route}");
    ensure!(worker["tags"]["kind"] == "worker", "{worker}");
    ensure!(worker["tags"]["package"] == "@team/probe", "{worker}");
    for event in &events {
        ensure!(event["environment"] == "staging", "{event}");
        ensure!(event["release"] == "team@7", "{event}");
        ensure!(event["server_name"].is_null(), "{event}");
        ensure!(
            event["user"].is_null() && event["request"].is_null(),
            "{event}"
        );
        // The log has the reason and the ID.
        let id = event["event_id"].as_str().context("id")?.replace('-', "");
        ensure!(log.contains(&id), "{log}");
    }
    ensure!(log.contains("refused the key [PROBE_SECRET]"), "{log}");
    ensure!(log.contains("route of @team/route failed"), "{log}");
    for private in [SECRET, "private note", "refused the key"] {
        ensure!(!collector.text().contains(private), "{private} is reported");
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_start_and_a_panic_are_reported() -> Result<()> {
    let collector = Collector::default();
    let mut config = Config::default();
    config.apply_environment(|_| None)?;
    ensure!(config.error_reports.is_none(), "reports are on by default");
    let dsn = collector.serve().await?;
    config.apply_environment(|name| (name == "SENTRY_DSN").then(|| dsn.clone()))?;
    config.node.memory = true;
    config.server.port = 0;
    let taken = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let mut refused = config.clone();
    refused.server.port = taken.local_addr()?.port();
    ensure!(Switchboard::start(refused).await.is_err());
    let [start] = &collector.events()[..] else {
        anyhow::bail!("expected one event")
    };
    ensure!(start["tags"]["kind"] == "start", "{start}");

    let server = Switchboard::start(config).await?;
    let work = tokio::spawn(async { panic!("a private note") });
    ensure!(work.await.is_err());
    server.stop().await?;
    let events = collector.events();
    let [_, panic] = &events[..] else {
        anyhow::bail!("expected two events, got {events:#?}")
    };
    ensure!(panic["tags"]["kind"] == "panic", "{panic}");
    let place = panic["tags"]["place"].as_str().context("place")?;
    ensure!(place.contains("error_reports.rs:"), "{place}");
    ensure!(!collector.text().contains("private note"));
    Ok(())
}
