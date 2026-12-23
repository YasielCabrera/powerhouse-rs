//! Packages use the analytics of the server, which are on by default.
use anyhow::{Result, bail, ensure};
use serde_json::{Value, json};
use std::time::Duration;
#[path = "support/probe.rs"]
mod probe;
use probe::{Probe, Server, lines, until};

const SOURCE: &str = include_str!("fixtures/analytics.ts");
const SERIES: &str = r#"{analytics{series(filter:{start:"2024-01-01",end:"2025-01-01",metrics:["Count"],dimensions:[{name:"team",select:"ops",lod:1}]}){rows{value}}}}"#;

async fn board(server: &Server, kind: &str, action: &str, input: &str) -> Result<Value> {
    let query = format!(r#"{kind}{{teamboard(action:"{action}",input:"{input}")}}"#);
    server.post(&query, &[]).await
}

#[tokio::test]
async fn a_default_server_has_analytics() -> Result<()> {
    let mut probe = Probe::new()?;
    probe.package_of("@team/board", SOURCE, &[("subgraph", "Board")])?;
    let server = probe.start()?;
    let answer = board(&server, "mutation", "add", "studio/a").await?;
    ensure!(answer["errors"].is_null(), "{answer}");
    let answer = board(&server, "query", "count", "studio").await?;
    assert_eq!(answer["data"]["teamboard"], "1");
    let answer = server.post(SERIES, &[]).await?;
    let rows = &answer["data"]["analytics"]["series"][0]["rows"];
    assert_eq!(rows, &json!([{"value": 1.0}]), "{answer}");
    // No package adds rows for documents.
    let answer = server.post("{analytics{dimensions{name}}}", &[]).await?;
    let names = &answer["data"]["analytics"]["dimensions"];
    assert_eq!(names, &json!([{"name": "team"}]), "{answer}");
    ensure!(!server.log().contains("analytics"), "{}", server.log());
    server.kill()
}

#[tokio::test]
async fn a_processor_writes_on_a_server_with_permissions_and_nobody_else_reads() -> Result<()> {
    let mut probe = Probe::new()?;
    let journal = probe.path("journal.jsonl");
    probe.env("PROBE_JOURNAL", &journal.to_string_lossy());
    let variables = json!(["PROBE_JOURNAL"]);
    probe.settings["extensionEnvironment"] =
        json!({"@team/board": variables, "@team/other": variables});
    probe.settings["node"]["drives"] = json!([{"slug": "studio", "name": "Studio"}]);
    probe.settings["authorization"] = json!({
        "policy": "ADMIN_ONLY",
        "admins": ["0x1111111111111111111111111111111111111111"],
    });
    let entries = [("subgraph", "Board"), ("processor", "processorFactory")];
    let watcher = [("processor", "watcherFactory")];
    probe.package_of("@team/other", SOURCE, &watcher)?;
    probe.package_of("@team/board", SOURCE, &entries)?;
    let server = probe.start()?;
    // The listener of the other package can read what it hears about.
    for watched in [Value::Null, json!("documents")] {
        let known = || {
            let mut lines = lines(&journal).into_iter();
            lines.any(|line| line["watched"] == watched && line["rows"] == 1)
        };
        let written = until("a processor did not see the row", known).await;
        written.map_err(|error| error.context(server.log()))?;
    }
    // A subgraph has no caller to read for. Its process goes on.
    let refused = || server.log().contains("A listener failed: Error: Forbidden");
    let end = until("a listener could read", refused).await;
    end.map_err(|error| error.context(server.log()))?;
    ensure!(!server.log().contains("process of the package ended"));
    let answer = server.post(SERIES, &[]).await?;
    let code = &answer["errors"][0]["extensions"]["code"];
    assert_eq!(code, "UNAUTHENTICATED", "{answer}");
    for (kind, action) in [("query", "count"), ("mutation", "add")] {
        let answer = board(&server, kind, action, "documents").await?;
        let code = &answer["errors"][0]["extensions"]["code"];
        assert_eq!(code, "FORBIDDEN", "{answer}");
    }
    server.kill()
}

#[tokio::test]
async fn a_package_hears_about_the_changes_of_another_one() -> Result<()> {
    let mut probe = Probe::new()?;
    let journal = probe.path("journal.jsonl");
    probe.env("PROBE_JOURNAL", &journal.to_string_lossy());
    let variables = json!(["PROBE_JOURNAL"]);
    probe.settings["extensionEnvironment"] =
        json!({"@team/board": variables, "@team/other": variables});
    probe.package_of("@team/board", SOURCE, &[("subgraph", "Board")])?;
    probe.package_of("@team/other", SOURCE, &[("subgraph", "Board")])?;
    let server = probe.start()?;
    let call = async |field: &str, action: &str, input: &str| -> Result<()> {
        let query = format!(r#"mutation{{{field}(action:"{action}",input:"{input}")}}"#);
        let answer = server.post(&query, &[]).await?;
        ensure!(answer["errors"].is_null(), "{answer}");
        Ok(())
    };
    call("teamboard", "watch", "studio/*").await?;
    call("teamboard", "watch", "last").await?;
    // Nobody watches the first two.
    for source in ["office/a", "studio", "studio/a/b"] {
        call("teamother", "add", source).await?;
    }
    // Its own change comes once, from the process itself.
    call("teamboard", "add", "studio/c").await?;
    call("teamother", "add", "last").await?;
    let end = until("a change is missing", || lines(&journal).len() >= 3).await;
    end.map_err(|error| error.context(server.log()))?;
    let mut found = lines(&journal);
    found.sort_by_key(|entry| entry["source"].to_string());
    assert_eq!(
        json!(found),
        json!([
            {"watched": "last", "source": "last", "rows": 1},
            {"watched": "studio/*", "source": "studio/a/b", "rows": 1},
            {"watched": "studio/*", "source": "studio/c", "rows": 1},
        ])
    );
    server.kill()
}

#[tokio::test]
async fn a_server_without_analytics_names_the_packages_that_need_them() -> Result<()> {
    let mut probe = Probe::new()?;
    probe.settings["analytics"] = json!(false);
    // A killed server would keep its lease on a store for a while.
    probe.settings["node"]["memory"] = json!(true);
    probe.package_of("@team/board", SOURCE, &[("subgraph", "Board")])?;
    probe.package("@team/probe", &[("subgraph", "Probe")])?;
    let server = probe.start()?;
    let log = server.log();
    ensure!(log.contains("@team/board uses analyticsStore"), "{log}");
    ensure!(!log.contains("@team/probe uses"), "{log}");
    let answer = board(&server, "mutation", "add", "studio/a").await?;
    let message = answer["errors"][0]["message"].as_str().unwrap_or_default();
    ensure!(message.contains("PH_ANALYTICS_ENABLED=true"), "{answer}");
    let answer = server.post("{analytics{metrics}}", &[]).await?;
    ensure!(!answer["errors"].is_null(), "{answer}");
    server.kill()?;

    probe.env("PH_ANALYTICS_ENABLED", "true");
    let server = probe.start()?;
    let answer = board(&server, "mutation", "add", "studio/a").await?;
    ensure!(answer["errors"].is_null(), "{answer}");
    // An explicit `true` also counts the documents.
    let create = r#"mutation{createEmptyDocument(documentType:"lab/sprint"){id}}"#;
    server.post(create, &[]).await?;
    let dimensions = "{analytics{dimensions{name values{path}}}}";
    let mut answer = Value::Null;
    for _ in 0..200 {
        answer = server.post(dimensions, &[]).await?;
        if answer.to_string().contains("lab/sprint") {
            return server.kill();
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    bail!("no document was counted: {answer}")
}
