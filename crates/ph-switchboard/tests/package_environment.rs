//! Package code reads the variables that the operator lists, and no others.
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
#[path = "support/probe.rs"]
mod probe;
use probe::{Probe, lines, until};

const SECRET: &str = "probe-secret-4711";
const OTHER: &str = "other-secret-0815";

fn probe() -> Result<Probe> {
    let mut probe = Probe::new()?;
    let journal = probe.path("journal.jsonl");
    probe.env("PROBE_JOURNAL", &journal.to_string_lossy());
    probe.env("PROBE_SECRET", SECRET);
    probe.env("OTHER_SECRET", OTHER);
    probe.env("PH_ATTACHMENT_URL_SIGNING_SECRET", &"signing".repeat(8));
    probe.settings["extensionEnvironment"] = json!({
        "@team/probe": ["PROBE_JOURNAL", "PROBE_SECRET"],
        "@team/other": ["PROBE_JOURNAL", "OTHER_SECRET"],
    });
    Ok(probe)
}

#[tokio::test]
async fn every_role_of_a_package_reads_only_its_listed_variables() -> Result<()> {
    let mut probe = probe()?;
    probe.env("PH_WORKFLOWS_SECRETS_MASTER_KEY", &"5a".repeat(32));
    probe.settings["authorization"] = json!({
        "policy": "ADMIN_ONLY",
        "admins": ["0x1111111111111111111111111111111111111111"],
    });
    let roles = ["subgraph", "processor", "job", "plugin", "piece"];
    let exports = ["Probe", "processorFactory", "job", "plugin", "piece"];
    let entries: Vec<_> = roles.into_iter().zip(exports).collect();
    probe.package("@team/probe", &entries)?;
    probe.package("@team/other", &[("subgraph", "Probe")])?;
    let server = probe.start()?;
    let journal = probe.path("journal.jsonl");
    until("a role did not report", || {
        let found = lines(&journal);
        roles
            .iter()
            .all(|role| found.iter().any(|v| v["role"] == *role))
            && found.iter().any(|v| v["OTHER_SECRET"] == OTHER)
    })
    .await?;
    for line in lines(&journal) {
        let other = line["OTHER_SECRET"] == OTHER;
        ensure!(line["PROBE_SECRET"] == if other { Value::Null } else { json!(SECRET) });
        let secret = if other {
            "OTHER_SECRET"
        } else {
            "PROBE_SECRET"
        };
        let names = line["names"].as_array().context("names")?;
        let mut expected = vec!["PATH", "PROBE_JOURNAL", secret];
        if cfg!(windows) {
            expected.push("SystemRoot");
        }
        // macOS adds this variable to every process.
        let given = names.iter().filter(|n| **n != "__CF_USER_TEXT_ENCODING");
        let listed = expected.iter().all(|name| names.contains(&json!(name)));
        ensure!(listed && given.count() == expected.len(), "{line}");
    }
    server.stop()
}

#[tokio::test]
async fn a_value_reaches_no_error_no_log_and_no_operations_page() -> Result<()> {
    let mut probe = probe()?;
    probe.package("@team/probe", &[("subgraph", "Probe"), ("job", "job")])?;
    let server = probe.start()?;
    assert_eq!(
        server.ask("probe", "environment", "PROBE_SECRET").await?,
        SECRET
    );
    assert_eq!(
        server.ask("probe", "environment", "OTHER_SECRET").await?,
        Value::Null
    );
    let query = r#"{teamprobe(action:"fail",input:"PROBE_SECRET")}"#;
    let refused = server.post(query, &[]).await?.to_string();
    ensure!(
        refused.contains("refused the key [PROBE_SECRET]"),
        "{refused}"
    );
    until("the job did not fail", || {
        server.log().contains("restarting worker")
    })
    .await?;
    let page = reqwest::get(format!("{}/operations", server.url()));
    let page = page.await?.error_for_status()?.text().await?;
    let metrics = reqwest::get(format!("{}/metrics", server.url()));
    let metrics = metrics.await?.error_for_status()?.text().await?;
    for text in [refused, server.log(), page, metrics] {
        ensure!(!text.contains(SECRET), "{text}");
    }
    server.stop()
}

#[tokio::test]
async fn a_value_in_the_error_of_a_processor_is_neither_logged_nor_stored() -> Result<()> {
    let mut probe = probe()?;
    probe.settings["node"]["drives"] = json!([{"slug": "work", "name": "Work"}]);
    probe.package("@team/probe", &[("processor", "badProcessor")])?;
    let server = probe.start()?;
    until("the processor did not fail", || {
        server.log().contains("Work refused the key [PROBE_SECRET]")
    })
    .await?;
    ensure!(!server.log().contains(SECRET), "{}", server.log());
    server.stop()?;
    let mut stored = false;
    for file in std::fs::read_dir(probe.path("data"))? {
        let file = file?.path();
        if file.is_file() {
            let bytes = std::fs::read(&file)?;
            let has = |text: &str| {
                bytes
                    .windows(text.len())
                    .any(|part| part == text.as_bytes())
            };
            ensure!(!has(SECRET), "{}", file.display());
            stored |= has("refused the key [PROBE_SECRET]");
        }
    }
    ensure!(stored, "the server did not store the error");
    Ok(())
}

#[test]
fn a_missing_or_reserved_variable_stops_the_start() -> Result<()> {
    let mut probe = Probe::new()?;
    probe.env("EMPTY", "");
    for (name, expected) in [
        ("UNSET", "UNSET to @team/probe, but UNSET is not set"),
        ("EMPTY", "EMPTY to @team/probe, but EMPTY is not set"),
        ("PATH", "cannot give PATH to @team/probe"),
        ("NODE_OPTIONS", "cannot give NODE_OPTIONS to @team/probe"),
        ("A=B", "takes names of variables"),
    ] {
        probe.settings["extensionEnvironment"] = json!({"@team/probe": [name]});
        let message = probe.refused()?;
        ensure!(message.contains(expected), "{message}");
    }
    probe.env("PRESENT", SECRET);
    probe.settings["extensionEnvironment"] = json!({"@team/prob": ["PRESENT"]});
    let server = probe.start()?;
    let log = server.log();
    ensure!(
        log.contains("has no such package") && !log.contains(SECRET),
        "{log}"
    );
    Ok(())
}
