//! The log of the server has the output of package code.
use anyhow::{Context, Result, ensure};
use serde_json::json;
#[path = "support/probe.rs"]
mod probe;
use probe::{Probe, until};

const SECRET: &str = "probe-secret-4711";

fn probe() -> Result<Probe> {
    let mut probe = Probe::new()?;
    probe.env("NO_COLOR", "1");
    probe.env("RUST_LOG", "info,package=debug");
    probe.env("PROBE_SECRET", SECRET);
    probe.settings["extensionEnvironment"] = json!({"@team/probe": ["PROBE_SECRET"]});
    // The job shares the process, and the log still names the right export.
    probe.package(
        "@team/probe",
        &[("subgraph", "Probe"), ("job", "jobObject")],
    )?;
    Ok(probe)
}

#[tokio::test]
async fn output_reaches_the_log_with_its_level_and_package() -> Result<()> {
    let probe = probe()?;
    let server = probe.start()?;
    let text = format!("key {SECRET} \u{1b}[31mred\u{1b}[0m\n  INFO a forged line");
    server.ask("probe", "log", &text).await?;
    until("the output is not in the log", || {
        server.log().matches("a forged line").count() == 5
    })
    .await?;
    let log = server.log();
    let named = r#"package="@team/probe" extension="Probe""#;
    for (level, word) in [
        ("DEBUG", "debug"),
        ("INFO", "info"),
        ("WARN", "warn"),
        ("ERROR", "error"),
        ("INFO", "raw"),
    ] {
        let expected = format!("{level} package: {word} key [PROBE_SECRET] red {named}");
        ensure!(log.contains(&expected), "{expected}\n{log}");
    }
    for line in log.lines().filter(|line| line.contains("a forged line")) {
        ensure!(
            line.contains(" package: ") && line.ends_with(named),
            "{line}"
        );
    }
    ensure!(!log.contains(SECRET), "{log}");
    server.stop()
}

#[tokio::test]
async fn an_uncaught_error_is_in_the_log_with_its_stack() -> Result<()> {
    let probe = probe()?;
    let server = probe.start()?;
    let query = r#"{teamprobe(action:"crash",input:"The probe broke")}"#;
    let answer = server.post(query, &[]).await?.to_string();
    ensure!(
        answer.contains("the process of the package ended"),
        "{answer}"
    );
    until("the end of the process is not in the log", || {
        server.log().contains("the process of the package ended")
    })
    .await?;
    let log = server.log();
    ensure!(
        log.contains("ERROR package: Error: The probe broke"),
        "{log}"
    );
    ensure!(log.contains("at Timeout.crashOfTheProbe"), "{log}");
    // The next call gets a new process.
    server.ask("probe", "environment", "PROBE_SECRET").await?;
    server.stop()
}

#[tokio::test]
async fn a_package_that_logs_in_a_loop_does_not_wait_or_grow() -> Result<()> {
    let probe = probe()?;
    let server = probe.start()?;
    let cost = server.ask("probe", "flood", "flood ").await?;
    ensure!(
        cost["milliseconds"].as_f64().context("time")? < 5_000.0,
        "{cost}"
    );
    ensure!(cost["grownMb"].as_f64().context("memory")? < 64.0, "{cost}");
    until("the loss is not in the log", || {
        server.log().contains("the package writes too much output")
    })
    .await?;
    ensure!(server.log().len() < 1024 * 1024, "{}", server.log().len());
    server.stop()
}
