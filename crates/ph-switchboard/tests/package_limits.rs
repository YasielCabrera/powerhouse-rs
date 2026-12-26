//! The limits of package code, and what is left of a package that meets one.
use anyhow::{Result, ensure};
use serde_json::{Value, json};
#[path = "support/probe.rs"]
mod probe;
use probe::{Probe, Server, until};

fn probe() -> Result<Probe> {
    let mut probe = Probe::new()?;
    probe.package("@team/probe", &[("subgraph", "Probe")])?;
    Ok(probe)
}
async fn refused(server: &Server, action: &str, input: &str) -> Result<Value> {
    let query = format!(r#"{{teamprobe(action:"{action}",input:"{input}")}}"#);
    Ok(server.post(&query, &[]).await?["errors"][0].take())
}

#[tokio::test]
async fn a_resolver_has_the_time_of_a_request() -> Result<()> {
    let probe = probe()?;
    let server = probe.start()?;
    ensure!(server.ask("probe", "wait", "12000").await?.is_u64());
    server.stop()
}

#[tokio::test]
async fn a_slow_call_ends_alone_and_a_stuck_process_starts_again() -> Result<()> {
    let mut probe = probe()?;
    probe.settings["extensionLimits"] = json!({"callSeconds": 30});
    probe.env("PH_EXTENSION_CALL_SECONDS", "2");
    let server = probe.start()?;
    let process = server.ask("probe", "process", "").await?;
    let sibling = async {
        tokio::time::sleep(std::time::Duration::from_millis(1000)).await;
        server.ask("probe", "wait", "1900").await
    };
    let (slow, sibling) = tokio::join!(refused(&server, "wait", "60000"), sibling);
    let slow = slow?;
    ensure!(slow["extensions"]["code"] == "TIMEOUT", "{slow}");
    let expected = "@team/probe did not answer in 2 seconds";
    ensure!(slow["message"] == expected, "{slow}");
    ensure!(sibling? == process, "the slow call ended the process");
    ensure!(server.log().contains(expected), "{}", server.log());

    let stuck = refused(&server, "block", "").await?;
    ensure!(stuck["extensions"]["code"] == "TIMEOUT", "{stuck}");
    until("the stuck process did not end", || {
        server
            .log()
            .contains("it did not stop a call that the host ended")
    })
    .await?;
    ensure!(server.ask("probe", "process", "").await? != process);
    server.stop()
}

#[tokio::test]
async fn the_default_limit_names_the_package_before_the_request_ends() -> Result<()> {
    let mut probe = probe()?;
    probe.settings["server"]["requestSeconds"] = json!(3);
    let server = probe.start()?;
    let late = refused(&server, "wait", "60000").await?;
    ensure!(late["extensions"]["code"] == "TIMEOUT", "{late}");
    let expected = "@team/probe did not answer in 2.7 seconds";
    ensure!(server.log().contains(expected), "{}", server.log());
    server.stop()
}

#[tokio::test]
async fn a_late_transaction_does_not_block_the_next_call() -> Result<()> {
    let mut probe = probe()?;
    probe.settings["extensionLimits"] = json!({"callSeconds": 2});
    let server = probe.start()?;
    // The first call also starts the database, which can take longer.
    until_ready(&server).await?;
    let late = refused(&server, "hold", "").await?;
    ensure!(late["extensions"]["code"] == "TIMEOUT", "{late}");
    ensure!(server.ask("probe", "together", "3").await? == 3);
    // The rest of the transaction must not run on its own.
    tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
    ensure!(server.ask("probe", "held", "").await? == false);
    server.stop()
}
async fn until_ready(server: &Server) -> Result<()> {
    for _ in 0..10 {
        if server.ask("probe", "together", "1").await.is_ok() {
            return Ok(());
        }
    }
    anyhow::bail!("no database: {}", server.log())
}

#[tokio::test]
async fn an_unused_process_ends_and_its_tables_stay() -> Result<()> {
    let mut probe = probe()?;
    probe.settings["extensionLimits"] = json!({"idleSeconds": 2});
    let server = probe.start()?;
    until_ready(&server).await?;
    let first = server.ask("probe", "process", "").await?;
    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
    let second = server.ask("probe", "process", "").await?;
    ensure!(second != first, "the process did not end");
    ensure!(server.ask("probe", "together", "3").await? == 3);
    server.stop()
}

#[tokio::test]
async fn a_message_and_a_processor_have_limits() -> Result<()> {
    let mut probe = probe()?;
    probe.settings["node"]["drives"] = json!([{"slug": "work", "name": "Work"}]);
    probe.settings["extensionLimits"] =
        json!({"processorSeconds": 1, "maxMessageBytes": 1024 * 1024});
    probe.package("@team/slow", &[("processor", "badProcessor")])?;
    let server = probe.start()?;
    let text = server.ask("probe", "text", "900000").await?;
    ensure!(text.as_str().is_some_and(|text| text.len() == 900_000));
    let large = refused(&server, "text", "1100000").await?;
    ensure!(!large.is_null(), "the answer is over the limit");
    ensure!(server.ask("probe", "text", "1").await? == "x");
    until("the processor has no limit", || {
        server.log().contains("processor deadline of ")
    })
    .await?;
    server.stop()
}

#[tokio::test]
async fn a_plugin_survives_a_slow_route() -> Result<()> {
    let mut probe = Probe::new()?;
    probe.settings["extensionLimits"] = json!({"callSeconds": 1});
    probe.package("@team/plugin", &[("plugin", "plugin")])?;
    let server = probe.start()?;
    let route = format!("{}/api/@team/plugin/wait?wait=", server.url());
    let late = reqwest::get(format!("{route}60000")).await?;
    ensure!(late.status() == 504, "{}", late.text().await?);
    ensure!(late.json::<Value>().await?["code"] == "TIMEOUT");
    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    let next = reqwest::get(format!("{route}0")).await?;
    ensure!(next.status() == 200, "{}", server.log());
    server.stop()
}

#[tokio::test]
async fn a_package_without_memory_is_named_and_starts_again() -> Result<()> {
    let mut probe = probe()?;
    probe.settings["extensionLimits"] = json!({"workerMemoryMb": 128});
    let server = probe.start()?;
    let mut process = server.ask("probe", "process", "").await?;
    let reason = "it used more memory than its workerMemoryMb of 128";
    for fill in ["fillAtOnce", "fill"] {
        let error = refused(&server, fill, "").await?.to_string();
        ensure!(error.contains(reason), "{fill}: {error}");
        let next = server.ask("probe", "process", "").await?;
        ensure!(next != process, "{fill}");
        process = next;
    }
    until("the reason is not in the log", || {
        // The failed request can have its line first, without the package.
        let log = server.log();
        log.lines()
            .any(|line| line.contains(reason) && line.contains("@team/probe"))
    })
    .await?;
    server.stop()
}

#[test]
fn an_invalid_limit_stops_the_start() -> Result<()> {
    let mut probe = Probe::new()?;
    for (name, value) in [
        ("callSeconds", 0_u64),
        ("callSeconds", 3601),
        ("processorSeconds", 0),
        ("workerMemoryMb", 127),
        ("maxMessageBytes", 1000),
        ("maxMessageBytes", 1 << 30),
        ("idleSeconds", 86_401),
    ] {
        probe.settings["extensionLimits"] = json!({ name: value });
        let message = probe.refused()?;
        let expected = format!("extensionLimits.{name} must be between");
        ensure!(message.contains(&expected), "{message}");
    }
    probe.settings["extensionLimits"] = Value::Null;
    let settings = probe.settings.as_object_mut();
    settings.expect("settings").remove("extensionLimits");
    for name in [
        "PH_EXTENSION_CALL_SECONDS",
        "PH_EXTENSION_PROCESSOR_SECONDS",
        "PH_EXTENSION_WORKER_MEMORY_MB",
        "PH_EXTENSION_MAX_MESSAGE_BYTES",
        "PH_EXTENSION_IDLE_SECONDS",
    ] {
        probe.env = vec![(name.into(), "many".into())];
        let message = probe.refused()?;
        ensure!(message.contains(name), "{message}");
    }
    Ok(())
}
