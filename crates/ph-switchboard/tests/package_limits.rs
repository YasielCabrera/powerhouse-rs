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
    let process = server.ask("probe", "process", "").await?;
    let error = refused(&server, "fill", "").await?.to_string();
    let reason = "it used more memory than its workerMemoryMb of 128";
    ensure!(error.contains(reason), "{error}");
    until("the reason is not in the log", || {
        let log = server.log();
        let line = log.lines().find(|line| line.contains(reason));
        line.is_some_and(|line| line.contains("@team/probe"))
    })
    .await?;
    ensure!(server.ask("probe", "process", "").await? != process);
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
    ] {
        probe.env = vec![(name.into(), "many".into())];
        let message = probe.refused()?;
        ensure!(message.contains(name), "{message}");
    }
    Ok(())
}
