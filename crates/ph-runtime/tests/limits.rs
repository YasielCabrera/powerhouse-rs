//! The limits that an operator sets in a configuration file.
use anyhow::{Context, Result, ensure};
use ph_packages::Capture;
use ph_runtime::{Config, Runtime};
use ph_sdk::{Action, Job};
use serde_json::{Value, json};
use std::path::Path;

const NAME: &str = "@team/reducers";
const MODEL: &str = "lab/reducers";
const MIB: usize = 1 << 20;

/// A package with the model of `interop/reducers.ts`, whose reducers can also
/// loop or need all memory.
fn package() -> Result<tempfile::TempDir> {
    package_of(include_str!("../../../interop/reducers.ts"))
}
fn package_of(source: &str) -> Result<tempfile::TempDir> {
    let folder = tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR"))?;
    std::fs::write(folder.path().join("reducers.ts"), source)?;
    let manifest = Capture {
        name: NAME.into(),
        runtime: "node".into(),
        path: "reducers.ts".into(),
        selector: Some("Reducers".into()),
        ..Default::default()
    }
    .build(folder.path())?;
    std::fs::write(
        folder.path().join("powerhouse.json"),
        serde_json::to_vec(&manifest)?,
    )?;
    Ok(folder)
}
fn config(mut node: Value, package: Option<&Path>) -> Result<Config> {
    node["memory"] = json!(true);
    if let Some(folder) = package {
        node["packages"] = json!([folder.join("powerhouse.json")]);
    }
    Ok(serde_json::from_value(node)?)
}
async fn write(node: &Runtime, model: &str, actions: Vec<Action>) -> Result<Job> {
    let document = node.client.create_named(model, "Limited").await?;
    node.reactor().execute(&document.key(), actions).await
}
fn refused<T>(result: Result<T>, parts: &[&str]) -> Result<()> {
    let error = result.err().context("the limit has no effect")?;
    let error = format!("{error:#}");
    for part in parts {
        ensure!(error.contains(part), "{part}: {error}");
    }
    Ok(())
}
fn title(bytes: usize) -> Action {
    Action::new("SET_TITLE", json!({"title": "x".repeat(bytes)}))
}

#[tokio::test(flavor = "multi_thread")]
async fn job_limits_follow_the_settings_and_errors_name_them() -> Result<()> {
    let limits = json!({
        "maxActions": 10, "maxJobBytes": MIB, "maxQueuedJobs": 2, "readSeconds": 4
    });
    let node = Runtime::open(config(json!({"limits": limits}), None)?).await?;
    let goal = |text: String| Action::new("SET_GOAL", json!({"goal": text}));
    let short = || goal("short".into());
    // Copies of one action share its ID, so the server drops them. It refuses
    // them when the time in their signatures differs.
    let shorts = |count: usize| (0..count).map(|_| short()).collect::<Vec<_>>();
    let job = write(&node, ph_examples::SPRINT, shorts(10)).await?;
    let written = job.result.context("no result")?.appended;
    ensure!(written == 10, "{written} operations");
    refused(
        write(&node, ph_examples::SPRINT, shorts(11)).await,
        &["11 actions", "node.limits.maxActions is 10"],
    )?;
    refused(
        write(&node, ph_examples::SPRINT, vec![goal("x".repeat(MIB))]).await,
        &["node.limits.maxJobBytes is 1048576"],
    )?;
    let document = node
        .client
        .create_named(ph_examples::SPRINT, "Queue")
        .await?;
    node.reactor().pause_queue();
    // A turn that began before the pause can still take a job, so let it end.
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    let first = node
        .reactor()
        .submit(&document.key(), vec![short()])
        .await?;
    node.reactor()
        .submit(&document.key(), vec![short()])
        .await?;
    refused(
        node.reactor().submit(&document.key(), vec![short()]).await,
        &["QueueFullError", "node.limits.maxQueuedJobs is 2"],
    )?;
    refused(
        first.written().await,
        &["JobTimeoutError", "node.limits.readSeconds is 4"],
    )?;
    node.reactor().resume_queue().await?;
    first.readable().await?;
    node.close().await
}

/// The file of `ph-rs --config` has these settings at its top.
#[tokio::test]
async fn a_message_names_the_setting_as_its_file_does() -> Result<()> {
    let mut config = config(json!({"limits": {"maxActions": 10}}), None)?;
    config.place = "";
    let node = Runtime::open(config.clone()).await?;
    let goals = vec![Action::new("SET_GOAL", json!({"goal": "short"})); 11];
    let written = write(&node, ph_examples::SPRINT, goals).await;
    refused(written, &["The limit limits.maxActions is 10"])?;
    node.close().await?;
    config.limits.max_actions = Some(1);
    refused(config.validate(), &["limits.maxActions is 1,"])
}

#[test]
fn a_value_out_of_range_stops_the_start() -> Result<()> {
    for (settings, message) in [
        (
            json!({"limits": {"maxActions": 0}}),
            "node.limits.maxActions is 0, but it must be between 10 and 100000",
        ),
        (
            json!({"limits": {"readSeconds": 3601}}),
            "node.limits.readSeconds is 3601",
        ),
        (
            json!({"modelLimits": {"workerMemoryMb": 64}}),
            "node.modelLimits.workerMemoryMb is 64, but it must be between 128 and 65536",
        ),
        (
            json!({"modelLimits": {"packages": {"@team/a": {"callSeconds": 0}}}}),
            "node.modelLimits.packages.@team/a.callSeconds is 0",
        ),
    ] {
        refused(config(settings, None)?.validate(), &[message])?;
    }
    let unknown = json!({"modelLimits": {"packages": {"@team/a": {"packages": {}}}}});
    ensure!(config(unknown, None).is_err());
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn model_limits_follow_the_settings_and_errors_name_them() -> Result<()> {
    let folder = package()?;
    let limits = json!({
        "callSeconds": 600, "workerMemoryMb": 128, "maxMessageBytes": MIB,
        "packages": {NAME: {"callSeconds": 8}}
    });
    let node = json!({ "modelLimits": limits, "limits": {"maxRetries": 0} });
    let node = Runtime::open(config(node, Some(folder.path()))?).await?;
    for (action, setting) in [
        (Action::new("SPIN", json!({})), "callSeconds is 8 seconds"),
        (Action::new("HOARD", json!({})), "workerMemoryMb is 128 MB"),
        (title(MIB), "maxMessageBytes is 1048576"),
    ] {
        let setting = format!("node.modelLimits.{setting}");
        refused(write(&node, MODEL, vec![action]).await, &[&setting])?;
    }
    write(&node, MODEL, vec![title(1000)]).await?;
    node.close().await
}

/// The title is in the message of the first edit, and then in the state that
/// each other edit sends. One message has it once.
#[tokio::test(flavor = "multi_thread")]
async fn a_document_of_17_mb_needs_a_higher_limit_for_its_package() -> Result<()> {
    let folder = package()?;
    let size = 17_000_000;
    let node = Runtime::open(config(json!({}), Some(folder.path()))?).await?;
    let bump = || Action::new("BUMP", json!({}));
    refused(
        write(&node, MODEL, vec![title(size), bump()]).await,
        &["node.modelLimits.maxMessageBytes is 16777216"],
    )?;
    let smaller = write(&node, MODEL, vec![title(10_000_000), bump()]).await?;
    smaller.ensure_applied()?;
    node.close().await?;
    let limits = json!({"packages": {NAME: {"maxMessageBytes": 64 * MIB, "callSeconds": 60}}});
    let node = json!({ "modelLimits": limits });
    let node = Runtime::open(config(node, Some(folder.path()))?).await?;
    let job = write(&node, MODEL, vec![title(size), bump()]).await?;
    job.ensure_applied()?;
    let state = node.client.read().require(&job.key()).await?.state;
    ensure!(state["global"]["count"] == 1);
    ensure!(state["global"]["title"].as_str().map(str::len) == Some(size));
    node.close().await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_model_process_that_ends_once_does_not_fail_the_write() -> Result<()> {
    let marker = tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR"))?;
    let marker = marker.path().join("ended");
    // The process of the first call ends, and the next one works.
    let exit = format!(
        "const fs = process.getBuiltinModule('node:fs');
         if (!fs.existsSync({0})) {{ fs.writeFileSync({0}, ''); process.exit(3); }}",
        json!(marker)
    );
    let source = include_str!("../../../interop/reducers.ts");
    let folder = package_of(&source.replace("process.exit(3);", &exit))?;
    let node = Runtime::open(config(json!({}), Some(folder.path()))?).await?;
    let job = write(&node, MODEL, vec![Action::new("EXIT", json!({}))]).await?;
    ensure!(marker.exists());
    job.ensure_applied()?;
    ensure!(job.failed_attempts.len() <= 1, "{:?}", job.failed_attempts);
    node.close().await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_model_that_always_ends_its_process_stops_after_the_set_retries() -> Result<()> {
    let folder = package()?;
    let settings = json!({"limits": {"maxRetries": 1}});
    let node = Runtime::open(config(settings, Some(folder.path()))?).await?;
    let exit = vec![Action::new("EXIT", json!({}))];
    let failed = write(&node, MODEL, exit).await;
    refused(failed, &["Job failed after 2 attempts:"])?;
    node.close().await
}
