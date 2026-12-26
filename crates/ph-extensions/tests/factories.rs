use anyhow::Result;
use ph_api::Host;
use ph_extensions::{Node, NodeOptions, NodeProcessor, Runner, Value, json};
use ph_sdk::{Action, Client, Reactor, system_models};
use std::path::Path;

use crate::support::{Place, on_each_host, root};

on_each_host! {
    standard_factory_delivers_per_drive_filters_snapshots_and_recovers,
    install_on_empty_reactor_keeps_the_original_current_boundary,
}

async fn open(place: Place, reactor: &Reactor, output: &Path) -> Result<(Runner, Node)> {
    let options = NodeOptions {
        project_root: root(),
        output: ph_extensions::Output::Print,
        ..Default::default()
    };
    let entry = place.entry(
        "./interop/processor.ts",
        "processorFactory",
        "processor",
        json!({"allowDispatch":true,"config":{"output":output}}),
    )?;
    let processor = NodeProcessor::open(entry, options)
        .await?
        .with_host(Host::open(reactor.clone()))
        .await?;
    let node = processor.node();
    Ok((Runner::new(reactor.clone(), processor)?, node))
}
fn events(path: &Path) -> Vec<Value> {
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}
fn goals(rows: &[Value], mode: &str) -> Vec<Value> {
    rows.iter()
        .filter(|r| r["event"] == "SET_GOAL" && r["mode"] == mode)
        .map(|r| r["goal"].clone())
        .collect()
}
fn set(goal: &str) -> Action {
    Action::new("SET_GOAL", json!({"goal":goal}))
}

async fn standard_factory_delivers_per_drive_filters_snapshots_and_recovers(
    place: Place,
) -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let output = tmp.path().join("log.jsonl");
    let mut registry = ph_examples::registry()?;
    system_models::register(&mut registry)?;
    let reactor = Reactor::memory(registry)?;
    let client = Client::new(reactor.clone());
    let drive = client.create_named(system_models::DRIVE, "Team").await?;
    let file = client
        .drive(&drive.key())
        .create(ph_examples::SPRINT, "Board", None)
        .await?;
    let other = client.create_named(ph_examples::SPRINT, "Outside").await?;
    client.apply(&other.key(), set("unrelated")).await?;
    client.apply(&file.key(), set("first")).await?;
    client.apply(&file.key(), set("last")).await?;
    let (runner, node) = open(place, &reactor, &output).await?;
    runner.catch_up().await?;
    let log = events(&output);
    // A document outside the drive arrives as well.
    assert_eq!(goals(&log, "exact"), ["unrelated", "first", "last"]);
    assert_eq!(goals(&log, "latest"), ["unrelated", "last", "last"]);
    assert_eq!(goals(&log, "collapse"), ["unrelated", "last"]);
    assert_eq!(goals(&log, "operations"), vec![Value::Null; 3]);
    assert!(goals(&log, "current").is_empty());
    assert_eq!(log.iter().filter(|v| v["event"] == "open").count(), 1);
    client.apply(&file.key(), set("mirror")).await?;
    runner.catch_up().await?;
    assert_eq!(
        client.read().require(&file.key()).await?.state["global"]["tasks"][0]["id"],
        "mirror"
    );
    assert_eq!(
        goals(&events(&output), "operations").last().unwrap(),
        "mirror"
    );
    node.close().await?;
    assert_eq!(
        events(&output)
            .iter()
            .filter(|v| v["event"] == "close")
            .count(),
        5
    );
    client.apply(&file.key(), set("offline")).await?;
    let (runner, node) = open(place, &reactor, &output).await?;
    runner.catch_up().await?;
    assert_eq!(goals(&events(&output), "current"), ["mirror", "offline"]);
    // A link delivers nothing of the document again.
    let before = goals(&events(&output), "exact");
    client.drive(&drive.key()).add(&other, None).await?;
    runner.catch_up().await?;
    assert_eq!(goals(&events(&output), "exact"), before);
    assert_eq!(goals(&events(&output), "current"), ["mirror", "offline"]);
    let head = runner.checkpoint().await?.ordinal;
    runner.reset().await?;
    assert_eq!(
        events(&output)
            .iter()
            .filter(|v| v["event"] == "clear")
            .count(),
        1
    );
    assert_eq!(runner.checkpoint().await?.ordinal, 0);
    assert_eq!(runner.catch_up().await?.ordinal, head);
    node.close().await?;
    Ok(())
}

async fn install_on_empty_reactor_keeps_the_original_current_boundary(place: Place) -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let output = tmp.path().join("log.jsonl");
    let mut registry = ph_examples::registry()?;
    system_models::register(&mut registry)?;
    let reactor = Reactor::memory(registry)?;
    let (runner, node) = open(place, &reactor, &output).await?;
    assert_eq!(runner.catch_up().await?.ordinal, 0);
    node.close().await?;
    let client = Client::new(reactor.clone());
    let drive = client.create_named(system_models::DRIVE, "Offline").await?;
    let file = client
        .drive(&drive.key())
        .create(ph_examples::SPRINT, "Flight", None)
        .await?;
    client.apply(&file.key(), set("first edit")).await?;
    let (runner, node) = open(place, &reactor, &output).await?;
    runner.catch_up().await?;
    assert_eq!(goals(&events(&output), "current"), ["first edit"]);
    node.close().await?;
    let (runner, node) = open(place, &reactor, &output).await?;
    runner.reset().await?;
    assert_eq!(
        events(&output)
            .iter()
            .filter(|v| v["event"] == "clear")
            .count(),
        1
    );
    node.close().await?;
    Ok(())
}
