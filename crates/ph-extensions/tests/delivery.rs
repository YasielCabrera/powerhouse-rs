//! What a package processor is promised: its own position per drive, and
//! batches in order.
use anyhow::Result;
use ph_api::Host;
use ph_extensions::{
    Commit, Node, NodeOptions, NodeProcessor, PackageEntry, Runner, Value, inspect_processors, json,
};
use ph_processors::{CancellationToken, Priority, stored_processors};
use ph_sdk::{Action, Client, Document, Propagation, Reactor, system_models};
use std::path::{Path, PathBuf};

struct Bench {
    tmp: tempfile::TempDir,
    reactor: Reactor,
    client: Client,
}
impl Bench {
    fn new() -> Result<Self> {
        let mut registry = ph_examples::registry()?;
        system_models::register(&mut registry)?;
        let reactor = Reactor::memory(registry)?;
        Ok(Self {
            tmp: tempfile::tempdir()?,
            client: Client::new(reactor.clone()),
            reactor,
        })
    }
    fn output(&self) -> PathBuf {
        self.tmp.path().join("log.jsonl")
    }
    /// Make the processor throw, until `heal`.
    fn fail(&self, switch: &str) {
        std::fs::write(self.output().with_extension(format!("jsonl.{switch}")), "").unwrap();
    }
    fn heal(&self, switch: &str) {
        std::fs::remove_file(self.output().with_extension(format!("jsonl.{switch}"))).unwrap();
    }
    async fn open(&self) -> Result<(Runner, Node)> {
        self.open_on(&self.reactor).await
    }
    async fn open_on(&self, reactor: &Reactor) -> Result<(Runner, Node)> {
        self.open_with(Host::open(reactor.clone()), json!({})).await
    }
    async fn open_with(&self, host: Host, extra: Value) -> Result<(Runner, Node)> {
        let reactor = host.reactor.clone();
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../..")
            .canonicalize()?;
        let options = NodeOptions {
            project_root: root,
            inherit_stderr: true,
            max_frame_bytes: extra["frame"].as_u64().map_or(16 << 20, |n| n as usize),
            ..Default::default()
        };
        let entry = PackageEntry::trusted(
            "./interop/delivery.ts",
            "processorFactory",
            "processor",
            json!({"name":"delivery","config":{"output":self.output()}}),
        );
        let processor = NodeProcessor::open(entry, options)
            .await?
            .with_host(host)
            .await?;
        let node = processor.node();
        Ok((Runner::new(reactor, processor)?, node))
    }
    fn events(&self) -> Vec<Value> {
        read(&self.output())
    }
    fn goals(&self, drive: &Document, id: &str) -> Vec<String> {
        self.events()
            .iter()
            .filter(|r| r["event"] == "SET_GOAL" && r["drive"] == drive.header.id && r["id"] == id)
            .map(|r| r["goal"].as_str().unwrap().to_owned())
            .collect()
    }
    async fn drive(&self, name: &str) -> Result<(Document, Document)> {
        let drive = self.client.create_named(system_models::DRIVE, name).await?;
        let file = self
            .client
            .drive(&drive.key())
            .create(ph_examples::SPRINT, name, None)
            .await?;
        Ok((drive, file))
    }
    /// The entry of a processor in the inspection API.
    async fn status(&self, runner: &Runner, id: &str) -> Result<Value> {
        let head = self.reactor.store().head().await?;
        let runners = [runner.clone()];
        let all = inspect_processors("processors", "host", head, &runners, |_| false).await?;
        let found = all
            .as_array()
            .unwrap()
            .iter()
            .find(|p| p["processorId"] == id);
        Ok(found.cloned().unwrap_or_default())
    }
    async fn goal(&self, file: &Document, goal: &str) -> Result<()> {
        self.client
            .apply(&file.key(), Action::new("SET_GOAL", json!({"goal":goal})))
            .await?;
        Ok(())
    }
}
fn read(path: &Path) -> Vec<Value> {
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

/// Exactly what version 0.1 stored: one state for all drives. The first
/// member is the drive.
async fn downgrade(b: &Bench, members: &[&Document]) -> Result<()> {
    let store = b.reactor.store();
    let saved = store.get("processor.checkpoint", "delivery").await?;
    let mut checkpoint = saved.value.unwrap();
    let at = checkpoint["ordinal"].clone();
    let positions: serde_json::Map<_, _> = members
        .iter()
        .map(|d| (d.header.id.clone(), at.clone()))
        .collect();
    checkpoint["state"] = json!({"installedAt":0,"last":at,"deliveries":9,
        "positions":{members[0].key().storage_key():positions}});
    let mut batch = Commit::default();
    batch
        .guard("processor.checkpoint", "delivery", saved.revision)
        .put("processor.checkpoint", "delivery", checkpoint);
    for row in store.scan("processor.drive", "", None, 100).await? {
        batch.delete("processor.drive", row.key);
    }
    store.commit(batch).await?;
    Ok(())
}

#[tokio::test]
async fn a_failing_record_does_not_stop_another_drive() -> Result<()> {
    let b = Bench::new()?;
    let (one, bad) = b.drive("One").await?;
    let (two, good) = b.drive("Two").await?;
    let (runner, node) = b.open().await?;
    runner.catch_up().await?;
    b.fail("poison");
    b.goal(&bad, "poison").await?;
    let _ = runner.step().await;
    b.goal(&bad, "after").await?;
    b.goal(&good, "steady").await?;
    let _ = runner.step().await;
    assert_eq!(b.goals(&two, "all"), ["steady"]);
    assert!(b.goals(&one, "all").is_empty());
    node.close().await
}

#[tokio::test]
async fn waiting_operations_arrive_in_batches_and_in_order() -> Result<()> {
    let b = Bench::new()?;
    let (one, file) = b.drive("One").await?;
    let goals: Vec<_> = (0..500).map(|n| format!("goal {n}")).collect();
    for chunk in goals.chunks(50) {
        let actions = chunk
            .iter()
            .map(|g| Action::new("SET_GOAL", json!({"goal":g})))
            .collect();
        b.client.execute(&file.key(), actions).await?;
    }
    let (runner, node) = b.open().await?;
    runner.catch_up().await?;
    assert_eq!(b.goals(&one, "content"), goals);
    let calls = b
        .events()
        .iter()
        .filter(|r| r["event"] == "batch" && r["id"] == "content")
        .count();
    assert!(calls <= 10, "{calls} calls");
    node.close().await
}

#[tokio::test]
async fn a_document_without_its_model_does_not_hold_back_the_others() -> Result<()> {
    let b = Bench::new()?;
    let (one, file) = b.drive("One").await?;
    let (two, other) = b.drive("Two").await?;
    let (runner, node) = b.open().await?;
    runner.catch_up().await?;
    let legacy = b
        .client
        .drive(&one.key())
        .create(ph_examples::DRIVE, "Legacy", None)
        .await?;
    b.goal(&file, "first").await?;
    b.goal(&other, "second").await?;
    node.close().await?;

    let mut registry = ph_sdk::Registry::default();
    for model in ph_examples::registry()?.iter() {
        if model.id() != ph_examples::DRIVE {
            registry.register(model.clone())?;
        }
    }
    system_models::register(&mut registry)?;
    let reactor = Reactor::builder(registry)
        .store(b.reactor.store().clone())
        .build()?;
    reactor.recover().await?;
    let (runner, node) = b.open_on(&reactor).await?;
    tokio::time::timeout(std::time::Duration::from_secs(20), runner.catch_up()).await??;
    assert_eq!(b.goals(&one, "all"), ["first"]);
    assert_eq!(b.goals(&two, "all"), ["second"]);
    let events = b.events();
    let row = events
        .iter()
        .find(|r| r["document"] == legacy.header.id && r["id"] == "all")
        .unwrap();
    assert_eq!(row["state"], false, "delivered without a state: {row}");
    node.close().await
}

#[tokio::test]
async fn a_parked_record_shows_its_error_and_a_retry_delivers_in_order() -> Result<()> {
    let b = Bench::new()?;
    let (one, file) = b.drive("One").await?;
    let (runner, node) = b.open().await?;
    runner.catch_up().await?;
    b.fail("poison");
    b.goal(&file, "before").await?;
    b.goal(&file, "poison").await?;
    runner.catch_up().await?;
    b.goal(&file, "after").await?;
    runner.catch_up().await?;
    let id = format!("delivery:{}:1", one.header.id);
    let status = b.status(&runner, &id).await?;
    assert_eq!(status["status"], "errored", "{status}");
    assert_eq!(status["phase"], "errored");
    assert_eq!(status["driveId"], one.header.id);
    assert_eq!(status["lastError"], "poisoned by all");
    assert!(status["lastErrorTimestampUtcMs"].is_u64());
    assert!(runner.lag().await? > 0);
    node.close().await?;

    // A restart neither retries the record nor forgets why it stopped.
    let calls = b.events().len();
    let (runner, node) = b.open().await?;
    runner.catch_up().await?;
    assert!(b.events()[calls..].iter().all(|r| r["event"] != "batch"));
    assert_eq!(b.status(&runner, &id).await?, status);
    assert!(!b.goals(&one, "all").contains(&"after".into()));

    b.heal("poison");
    let calls = b.events().len();
    runner.retry(&id).await?;
    runner.catch_up().await?;
    let delivered: Vec<_> = b.events()[calls..]
        .iter()
        .filter(|r| r["id"] == "all" && r["event"] == "SET_GOAL")
        .map(|r| r["goal"].clone())
        .collect();
    assert_eq!(delivered, ["before", "poison", "after"]);
    assert_eq!(b.status(&runner, &id).await?["status"], "active");
    // Only the record that was named is retried.
    let other = format!("delivery:{}:0", one.header.id);
    assert_eq!(b.status(&runner, &other).await?["status"], "errored");
    node.close().await
}

#[tokio::test]
async fn a_factory_that_throws_stops_only_its_own_drive() -> Result<()> {
    let b = Bench::new()?;
    let (one, first) = b.drive("One").await?;
    let (two, second) = b.drive("Two").await?;
    b.fail("refuse");
    let (runner, node) = b.open().await?;
    b.goal(&first, "missed").await?;
    b.goal(&second, "steady").await?;
    runner.catch_up().await?;
    assert_eq!(b.goals(&two, "all"), ["steady"]);
    let status = b
        .status(&runner, &format!("delivery:{}:0", one.header.id))
        .await?;
    assert_eq!(status["lastError"], "no processors for this drive");
    b.heal("refuse");
    runner.retry("delivery").await?;
    runner.catch_up().await?;
    assert_eq!(b.goals(&one, "all"), ["missed"]);
    assert_eq!(b.goals(&two, "all"), ["steady"]);
    node.close().await
}

#[tokio::test]
async fn positions_of_the_previous_layout_neither_replay_nor_skip() -> Result<()> {
    let b = Bench::new()?;
    let (one, file) = b.drive("One").await?;
    let (gone, _) = b.drive("Gone").await?;
    b.goal(&file, "old").await?;
    b.client.delete(&gone.key(), Propagation::Orphan).await?;
    let (runner, node) = b.open().await?;
    runner.catch_up().await?;
    node.close().await?;

    downgrade(&b, &[&one, &file]).await?;
    let store = b.reactor.store();
    let saved = store.get("processor.checkpoint", "delivery").await?;
    let mut checkpoint = saved.value.unwrap();
    checkpoint["state"]["positions"][gone.key().storage_key()] = json!({});
    let mut batch = Commit::default();
    batch.put("processor.checkpoint", "delivery", checkpoint);
    store.commit(batch).await?;
    b.goal(&file, "offline").await?;
    let other = b
        .client
        .create_named(ph_examples::SPRINT, "Outside")
        .await?;
    b.goal(&other, "history").await?;
    b.client.drive(&one.key()).add(&other, None).await?;

    let before = b.events().len();
    let (runner, node) = b.open().await?;
    runner.catch_up().await?;
    let events = b.events();
    let goals: Vec<_> = events[before..]
        .iter()
        .filter(|r| r["event"] == "SET_GOAL" && r["id"] == "all")
        .map(|r| r["goal"].clone())
        .collect();
    assert_eq!(goals, ["offline", "history"]);
    node.close().await
}

#[tokio::test]
async fn a_stopped_host_can_be_told_to_retry_or_replay() -> Result<()> {
    let b = Bench::new()?;
    let (one, file) = b.drive("One").await?;
    b.fail("poison");
    b.goal(&file, "first").await?;
    b.goal(&file, "poison").await?;
    let (runner, node) = b.open().await?;
    runner.catch_up().await?;
    node.close().await?;
    b.heal("poison");
    let id = format!("delivery:{}:1", one.header.id);
    let stored = stored_processors(&b.reactor).await?;
    assert_eq!(b.status(&stored[0], &id).await?["status"], "errored");
    stored[0].retry("delivery").await?;
    let (runner, node) = b.open().await?;
    runner.catch_up().await?;
    assert_eq!(b.goals(&one, "all"), ["first", "first", "poison"]);
    assert_eq!(runner.lag().await?, 0);
    node.close().await?;

    let count = b.goals(&one, "all").len();
    let stored = stored_processors(&b.reactor).await?;
    let from = stored[0].first_ordinal(&id).await?;
    stored[0].rerun(&id, from, false).await?;
    let content = b.goals(&one, "content");
    let (runner, node) = b.open().await?;
    runner.catch_up().await?;
    assert_eq!(b.goals(&one, "all")[count..], ["first", "poison"]);
    assert_eq!(b.goals(&one, "content"), content);
    node.close().await?;

    // Also the positions that version 0.1 left behind, before any new start.
    downgrade(&b, &[&one, &file]).await?;
    let stored = stored_processors(&b.reactor).await?;
    stored[0].rerun("delivery", 0, false).await?;
    let (runner, node) = b.open().await?;
    runner.catch_up().await?;
    let goals = b.goals(&one, "content");
    assert_eq!(goals[content.len()..], ["first", "poison"]);
    node.close().await
}

#[tokio::test]
async fn a_misused_service_call_does_not_stop_another_drive() -> Result<()> {
    let b = Bench::new()?;
    let (one, bad) = b.drive("One").await?;
    let (two, good) = b.drive("Two").await?;
    let host = Host::open(b.reactor.clone());
    let extra = json!({"frame":200_000});
    let (runner, node) = b.open_with(host, extra).await?;
    b.goal(&bad, "unawaited").await?;
    b.goal(&good, "first").await?;
    runner.catch_up().await?;
    assert_eq!(b.goals(&one, "all"), ["unawaited"]);
    assert_eq!(b.goals(&two, "all"), ["first"]);

    // Two operations that do not fit in one answer of the host.
    for part in ["a", "b"] {
        b.goal(&bad, &format!("large {}", part.repeat(120_000)))
            .await?;
    }
    b.goal(&good, "second").await?;
    runner.catch_up().await?;
    assert_eq!(b.goals(&two, "all"), ["first", "second"]);
    let id = format!("delivery:{}:1", one.header.id);
    let status = b.status(&runner, &id).await?;
    let error = status["lastError"].as_str().unwrap_or_default();
    assert!(error.contains("answer too large"), "{status}");
    node.close().await
}

#[tokio::test]
async fn new_edits_do_not_wait_for_a_paused_replay() -> Result<()> {
    let b = Bench::new()?;
    let (one, file) = b.drive("One").await?;
    let (runner, node) = b.open().await?;
    b.goal(&file, "old").await?;
    runner.catch_up().await?;
    // The errored processor waits for its retry, and the retry for a slot.
    b.fail("poison");
    b.goal(&file, "poison").await?;
    runner.catch_up().await?;
    b.heal("poison");
    let content = format!("delivery:{}:0", one.header.id);
    runner.retry(&content).await?;
    runner.catch_up().await?;
    let priority = Priority::default();
    priority.set("fixed", Some(0))?;
    let live = runner.clone().controlled_by(priority);
    let all = format!("delivery:{}:1", one.header.id);
    runner.retry(&all).await?;
    let stop = CancellationToken::new();
    let task = tokio::spawn({
        let stop = stop.clone();
        async move { live.run(stop).await }
    });
    let wait = async {
        while !b.goals(&one, "content").contains(&"live".into()) {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            b.goal(&file, "live").await?;
        }
        Ok::<_, anyhow::Error>(())
    };
    let waited = tokio::time::timeout(std::time::Duration::from_secs(10), wait).await;
    stop.cancel();
    task.await??;
    waited??;
    assert!(!b.goals(&one, "all").contains(&"live".into()));
    node.close().await
}
