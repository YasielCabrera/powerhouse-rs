//! What a package processor is promised: its own position per drive, the
//! deletion as its last delivery, and batches in order.
use crate::{
    support::{Place, on_each_host},
    watched::Watched,
};
use anyhow::Result;
use ph_api::Host;
use ph_extensions::{
    Commit, Node, NodeOptions, NodeProcessor, Runner, Value, inspect_processors, json,
};
use ph_identity::{Authorization, AuthorizationPolicy, Credentials};
use ph_processors::{CancellationToken, Priority, stored_processors};
use ph_rt::duty::{self, Budget, Duty, Next};
use ph_sdk::{Action, Client, Document, Propagation, Reactor, reactor::Config, system_models};
use ph_store::{MemoryStore, Store};
use ph_wire::{millis_iso, parse_millis};
use std::{
    path::{Path, PathBuf},
    sync::{Arc, atomic::Ordering::SeqCst},
    time::Duration,
};

on_each_host! {
    a_failing_record_does_not_stop_another_drive,
    waiting_operations_arrive_in_batches_and_in_order,
    a_document_without_its_model_does_not_hold_back_the_others,
    a_parked_record_shows_its_error_and_a_retry_delivers_in_order,
    a_factory_that_throws_stops_only_its_own_drive,
    positions_of_the_previous_layout_neither_replay_nor_skip,
    a_failed_deletion_stays_listed_until_a_retry_delivers_it,
    deletions_and_purges_survive_a_restart_before_their_delivery,
    a_document_closed_to_readers_still_reaches_the_processors,
    a_changed_group_delivers_the_edits_that_it_decides_again,
    a_dispatch_returns_before_its_write_is_projected,
    a_refused_member_names_what_to_use_instead,
    a_stopped_host_can_be_told_to_retry_or_replay,
    a_misused_service_call_does_not_stop_another_drive,
    a_drive_deleted_while_its_factory_fails_still_gets_its_deletion,
    a_replay_keeps_every_deletion_that_is_owed,
    a_factory_without_clear_is_not_cleared_and_keeps_what_it_owes,
    new_edits_do_not_wait_for_a_paused_replay,
}

struct Bench {
    place: Place,
    tmp: tempfile::TempDir,
    reactor: Reactor,
    client: Client,
}
impl Bench {
    fn new(place: Place) -> Result<Self> {
        Self::on(place, Arc::new(MemoryStore::default()))
    }
    fn on(place: Place, store: Arc<dyn Store>) -> Result<Self> {
        Self::with(place, store, Config::default())
    }
    fn with(place: Place, store: Arc<dyn Store>, config: Config) -> Result<Self> {
        let mut registry = ph_examples::registry()?;
        system_models::register(&mut registry)?;
        registry.register(system_models::document_drive::model()?)?;
        let builder = Reactor::builder(registry).config(config);
        let reactor = builder.store(store).build()?;
        Ok(Self {
            place,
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
        self.fail_in(switch, "");
    }
    /// The same for the processors of one drive.
    fn fail_in(&self, switch: &str, drive: &str) {
        let file = self.output().with_extension(format!("jsonl.{switch}"));
        std::fs::write(file, drive).unwrap();
    }
    fn heal(&self, switch: &str) {
        std::fs::remove_file(self.output().with_extension(format!("jsonl.{switch}"))).unwrap();
    }
    async fn open(&self) -> Result<(Runner, Node)> {
        self.open_on(&self.reactor).await
    }
    async fn open_on(&self, reactor: &Reactor) -> Result<(Runner, Node)> {
        self.open_with(Host::open(reactor.clone()), json!({"allowDispatch":true}))
            .await
    }
    async fn open_with(&self, host: Host, extra: Value) -> Result<(Runner, Node)> {
        let reactor = host.reactor.clone();
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../..")
            .canonicalize()?;
        let options = NodeOptions {
            project_root: root,
            output: ph_extensions::Output::Print,
            max_frame_bytes: extra["frame"].as_u64().map_or(16 << 20, |n| n as usize),
            ..Default::default()
        };
        let mut settings = json!({"name":"delivery","allowDispatch":extra["allowDispatch"],
            "config":{"output":(extra["empty"] != true).then(|| self.output()),"single":extra["single"]}});
        settings["config"]
            .as_object_mut()
            .unwrap()
            .retain(|_, v| !v.is_null());
        let empty = extra["empty"] == true;
        let entry = self.place.entry(
            if empty {
                "./interop/everything.ts"
            } else {
                "./interop/delivery.ts"
            },
            "processorFactory",
            "processor",
            settings,
        )?;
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
    fn seen(&self, drive: &Document, id: &str) -> Vec<String> {
        self.events()
            .iter()
            .filter(|r| r["drive"] == drive.header.id && r["id"] == id && r["event"] != "batch")
            .map(|r| r["event"].as_str().unwrap().to_owned())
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
    let fields = checkpoint.as_object_mut().unwrap();
    fields.retain(|name, _| !matches!(name.as_str(), "layout" | "purgesThrough"));
    let mut batch = Commit::default();
    batch
        .guard("processor.checkpoint", "delivery", saved.revision)
        .put("processor.checkpoint", "delivery", checkpoint);
    for row in store.scan("processor.drives", "", None, 100).await? {
        batch.delete("processor.drives", row.key);
    }
    store.commit(batch).await?;
    Ok(())
}

async fn a_failing_record_does_not_stop_another_drive(place: Place) -> Result<()> {
    let b = Bench::new(place)?;
    let (one, bad) = b.drive("One").await?;
    let (two, good) = b.drive("Two").await?;
    let (runner, node) = b.open().await?;
    runner.catch_up().await?;
    b.fail_in("poison", "One");
    b.goal(&bad, "poison").await?;
    let _ = runner.step().await;
    b.goal(&bad, "after").await?;
    b.goal(&good, "steady").await?;
    let _ = runner.step().await;
    assert_eq!(b.goals(&two, "all"), ["poison", "after", "steady"]);
    assert!(b.goals(&one, "all").is_empty());
    node.close().await
}

async fn waiting_operations_arrive_in_batches_and_in_order(place: Place) -> Result<()> {
    let b = Bench::new(place)?;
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

async fn a_document_without_its_model_does_not_hold_back_the_others(place: Place) -> Result<()> {
    let b = Bench::new(place)?;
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
    assert_eq!(b.goals(&one, "all"), ["first", "second"]);
    assert_eq!(b.goals(&two, "all"), ["first", "second"]);
    let events = b.events();
    let row = events
        .iter()
        .find(|r| r["document"] == legacy.header.id && r["id"] == "all")
        .unwrap();
    assert_eq!(row["state"], false, "delivered without a state: {row}");
    node.close().await
}

async fn a_parked_record_shows_its_error_and_a_retry_delivers_in_order(place: Place) -> Result<()> {
    let b = Bench::new(place)?;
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

async fn a_factory_that_throws_stops_only_its_own_drive(place: Place) -> Result<()> {
    let b = Bench::new(place)?;
    let (one, first) = b.drive("One").await?;
    let (two, second) = b.drive("Two").await?;
    b.fail("refuse");
    let (runner, node) = b.open().await?;
    b.goal(&first, "missed").await?;
    b.goal(&second, "steady").await?;
    runner.catch_up().await?;
    assert_eq!(b.goals(&two, "all"), ["missed", "steady"]);
    let status = b
        .status(&runner, &format!("delivery:{}:0", one.header.id))
        .await?;
    assert_eq!(status["lastError"], "no processors for this drive");
    b.heal("refuse");
    runner.retry("delivery").await?;
    runner.catch_up().await?;
    assert_eq!(b.goals(&one, "all"), ["missed", "steady"]);
    assert_eq!(b.goals(&two, "all"), ["missed", "steady"]);
    node.close().await
}

async fn positions_of_the_previous_layout_neither_replay_nor_skip(place: Place) -> Result<()> {
    let b = Bench::new(place)?;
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
    // The previous version did not deliver this deletion to every filter.
    // The two processors do not wait for each other, so their order is open.
    let mut ends: Vec<_> = events[before..]
        .iter()
        .filter(|r| r["drive"] == gone.header.id && r["event"] == "DELETE_DOCUMENT")
        .map(|r| r["id"].as_str().unwrap())
        .collect();
    ends.sort_unstable();
    assert_eq!(ends, ["all", "content"]);
    node.close().await
}

async fn a_failed_deletion_stays_listed_until_a_retry_delivers_it(place: Place) -> Result<()> {
    let b = Bench::new(place)?;
    let (one, _) = b.drive("One").await?;
    let (runner, node) = b.open().await?;
    runner.catch_up().await?;
    b.fail("keep");
    b.client.delete(&one.key(), Propagation::Orphan).await?;
    runner.catch_up().await?;
    let id = format!("delivery:{}:0", one.header.id);
    let status = b.status(&runner, &id).await?;
    assert_eq!(status["status"], "errored", "{status}");
    assert_eq!(
        status["lastError"],
        format!("could not erase {}", one.header.id)
    );
    // The drive can also be purged before anyone looks at the error.
    b.reactor.purge(&one.header.id).await?;
    runner.catch_up().await?;
    assert_eq!(b.status(&runner, &id).await?["status"], "errored");
    b.heal("keep");
    runner.retry("delivery").await?;
    runner.catch_up().await?;
    for id in ["content", "all"] {
        let seen = b.seen(&one, id);
        assert_eq!(seen[seen.len() - 2..], ["PURGE_DOCUMENT", "close"], "{id}");
    }
    assert!(b.status(&runner, &id).await?.is_null());
    node.close().await
}

async fn deletions_and_purges_survive_a_restart_before_their_delivery(place: Place) -> Result<()> {
    let b = Bench::new(place)?;
    let (one, _) = b.drive("One").await?;
    let (two, file) = b.drive("Two").await?;
    let (three, _) = b.drive("Three").await?;
    let (runner, node) = b.open().await?;
    runner.catch_up().await?;
    node.close().await?;
    b.client.delete(&one.key(), Propagation::Orphan).await?;
    b.client.delete(&file.key(), Propagation::Orphan).await?;
    b.reactor.purge(&file.header.id).await?;
    b.client.delete(&three.key(), Propagation::Orphan).await?;
    b.reactor.purge(&three.header.id).await?;

    // The first process after the purge fails, and the next one owes it.
    b.fail("keep");
    let (runner, node) = b.open().await?;
    runner.catch_up().await?;
    let id = format!("delivery:{}:1", two.header.id);
    let status = b.status(&runner, &id).await?;
    assert_eq!(status["status"], "errored", "{status}");
    node.close().await?;
    b.heal("keep");
    let (runner, node) = b.open().await?;
    runner.catch_up().await?;
    // A deletion of a drive is tried again by a new process, like upstream.
    for id in ["content", "all"] {
        let seen = b.seen(&one, id);
        assert_eq!(seen[seen.len() - 2..], ["DELETE_DOCUMENT", "close"], "{id}");
        let seen = b.seen(&three, id);
        assert_eq!(seen[seen.len() - 2..], ["PURGE_DOCUMENT", "close"], "{id}");
    }
    assert_eq!(b.status(&runner, &id).await?["status"], "errored");
    runner.retry(&id).await?;
    runner.catch_up().await?;
    assert_eq!(b.status(&runner, &id).await?["status"], "active");
    let removed = b
        .events()
        .iter()
        .filter(|r| r["drive"] == two.header.id && r["removed"] == file.header.id)
        .count();
    assert_eq!(removed, 1);
    node.close().await
}

async fn a_document_closed_to_readers_still_reaches_the_processors(place: Place) -> Result<()> {
    let b = Bench::new(place)?;
    let (one, file) = b.drive("One").await?;
    let admin = "0x000000000000000000000000000000000000aaaa";
    let policies = [
        AuthorizationPolicy::DocumentPermissions,
        AuthorizationPolicy::AdminOnly,
    ];
    let mut expected = Vec::new();
    for policy in policies {
        let access = Authorization::new(policy, [admin.into()], true);
        let host = Host::new(b.reactor.clone(), access, Credentials::default());
        let visitor = host.request(Default::default());
        let (runner, node) = b.open_with(host, json!({"allowDispatch":true})).await?;
        runner.catch_up().await?;
        if policy == AuthorizationPolicy::DocumentPermissions {
            let grants = json!([
                {"id":"read","effect":"allow","description":"fixture",
                 "principal":{"address":admin},"capability":{"can":"read"}},
                {"id":"write","effect":"allow","description":"fixture",
                 "principal":{"anyone":true},"capability":{"can":"execute"}},
            ]);
            let close = json!({"version":1,"grants":grants});
            let action = Action::scoped("auth", "INITIALIZE_AUTH", close);
            b.client.apply(&file.key(), action).await?;
        }
        assert!(visitor.get(&file.key()).await?.is_none());
        let goal = format!("{policy:?}");
        b.goal(&file, &goal).await?;
        runner.catch_up().await?;
        expected.push(goal);
        assert_eq!(b.goals(&one, "content"), expected);
        let row = b.events().into_iter().rfind(|r| r["event"] == "SET_GOAL");
        assert_eq!(row.unwrap()["state"], true);
        let info = b.events().into_iter().rfind(|r| r["event"] == "host");
        assert_eq!(info.unwrap()["requiresPerson"], true);
        node.close().await?;
    }
    let (runner, node) = b.open().await?;
    b.goal(&file, "open").await?;
    runner.catch_up().await?;
    let info = b.events().into_iter().rfind(|r| r["event"] == "host");
    assert_eq!(info.unwrap()["requiresPerson"], false);
    node.close().await
}

/// A peer sends late that a member left. The table of a package then shows the
/// document as it is, with every setting of the server.
async fn a_changed_group_delivers_the_edits_that_it_decides_again(place: Place) -> Result<()> {
    let settings = [
        (true, AuthorizationPolicy::DocumentPermissions),
        (false, AuthorizationPolicy::Open),
    ];
    for (conditions, policy) in settings {
        let mut config = Config::default();
        config.replay.auth_conditions = conditions;
        let b = Bench::with(place, Arc::new(MemoryStore::default()), config)?;
        let me = b.reactor.identity().user().address.clone();
        let mut now = parse_millis(&ph_wire::timestamp())? + 1000;
        let mut stamp = |mut action: Action| -> Result<Action> {
            now += 10;
            action.timestamp_utc_ms = millis_iso(now)?;
            action.keep_time();
            Ok(action)
        };
        let member = |kind: &str| Action::new(kind, json!({"address":me}));
        let goal = |goal: &str| Action::new("SET_GOAL", json!({"goal":goal}));
        let (one, file) = b.drive("One").await?;
        let group = b.client.create_named(system_models::GROUP, "G").await?;
        let grants = ["global", "document", "auth"].map(|scope| {
            json!({"id":scope,"effect":"allow","description":"",
                "principal":{"group":group.header.id},"capability":{"can":"execute","scope":scope}})
        });
        let close = json!({"version":1,"grants":grants});
        let close = Action::scoped("auth", "INITIALIZE_AUTH", close);
        let write = async |document: &Document, action: Action| {
            let job = b.reactor.execute(&document.key(), vec![action]).await?;
            job.ensure_applied()
        };
        write(&group, stamp(member("ADD_MEMBER"))?).await?;
        write(&file, stamp(close)?).await?;
        write(&file, stamp(goal("counts"))?).await?;
        let leave = stamp(member("REMOVE_MEMBER"))?;
        for later in ["late one", "late two"] {
            write(&file, stamp(goal(later))?).await?;
        }
        let access = Authorization::new(policy, [me.clone()], true);
        let host = Host::new(b.reactor.clone(), access, Credentials::default());
        let (runner, node) = b.open_with(host, json!({"single":true})).await?;
        // What a package writes to its row of the document with each delivery.
        let rows = || -> Vec<_> {
            let events = b.events().into_iter();
            let events = events.filter(|r| r["event"] == "SET_GOAL" && r["id"] == "all");
            let events = events.filter(|r| r["drive"] == one.header.id);
            events.map(|r| r["now"].clone()).collect()
        };
        runner.catch_up().await?;
        assert_eq!(rows(), ["counts", "late one", "late two"]);
        write(&group, leave).await?;
        b.reactor.refresh_groups().await?;
        runner.catch_up().await?;
        assert_eq!(rows()[3..], ["counts", "counts"], "{conditions}");
        node.close().await?;
    }
    Ok(())
}

async fn a_dispatch_returns_before_its_write_is_projected(place: Place) -> Result<()> {
    let b = Bench::new(place)?;
    let (one, file) = b.drive("One").await?;
    let host = Host::open(b.reactor.clone());
    let (runner, node) = b
        .open_with(host, json!({"allowDispatch":true,"single":true}))
        .await?;
    runner.catch_up().await?;
    b.goal(&file, "dispatch").await?;
    b.reactor.pause_projections();
    let delivery = async {
        while !b.events().iter().any(|r| r["event"] == "dispatched") {
            runner.step().await?;
        }
        Ok::<_, anyhow::Error>(())
    };
    tokio::time::timeout(Duration::from_secs(60), delivery).await??;
    let current = b.client.read().require(&file.key()).await?;
    assert_eq!(current.state["global"]["goal"], "dispatch");
    b.reactor.resume_projections().await?;
    // Accepted is not yet written, so give the write queue some time.
    let delivery = async {
        while b.goals(&one, "all").len() < 2 {
            runner.catch_up().await?;
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        Ok::<_, anyhow::Error>(())
    };
    tokio::time::timeout(Duration::from_secs(60), delivery).await??;
    assert_eq!(b.goals(&one, "all"), ["dispatch", "dispatched"]);
    // A processor that needs its write can wait for it.
    b.goal(&file, "dispatch and wait").await?;
    runner.catch_up().await?;
    let events = b.events();
    let settled = events.iter().find(|r| r["event"] == "settled").unwrap();
    assert_eq!(settled["status"], "READ_READY");
    node.close().await
}

async fn a_refused_member_names_what_to_use_instead(place: Place) -> Result<()> {
    let cases = [
        ("dispatch", "allowDispatch: true"),
        (
            "read model document-indexer",
            "getOutgoingRelationshipEdges",
        ),
        ("read model search", "host.relationalDb"),
        (
            "database",
            match place {
                Place::Node => "relationalDb is not supported by this host. Give",
                Place::Isolate | Place::Companion => "has no database for the tables of packages",
            },
        ),
    ];
    for (goal, hint) in cases {
        let b = Bench::new(place)?;
        let (one, file) = b.drive("One").await?;
        let host = Host::open(b.reactor.clone());
        let (runner, node) = b.open_with(host, json!({"allowDispatch":false})).await?;
        b.goal(&file, goal).await?;
        runner.catch_up().await?;
        let id = format!("delivery:{}:0", one.header.id);
        let status = b.status(&runner, &id).await?;
        let error = status["lastError"].as_str().unwrap_or_default();
        assert!(error.contains(hint), "{status}");
        node.close().await?;
    }
    Ok(())
}

async fn a_stopped_host_can_be_told_to_retry_or_replay(place: Place) -> Result<()> {
    let b = Bench::new(place)?;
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

async fn a_misused_service_call_does_not_stop_another_drive(place: Place) -> Result<()> {
    let b = Bench::new(place)?;
    let (one, bad) = b.drive("One").await?;
    let (two, good) = b.drive("Two").await?;
    let host = Host::open(b.reactor.clone());
    let extra = json!({"allowDispatch":false,"frame":200_000});
    let (runner, node) = b.open_with(host, extra).await?;
    b.goal(&bad, "unawaited").await?;
    b.goal(&good, "first").await?;
    runner.catch_up().await?;
    assert_eq!(b.goals(&one, "all"), ["unawaited", "first"]);
    assert_eq!(b.goals(&two, "all"), ["unawaited", "first"]);

    // Two operations that do not fit in one answer of the host.
    for part in ["a", "b"] {
        b.goal(&bad, &format!("large {}", part.repeat(120_000)))
            .await?;
    }
    b.goal(&good, "second").await?;
    runner.catch_up().await?;
    assert_eq!(b.goals(&two, "all").len(), 5);
    assert_eq!(b.goals(&two, "all").last().unwrap(), "second");
    let id = format!("delivery:{}:1", one.header.id);
    let status = b.status(&runner, &id).await?;
    let error = status["lastError"].as_str().unwrap_or_default();
    assert!(error.contains("answer too large"), "{status}");
    node.close().await
}

async fn a_drive_deleted_while_its_factory_fails_still_gets_its_deletion(
    place: Place,
) -> Result<()> {
    for switch in ["refuse", "invalid"] {
        let b = Bench::new(place)?;
        let (one, _) = b.drive("One").await?;
        let (two, file) = b.drive("Two").await?;
        b.fail(switch);
        let (runner, node) = b.open().await?;
        runner.catch_up().await?;
        b.client.delete(&one.key(), Propagation::Orphan).await?;
        b.goal(&file, "steady").await?;
        runner.catch_up().await?;
        assert_eq!(b.goals(&two, "all"), ["steady"]);
        let id = format!("delivery:{}:0", one.header.id);
        assert_eq!(b.status(&runner, &id).await?["status"], "errored");
        b.heal(switch);
        runner.retry("delivery").await?;
        runner.catch_up().await?;
        for record in ["content", "all"] {
            assert_eq!(b.seen(&one, record), ["DELETE_DOCUMENT", "close"]);
        }
        assert!(b.status(&runner, &id).await?.is_null());
        node.close().await?;
    }
    Ok(())
}

async fn a_replay_keeps_every_deletion_that_is_owed(place: Place) -> Result<()> {
    for single in [true, false] {
        let b = Bench::new(place)?;
        let (one, file) = b.drive("One").await?;
        let (two, _) = b.drive("Two").await?;
        let (runner, node) = b.open().await?;
        runner.catch_up().await?;
        // The processors stopped before a document left its drive.
        b.fail("poison");
        b.fail("keep");
        b.goal(&file, "poison").await?;
        runner.catch_up().await?;
        b.client.delete(&file.key(), Propagation::Orphan).await?;
        b.client.delete(&two.key(), Propagation::Orphan).await?;
        runner.catch_up().await?;
        b.heal("poison");
        b.heal("keep");
        if single {
            for drive in [&one, &two] {
                let id = format!("delivery:{}:1", drive.header.id);
                runner.rerun(&id, 0, false).await?;
            }
        } else {
            runner.rerun("delivery", 0, false).await?;
        }
        runner.catch_up().await?;
        let events = b.events();
        let mut own = events.iter().filter(|r| r["drive"] == one.header.id);
        assert!(own.any(|r| r["id"] == "all" && r["removed"] == file.header.id));
        let seen = b.seen(&two, "all");
        assert_eq!(seen[seen.len() - 2..], ["DELETE_DOCUMENT", "close"]);
        let id = format!("delivery:{}:1", two.header.id);
        assert!(b.status(&runner, &id).await?.is_null());
        node.close().await?;
    }
    Ok(())
}

async fn a_factory_without_clear_is_not_cleared_and_keeps_what_it_owes(place: Place) -> Result<()> {
    let b = Bench::new(place)?;
    let (one, file) = b.drive("One").await?;
    let (runner, node) = b.open().await?;
    runner.catch_up().await?;
    b.client.delete(&file.key(), Propagation::Orphan).await?;
    runner.catch_up().await?;
    b.fail("keep");
    b.reactor.purge(&file.header.id).await?;
    runner.catch_up().await?;
    let error = runner.rerun("delivery", 0, true).await.unwrap_err();
    assert!(error.to_string().contains("has no clear()"), "{error}");
    b.heal("keep");
    runner.retry("delivery").await?;
    runner.catch_up().await?;
    assert_eq!(b.seen(&one, "all").last().unwrap(), "PURGE_DOCUMENT");
    // This one does not follow the document scope.
    assert!(!b.seen(&one, "content").contains(&"PURGE_DOCUMENT".into()));
    node.close().await
}

async fn new_edits_do_not_wait_for_a_paused_replay(place: Place) -> Result<()> {
    let b = Bench::new(place)?;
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
    let waited = tokio::time::timeout(Duration::from_secs(60), wait).await;
    stop.cancel();
    task.await??;
    waited??;
    assert!(!b.goals(&one, "all").contains(&"live".into()));
    node.close().await
}

/// Each new document changes the drive, and the processor gets the whole drive
/// with that operation. So the work must not grow with the drive's history. A
/// time says little here, because each delivery waits for the processor's turn
/// in two processes.
/// The first `before` of the 1,000 documents are there when the package starts.
async fn stay_close_while_a_drive_grows(kind: &str, before: usize) -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let b = Bench::on(Place::Node, store.clone())?;
    let drive = b.client.create_named(kind, "Growing").await?;
    let layout = ph_sdk::DriveLayout::read(&drive)?;
    let mut links = vec![];
    for n in 0..before {
        let name = format!("File {n}");
        let file = b.client.create_named(ph_examples::SPRINT, &name).await?;
        links.extend(layout.attach(&file.header.id, &name, ph_examples::SPRINT, None)?);
    }
    for job in links.chunks(500) {
        let written = b.client.execute(&drive.key(), job.to_vec()).await?;
        written.document().await?;
    }
    let extra = json!({"empty":true});
    let (runner, node) = b.open_with(Host::open(b.reactor.clone()), extra).await?;
    runner.catch_up().await?;
    let stop = CancellationToken::new();
    let task = tokio::spawn({
        let (runner, stop) = (runner.clone(), stop.clone());
        async move { runner.run(stop).await }
    });
    let files = b.client.drive(&drive.key());
    // The operations that the store read since the last call.
    let operations = || {
        let records: usize = store.take_namespaces().values().sum();
        store.take().read - records
    };
    operations();
    for n in before..1000 {
        let name = format!("File {n}");
        files.create(ph_examples::SPRINT, &name, None).await?;
    }
    let head = b.reactor.store().head().await?;
    tokio::time::timeout(Duration::from_secs(120), async {
        while runner.checkpoint().await?.ordinal < head && !task.is_finished() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await??;
    stop.cancel();
    task.await??;
    assert_eq!(runner.checkpoint().await?.ordinal, head);
    node.close().await?;
    // The write of a document and its delivery read 8 to 11 together. Without the
    // states in memory, they read at least 15.
    let each = operations() / (1000 - before);
    assert!(each < 14, "{each} operations read for each document");
    Ok(())
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_empty_processor_keeps_up_with_a_growing_reactor_drive() -> Result<()> {
    stay_close_while_a_drive_grows(system_models::DRIVE, 0).await
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_empty_processor_keeps_up_with_a_growing_document_drive() -> Result<()> {
    // A debug build needs a minute for a thousand single writes in this model. A
    // processor that falls behind reads a fixed amount more, up to 120 operations,
    // so the average is steady only with many new documents.
    stay_close_while_a_drive_grows(system_models::document_drive::ID, 900).await
}

/// Other servers share the store, so nobody keeps the states of a writer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_long_commit_costs_each_operation_once_with_several_servers() -> Result<()> {
    const COUNT: usize = 2_000;
    let store = Watched::new(Arc::new(MemoryStore::default()));
    store.shares.store(true, SeqCst);
    let b = Bench::on(Place::Node, store.clone())?;
    let (drive, file) = b.drive("One").await?;
    let (runner, node) = b.open().await?;
    let settle = async || duty::settle(&runner, Budget::unlimited).await;
    settle().await?;
    let goals: Vec<_> = (0..COUNT).map(|n| n.to_string()).collect();
    let action = |goal: &String| Action::new("SET_GOAL", json!({"goal":goal}));
    let (key, actions) = (file.key(), goals.iter().map(action).collect());
    b.reactor.execute(&key, actions).await?.ensure_applied()?;
    // Whether the state in the middle is still there for a second question.
    let view = b.reactor.local().unrestricted();
    let middle = b.reactor.store().head().await? - COUNT as u64 / 2;
    let is_kept = async || -> Result<bool> {
        view.processor_state(&key, Some(middle)).await?;
        store.take();
        view.processor_state(&key, Some(middle)).await?;
        Ok(store.take().read < 10)
    };
    store.take();
    assert_eq!(runner.pass(&Budget::new(100, 2000)).await?, Next::Now);
    let first = store.take().read;
    assert!(is_kept().await?);
    // Another server has the work now, and this one goes on later.
    runner.idle();
    assert!(!is_kept().await?);
    settle().await?;
    let read = first + store.take().read;
    assert_eq!(b.goals(&drive, "all"), goals);
    assert!(!is_kept().await?);
    // The feed, the state and a few records for each of them.
    assert!(read < COUNT * 10, "{read} rows for {COUNT} operations");
    node.close().await
}
