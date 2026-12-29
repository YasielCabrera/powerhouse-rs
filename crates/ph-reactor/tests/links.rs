//! The links of a document are stored apart from it and indexed by target.
//! `fixtures/inline-links.json` was written by the version that kept every
//! link in the record of the document, and that had no index.
use crate::watched;
use anyhow::{Context, Result};
use async_trait::async_trait;
use ph_model::Model;
use ph_reactor::{
    Action, Config, Creation, DocumentKey, DriveLayout, Filter, MemoryStore, OperationFilter,
    Propagation, Reactor, Store,
};
use ph_store::{
    Commit, Result as StoreResult, Snapshot,
    journal::{Delta, Journal, JournalStore, Loaded},
};
use ph_store_sqlite::SqliteStore;
use ph_wire::{DOCUMENT, Relationship, millis_iso, parse_millis, timestamp};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, atomic::Ordering::SeqCst},
    time::Duration,
};
use tokio::sync::Mutex;
use watched::{Watched, Work};

const DRIVE: &str = ph_system_models::DRIVE;
const TREE: &str = ph_system_models::document_drive::ID;
const FILE: &str = ph_examples::SPRINT;
const CHILD: &str = ph_drive::CHILD;

fn open(store: Arc<dyn Store>) -> Result<Reactor> {
    open_with(store, ph_system_models::document_drive::model()?)
}
fn open_with(store: Arc<dyn Store>, tree: Model) -> Result<Reactor> {
    let mut registry = ph_examples::registry()?;
    ph_system_models::register(&mut registry)?;
    registry.register(tree)?;
    let config = Config {
        keyframes: serde_json::from_value(json!({"default":{"interval":4}}))?,
        ..Config::default()
    };
    Reactor::builder(registry)
        .config(config)
        .store(store)
        .build()
}
async fn create(r: &Reactor, kind: &str, name: &str, branch: &str) -> Result<DocumentKey> {
    let options = Creation {
        name: name.into(),
        branch: branch.into(),
        ..Default::default()
    };
    Ok(r.create(kind, options).await?.document().await?.key())
}

/// Every action gets its own time, so a test can submit one late.
struct Clock(i64);
impl Clock {
    fn new() -> Result<Self> {
        Ok(Self(parse_millis(&timestamp())? + 1000))
    }
    fn stamp(&mut self, mut action: Action) -> Result<Action> {
        self.0 += 10;
        action.timestamp_utc_ms = millis_iso(self.0)?;
        Ok(action)
    }
    fn link(&mut self, kind: &str, from: &DocumentKey, to: &str, edge: &str) -> Result<Action> {
        let link = Relationship::new(from, to, edge);
        let link = link.metadata(ph_drive::metadata(FILE, Some("f1")));
        self.stamp(link.action(&format!("{kind}_RELATIONSHIP")))
    }
}
async fn send(r: &Reactor, key: &DocumentKey, action: Action) -> Result<()> {
    let job = r.submit(key, vec![action]).await?.readable().await?;
    job.ensure_applied()
}

/// Everything that a caller can learn about the links of these documents.
async fn observe(r: &Reactor, keys: &BTreeMap<String, DocumentKey>) -> Result<Value> {
    let view = r.local().unrestricted();
    let mut seen = json!({});
    for (name, key) in keys {
        let doc = view.get_scopes(key, None, true).await?;
        let doc = doc.context("missing document")?;
        let mut past = BTreeMap::new();
        let events = r.store().document(&key.document_id, &key.branch, 0, 1024);
        for event in events.await? {
            if let Ok(doc) = r.document_through(key, event.ordinal).await {
                assert_eq!(doc, r.replay_through(key, event.ordinal).await?.document);
                past.insert(event.ordinal, ph_wire::state_hash(&json!(doc))?);
            }
        }
        let layout = DriveLayout::read(&doc)?;
        let taken = DriveLayout::take(&mut doc.clone())?;
        assert_eq!(taken.files(), layout.files());
        let nodes =
            |layout: &DriveLayout| anyhow::Ok(format!("{:?}", layout.nodes(BTreeMap::new())?));
        assert_eq!(nodes(&taken)?, nodes(&layout)?);
        let mut files = BTreeMap::new();
        for id in layout.files() {
            let file = DocumentKey::new(id, &key.branch);
            if let Some(file) = view.get_scopes(&file, None, true).await? {
                files.insert(id.to_owned(), file);
            }
        }
        let mut deletions = json!({});
        if !doc.deleted() {
            for mode in [
                Propagation::Orphan,
                Propagation::Cascade,
                Propagation::CascadeFiles,
            ] {
                let targets = view.deletion_targets(std::slice::from_ref(key), mode);
                let targets: Vec<_> = targets
                    .await?
                    .into_iter()
                    .map(|mut t| {
                        t.incoming.sort();
                        json!([t.key, t.incoming])
                    })
                    .collect();
                deletions[format!("{mode:?}")] = json!(targets);
            }
        }
        let filter = |document_type, parent_id| Filter {
            branch: Some(key.branch.clone()),
            document_type,
            parent_id,
            include_deleted: true,
            ..Default::default()
        };
        let ids = |docs: Vec<ph_reactor::Document>| {
            let ids = docs.into_iter().map(|d| d.header.id);
            ids.collect::<Vec<_>>()
        };
        let listing = layout.listing(&files)?;
        let listing: Vec<_> = listing.list(None, None).into_iter().cloned().collect();
        if let Some(pages) = view.drive_pages(key, |_| true).await? {
            let pages = pages.listing().await?;
            let pages: Vec<_> = pages.list(None, None).into_iter().cloned().collect();
            assert_eq!(pages, listing, "{name}");
        }
        seen[name] = json!({
            "document":doc,"past":past,"deletions":deletions,
            "listing":listing,
            "outgoing":view.edges(key, false, None).await?,
            "incoming":view.edges(key, true, None).await?,
            "incomingChild":view.edges(key, true, Some("child")).await?,
            "children":ids(view.find(&filter(None, Some(key.document_id.clone()))).await?),
            "sameType":ids(view.find(&filter(Some(doc.header.document_type.clone()), None)).await?),
            "branch":ids(view.find(&filter(None, None)).await?),
        });
    }
    let parents = r.parent_index();
    r.load_parents().await?;
    seen["parents"] = json!(parents.snapshot()?);
    let mut inventory = r.inventory();
    inventory
        .read(keys.values().map(|key| &key.document_id))
        .await?;
    let mut purge = json!({});
    for key in keys.values() {
        let id = &key.document_id;
        purge[id] = json!(inventory.get(id).context("missing candidate")?);
    }
    seen["purge"] = purge;
    Ok(seen)
}

#[derive(Serialize, Deserialize)]
struct Earlier {
    keys: BTreeMap<String, DocumentKey>,
    seen: Value,
    store: Snapshot,
}

impl Earlier {
    fn load(fixture: &str) -> Result<Self> {
        let mut earlier: Self = serde_json::from_str(fixture)?;
        // These versions also listed what a document only mentions.
        for seen in earlier.seen.as_object_mut().into_iter().flatten() {
            let links = seen.1["outgoing"].as_array().cloned().unwrap_or_default();
            let Some(children) = seen.1.get_mut("children").and_then(Value::as_array_mut) else {
                continue;
            };
            children.retain(|child| {
                let links = links.iter().filter(|link| link["targetId"] == *child);
                let kinds: Vec<_> = links.map(|link| &link["relationshipType"]).collect();
                kinds.is_empty()
                    || kinds
                        .iter()
                        .any(|kind| **kind == "child" || **kind == CHILD)
            });
        }
        Ok(earlier)
    }
}

/// Run on the version before a change of these records, with the path of the
/// new fixture in `PH_FIXTURE`.
#[tokio::test]
#[ignore = "writes a fixture"]
async fn write_fixture() -> Result<()> {
    let store = Arc::new(MemoryStore::default());
    let r = open(store.clone())?;
    let mut clock = Clock::new()?;
    let mut keys = BTreeMap::new();
    for (name, kind, branch) in [
        ("drive", DRIVE, "main"),
        ("tree", TREE, "main"),
        ("shelf", DRIVE, "main"),
        ("closed", DRIVE, "main"),
        ("draft", DRIVE, "draft"),
        ("a", FILE, "main"),
        ("b", FILE, "main"),
        ("c", FILE, "main"),
        ("gone", FILE, "main"),
        ("x", FILE, "draft"),
    ] {
        keys.insert(name.to_owned(), create(&r, kind, name, branch).await?);
    }
    let id = |name: &str| keys[name].document_id.clone();
    let folder = |id: &str, name: &str| ph_drive::add_folder(id, name, None);
    for (drive, files) in [
        ("drive", &["a", "b", "c", "gone"][..]),
        ("shelf", &["b", "drive"]),
        ("closed", &["c", "gone"]),
        ("draft", &["x"]),
    ] {
        let key = &keys[drive];
        send(&r, key, clock.stamp(folder("f1", "Notes"))?).await?;
        for file in files {
            send(&r, key, clock.link("ADD", key, &id(file), CHILD)?).await?;
        }
        send(&r, key, clock.stamp(folder("f2", "Notes"))?).await?;
    }
    let drive = &keys["drive"];
    let late = clock.link("ADD", drive, &id("shelf"), "mentions")?;
    for (kind, file, edge) in [
        ("ADD", "a", "child"),
        ("UPDATE", "b", CHILD),
        ("REMOVE", "a", CHILD),
        ("ADD", "tree", "child"),
        ("ADD", "a", CHILD),
        ("REMOVE", "c", CHILD),
        ("UPDATE", "c", CHILD),
        ("REMOVE", "tree", "child"),
    ] {
        send(&r, drive, clock.link(kind, drive, &id(file), edge)?).await?;
    }
    send(&r, drive, late).await?;
    let tree = &keys["tree"];
    for name in ["Plans", "Done"] {
        let input = json!({"id":name,"name":name,"parentFolder":null});
        send(&r, tree, clock.stamp(Action::new("ADD_FOLDER", input))?).await?;
    }
    for action in DriveLayout::read(&r.local().require(tree).await?)?.attach(
        &id("a"),
        "a",
        FILE,
        Some("Plans"),
    )? {
        send(&r, tree, clock.stamp(action)?).await?;
    }
    let wide = wide_tree(&r, &mut clock).await?;
    keys.insert("wide".into(), wide);
    let id = |name: &str| keys[name].document_id.clone();
    for name in ["gone", "closed"] {
        let input = json!({"documentId":id(name)});
        let action = Action::scoped(DOCUMENT, "DELETE_DOCUMENT", input);
        send(&r, &keys[name], clock.stamp(action)?).await?;
    }
    assert_eq!(r.verify_projections().await?, keys.len());
    let fixture = Earlier {
        seen: observe(&r, &keys).await?,
        store: store.export().await?,
        keys,
    };
    std::fs::write(std::env::var("PH_FIXTURE")?, serde_json::to_vec(&fixture)?)?;
    Ok(())
}

/// A document-drive with nodes in its initial state, late and undone rows, and
/// more nodes than one entry holds.
async fn wide_tree(r: &Reactor, clock: &mut Clock) -> Result<DocumentKey> {
    let model = r.registry().latest(TREE).context("no model")?.clone();
    let mut state = Creation::shared_snapshot(&model);
    let folder = |id: &str, name: &str| json!({"id":id,"name":name,"kind":"folder","parentFolder":null,"color":{"r":0.5}});
    // Not in the order of the IDs.
    state["global"]["nodes"] = json!([folder("z", "Zoo"), folder("B", "Bay"), folder("a", "Ant")]);
    state["local"] = model.initial("local").clone();
    let options = Creation {
        name: "wide".into(),
        initial_state: Some(state),
        ..Default::default()
    };
    let key = r.create(TREE, options).await?.document().await?.key();
    let input = |id: &str| json!({"id":id,"name":"Same","parentFolder":"z"});
    let late = clock.stamp(Action::new("ADD_FOLDER", input("late")))?;
    let mut added = vec![];
    for n in 0..40 {
        added.push(clock.stamp(Action::new("ADD_FOLDER", input(&format!("n{n}"))))?);
    }
    let undone = added[7].id.clone();
    let job = r.submit(&key, added).await?.readable().await?;
    job.ensure_applied()?;
    for (kind, input) in [
        ("RETRACT", json!({"target":undone})),
        (
            "MOVE_NODE",
            json!({"srcFolder":"n1","targetParentFolder":"a"}),
        ),
        ("SET_DRIVE_ICON", json!({"icon":"box"})),
        ("DELETE_NODE", json!({"id":"n2"})),
        (
            "COPY_NODE",
            json!({"srcId":"n3","targetId":"copy","targetParentFolder":"n1"}),
        ),
    ] {
        send(r, &key, clock.stamp(Action::new(kind, input))?).await?;
    }
    send(r, &key, late).await?;
    Ok(key)
}

const EARLIER: &str = include_str!("fixtures/inline-links.json");
/// The version before the entries for the pages of a drive wrote this one.
const WITHOUT_PAGES: &str = include_str!("fixtures/records-3.json");
/// These versions kept the nodes of a document-drive in its state.
const WITHOUT_SUMMARIES: &str = include_str!("fixtures/records-4.json");
const WITH_NODES: &str = include_str!("fixtures/records-5.json");
/// The records of the links, which an earlier version does not have.
const APART: [&str; 4] = [
    "reactor.link",
    "reactor.link-replaced",
    "reactor.link-incoming",
    "reactor.type",
];
/// All records that a conversion adds.
const ADDED: [&str; 11] = [
    "reactor.link",
    "reactor.link-replaced",
    "reactor.link-incoming",
    "reactor.type",
    "reactor.access",
    "reactor.card",
    "reactor.recent",
    "reactor.drive",
    "reactor.drive-node",
    "reactor.drive-name",
    "reactor.drive-order",
];

fn earlier() -> Result<(Earlier, Arc<Watched>)> {
    read(EARLIER)
}
fn read(fixture: &str) -> Result<(Earlier, Arc<Watched>)> {
    let fixture = Earlier::load(fixture)?;
    let store = MemoryStore::resume(fixture.store.clone())?;
    Ok((fixture, Watched::new(Arc::new(store))))
}
fn records(image: &Snapshot, namespaces: &[&str]) -> BTreeMap<(String, String), Value> {
    let live = image.records.iter().filter_map(|r| {
        let wanted = namespaces.contains(&r.namespace.as_str());
        let value = r.value.clone().filter(|_| wanted)?;
        Some(((r.namespace.clone(), r.key.clone()), value))
    });
    live.collect()
}

/// The browser keeps its records behind this interface.
struct Tape(Mutex<(u64, MemoryStore)>);
#[async_trait]
impl Journal for Tape {
    async fn load(&self) -> StoreResult<Loaded> {
        let tape = self.0.lock().await;
        Ok(Loaded {
            version: 1,
            position: tape.0.to_string(),
            data: Delta::from_snapshot(tape.1.export().await?)?.decode()?,
        })
    }
    async fn persist(&self, expected: &str, changes: Delta) -> StoreResult<String> {
        let mut tape = self.0.lock().await;
        assert_eq!(expected, tape.0.to_string());
        let mut all = tape.1.export().await?;
        let body = |text: &str| serde_json::from_str::<Value>(text).expect("a stored record");
        for (namespace, key, record) in changes.records {
            all.records
                .retain(|r| (&r.namespace, &r.key) != (&namespace, &key));
            all.records
                .push(serde_json::from_value(body(&record)).expect("a record"));
        }
        for (namespace, key) in changes.forgotten {
            all.records
                .retain(|r| (&r.namespace, &r.key) != (&namespace, &key));
        }
        for (_, _, event) in changes.events {
            all.events
                .push(serde_json::from_value(body(&event)).expect("an event"));
        }
        all.records
            .sort_by(|a, b| (&a.namespace, &a.key).cmp(&(&b.namespace, &b.key)));
        all.head = changes.head.parse().expect("a head");
        *tape = (tape.0 + 1, MemoryStore::resume(all)?);
        Ok(tape.0.to_string())
    }
}

#[tokio::test]
async fn an_earlier_store_reads_the_same() -> Result<()> {
    tokio::try_join!(
        every_store(EARLIER),
        in_memory(WITHOUT_PAGES),
        in_memory(WITHOUT_SUMMARIES),
        every_store(WITH_NODES)
    )?;
    Ok(())
}
async fn in_memory(fixture: &str) -> Result<()> {
    let earlier = Earlier::load(fixture)?;
    reads_the_same(fixture, Arc::new(MemoryStore::resume(earlier.store)?)).await
}
/// The oldest and the newest version. The stores differ, not the conversion.
async fn every_store(fixture: &str) -> Result<()> {
    let dir = tempfile::tempdir()?;
    let sqlite = SqliteStore::open(dir.path().join("store.db")).await?;
    let earlier = Earlier::load(fixture)?;
    sqlite.restore(earlier.store.clone()).await?;
    reads_the_same(fixture, Arc::new(sqlite)).await?;

    let tape = MemoryStore::resume(earlier.store.clone())?;
    let tape = Arc::new(Tape(Mutex::new((0, tape))));
    let browser = JournalStore::open(tape.clone()).await?;
    reads_the_same(fixture, Arc::new(browser)).await?;
    // The conversion reached the storage of the browser.
    let r = open(Arc::new(JournalStore::open(tape).await?))?;
    assert_eq!(observe(&r, &earlier.keys).await?, earlier.seen);

    in_memory(fixture).await
}
async fn reads_the_same(fixture: &str, store: Arc<dyn Store>) -> Result<()> {
    let fixture = Earlier::load(fixture)?;
    let store = Watched::new(store);
    let r = open(store.clone())?;
    assert_eq!(observe(&r, &fixture.keys).await?, fixture.seen);
    let check = r.check().await?;
    check.passed()?;
    assert_eq!(check.documents, fixture.keys.len());
    assert!(check.uncertain.is_empty(), "{:?}", check.uncertain);
    let image = store.export().await?;
    assert_eq!(json!(image.events), json!(fixture.store.events));
    for (key, value) in records(&image, &["reactor.head", "reactor.view"]) {
        assert!(value["document"].get("relationships").is_none(), "{key:?}");
        assert!(value.get("relationships").is_none(), "{key:?}");
        for state in ["state", "initialState"] {
            let nodes = value["document"][state]["global"].get("nodes");
            let native = value["document"]["header"]["documentType"] == TREE;
            assert!(!native || nodes.is_none(), "{key:?}");
        }
    }
    // Each document continues from its checkpoint, so nothing replays.
    for key in fixture.keys.values() {
        assert!(r.validate_document(key).await?.is_consistent, "{key:?}");
    }
    store.take();
    let again = open(store.clone())?;
    assert_eq!(observe(&again, &fixture.keys).await?, fixture.seen);
    assert_eq!(store.take().written, 0);
    Ok(())
}

#[tokio::test]
async fn a_conversion_can_stop_anywhere_and_run_again() -> Result<()> {
    tokio::try_join!(
        stop_anywhere(EARLIER),
        stop_anywhere(WITHOUT_PAGES),
        stop_anywhere(WITHOUT_SUMMARIES),
        stop_anywhere(WITH_NODES)
    )?;
    Ok(())
}
async fn stop_anywhere(earlier: &str) -> Result<()> {
    let (_, whole) = read(earlier)?;
    open(whole.clone())?.verify_profile().await?;
    let whole = whole.export().await?;
    let added = records(&whole, &ADDED);
    let documents = |image: &Snapshot| records(image, &["reactor.head", "reactor.view"]);
    let mut stops = 0;
    loop {
        let (fixture, store) = read(earlier)?;
        store.page.store(3, SeqCst);
        store.commits.store(stops, SeqCst);
        let finished = open(store.clone())?.verify_profile().await.is_ok();
        store.page.store(u32::MAX, SeqCst);
        store.commits.store(usize::MAX, SeqCst);
        let r = open(store.clone())?;
        r.verify_profile().await?;
        let image = store.export().await?;
        assert_eq!(records(&image, &ADDED), added, "{stops}");
        assert_eq!(documents(&image), documents(&whole), "{stops}");
        // The same records read the same, so one look at them is enough.
        if finished {
            assert_eq!(observe(&r, &fixture.keys).await?, fixture.seen);
            break;
        }
        stops += 1;
    }
    assert!(stops > 3, "{stops}");
    Ok(())
}

#[tokio::test]
async fn a_damaged_document_does_not_stop_the_conversion() -> Result<()> {
    let fixture = Earlier::load(WITHOUT_PAGES)?;
    let link = fixture.store.records.iter();
    let mut link = link.filter(|r| r.namespace == "reactor.link" && r.value.is_some());
    let link = link.next().context("no link")?.key.clone();
    for namespace in ["reactor.link", "reactor.view"] {
        let mut image = fixture.store.clone();
        let (slot, _) = link.rsplit_once(':').context("no position")?;
        for record in &mut image.records {
            if record.namespace != namespace {
                continue;
            }
            if record.key == link {
                record.value = None;
            } else if record.key == slot {
                record.value = Some(json!("damaged"));
            }
        }
        let r = open(Arc::new(MemoryStore::resume(image)?))?;
        for key in fixture.keys.values() {
            let read = r.local().get(key).await;
            assert_eq!(
                read.is_err(),
                key.storage_key() == slot,
                "{namespace} {key:?}"
            );
        }
        let check = r.check().await?;
        assert!(!check.problems.is_empty(), "{namespace}");
        for problem in check.problems {
            assert_eq!(
                problem.document.storage_key(),
                slot,
                "{namespace} {problem}"
            );
        }
        if namespace == "reactor.link" {
            r.rebuild_all().await?;
            r.check().await?.passed()?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn two_processes_can_convert_the_same_store() -> Result<()> {
    tokio::try_join!(
        two_processes(EARLIER),
        two_processes(WITHOUT_PAGES),
        two_processes(WITHOUT_SUMMARIES),
        two_processes(WITH_NODES)
    )?;
    Ok(())
}
async fn two_processes(earlier: &str) -> Result<()> {
    let (_, whole) = read(earlier)?;
    open(whole.clone())?.verify_profile().await?;
    let (fixture, store) = read(earlier)?;
    store.page.store(2, SeqCst);
    let (first, second) = (open(store.clone())?, open(store.clone())?);
    let (a, b) = tokio::join!(first.verify_profile(), second.verify_profile());
    a?;
    b?;
    store.page.store(u32::MAX, SeqCst);
    assert_eq!(
        records(&store.export().await?, &ADDED),
        records(&whole.export().await?, &ADDED)
    );
    for r in [first, second] {
        assert_eq!(observe(&r, &fixture.keys).await?, fixture.seen);
    }
    Ok(())
}

#[tokio::test]
async fn a_damaged_document_does_not_stop_the_others() -> Result<()> {
    let mut fixture = Earlier::load(EARLIER)?;
    let damaged = fixture.keys["a"].storage_key();
    for record in &mut fixture.store.records {
        if record.namespace == "reactor.head" && record.key == damaged {
            record.value.as_mut().context("no head")?["document"]["header"] = json!("damaged");
        }
    }
    let r = open(Arc::new(MemoryStore::resume(fixture.store)?))?;
    let view = r.local().unrestricted();
    let drive = view.require(&fixture.keys["drive"]).await?;
    assert_eq!(json!(drive), fixture.seen["drive"]["document"]);
    assert!(!view.find(&Filter::default()).await?.is_empty());
    // The operations are sound, so a rebuild calculates the head again.
    let damaged = &fixture.keys["a"];
    assert!(view.require(damaged).await.is_err());
    r.rebuild(damaged).await?;
    let repaired = view.require(damaged).await?;
    assert_eq!(json!(repaired), fixture.seen["a"]["document"]);
    Ok(())
}

/// The parents of a document stay unknown only until the store answers again.
#[tokio::test]
async fn a_failed_read_after_a_commit_does_not_block_the_children_for_good() -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let r = open(store.clone())?;
    let parents = r.parent_index();
    let mut clock = Clock::new()?;
    let file = create(&r, FILE, "File", "main").await?;
    let mut drives = vec![];
    for name in ["Ends", "Stays"] {
        let drive = create(&r, DRIVE, name, "main").await?;
        let link = clock.link("ADD", &drive, &file.document_id, "child")?;
        send(&r, &drive, link).await?;
        drives.push(drive);
    }
    let input = json!({"documentId":drives[0].document_id});
    let delete = clock.stamp(Action::scoped(DOCUMENT, "DELETE_DOCUMENT", input))?;
    store.cut.store(true, SeqCst);
    r.submit(&drives[0], vec![delete]).await?.written().await?;
    let of_file =
        |links: &BTreeMap<String, BTreeSet<String>>| links.get(&file.document_id).cloned();
    let mut seen = None;
    let ask = || {
        let known = parents.decide(&file.document_id, |links| {
            seen = of_file(links);
            true
        });
        known.map(|known| known.is_some())
    };
    let mut ask = ask;
    assert!(!ask()?, "the read did not fail");
    tokio::time::timeout(Duration::from_secs(20), async {
        while !ask()? {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        anyhow::Ok(())
    })
    .await??;
    let stays = BTreeSet::from([drives[1].document_id.clone()]);
    assert_eq!(seen, Some(stays));
    Ok(())
}

/// TypeScript peers get these removals as operations, in this order.
#[tokio::test]
async fn a_deletion_removes_the_links_in_the_order_of_their_creation() -> Result<()> {
    let r = open(Arc::new(MemoryStore::default()))?;
    let mut clock = Clock::new()?;
    let drive = create(&r, DRIVE, "Drive", "main").await?;
    let kinds = ["mentions", CHILD, "child", "a", "z", "b"];
    let mut files = vec![];
    for n in 0..4 {
        let file = create(&r, FILE, &format!("File {n}"), "main").await?;
        for kind in kinds {
            let link = clock.link("ADD", &drive, &file.document_id, kind)?;
            send(&r, &drive, link).await?;
        }
        files.push(file);
    }
    let view = r.local();
    for file in files {
        let file = [file];
        let targets = view.deletion_targets(&file, Propagation::Orphan).await?;
        let incoming = targets[0].incoming.iter().map(|(_, kind)| kind.as_str());
        assert_eq!(incoming.collect::<Vec<_>>(), kinds);
    }
    Ok(())
}

/// Read a copy of the store whose records of the links are lost, and whose
/// other derived records were written again by a full replay.
async fn replayed(r: &Reactor, keys: &BTreeMap<String, DocumentKey>) -> Result<Value> {
    let copy = Arc::new(MemoryStore::resume(r.store().export().await?)?);
    let mut lost = Commit::default();
    for (namespace, key) in records(&copy.export().await?, &APART).into_keys() {
        // What a drive once contained is not in the current log alone.
        if namespace != "reactor.link-incoming" {
            lost.delete(namespace, key);
        }
    }
    copy.commit(lost).await?;
    let copy = open(copy)?;
    assert_eq!(copy.rebuild_all().await?, keys.len());
    assert_eq!(copy.verify_projections().await?, keys.len());
    observe(&copy, keys).await
}

#[tokio::test]
async fn later_writes_equal_a_full_replay() -> Result<()> {
    let (fixture, store) = earlier()?;
    let r = open(store.clone())?;
    let keys = &fixture.keys;
    let id = |name: &str| keys[name].document_id.clone();
    let drive = &keys["drive"];
    let mut clock = Clock::new()?;
    let early = clock.link("ADD", drive, &id("shelf"), "child")?;
    let undone = clock.link("REMOVE", drive, &id("b"), CHILD)?;
    for (kind, file, edge) in [
        ("ADD", "c", CHILD),
        ("UPDATE", "c", CHILD),
        ("ADD", "gone", "mentions"),
        ("REMOVE", "b", CHILD),
        ("ADD", "b", CHILD),
        ("REMOVE", "shelf", "mentions"),
    ] {
        send(&r, drive, clock.link(kind, drive, &id(file), edge)?).await?;
        assert_eq!(observe(&r, keys).await?, replayed(&r, keys).await?);
    }
    send(
        &r,
        drive,
        clock.stamp(ph_drive::add_folder("f3", "Notes", None))?,
    )
    .await?;
    // Each late action replays, and moves the entries after it.
    for late in [undone, early] {
        send(&r, drive, late).await?;
        assert_eq!(observe(&r, keys).await?, replayed(&r, keys).await?);
        assert_eq!(r.verify_projections().await?, keys.len());
        let left = records(&store.export().await?, &["reactor.link-replaced"]);
        assert!(left.is_empty(), "{left:?}");
    }
    for key in keys.values() {
        assert!(r.validate_document(key).await?.is_consistent, "{key:?}");
    }
    Ok(())
}

#[tokio::test]
async fn a_view_that_falls_behind_keeps_its_links() -> Result<()> {
    let (fixture, store) = earlier()?;
    let r = open(store.clone())?;
    let drive = &fixture.keys["drive"];
    let mut clock = Clock::new()?;
    let mut late = vec![];
    for name in ["shelf", "gone"] {
        late.insert(
            0,
            clock.link("ADD", drive, &fixture.keys[name].document_id, "late")?,
        );
    }
    let last = clock.link("REMOVE", drive, &fixture.keys["b"].document_id, CHILD)?;
    send(&r, drive, last).await?;
    let before = r.local().require(drive).await?;
    // Two replays move the entries while the view stays where it is.
    store.held.store(true, SeqCst);
    let mut jobs = vec![];
    for (r, action) in [&r, &open(store.clone())?].into_iter().zip(late) {
        let job = r.submit(drive, vec![action]).await?;
        let job = job.wait_status(false).await?;
        job.ensure_applied()?;
        assert_eq!(r.local().require(drive).await?, before);
        jobs.push(job);
    }
    store.held.store(false, SeqCst);
    for job in jobs {
        r.wait_for(&job.consistency_token).await?;
    }
    let after = r.local().require(drive).await?;
    assert_eq!(after, r.replay(drive).await?.document);
    assert_eq!(after.relationships.len(), before.relationships.len() + 2);
    let left = records(&store.export().await?, &["reactor.link-replaced"]);
    assert!(left.is_empty(), "{left:?}");
    Ok(())
}

#[tokio::test]
async fn a_reader_that_follows_the_links_has_all_of_them() -> Result<()> {
    let r = open(Arc::new(MemoryStore::default()))?;
    let mut clock = Clock::new()?;
    let drive = create(&r, DRIVE, "drive", "main").await?;
    let late = clock.link("ADD", &drive, "late", CHILD)?;
    let mut seen = r.local().follow(&drive, None).await?.context("missing")?;
    let mut links = seen.links;
    for (id, action) in [("a", "ADD"), ("b", "ADD"), ("a", "REMOVE"), ("late", "")] {
        let action = match action {
            "" => late.clone(),
            kind => clock.link(kind, &drive, id, CHILD)?,
        };
        send(&r, &drive, action).await?;
        let view = r.local();
        seen = view
            .follow(&drive, Some(seen.position))
            .await?
            .context("missing")?;
        // The late row goes before the others, so the reader starts again.
        assert_eq!(seen.continued, id != "late");
        if !seen.continued {
            links.clear();
        }
        links.extend(seen.links);
        let mut document = seen.document;
        assert!(!document.has_links());
        document.set_links(links.clone());
        assert_eq!(document, view.require(&drive).await?);
    }
    Ok(())
}

/// What each of these costs in a drive with this many files.
async fn work(files: usize) -> Result<BTreeMap<&'static str, Work>> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let r = open(store.clone())?;
    r.parent_index();
    r.load_parents().await?;
    let mut clock = Clock::new()?;
    let drive = create(&r, DRIVE, "drive", "main").await?;
    let shelf = create(&r, DRIVE, "shelf", "main").await?;
    let file = create(&r, FILE, "file", "main").await?;
    let mut links = vec![];
    for n in 0..files {
        links.push(clock.link("ADD", &drive, &format!("file-{n:05}"), CHILD)?);
    }
    for links in links.chunks(100) {
        let job = r.submit(&drive, links.to_vec()).await?;
        job.readable().await?.ensure_applied()?;
    }
    let link = clock.link("ADD", &shelf, &file.document_id, CHILD)?;
    send(&r, &shelf, link).await?;
    let mut work = BTreeMap::new();
    store.take();
    let add = clock.link("ADD", &drive, &file.document_id, CHILD)?;
    send(&r, &drive, add).await?;
    work.insert("add", store.take());
    let remove = clock.link("REMOVE", &drive, &file.document_id, CHILD)?;
    send(&r, &drive, remove).await?;
    work.insert("remove", store.take());
    let view = r.local();
    let filter = Filter {
        parent_id: Some(shelf.document_id.clone()),
        ..Default::default()
    };
    assert_eq!(view.find(&filter).await?.len(), 1);
    work.insert("list", store.take());
    assert_eq!(view.edges(&file, true, None).await?.len(), 1);
    work.insert("incoming", store.take());
    let filter = OperationFilter::default();
    let page = view.operation_page(&drive, &filter, "", Some(10)).await?;
    assert_eq!(page.items.len(), 10);
    work.insert("first page", store.take());
    let from = format!("c:{{\"document\":\"{}\"}}", files - 10);
    let page = view.operation_page(&drive, &filter, &from, Some(10));
    assert_eq!(page.await?.items.len(), 10);
    work.insert("last page", store.take());
    let seen = view.follow(&drive, None).await?.context("missing drive")?;
    assert_eq!(seen.links.len(), files + 2);
    let add = clock.link("ADD", &drive, &file.document_id, CHILD)?;
    send(&r, &drive, add).await?;
    store.take();
    let next = view.follow(&drive, Some(seen.position)).await?;
    let next = next.context("missing drive")?;
    assert!(next.continued && next.links.len() == 1);
    work.insert("follow", store.take());
    Ok(work)
}

#[tokio::test]
async fn the_work_does_not_grow_with_the_drive() -> Result<()> {
    let (small, large) = (work(100).await?, work(1100).await?);
    for (name, small) in small {
        let large = large[name];
        // A background task can read a record more or less. The large drive has
        // 1000 more files, and needs more than one page of 1024 rows.
        let difference = large.read.abs_diff(small.read);
        assert!(difference <= 3, "{name}: {small:?} to {large:?}");
        assert_eq!(large.written, small.written, "{name}");
        // Only the digits of the counters can grow.
        let more = large.bytes.saturating_sub(small.bytes);
        assert!(more < 100, "{name}: {small:?} to {large:?}");
    }
    Ok(())
}

/// What each change costs in a document-drive with this many files.
async fn tree_work(files: usize) -> Result<BTreeMap<&'static str, Work>> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let r = open(store.clone())?;
    let mut clock = Clock::new()?;
    let tree = create(&r, TREE, "tree", "main").await?;
    let file = |id: &str| json!({"id":id,"name":id,"documentType":FILE});
    let folder = Action::new("ADD_FOLDER", json!({"id":"folder","name":"Folder"}));
    send(&r, &tree, clock.stamp(folder)?).await?;
    let mut added = vec![];
    for n in 0..files {
        let id = format!("file-{n:05}");
        added.push(clock.stamp(Action::new("ADD_FILE", file(&id)))?);
    }
    for actions in added.chunks(100) {
        let job = r.submit(&tree, actions.to_vec()).await?;
        job.readable().await?.ensure_applied()?;
    }
    let mut work = BTreeMap::new();
    for (name, kind, input) in [
        ("add", "ADD_FILE", file("new")),
        ("rename", "UPDATE_NODE", json!({"id":"new","name":"Other"})),
        (
            "move",
            "MOVE_NODE",
            json!({"srcFolder":"new","targetParentFolder":"folder"}),
        ),
        ("icon", "SET_DRIVE_ICON", json!({"icon":"box"})),
        ("delete", "DELETE_NODE", json!({"id":"new"})),
    ] {
        store.take();
        send(&r, &tree, clock.stamp(Action::new(kind, input))?).await?;
        work.insert(name, store.take());
    }
    // The nodes are complete, and a server that starts reads them once.
    let expected = r.replay(&tree).await?.document;
    assert_eq!(
        expected.state["global"]["nodes"].as_array().map(Vec::len),
        Some(files + 1)
    );
    assert_eq!(r.local().require(&tree).await?, expected);
    let again = open(store.clone())?;
    let next = clock.stamp(Action::new("ADD_FILE", file("next")))?;
    send(&again, &tree, next).await?;
    let written = store.take().written;
    assert!(written < 40, "{written}");
    r.check().await?.passed()?;
    Ok(work)
}

#[tokio::test]
async fn the_work_does_not_grow_with_the_document_drive() -> Result<()> {
    let (small, large) = (tree_work(100).await?, tree_work(1100).await?);
    for (name, small) in small {
        let large = large[name];
        let difference = large.read.abs_diff(small.read);
        assert!(difference <= 3, "{name}: {small:?} to {large:?}");
        assert_eq!(large.written, small.written, "{name}");
        let more = large.bytes.saturating_sub(small.bytes);
        assert!(more < 100, "{name}: {small:?} to {large:?}");
    }
    Ok(())
}

/// A package can bring its own model for this type. It gets the complete state,
/// and the same store then works without the package again.
#[tokio::test]
async fn a_package_can_replace_the_model_of_a_drive() -> Result<()> {
    let store = Arc::new(MemoryStore::default());
    let mut clock = Clock::new()?;
    let mut key = None;
    let nodes = |document: &Value| {
        document["state"]["global"]["nodes"]
            .as_array()
            .map(Vec::len)
    };
    for (round, package) in [false, true, false].into_iter().enumerate() {
        let native = ph_system_models::document_drive::model()?;
        let model = if package {
            let definition = native.definition().clone();
            Model::new(definition, 1, move |state, action, context| {
                assert!(state.get("nodes").is_some(), "the state has no nodes");
                native.reduce(state, action, context)
            })?
            .with_raw_dispatch()
        } else {
            native
        };
        let r = open_with(store.clone(), model)?;
        let tree = match &key {
            Some(key) => DocumentKey::clone(key),
            None => create(&r, TREE, "tree", "main").await?,
        };
        assert!(r.validate_document(&tree).await?.is_consistent, "{round}");
        for n in 0..3 {
            let id = format!("{round}-{n}");
            let add = Action::new("ADD_FOLDER", json!({"id":id,"name":"Same"}));
            send(&r, &tree, clock.stamp(add)?).await?;
            let seen = json!(r.local().require(&tree).await?);
            assert_eq!(nodes(&seen), Some(round * 3 + n + 1));
        }
        assert_eq!(
            r.local().require(&tree).await?,
            r.replay(&tree).await?.document
        );
        assert!(r.validate_document(&tree).await?.is_consistent, "{round}");
        key = Some(tree);
    }
    Ok(())
}
