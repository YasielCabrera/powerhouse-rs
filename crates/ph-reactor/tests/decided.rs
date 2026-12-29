//! A store of the version that used the revisions of an upgrade for the order
//! of the permissions. It wrote `fixtures/decided-by-revision.json`.
use crate::watched::Watched;
use anyhow::{Context, Result};
use async_trait::async_trait;
use ph_model::{Model, ModelBuilder, ModelType, Registry};
use ph_reactor::{Action, Config, Creation, DocumentKey, MemoryStore, Reactor, Rebuilding, Store};
use ph_signing::{Identity, User};
use ph_store::{
    Commit, Entry, Event, Keys, Receipt, Record, Result as Read, Snapshot, StoreError, Stream,
    Visitor,
};
use ph_wire::{
    AUTH, Coordinates, DOCUMENT, GLOBAL, Operation, Row, millis_iso, parse_millis, timestamp,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
};

const FIXTURE: &str = include_str!("fixtures/decided-by-revision.json");
const KIND: &str = "lab/steps";
/// Not every host has this model.
const OTHER: &str = "lab/other-steps";
const OWNER: &str = "0xowner";
const GUEST: &str = "0xguest";

#[derive(Default, Serialize, Deserialize, ModelType)]
struct Steps {
    entries: Vec<String>,
}
#[derive(Serialize, Deserialize, ModelType)]
struct Note {
    text: String,
}
/// Each entry names the version that reduced it.
fn steps(kind: &str, version: u32) -> Result<Model> {
    let model = ModelBuilder::new(kind, "Steps", version, Steps::default())
        .global::<Note>("note", "note", move |s, i, _| {
            s.entries.push(format!("{version}:{}", i.text));
            Ok(())
        })
        .build()?;
    Ok(match version {
        1 => model,
        _ => model.with_upgrade(version - 1, |doc, _| Ok(doc.clone())),
    })
}
fn open(store: Arc<dyn Store>, kinds: &[&str]) -> Result<Reactor> {
    let mut registry = Registry::new();
    for kind in kinds {
        registry.register_all([steps(kind, 1)?, steps(kind, 2)?])?;
    }
    let config = Config {
        keyframes: serde_json::from_value(json!({"default":{"interval":2}}))?,
        ..Config::default()
    };
    // Every account in these tests is the one that the signature names.
    let trust = |action: &Action| {
        let user = &json!(action)["context"]["signer"]["user"];
        Ok(user["address"].as_str().map(str::to_owned))
    };
    Reactor::builder(registry)
        .config(config)
        .store(store)
        .trust(Arc::new(trust))
        .identity(person(OWNER))
        .build()
}
fn person(address: &str) -> Identity {
    let user = User {
        address: address.into(),
        network_id: "eip155".into(),
        chain_id: 1,
    };
    let key = ph_identity::AppKey::generate();
    Identity::from_key(key.signing_key(), "test", user)
}

#[derive(Serialize, Deserialize)]
struct Fixture {
    keys: BTreeMap<String, DocumentKey>,
    store: Snapshot,
}

/// The author of one document. Each action has a time after its creation.
struct Author {
    r: Reactor,
    key: DocumentKey,
    kind: &'static str,
    start: i64,
    guest: Identity,
}
impl Author {
    async fn new(r: &Reactor, kind: &'static str) -> Result<Self> {
        let made = r.create_at(kind, Some(1), Creation::default()).await?;
        Ok(Self {
            r: r.clone(),
            key: made.document().await?.key(),
            kind,
            start: parse_millis(&timestamp())? + 1000,
            guest: person(GUEST),
        })
    }
    fn at(&self, time: i64, mut action: Action) -> Result<Action> {
        action.timestamp_utc_ms = millis_iso(self.start + time * 10)?;
        Ok(action)
    }
    async fn own(&self, time: i64, action: Action) -> Result<()> {
        let action = self.at(time, action)?;
        let job = self.r.execute(&self.key, vec![action]).await?;
        job.ensure_applied()
    }
    async fn guest(&self, time: i64, action: Action) -> Result<()> {
        let mut action = self.at(time, action)?;
        let key = &self.key;
        self.guest
            .sign_for(&key.document_id, &key.branch, &mut action, "")?;
        let row = Row {
            context: Coordinates {
                document_id: key.document_id.clone(),
                document_type: self.kind.into(),
                scope: action.scope.clone(),
                branch: key.branch.clone(),
                ordinal: 1,
            },
            operation: Operation::new(key, action),
        };
        self.r.ingest("peer", &[row]).await?;
        Ok(())
    }
    async fn share(&self, time: i64) -> Result<()> {
        let grant = |id: &str, who: &str, scope: &str| {
            json!({"id":id,"effect":"allow","description":"","principal":{"address":who},
                "capability":{"can":"execute","scope":scope}})
        };
        let grants = [grant("a", OWNER, "*"), grant("b", GUEST, GLOBAL)];
        let input = json!({"version":1,"grants":grants});
        self.own(time, Action::scoped(AUTH, "INITIALIZE_AUTH", input))
            .await
    }
    async fn upgrade(&self, revision: Option<Value>) -> Result<Action> {
        let present = self.r.replay(&self.key).await?.document.revisions;
        let input = json!({"documentId":self.key.document_id,"model":self.kind,"fromVersion":1,
            "toVersion":2,"revision":revision.unwrap_or(json!(present))});
        Ok(Action::scoped(DOCUMENT, "UPGRADE_DOCUMENT", input))
    }
}
fn note(text: &str) -> Action {
    Action::new("NOTE", json!({"text":text}))
}
fn remove() -> Action {
    Action::scoped(AUTH, "REMOVE_GRANT", json!({"id":"b"}))
}

/// Run on the version that decided by the revisions, with the path of the new
/// fixture in `PH_FIXTURE`.
#[tokio::test]
#[ignore = "writes a fixture"]
async fn write_fixture() -> Result<()> {
    let store = Arc::new(MemoryStore::default());
    let r = open(store.clone(), &[KIND, OTHER])?;
    let mut keys = BTreeMap::new();
    for (name, kind) in [("late", KIND), ("other", OTHER)] {
        let author = Author::new(&r, kind).await?;
        author.share(1).await?;
        author.own(2, note("one")).await?;
        author.own(3, note("two")).await?;
        author.own(7, remove()).await?;
        author.own(10, author.upgrade(None).await?).await?;
        author.guest(5, note("late")).await?;
        author.own(12, note("last")).await?;
        author.own(13, note("end")).await?;
        keys.insert(name.to_owned(), author.key);
    }
    let author = Author::new(&r, KIND).await?;
    author.share(1).await?;
    author.own(2, note("one")).await?;
    let far = json!({GLOBAL:1_000_000_000,AUTH:1});
    author.guest(5, author.upgrade(Some(far)).await?).await?;
    author.own(7, remove()).await?;
    author.guest(6, note("before")).await?;
    author.guest(9, note("after")).await?;
    author.own(12, note("last")).await?;
    keys.insert("refused".into(), author.key);

    let author = Author::new(&r, KIND).await?;
    author.own(2, note("one")).await?;
    author.own(10, author.upgrade(None).await?).await?;
    author.own(12, note("last")).await?;
    keys.insert("without a policy".into(), author.key);

    let author = Author::new(&r, KIND).await?;
    author.share(1).await?;
    author.guest(5, note("one")).await?;
    keys.insert("without an upgrade".into(), author.key);
    let fixture = Fixture {
        keys,
        store: store.export().await?,
    };
    std::fs::write(std::env::var("PH_FIXTURE")?, serde_json::to_vec(&fixture)?)?;
    Ok(())
}

/// A store whose process stops after some commits, or with a document whose
/// operations cannot be read.
struct Stopping {
    inner: MemoryStore,
    commits: AtomicUsize,
    damaged: Option<String>,
}
impl Stopping {
    fn after(commits: usize, image: Snapshot) -> Result<Arc<Self>> {
        Ok(Arc::new(Self {
            inner: MemoryStore::resume(image)?,
            commits: AtomicUsize::new(commits),
            damaged: None,
        }))
    }
    fn read(&self, id: &str) -> Read<()> {
        if self.damaged.as_deref() == Some(id) {
            return Err(StoreError::Backend("invalid stored JSON".into()));
        }
        Ok(())
    }
}
#[async_trait]
impl Store for Stopping {
    async fn get(&self, namespace: &str, key: &str) -> Read<Record> {
        self.inner.get(namespace, key).await
    }
    async fn scan(
        &self,
        namespace: &str,
        prefix: &str,
        after: Option<&str>,
        limit: u32,
    ) -> Read<Vec<Entry>> {
        self.inner.scan(namespace, prefix, after, limit).await
    }
    async fn visit(&self, ranges: &[Keys<'_>], each: Visitor<'_>) -> Read<()> {
        self.inner.visit(ranges, each).await
    }
    async fn stream(&self, stream: &Stream, from: u64, limit: u32) -> Read<Vec<Event>> {
        self.read(&stream.document_id)?;
        self.inner.stream(stream, from, limit).await
    }
    async fn document(&self, id: &str, branch: &str, after: u64, limit: u32) -> Read<Vec<Event>> {
        self.read(id)?;
        self.inner.document(id, branch, after, limit).await
    }
    async fn feed(&self, after: u64, limit: u32) -> Read<Vec<Event>> {
        self.inner.feed(after, limit).await
    }
    async fn head(&self) -> Read<u64> {
        self.inner.head().await
    }
    async fn is_purged(&self, id: &str) -> Read<bool> {
        self.inner.is_purged(id).await
    }
    async fn commit(&self, batch: Commit) -> Read<Receipt> {
        let left = |left: usize| left.checked_sub(1);
        if self.commits.try_update(SeqCst, SeqCst, left).is_err() {
            return Err(StoreError::Backend("the process stopped".into()));
        }
        self.inner.commit(batch).await
    }
    async fn export(&self) -> Read<Snapshot> {
        self.inner.export().await
    }
    async fn restore(&self, snapshot: Snapshot) -> Read<()> {
        self.inner.restore(snapshot).await
    }
    async fn now_ms(&self) -> Read<u64> {
        self.inner.now_ms().await
    }
}

/// The stored entries of a document, and what a replay refuses.
async fn result(r: &Reactor, key: &DocumentKey) -> Result<(String, Vec<String>)> {
    let stored = r.local().unrestricted().require(key).await?;
    let replay = r.replay(key).await?;
    assert_eq!(stored, replay.document, "the stored result is a replay");
    let entries = stored.state[GLOBAL]["entries"].as_array().unwrap().iter();
    let entries: Vec<_> = entries.filter_map(Value::as_str).collect();
    let denied = replay.rows.iter().filter(|row| row.denied_reason.is_some());
    let denied = denied.map(|row| match row.action.input["text"].as_str() {
        Some(text) => text.to_owned(),
        None => row.action.kind.clone(),
    });
    Ok((entries.join(" "), denied.collect()))
}
const LATE: (&str, &[&str]) = ("1:one 1:two 2:late 2:last 2:end", &[]);
const REFUSED: (&str, &[&str]) = ("1:one 1:before 1:last", &["UPGRADE_DOCUMENT", "after"]);

async fn expect(r: &Reactor, key: &DocumentKey, wanted: (&str, &[&str])) -> Result<()> {
    let (entries, denied) = result(r, key).await?;
    assert_eq!((entries.as_str(), denied.len()), (wanted.0, wanted.1.len()));
    assert_eq!(denied, wanted.1);
    // A past state no longer continues from a keyframe of that version.
    let id = &key.document_id;
    for event in r.store().document(id, "main", 0, 1024).await? {
        if let Ok(past) = r.replay_through(key, event.ordinal).await {
            let cached = r.document_through(key, event.ordinal).await?;
            assert_eq!(cached, past.document);
        }
    }
    Ok(())
}
fn head(image: &Snapshot, key: &DocumentKey) -> Value {
    let slot = key.storage_key();
    let mut rows = image.records.iter();
    let row = rows.find(|row| row.namespace == "reactor.head" && row.key == slot);
    json!(row)
}
fn stored_entries(image: &Snapshot, key: &DocumentKey) -> usize {
    let head = head(image, key);
    let entries = &head["value"]["document"]["state"][GLOBAL]["entries"];
    entries.as_array().unwrap().len()
}

#[tokio::test]
async fn the_first_start_decides_again_about_upgraded_documents() -> Result<()> {
    let fixture: Fixture = serde_json::from_str(FIXTURE)?;
    let key = |name: &str| &fixture.keys[name];
    // That version refused the late edit, and accepted the last one of the
    // guest.
    assert_eq!(stored_entries(&fixture.store, key("late")), 4);
    assert_eq!(stored_entries(&fixture.store, key("refused")), 4);
    let mut stops = 0;
    loop {
        let old = Stopping::after(stops, fixture.store.clone())?;
        let first = open(old.clone(), &[KIND, OTHER])?.verify_profile().await;
        // The first commit already keeps the earlier version out.
        let version = old.get("reactor.settings", "records").await?.value;
        assert_eq!(version, Some(json!(if stops == 0 { 2 } else { 8 })));
        let store = Arc::new(MemoryStore::resume(old.export().await?)?);
        let r = open(store.clone(), &[KIND, OTHER])?;
        let check = r.check().await?;
        check.passed()?;
        assert!(check.uncertain.is_empty(), "{:?}", check.uncertain);
        assert!(check.waiting.is_empty(), "{:?}", check.waiting);
        for (name, wanted) in [("late", LATE), ("other", LATE), ("refused", REFUSED)] {
            expect(&r, key(name), wanted).await?;
        }
        let done = store.export().await?;
        for name in ["without a policy", "without an upgrade"] {
            assert_eq!(head(&done, key(name)), head(&fixture.store, key(name)));
        }
        assert_eq!(json!(done.events), json!(fixture.store.events));
        // The next start has nothing to do.
        let again = Arc::new(MemoryStore::resume(done.clone())?);
        open(again.clone(), &[KIND, OTHER])?
            .verify_profile()
            .await?;
        assert_eq!(json!(again.export().await?), json!(done));
        if first.is_ok() {
            break;
        }
        stops += 1;
    }
    // The version, three documents and the end.
    assert!(stops >= 5, "the start had only {stops} commits");
    Ok(())
}

#[tokio::test]
async fn a_document_without_its_model_is_decided_when_the_model_is_back() -> Result<()> {
    let fixture: Fixture = serde_json::from_str(FIXTURE)?;
    let (other, late) = (&fixture.keys["other"], &fixture.keys["late"]);
    let store = Arc::new(MemoryStore::resume(fixture.store.clone())?);
    let r = open(store.clone(), &[KIND])?;
    expect(&r, late, LATE).await?;
    let image = store.export().await?;
    assert_eq!(stored_entries(&image, other), 4);
    let head = head(&image, other);
    // No write continues from the earlier decisions.
    let value = head["value"].as_object().context("the head is gone")?;
    assert!(!value.contains_key("checkpoint"));
    drop(r);
    let r = open(store, &[KIND, OTHER])?;
    r.check().await?.passed()?;
    expect(&r, other, LATE).await
}

#[tokio::test]
async fn a_damaged_document_does_not_stop_the_start() -> Result<()> {
    let fixture: Fixture = serde_json::from_str(FIXTURE)?;
    let (other, late) = (&fixture.keys["other"], &fixture.keys["late"]);
    let store = Arc::new(Stopping {
        inner: MemoryStore::resume(fixture.store.clone())?,
        commits: AtomicUsize::new(usize::MAX),
        damaged: Some(other.document_id.clone()),
    });
    let r = open(store.clone(), &[KIND, OTHER])?;
    r.verify_profile().await?;
    expect(&r, late, LATE).await?;
    assert!(r.check().await?.passed().is_err());
    // After a repair of the database, the next start decides about it.
    let repaired = Arc::new(MemoryStore::resume(store.export().await?)?);
    let r = open(repaired, &[KIND, OTHER])?;
    r.check().await?.passed()?;
    expect(&r, other, LATE).await
}

/// The head of an earlier version can have the only copy of the accounts.
#[tokio::test]
async fn only_a_rebuild_replaces_a_damaged_head() -> Result<()> {
    let mut fixture: Fixture = serde_json::from_str(FIXTURE)?;
    let (other, late) = (&fixture.keys["other"], &fixture.keys["late"]);
    let slot = other.storage_key();
    let mut accounts = BTreeMap::new();
    for event in &mut fixture.store.events {
        if event.stream.document_id == other.document_id {
            let account = event.payload.as_object_mut().unwrap().remove("account");
            accounts.insert(event.operation_id.clone(), account.context("an account")?);
        }
    }
    let mut records = fixture.store.records.iter_mut();
    let head = records.find(|row| row.namespace == "reactor.head" && row.key == slot);
    head.unwrap().value.as_mut().unwrap()["bindings"] = json!(accounts);
    let sound = Arc::new(MemoryStore::resume(fixture.store.clone())?);
    expect(&open(sound, &[KIND, OTHER])?, other, LATE).await?;

    let store = Watched::new(Arc::new(MemoryStore::resume(fixture.store.clone())?));
    store.damage("reactor.head", &slot);
    for _ in 0..3 {
        let r = open(store.clone(), &[KIND, OTHER])?;
        r.verify_profile().await?;
        expect(&r, late, LATE).await?;
        let error = r.check().await?.passed().unwrap_err().to_string();
        assert!(error.contains("reactor.head"), "{error}");
    }
    let r = open(store, &[KIND, OTHER])?;
    let (mut place, mut lost) = (Rebuilding::default(), vec![]);
    while !place.is_done() {
        let page = r.rebuild_page(&mut place, 2).await?;
        assert!(page.failed.is_empty(), "{:?}", page.failed);
        lost.extend(page.lost);
    }
    assert_eq!(lost.len(), 1, "{lost:?}");
    assert!(lost[0].contains(&other.document_id) && lost[0].contains("from a backup"));
    Ok(())
}

/// A document that waits for the rest of an upgrade has no checkpoint. Its head
/// still tells the time of its newest operation, which is a little ahead here.
#[tokio::test]
async fn a_new_edit_comes_last_in_a_document_without_a_checkpoint() -> Result<()> {
    let r = open(Arc::new(MemoryStore::default()), &[KIND])?;
    let author = Author::new(&r, KIND).await?;
    let far = json!({"global":100,"local":0});
    author.guest(50, author.upgrade(Some(far)).await?).await?;
    let slot = author.key.storage_key();
    let head = r.store().get("reactor.head", &slot).await?;
    let head = head.value.context("no head")?;
    assert!(head.get("checkpoint").is_none());
    assert_eq!(head["newest"], json!(author.start + 500));
    author.guest(100, note("ahead")).await?;
    let job = r.execute(&author.key, vec![note("new")]).await?;
    job.ensure_applied()?;
    let history = r.history(&author.key).await?;
    let texts = history.stream(GLOBAL).iter();
    let texts: Vec<_> = texts.map(|row| &row.action.input["text"]).collect();
    assert_eq!(texts, ["ahead", "new"]);
    Ok(())
}
