//! What a group costs the documents that name it. Every shortcut must decide as
//! a full replay does, so each test counts the work or compares the results.
use anyhow::{Context, Result};
use async_trait::async_trait;
use ph_model::{Model, ModelBuilder, ModelType, Registry};
use ph_policy::GROUP_DOCUMENT_TYPE;
use ph_reactor::{
    Action, Admission, Builder, Config, Creation, DocumentKey, Ending, Event, GroupHome, GroupPage,
    GroupPlace, Job, JobStatus, MemoryStore, RECORDS_VERSION, Reactor, Restarts, Store, Subject,
    event_row,
};
use ph_signing::{Identity, User};
use ph_store::{
    Commit, Entry, Event as Stored, Keys, Receipt, Record, Result as Read, Snapshot, StoreError,
    Stream, Visitor,
};
use ph_wire::{AUTH, DOCUMENT, GLOBAL, millis_iso, parse_millis, timestamp};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
    },
    time::Duration,
};

const KIND: &str = "lab/mix";
const INTERVAL: u32 = 4;

#[derive(Default, Serialize, Deserialize, ModelType)]
struct Mix {
    n: i64,
}
#[derive(Serialize, Deserialize, ModelType)]
struct Fold {
    by: i64,
}
/// The result depends on the order of the edits and on the version.
fn mix(version: u32, calls: &Arc<AtomicUsize>) -> Result<Model> {
    let calls = calls.clone();
    let factor = 29 + i64::from(version) * 2;
    let model = ModelBuilder::new(KIND, "Mix", version, Mix::default())
        .global::<Fold>("m", "fold", move |s, i, _| {
            calls.fetch_add(1, SeqCst);
            s.n = (s.n * factor + i.by) % 1_000_003;
            Ok(())
        })
        .build()?;
    Ok(match version {
        1 => model,
        _ => model.with_upgrade(version - 1, |doc, _| {
            let mut next = doc.clone();
            let n = &mut next["state"][GLOBAL]["n"];
            *n = json!((n.as_i64().unwrap() * 37 + 5) % 1_000_003);
            Ok(next)
        }),
    })
}

struct Call {
    kind: &'static str,
    /// The namespace and the key, or the document.
    place: String,
    bytes: usize,
}
/// A store that remembers every read. It can also fail.
struct Counted {
    inner: MemoryStore,
    calls: Mutex<Vec<Call>>,
    /// How many of the next searches for the documents of a group fail.
    failures: AtomicUsize,
    /// How many commits still succeed.
    commits: AtomicUsize,
    /// Whether other processes use the store too.
    shares: AtomicBool,
}
impl Counted {
    fn new(inner: MemoryStore) -> Arc<Self> {
        Arc::new(Self {
            inner,
            calls: Mutex::default(),
            failures: AtomicUsize::new(0),
            commits: AtomicUsize::new(usize::MAX),
            shares: AtomicBool::new(false),
        })
    }
    fn note(&self, kind: &'static str, place: String, bytes: usize) {
        self.calls.lock().unwrap().push(Call { kind, place, bytes });
    }
    /// The reads since the last call.
    fn take(&self) -> Vec<Call> {
        std::mem::take(&mut *self.calls.lock().unwrap())
    }
}
fn size(value: &impl Serialize) -> usize {
    json!(value).to_string().len()
}
#[async_trait]
impl Store for Counted {
    fn shared(&self) -> Option<u64> {
        self.shares.load(SeqCst).then_some(1)
    }
    async fn get(&self, namespace: &str, key: &str) -> Read<Record> {
        let record = self.inner.get(namespace, key).await?;
        self.note("get", format!("{namespace} {key}"), size(&record));
        Ok(record)
    }
    async fn lookup(&self, namespace: &str, keys: &[&str]) -> Read<Vec<Entry>> {
        let rows = self.inner.lookup(namespace, keys).await?;
        for row in &rows {
            self.note("lookup", format!("{namespace} {}", row.key), size(row));
        }
        Ok(rows)
    }
    async fn scan(
        &self,
        namespace: &str,
        prefix: &str,
        after: Option<&str>,
        limit: u32,
    ) -> Read<Vec<Entry>> {
        let left = |left: usize| left.checked_sub(1);
        if namespace == "reactor.auth-references"
            && self.failures.try_update(SeqCst, SeqCst, left).is_ok()
        {
            return Err(StoreError::Backend("the connection broke".into()));
        }
        let rows = self.inner.scan(namespace, prefix, after, limit).await?;
        for row in &rows {
            self.note("scan", format!("{namespace} {}", row.key), size(row));
        }
        Ok(rows)
    }
    async fn visit(&self, ranges: &[Keys<'_>], each: Visitor<'_>) -> Read<()> {
        let mut noted = |index: usize, row: Entry| {
            let place = format!("{} {}", ranges[index].namespace, row.key);
            self.note("visit", place, size(&row));
            each(index, row);
        };
        self.inner.visit(ranges, &mut noted).await
    }
    async fn stream(&self, stream: &Stream, from: u64, limit: u32) -> Read<Vec<Stored>> {
        let rows = self.inner.stream(stream, from, limit).await?;
        self.note("stream", stream.document_id.clone(), size(&rows));
        Ok(rows)
    }
    async fn document(&self, id: &str, branch: &str, after: u64, limit: u32) -> Read<Vec<Stored>> {
        let rows = self.inner.document(id, branch, after, limit).await?;
        self.note("document", id.to_owned(), size(&rows));
        Ok(rows)
    }
    async fn has_operations(&self, id: &str, branch: &str, ids: &[String]) -> Read<bool> {
        self.inner.has_operations(id, branch, ids).await
    }
    async fn feed(&self, after: u64, limit: u32) -> Read<Vec<Stored>> {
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

fn person(address: &str) -> Identity {
    let user = User {
        address: address.into(),
        network_id: "eip155".into(),
        chain_id: 1,
    };
    let key = ph_identity::AppKey::generate();
    Identity::from_key(key.signing_key(), "test", user)
}
fn as_author(r: &Reactor, who: &Identity) -> Reactor {
    r.with_author(who.clone(), || Ok(()))
}
fn subject(who: &Identity) -> Subject {
    Subject {
        address: Some(who.user().address.clone()),
        key: Some(who.did().into()),
    }
}
fn open(store: Arc<dyn Store>, owner: &Identity, calls: &Arc<AtomicUsize>) -> Result<Reactor> {
    builder(store, owner, calls)?.build()
}
fn builder(store: Arc<dyn Store>, owner: &Identity, calls: &Arc<AtomicUsize>) -> Result<Builder> {
    let mut registry = Registry::new();
    registry.register_all([
        mix(1, calls)?,
        mix(2, calls)?,
        mix(3, calls)?,
        ph_system_models::group()?,
    ])?;
    let config = Config {
        keyframes: serde_json::from_value(json!({"default":{"interval":INTERVAL}}))?,
        retry_delay: Duration::from_millis(5),
        ..Config::default()
    };
    // Every signer has the account that the signature names.
    let trust = |action: &Action| {
        let user = &json!(action)["context"]["signer"]["user"];
        Ok(user["address"].as_str().map(str::to_owned))
    };
    let builder = Reactor::builder(registry)
        .config(config)
        .trust(Arc::new(trust));
    Ok(builder.identity(owner.clone()).store(store))
}

/// A reactor whose first signer owns every document.
struct Lab {
    store: Arc<Counted>,
    r: Reactor,
    owner: Identity,
    calls: Arc<AtomicUsize>,
    /// Every action gets its own time, so that a test can submit one late.
    now: i64,
}
impl Lab {
    fn new() -> Result<Self> {
        Self::on(MemoryStore::default(), person("0xowner"))
    }
    fn on(store: MemoryStore, owner: Identity) -> Result<Self> {
        let (store, calls) = (Counted::new(store), Arc::default());
        Ok(Self {
            r: open(store.clone(), &owner, &calls)?,
            store,
            owner,
            calls,
            now: parse_millis(&timestamp())? + 1000,
        })
    }
    fn stamp(&mut self, mut action: Action) -> Result<Action> {
        self.now += 10;
        action.timestamp_utc_ms = millis_iso(self.now)?;
        // The clock can show the chosen time too, and the reactor would move it.
        action.keep_time();
        Ok(action)
    }
    fn fold(&mut self, by: i64) -> Result<Action> {
        self.stamp(Action::new("FOLD", json!({"by":by})))
    }
    fn member(&mut self, kind: &str, who: &str) -> Result<Action> {
        self.stamp(Action::new(kind, json!({"address":who})))
    }
    async fn create(&mut self, kind: &str, branch: &str) -> Result<DocumentKey> {
        let options = Creation {
            branch: branch.into(),
            ..Creation::default()
        };
        let version = (kind == KIND).then_some(1);
        let handle = self.r.create_at(kind, version, options).await?;
        handle.readable().await?.ensure_applied()?;
        // The document has the time of the clock, and the next edits are later.
        self.now = self.now.max(parse_millis(&timestamp())? + 1000);
        Ok(handle.key)
    }
    async fn send(&self, key: &DocumentKey, actions: Vec<Action>) -> Result<()> {
        self.r.execute(key, actions).await?.ensure_applied()
    }
    /// A document that only members of the group can read and edit.
    async fn guarded(&mut self, group: &DocumentKey, branch: &str) -> Result<DocumentKey> {
        let key = self.create(KIND, branch).await?;
        let init = json!({"version":1,"grants":grants(&json!({"group":group.document_id}))});
        let init = self.stamp(Action::scoped(AUTH, "INITIALIZE_AUTH", init))?;
        self.send(&key, vec![init]).await?;
        Ok(key)
    }
    async fn edits(&mut self, key: &DocumentKey, count: usize) -> Result<()> {
        let mut left = count;
        while left > 0 {
            let most = left.min(50);
            let actions = (0..most)
                .map(|n| self.fold(n as i64))
                .collect::<Result<_>>();
            self.send(key, actions?).await?;
            left -= most;
        }
        Ok(())
    }
    async fn denied(&self, key: &DocumentKey) -> Result<usize> {
        let head = self.r.view(subject(&self.owner)).unrestricted();
        let stored = head.require(key).await?;
        let replay = self.r.replay(key).await?;
        assert_eq!(stored, replay.document, "the stored result is a replay");
        let denied = replay.rows.iter().filter(|op| op.denied_reason.is_some());
        Ok(denied.count())
    }
}
fn grant(id: &str, principal: &Value, can: &str, scope: &str) -> Value {
    json!({"id":id,"effect":"allow","description":"","principal":principal,
        "capability":{"can":can,"scope":scope}})
}
fn grants(principal: &Value) -> Vec<Value> {
    let mut grants = vec![];
    for (can, scope) in [
        ("execute", GLOBAL),
        ("execute", DOCUMENT),
        ("execute", AUTH),
        ("read", GLOBAL),
        ("read", DOCUMENT),
        ("read", AUTH),
    ] {
        grants.push(grant(&format!("{can}-{scope}"), principal, can, scope));
    }
    grants
}
/// The reads of the log of this document.
fn log_reads(calls: &[Call], key: &DocumentKey) -> usize {
    let mut reads = 0;
    for call in calls {
        reads += usize::from(
            matches!(call.kind, "document" | "stream") && call.place == key.document_id,
        );
    }
    reads
}
fn head_reads(calls: &[Call], key: &DocumentKey) -> usize {
    let place = format!("reactor.head {}", key.storage_key());
    calls.iter().filter(|call| call.place == place).count()
}
async fn stored_bytes(store: &dyn Store, namespaces: &[&str]) -> Result<usize> {
    let image = store.export().await?;
    let rows = image.records.iter();
    let rows = rows.filter(|row| namespaces.contains(&row.namespace.as_str()));
    Ok(rows.filter_map(|row| row.value.as_ref()).map(size).sum())
}

#[tokio::test]
async fn an_access_check_reads_only_the_present_members() -> Result<()> {
    let mut lab = Lab::new()?;
    let owner = lab.owner.user().address.clone();
    let group = lab.create(GROUP_DOCUMENT_TYPE, "main").await?;
    let join = lab.member("ADD_MEMBER", &owner)?;
    lab.send(&group, vec![join]).await?;
    let key = lab.guarded(&group, "main").await?;
    let mut read = vec![];
    for pairs in [1, 100] {
        for _ in 0..pairs {
            let pair = vec![
                lab.member("ADD_MEMBER", "0xguest")?,
                lab.member("REMOVE_MEMBER", "0xguest")?,
            ];
            lab.send(&group, pair).await?;
        }
        lab.r.refresh_groups().await?;
        lab.store.take();
        assert!(lab.r.local().access(&key).await?.contains(GLOBAL));
        let calls = lab.store.take();
        assert!(!calls.iter().any(|c| c.place.contains("group-change")));
        read.push(calls.iter().map(|call| call.bytes).sum::<usize>());
    }
    // Only the digits of the counters can grow.
    assert!(read[1] < read[0] + 100, "{read:?}");
    Ok(())
}

#[tokio::test]
async fn the_stored_members_grow_with_the_changes() -> Result<()> {
    let mut lab = Lab::new()?;
    let group = lab.create(GROUP_DOCUMENT_TYPE, "main").await?;
    let mut stored = vec![0];
    for part in 0..4 {
        for job in 0..5 {
            let ids = (0..50).map(|n| format!("0x{:040}", (part * 5 + job) * 50 + n));
            let added = ids.map(|id| lab.member("ADD_MEMBER", &id));
            let added = added.collect::<Result<_>>()?;
            lab.send(&group, added).await?;
        }
        let bytes = stored_bytes(
            &*lab.store,
            &[
                "reactor.group",
                "reactor.group-change",
                "reactor.group-members",
            ],
        );
        stored.push(bytes.await?);
    }
    let added: Vec<_> = stored.windows(2).map(|pair| pair[1] - pair[0]).collect();
    // Each part has as many changes, so each part needs as much space.
    let (least, most) = (added.iter().min().unwrap(), added.iter().max().unwrap());
    assert!(most - least < least / 20, "{added:?}");
    assert!(stored[4] < 1000 * 400, "{stored:?}");
    let members = &lab.r.replay(&group).await?.document.state[GLOBAL]["members"];
    assert_eq!(members.as_array().map(Vec::len), Some(1000));
    Ok(())
}

#[tokio::test]
async fn an_edit_with_a_group_reads_no_history() -> Result<()> {
    let mut lab = Lab::new()?;
    let owner = lab.owner.user().address.clone();
    let group = lab.create(GROUP_DOCUMENT_TYPE, "main").await?;
    let join = lab.member("ADD_MEMBER", &owner)?;
    lab.send(&group, vec![join]).await?;
    let key = lab.guarded(&group, "main").await?;
    let mut reads = vec![];
    for more in [100, 300] {
        lab.edits(&key, more).await?;
        for change in [false, true] {
            // A member who joined just now changes no earlier decision.
            if change {
                let join = lab.member("ADD_MEMBER", &format!("0xnew{more}"))?;
                lab.send(&group, vec![join]).await?;
                lab.r.refresh_groups().await?;
            }
            let edit = lab.fold(1)?;
            let before = lab.calls.load(SeqCst);
            lab.store.take();
            lab.send(&key, vec![edit]).await?;
            reads.push(log_reads(&lab.store.take(), &key));
            assert_eq!(lab.calls.load(SeqCst), before + 1);
        }
    }
    assert_eq!(reads, [reads[0]; 4]);
    assert_eq!(lab.denied(&key).await?, 0);

    // Each interval has at most one keyframe, also if a job passed its end, and
    // a past state continues from one.
    let frames = lab.r.keyframes(&key).await?;
    assert!(frames.iter().any(|f| f.scope == GLOBAL));
    let intervals = frames.iter().map(|f| (&f.scope, f.revision / INTERVAL));
    let intervals: std::collections::BTreeSet<_> = intervals.collect();
    assert_eq!(intervals.len(), frames.len());
    assert!(intervals.iter().all(|(_, n)| *n > 0));
    for _ in 0..INTERVAL {
        let edit = lab.fold(2)?;
        lab.send(&key, vec![edit]).await?;
    }
    assert!(lab.r.keyframes(&key).await?.len() > frames.len());
    let last = lab.store.head().await?;
    let expected = lab.r.replay(&key).await?.document;
    let before = lab.calls.load(SeqCst);
    assert_eq!(lab.r.document_through(&key, last).await?, expected);
    assert!(lab.calls.load(SeqCst) - before < INTERVAL as usize);
    Ok(())
}

#[tokio::test]
async fn a_present_change_of_a_group_reads_no_other_document() -> Result<()> {
    let mut lab = Lab::new()?;
    let owner = lab.owner.user().address.clone();
    let group = lab.create(GROUP_DOCUMENT_TYPE, "main").await?;
    let join = lab.member("ADD_MEMBER", &owner)?;
    lab.send(&group, vec![join]).await?;
    let other = lab.create(KIND, "main").await?;
    let named = lab.guarded(&group, "main").await?;
    let deleted = lab.guarded(&group, "main").await?;
    lab.edits(&named, 5).await?;
    let id = json!({"documentId":deleted.document_id});
    let delete = lab.stamp(Action::scoped(DOCUMENT, "DELETE_DOCUMENT", id))?;
    lab.send(&deleted, vec![delete]).await?;
    lab.r.refresh_groups().await?;

    lab.store.take();
    let join = lab.member("ADD_MEMBER", "0xguest")?;
    lab.send(&group, vec![join]).await?;
    lab.r.refresh_groups().await?;
    let calls = lab.store.take();
    assert_eq!(head_reads(&calls, &other), 0);
    assert!(head_reads(&calls, &named) > 0);
    assert_eq!(log_reads(&calls, &named), 0);
    assert_eq!(log_reads(&calls, &deleted), 0);

    // Neither does a change that arrives after a later one.
    let late = lab.member("ADD_MEMBER", "0xlate")?;
    let join = lab.member("ADD_MEMBER", "0xother")?;
    for change in [join, late] {
        lab.send(&group, vec![change]).await?;
        lab.r.refresh_groups().await?;
    }
    let calls = lab.store.take();
    assert!(head_reads(&calls, &named) > 0);
    assert_eq!(log_reads(&calls, &named), 0);
    assert_eq!(log_reads(&calls, &deleted), 0);
    assert!(lab.r.validate_document(&named).await?.is_consistent);
    lab.store.take();

    // Another name changes nobody's rights.
    let name = lab.stamp(Action::new("SET_GROUP_NAME", json!({"name":"Team"})))?;
    lab.send(&group, vec![name]).await?;
    lab.r.refresh_groups().await?;
    let calls = lab.store.take();
    for key in [&other, &named, &deleted] {
        assert_eq!((head_reads(&calls, key), log_reads(&calls, key)), (0, 0));
    }
    assert!(!calls.iter().any(|c| c.place.contains("auth-references")));
    assert!(
        lab.store
            .scan("reactor.group-dirty", "", None, 1)
            .await?
            .is_empty()
    );
    Ok(())
}

/// The members of a group can read it through each document that names it.
#[tokio::test]
async fn a_damaged_document_does_not_hide_its_group() -> Result<()> {
    let mut lab = Lab::new()?;
    let owner = lab.owner.user().address.clone();
    let group = lab.create(GROUP_DOCUMENT_TYPE, "main").await?;
    let join = vec![
        lab.member("ADD_MEMBER", &owner)?,
        lab.member("ADD_MEMBER", "0xguest")?,
    ];
    lab.send(&group, join).await?;
    let own = json!({"version":1,"grants":grants(&json!({"address":owner}))});
    let own = lab.stamp(Action::scoped(AUTH, "INITIALIZE_AUTH", own))?;
    lab.send(&group, vec![own]).await?;
    let mut keys = vec![];
    for _ in 0..2 {
        keys.push(lab.guarded(&group, "main").await?);
    }
    // The first one that a look at the references finds.
    keys.sort_by(|a, b| a.document_id.cmp(&b.document_id));
    let guest = lab.r.view(subject(&person("0xguest")));
    assert!(guest.access(&group).await?.contains(GLOBAL));
    for (n, key) in keys.iter().enumerate() {
        let mut damage = Commit::default();
        damage.put("reactor.head", key.storage_key(), json!({}));
        lab.store.commit(damage).await?;
        match guest.access(&group).await {
            Ok(scopes) => assert!(n == 0 && scopes.contains(GLOBAL)),
            Err(error) => {
                assert!(n == 1 && ph_reactor::damage(&error).is_some(), "{error:#}");
            }
        }
    }
    Ok(())
}

/// A guest edits and then leaves with a time before the edits.
async fn left_early(lab: &mut Lab, branch: &str) -> Result<(DocumentKey, DocumentKey, Action)> {
    let owner = lab.owner.user().address.clone();
    let group = lab.create(GROUP_DOCUMENT_TYPE, "main").await?;
    let join = vec![
        lab.member("ADD_MEMBER", &owner)?,
        lab.member("ADD_MEMBER", "0xguest")?,
    ];
    lab.send(&group, join).await?;
    let key = lab.guarded(&group, branch).await?;
    let leave = lab.member("REMOVE_MEMBER", "0xguest")?;
    let guest = as_author(&lab.r, &person("0xguest"));
    for by in 1..4 {
        let edit = lab.fold(by)?;
        guest.execute(&key, vec![edit]).await?.ensure_applied()?;
    }
    assert_eq!(lab.denied(&key).await?, 0);
    Ok((group, key, leave))
}

#[tokio::test]
async fn a_late_removal_decides_again_and_ends_access_at_once() -> Result<()> {
    for branch in ["main", "draft"] {
        let mut lab = Lab::new()?;
        let (group, key, leave) = left_early(&mut lab, branch).await?;
        let guest = person("0xguest");
        assert!(!lab.r.view(subject(&guest)).access(&key).await?.is_empty());
        // The background work cannot start, and nobody waits for it.
        lab.store.failures.store(usize::MAX, SeqCst);
        lab.send(&group, vec![leave]).await?;
        assert!(lab.r.view(subject(&guest)).access(&key).await?.is_empty());
        let edit = lab.fold(9)?;
        let refused = as_author(&lab.r, &guest).execute(&key, vec![edit]).await;
        assert!(ph_wire::Fault::ACTION_DENIED.caused(&refused.unwrap_err()));
        lab.store.failures.store(0, SeqCst);
        lab.r.refresh_groups().await?;
        // The refused edit is not one of them.
        assert_eq!(lab.denied(&key).await?, 3);
    }
    Ok(())
}

type Decisions = BTreeMap<String, Option<String>>;
/// What the log says about each operation that is in the document.
async fn logged(r: &Reactor, key: &DocumentKey) -> Result<Decisions> {
    let history = r.history(key).await?;
    let rows = history.effective().into_iter();
    Ok(rows
        .map(|op| (op.action.id.clone(), op.denied_reason.clone()))
        .collect())
}
/// The kinds that the log got after this ordinal, and whether they are copies.
async fn news(r: &Reactor, key: &DocumentKey, after: u64) -> Result<Vec<(String, bool)>> {
    let id = &key.document_id;
    let events = r.store().document(id, &key.branch, after, 100).await?;
    let kinds = events.iter().map(|event| {
        let kind = event.payload["operation"]["action"]["type"].as_str();
        (kind.unwrap().to_owned(), ph_reactor::is_replay(event))
    });
    Ok(kinds.collect())
}

/// Whoever follows the log learns that an operation does not count any more,
/// also if an edit comes before the check of the documents.
#[tokio::test]
async fn the_log_tells_each_new_decision_once() -> Result<()> {
    let copy = || ("FOLD".to_owned(), true);
    let edit = ("FOLD".to_owned(), false);
    // What comes with the check: nothing, a new edit or a late one, which moves
    // one of the others again if the check was first.
    for (with, checked, expected) in [
        (None, false, vec![copy(), copy(), copy()]),
        (
            Some(false),
            false,
            vec![copy(), copy(), copy(), edit.clone()],
        ),
        (
            Some(true),
            false,
            vec![copy(), copy(), edit.clone(), copy()],
        ),
        (Some(true), true, vec![copy(), copy(), copy(), edit, copy()]),
    ] {
        let mut lab = Lab::new()?;
        let (group, key, leave) = left_early(&mut lab, "main").await?;
        let last = lab.now;
        let listed = lab.store.get("reactor.view", &key.storage_key()).await?;
        let after = lab.store.head().await?;
        lab.store.failures.store(usize::MAX, SeqCst);
        lab.send(&group, vec![leave]).await?;
        if checked {
            lab.store.failures.store(0, SeqCst);
            lab.r.refresh_groups().await?;
        }
        if let Some(late) = with {
            let mut fold = lab.fold(9)?;
            if late {
                fold.timestamp_utc_ms = millis_iso(last - 5)?;
            }
            lab.send(&key, vec![fold]).await?;
        }
        // Until now no check in the background could be faster.
        lab.store.failures.store(0, SeqCst);
        lab.r.refresh_groups().await?;
        let told = news(&lab.r, &key, after).await?;
        assert_eq!(told, expected, "{with:?} {checked}");
        assert_eq!(lab.denied(&key).await?, 3);
        let rows = lab.r.replay(&key).await?.rows;
        let rows = rows.into_iter().map(|op| (op.action.id, op.denied_reason));
        assert_eq!(logged(&lab.r, &key).await?, rows.collect::<Decisions>());
        if with.is_none() {
            // Nobody edited it, so it stays at its place in the lists.
            let view = lab.store.get("reactor.view", &key.storage_key()).await?;
            let time = |view: Record| view.value.unwrap()["header"]["lastModifiedAtUtcIso"].take();
            assert_eq!(time(view), time(listed));
        }
        // Another check has nothing to add.
        let through = lab.store.head().await?;
        lab.r.rebuild(&key).await?;
        assert_eq!(news(&lab.r, &key, through).await?, []);
        lab.r.check().await?.passed()?;
    }
    Ok(())
}

/// The log can lack a decision because one commit cannot take what follows. The
/// document is right, the check names it, and a late edit still needs only one
/// look at the history.
#[tokio::test]
async fn a_long_history_keeps_its_earlier_decisions() -> Result<()> {
    let mut lab = Lab::new()?;
    let (group, key, leave) = left_early(&mut lab, "main").await?;
    let late = lab.fold(7)?;
    for _ in 0..5 {
        // The model does not read the text.
        let large = json!({"by":1,"text":"x".repeat(1024 * 1024)});
        let large = lab.stamp(Action::new("FOLD", large))?;
        lab.send(&key, vec![large]).await?;
    }
    let after = lab.store.head().await?;
    lab.send(&group, vec![leave]).await?;
    lab.r.refresh_groups().await?;
    assert_eq!(lab.denied(&key).await?, 3);
    assert_eq!(news(&lab.r, &key, after).await?, []);
    let check = lab.r.check().await?;
    check.passed()?;
    let named: Vec<_> = check.undecided.iter().map(|one| &one.document).collect();
    assert_eq!(named, [&key]);

    lab.store.take();
    let calls = lab.calls.load(SeqCst);
    lab.send(&key, vec![late]).await?;
    let reads = lab.store.take();
    let reads = reads.iter().filter(|call| call.kind == "document");
    assert_eq!(reads.count(), 1);
    assert_eq!(lab.calls.load(SeqCst) - calls, 6);
    assert_eq!(lab.denied(&key).await?, 3);
    lab.r.check().await?.passed()
}

/// The receipt of an edit names only the last operation that came with it
/// because of a changed group.
#[tokio::test]
async fn a_receipt_does_not_list_each_new_decision() -> Result<()> {
    let mut lab = Lab::new()?;
    let (group, key, leave) = left_early(&mut lab, "main").await?;
    lab.store.failures.store(usize::MAX, SeqCst);
    lab.send(&group, vec![leave]).await?;
    let fold = lab.fold(9)?;
    let job = lab.r.execute(&key, vec![fold]).await?;
    let places = job.consistency_token.coordinates.iter();
    let places: Vec<_> = places.map(|at| (&*at.scope, at.operation_index)).collect();
    // The three edits have the numbers 0 to 2, and again 3 to 5.
    assert_eq!(places, [(GLOBAL, 6)]);
    Ok(())
}

/// Another server hears once about a document that a changed group decided
/// again, and not once for each operation.
#[tokio::test]
async fn another_server_hears_once_about_new_decisions() -> Result<()> {
    let mut lab = Lab::new()?;
    let (group, key, leave) = left_early(&mut lab, "main").await?;
    lab.store.failures.store(usize::MAX, SeqCst);
    lab.send(&group, vec![leave]).await?;
    lab.store.shares.store(true, SeqCst);
    let other = open(lab.store.clone(), &lab.owner, &Arc::default())?;
    let mut events = other.subscribe();
    other.report_news(Some(lab.store.head().await?)).await?;
    lab.store.failures.store(0, SeqCst);
    lab.r.refresh_groups().await?;
    assert_eq!(lab.denied(&key).await?, 3);
    other.report_news(Some(lab.store.head().await?)).await?;
    let mut heard = 0;
    while let Ok(event) = events.try_recv() {
        heard += usize::from(matches!(event, Event::Document { key: of, .. } if of == key));
    }
    assert_eq!(heard, 1);
    Ok(())
}

/// A late edit ran after an upgrade. If a group then refuses the upgrade, the
/// edit keeps the hash of the migrated state, because the decision about the
/// edit is the same. That is no damage.
#[tokio::test]
async fn a_check_knows_the_edits_after_a_refused_upgrade() -> Result<()> {
    let mut lab = Lab::new()?;
    let owner = lab.owner.user().address.clone();
    let guest = person("0xguest");
    let group = lab.create(GROUP_DOCUMENT_TYPE, "main").await?;
    let join = vec![
        lab.member("ADD_MEMBER", &owner)?,
        lab.member("ADD_MEMBER", "0xguest")?,
    ];
    lab.send(&group, join).await?;
    let key = lab.guarded(&group, "main").await?;
    let mut everything = grant("own", &json!({"address":"0xguest"}), "execute", "*");
    everything["principal"] = json!({"group":group.document_id});
    let everything = Action::scoped(AUTH, "SET_GRANT", json!({"grant":everything}));
    let everything = lab.stamp(everything)?;
    lab.send(&key, vec![everything]).await?;
    let late = lab.fold(5)?;
    lab.edits(&key, 1).await?;
    let leave = lab.member("REMOVE_MEMBER", "0xguest")?;
    let doc = lab.r.replay(&key).await?.document;
    let input = json!({"fromVersion":1,"toVersion":2,"revision":doc.revisions,
        "documentId":key.document_id,"model":KIND});
    let upgrade = lab.stamp(Action::scoped(DOCUMENT, "UPGRADE_DOCUMENT", input))?;
    let upgraded = as_author(&lab.r, &guest).execute(&key, vec![upgrade]).await;
    upgraded?.ensure_applied()?;
    lab.send(&key, vec![late]).await?;
    assert_eq!(lab.r.replay(&key).await?.document.version(), 2);
    lab.send(&group, vec![leave]).await?;
    lab.r.refresh_groups().await?;
    assert_eq!(lab.r.replay(&key).await?.document.version(), 1);
    lab.r.check().await?.passed()
}

/// The permissions of a document can also change with a time before its edits.
#[tokio::test]
async fn a_late_change_of_the_permissions_is_in_the_log_of_the_edits() -> Result<()> {
    let mut lab = Lab::new()?;
    let group = lab.create(GROUP_DOCUMENT_TYPE, "main").await?;
    let owner = lab.owner.user().address.clone();
    let join = lab.member("ADD_MEMBER", &owner)?;
    lab.send(&group, vec![join]).await?;
    let key = lab.guarded(&group, "main").await?;
    let id = json!({"id":format!("execute-{GLOBAL}")});
    let revoke = lab.stamp(Action::scoped(AUTH, "REMOVE_GRANT", id))?;
    lab.edits(&key, 2).await?;
    let after = lab.store.head().await?;
    lab.send(&key, vec![revoke]).await?;
    assert_eq!(lab.denied(&key).await?, 2);
    let copy = || ("FOLD".to_owned(), true);
    let expected = [("REMOVE_GRANT".to_owned(), false), copy(), copy()];
    assert_eq!(news(&lab.r, &key, after).await?, expected);
    Ok(())
}

#[tokio::test]
async fn the_check_of_the_documents_survives_a_restart() -> Result<()> {
    for branch in ["main", "draft"] {
        let mut lab = Lab::new()?;
        let (group, key, leave) = left_early(&mut lab, branch).await?;
        lab.store.failures.store(usize::MAX, SeqCst);
        lab.send(&group, vec![leave]).await?;
        assert!(lab.r.refresh_groups().await.is_err());
        let image = lab.store.export().await?;

        // A check of the stopped store finds a document that waits, no damage.
        let lab = Lab::on(MemoryStore::resume(image)?, lab.owner)?;
        let check = lab.r.check().await?;
        check.passed()?;
        assert_eq!(check.waiting.len(), 1);
        assert_eq!(check.waiting[0].document, key);
        lab.r.recover().await?;
        lab.r.refresh_groups().await?;
        assert_eq!(lab.denied(&key).await?, 3);
        let check = lab.r.check().await?;
        check.passed()?;
        assert!(check.waiting.is_empty());
        assert!(
            lab.store
                .scan("reactor.group-dirty", "", None, 1)
                .await?
                .is_empty()
        );
    }
    Ok(())
}

/// A host that sleeps when nothing is busy.
struct Sleeper;
#[async_trait]
impl Restarts for Sleeper {
    fn last(&self) -> Ending {
        Ending::Quiet
    }
    async fn flush(&self) -> Result<()> {
        Ok(())
    }
    fn runs(&self, _: Option<&str>) {}
}
#[tokio::test]
async fn the_check_of_the_documents_keeps_no_host_awake() -> Result<()> {
    let (mut lab, began) = (Lab::new()?, std::time::Instant::now());
    let host = builder(lab.store.clone(), &lab.owner, &lab.calls)?.restarts(Arc::new(Sleeper));
    lab.r = host.build()?;
    let (group, key, leave) = left_early(&mut lab, "main").await?;
    lab.store.failures.store(usize::MAX, SeqCst);
    lab.send(&group, vec![leave]).await?;
    // The host decides when to try again, and can sleep until then.
    while lab.r.is_busy() {
        assert!(began.elapsed() < Duration::from_secs(20), "it stays awake");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(lab.r.refresh_waiting(&|| false).await.is_err());
    assert!(!lab.r.is_busy());
    lab.store.failures.store(0, SeqCst);
    assert!(!lab.r.refresh_waiting(&|| true).await?);
    assert!(lab.r.refresh_waiting(&|| false).await?);
    assert_eq!(lab.denied(&key).await?, 3);
    Ok(())
}

#[tokio::test]
async fn a_failed_check_of_the_documents_keeps_the_events() -> Result<()> {
    let mut lab = Lab::new()?;
    let (group, key, leave) = left_early(&mut lab, "main").await?;
    let mut events = lab.r.subscribe();
    // More often than a job is tried.
    let failures = lab.r.config().max_retries + 1;
    lab.store.failures.store(failures, SeqCst);
    let job = lab.r.submit(&group, vec![leave]).await?;
    job.readable().await?;
    let (mut document, mut ready) = (false, false);
    while !(document && ready) {
        let event = tokio::time::timeout(Duration::from_secs(20), events.recv());
        match event.await?? {
            Event::Document { key, .. } => document |= key == group,
            Event::Job { id, status, .. } => {
                ready |= id == job.id && status == JobStatus::ReadReady;
            }
            _ => {}
        }
    }
    // Nobody asks for the documents again. The background goes on trying.
    for _ in 0..6000 {
        let waiting = lab.store.scan("reactor.group-dirty", "", None, 1).await?;
        if waiting.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(lab.store.failures.load(SeqCst), 0);
    assert_eq!(lab.denied(&key).await?, 3);
    Ok(())
}

/// Submit to `r`, and to a copy without checkpoints, which replays all.
/// An edit of the content comes from a peer, so a denied one is stored too.
async fn both(lab: &Lab, author: &Identity, keys: [&DocumentKey; 2], action: Action) -> Result<()> {
    let copy = MemoryStore::resume(lab.store.export().await?)?;
    let mut stripped = Commit::default();
    for key in keys {
        let slot = key.storage_key();
        let mut head = copy.get("reactor.head", &slot).await?.value.unwrap();
        head["checkpoint"] = Value::Null;
        stripped.put("reactor.head", slot, head);
    }
    copy.commit(stripped).await?;
    let full = open(Arc::new(copy), &lab.owner, &Arc::default())?;
    let outcome = |job: Result<Job>| match job {
        Ok(job) => json!(job.result.map(|result| result.outcomes)),
        Err(error) => json!(format!("{error:#}")),
    };
    let mut signed = action.clone();
    author.sign(&keys[0].document_id, &mut signed, "")?;
    let write = async |r: &Reactor| {
        if action.kind != "FOLD" {
            let r = as_author(r, author);
            return r.execute(keys[0], vec![action.clone()]).await;
        }
        let peer = Admission::Peer {
            channel: "peer".into(),
            document_type: KIND.into(),
        };
        let job = r.submit_as(keys[0], vec![signed.clone()], peer).await?;
        job.readable().await
    };
    let expected = outcome(write(&full).await);
    // The document can still wait for its group. A write decides right anyway.
    let result = outcome(write(&lab.r).await);
    assert_eq!(result, expected);
    lab.r.refresh_groups().await?;
    for key in keys {
        let replay = lab.r.replay(key).await?;
        let wanted = full.rebuild(key).await?;
        assert_eq!(replay.document, wanted);
        let head = lab.store.get("reactor.head", &key.storage_key()).await?;
        let head = head.value.context("missing head")?;
        assert_eq!(head["targets"], json!(replay.targets));
        let view = lab.r.local().unrestricted().require(key).await?;
        assert_eq!(view, replay.document);
        assert!(lab.r.validate_document(key).await?.is_consistent);
        let decided = replay.rows.iter();
        let decided = decided.map(|op| (op.action.id.clone(), op.denied_reason.clone()));
        assert_eq!(logged(&lab.r, key).await?, decided.collect::<Decisions>());
        let sent = lab.r.history(key).await?.streams;
        let rows = full.history(key).await?.streams;
        for (scope, rows) in rows {
            let decisions = |rows: &[ph_wire::Operation]| -> Vec<_> {
                let rows = rows.iter();
                rows.map(|op| {
                    (
                        op.action.id.clone(),
                        op.denied_reason.clone(),
                        op.error.clone(),
                    )
                })
                .collect()
            };
            assert_eq!(decisions(&sent[&scope]), decisions(&rows));
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn documents_of_changing_groups_equal_a_full_replay() -> Result<()> {
    let seeds = [1, 2, 3, 10].map(|seed| tokio::spawn(Box::pin(changing_groups(seed))));
    let mut appended = 0;
    for done in futures::future::join_all(seeds).await {
        appended += done??;
    }
    assert!(appended > 3, "{appended} edits needed no replay");
    Ok(())
}
/// Random edits of a group and of a document that names it. Returns how many
/// edits needed no replay.
/// The document of a peer that has every change of the group before the first
/// edit. So it never decides again, and its log has no copies for that reason.
async fn of_a_peer_with_the_group(
    lab: &Lab,
    [group, key]: [&DocumentKey; 2],
) -> Result<ph_reactor::Document> {
    let peer = open(
        Arc::new(MemoryStore::default()),
        &lab.owner,
        &Arc::default(),
    )?;
    for (at, kind) in [(group, GROUP_DOCUMENT_TYPE), (key, KIND)] {
        let mut after = 0;
        loop {
            let id = &at.document_id;
            let events = lab.store.document(id, &at.branch, after, 100).await?;
            let Some(last) = events.last() else { break };
            after = last.ordinal;
            let arrived = events.iter().filter(|event| !ph_reactor::is_replay(event));
            // The first two create the document together.
            let mut jobs: Vec<Vec<Action>> = vec![];
            for event in arrived {
                let action = event_row(event)?.operation.action;
                match jobs.last_mut() {
                    Some(job) if job[0].kind == "CREATE_DOCUMENT" && job.len() == 1 => {
                        job.push(action);
                    }
                    _ => jobs.push(vec![action]),
                }
            }
            for actions in jobs {
                let from = Admission::Peer {
                    channel: "peer".into(),
                    document_type: kind.into(),
                };
                // An edit with an error is in both logs.
                let job = peer.submit_as(at, actions, from).await?.readable().await?;
                anyhow::ensure!(job.status == JobStatus::ReadReady, "{:?}", job.error);
            }
        }
    }
    Ok(peer.replay(key).await?.document)
}

async fn changing_groups(seed: u64) -> Result<usize> {
    let mut appended = 0;
    let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    let mut next = |below: usize| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state % below as u64) as usize
    };
    let mut lab = Lab::new()?;
    let people = [lab.owner.clone(), person("0xAnna"), person("0xben")];
    let address = |who: usize| people[who].user().address.clone();
    let group = lab.create(GROUP_DOCUMENT_TYPE, "main").await?;
    let start = lab.now;
    let join = lab.member("ADD_MEMBER", &address(0))?;
    lab.send(&group, vec![join]).await?;
    let key = lab.guarded(&group, "main").await?;
    let mut version = 1;
    for step in 0..45 {
        let context = format!("seed {seed}, step {step}");
        let who = next(3);
        let edit = next(16);
        let mut action = match edit {
            0..=4 => lab.fold(next(100) as i64)?,
            5 | 6 => lab.member("ADD_MEMBER", &address(who))?,
            7 | 8 => lab.member("REMOVE_MEMBER", &address(who).to_uppercase())?,
            9 | 10 => {
                let of = if edit == 9 { &key } else { &group };
                let targets = lab.r.local().unrestricted().targets(of, GLOBAL).await?;
                let Some(target) = targets.undo_target else {
                    continue;
                };
                lab.stamp(Action::new("RETRACT", json!({"target":target})))?
            }
            11 | 12 => {
                // A right that a person has without the group.
                let id = format!("own-{who}");
                let principal = json!({"address":address(next(3))});
                let grant = grant(&id, &principal, "execute", GLOBAL);
                let policy = Action::scoped(AUTH, "SET_GRANT", json!({"grant":grant}));
                lab.stamp(policy)?
            }
            13 => {
                let ids = ["own-0", "own-1", "own-2", "execute-auth"];
                let id = json!({"id":ids[next(4)]});
                lab.stamp(Action::scoped(AUTH, "REMOVE_GRANT", id))?
            }
            14 if version < 3 => {
                let doc = lab.r.replay(&key).await?.document;
                let from = doc.version();
                version = from + 1;
                let input = json!({"fromVersion":from,"toVersion":from + 1,
                    "revision":doc.revisions,"documentId":key.document_id,"model":KIND});
                lab.stamp(Action::scoped(DOCUMENT, "UPGRADE_DOCUMENT", input))?
            }
            _ => {
                let input = json!({"grant":grant("group", &json!({"group":group.document_id}),
                    "execute", GLOBAL)});
                lab.stamp(Action::scoped(AUTH, "SET_GRANT", input))?
            }
        };
        if edit <= 8 && next(4) == 0 {
            let time = start + next((lab.now - start) as usize) as i64;
            action.timestamp_utc_ms = millis_iso(time)?;
        }
        let of_group = matches!(edit, 5..=8 | 10);
        let keys = if of_group {
            [&group, &key]
        } else {
            [&key, &group]
        };
        let author = &people[if of_group { 0 } else { who }];
        let before = lab.calls.load(SeqCst);
        let folds = lab.r.history(&key).await?.stream(GLOBAL).len();
        let written = both(&lab, author, keys, action).await;
        written.with_context(|| context.clone())?;
        if step % 5 == 4 {
            let mine = lab.r.replay(&key).await?.document;
            let other = of_a_peer_with_the_group(&lab, [&group, &key]).await?;
            assert_eq!(mine.state, other.state, "{context}");
            assert_eq!(mine.version(), other.version(), "{context}");
        }
        // `both` replays twice itself. A write that replays adds a third.
        let calls = lab.calls.load(SeqCst) - before;
        appended += usize::from(edit <= 4 && folds > 8 && calls < folds * 5 / 2);
    }
    // Every past state is the one of the replay up to there.
    for event in lab
        .store
        .document(&key.document_id, "main", 0, 1024)
        .await?
    {
        let past = lab.r.document_through(&key, event.ordinal).await;
        let wanted = lab.r.replay_through(&key, event.ordinal).await;
        match (past, wanted) {
            (Ok(past), Ok(wanted)) => assert_eq!(past, wanted.document, "seed {seed}"),
            (past, wanted) => assert!(past.is_err() && wanted.is_err()),
        }
    }
    lab.r.check().await?.passed()?;
    Ok(appended)
}

/// The records as the version before this one stored them.
async fn earlier(lab: &Lab, group: &DocumentKey) -> Result<Snapshot> {
    let store = MemoryStore::resume(lab.store.export().await?)?;
    let replay = lab.r.replay(group).await?;
    let mut changes = replay.membership.iter().peekable();
    let mut members: Vec<String> = vec![];
    let mut rows = vec![];
    for op in replay.rows.iter().filter(|op| op.action.scope == GLOBAL) {
        if let Some(change) = changes.next_if(|change| change.operation_id == op.id) {
            members.retain(|member| !change.removed.contains(member));
            members.extend(change.added.iter().cloned());
        }
        let mut state = replay.document.state[GLOBAL].clone();
        state["members"] = json!(members);
        rows.push(json!({"operation":op,"state":state}));
    }
    let mut batch = Commit::default();
    batch
        .put("reactor.group", &group.document_id, json!(rows))
        .put("reactor.settings", "records", json!(1));
    for namespace in [
        "reactor.group-members",
        "reactor.group-change",
        "reactor.auth-references-apart",
        "reactor.keyframe",
        "reactor.keyframe-index",
    ] {
        for row in store.scan(namespace, "", None, 10_000).await? {
            batch.delete(namespace, row.key);
        }
    }
    for row in store.scan("reactor.head", "", None, 10_000).await? {
        if row.value["groups"]
            .as_array()
            .is_some_and(|ids| !ids.is_empty())
        {
            let mut head = row.value;
            head.as_object_mut().unwrap().remove("checkpoint");
            batch.put("reactor.head", row.key, head);
        }
    }
    store.commit(batch).await?;
    Ok(store.export().await?)
}

#[tokio::test]
async fn an_unreadable_member_list_is_not_an_empty_group() -> Result<()> {
    let mut lab = Lab::new()?;
    let (group, key, _) = left_early(&mut lab, "main").await?;
    let mut image = earlier(&lab, &group).await?;
    for row in &mut image.records {
        if row.namespace == "reactor.group" {
            row.value = Some(json!([{"operation":1}]));
        }
    }
    let store = MemoryStore::resume(image)?;
    // An upgrade also replays each group, which makes its list again.
    let mut batch = Commit::default();
    batch
        .put("reactor.settings", "records", json!(RECORDS_VERSION))
        .put("reactor.settings", "groups", json!(true));
    store.commit(batch).await?;
    let mut lab = Lab {
        now: lab.now,
        ..Lab::on(store, lab.owner)?
    };
    let edit = lab.fold(1)?;
    let refused = lab.send(&key, vec![edit.clone()]).await.unwrap_err();
    assert!(
        refused.to_string().contains("cannot be replayed"),
        "{refused}"
    );
    lab.r.rebuild(&group).await?;
    lab.send(&key, vec![edit]).await?;
    assert_eq!(lab.denied(&key).await?, 0);
    lab.r.refresh_groups().await?;
    lab.r.check().await?.passed()
}

#[tokio::test]
async fn an_earlier_store_is_converted_once() -> Result<()> {
    let mut lab = Lab::new()?;
    let (group, key, leave) = left_early(&mut lab, "main").await?;
    let owner = lab.owner.user().address.clone();
    let draft = lab.guarded(&group, "draft").await?;
    // More changes than one commit of the conversion stores.
    for _ in 0..3 {
        let mut pairs = vec![];
        for _ in 0..50 {
            pairs.push(lab.member("ADD_MEMBER", "0xother")?);
            pairs.push(lab.member("REMOVE_MEMBER", "0xother")?);
        }
        lab.send(&group, pairs).await?;
    }
    let edit = lab.fold(5)?;
    lab.send(&key, vec![edit]).await?;
    let expected = lab.r.replay(&key).await?;
    let changes = lab.r.replay(&group).await?.membership;
    assert_eq!(changes.len(), 302);
    // That version also stored a group without an operation.
    let empty = lab.create(GROUP_DOCUMENT_TYPE, "main").await?.document_id;
    let store = MemoryStore::resume(earlier(&lab, &group).await?)?;
    let mut batch = Commit::default();
    batch.put("reactor.group", &empty, json!([]));
    store.commit(batch).await?;
    let image = store.export().await?;

    let mut stops = 0;
    loop {
        let old = Lab::on(MemoryStore::resume(image.clone())?, lab.owner.clone())?;
        old.store.commits.store(stops, SeqCst);
        let first = old.r.verify_profile().await;
        let image = old.store.export().await?;
        let version = old.store.get("reactor.settings", "records").await?;
        // From the first commit on, the version before this one refuses it.
        assert_eq!(version.value, Some(json!(if stops == 0 { 1 } else { 8 })));
        let new = Lab::on(MemoryStore::resume(image)?, lab.owner.clone())?;
        let check = new.r.check().await?;
        check.passed()?;
        assert!(check.waiting.is_empty() && check.uncertain.is_empty());
        assert_eq!(new.r.replay(&key).await?.rows, expected.rows);
        assert_eq!(new.r.replay(&group).await?.membership, changes);
        for id in [&group.document_id, &empty] {
            assert!(!new.r.is_closed_group(id).await?);
        }
        assert!(
            new.store
                .scan("reactor.group", "", None, 1)
                .await?
                .is_empty()
        );
        let done = new.store.export().await?;
        new.r.verify_profile().await?;
        Lab::on(MemoryStore::resume(done.clone())?, lab.owner.clone())?
            .r
            .verify_profile()
            .await?;
        assert_eq!(json!(new.store.export().await?), json!(done));
        if first.is_ok() {
            // The late removal finds the documents of both branches.
            assert!(
                !new.r
                    .view(subject(&person(&owner)))
                    .access(&key)
                    .await?
                    .is_empty()
            );
            new.send(&group, vec![leave]).await?;
            new.r.refresh_groups().await?;
            assert_eq!(new.denied(&key).await?, 3);
            assert_eq!(new.denied(&draft).await?, 0);
            new.r.check().await?.passed()?;
            break;
        }
        stops += 1;
    }
    assert!(stops >= 4, "the conversion had only {stops} commits");
    let names: BTreeSet<_> = image.records.iter().map(|row| &row.namespace).collect();
    assert!(names.iter().any(|name| *name == "reactor.group"));
    Ok(())
}

/// The home of the copies in the next test, which takes the pages itself.
struct Confirms;
#[async_trait]
impl GroupHome for Confirms {
    async fn confirm(&self, _: BTreeSet<String>) -> Result<()> {
        Ok(())
    }
    async fn renew(&self) {}
    fn is_fresh(&self) -> bool {
        true
    }
}

fn copy_on(home: &Lab, store: &MemoryStore) -> Result<Reactor> {
    let copy = open(Arc::new(store.clone()), &home.owner, &home.calls)?;
    copy.take_groups_from(Arc::new(Confirms))?;
    Ok(copy)
}
/// The number of operations that the copy takes until it has everything, or
/// `None` if it was removed.
async fn follow(
    home: &Lab,
    copy: &Reactor,
    group: &DocumentKey,
    mut place: GroupPlace,
) -> Result<Option<usize>> {
    let (id, mut taken) = (&group.document_id, 0);
    loop {
        let page = home.r.group_page(id, place).await?.context("no group")?;
        taken += page.rows.len();
        match copy.copy_group(id, page).await? {
            Some(next) => place = next,
            None => return Ok(None),
        }
        if place.revision != 0 {
            break;
        }
    }
    let view = |r: &Reactor| r.view(Subject::default()).unrestricted();
    let (there, here) = (view(&home.r), view(copy));
    let (there, here) = (there.require(group).await?, here.require(group).await?);
    assert_eq!(there.state, here.state);
    Ok(Some(taken))
}

#[tokio::test]
async fn a_copy_of_a_group_takes_each_operation_once() -> Result<()> {
    let mut home = Lab::new()?;
    let group = home.create(GROUP_DOCUMENT_TYPE, "main").await?;
    let id = &group.document_id;
    let late = home.member("ADD_MEMBER", "0xlate")?;
    for part in 0..6 {
        let names = (0..100).map(|n| json!({"name":format!("Name {part} {n}")}));
        let names = names.map(|name| home.stamp(Action::new("SET_GROUP_NAME", name)));
        let names = names.collect::<Result<_>>()?;
        home.send(&group, names).await?;
    }
    let read = || -> usize {
        let calls = home.store.take();
        let log = calls.iter().filter(|call| call.kind == "document");
        log.map(|call| call.bytes).sum()
    };
    home.store.document(id, "main", 0, 10_000).await?;
    read();
    home.store.document(id, "main", 0, 10_000).await?;
    let whole = read();

    let store = MemoryStore::default();
    let copy = copy_on(&home, &store)?;
    read();
    let all = follow(&home, &copy, &group, GroupPlace::default()).await?;
    let all = all.context("no copy")?;
    assert!(all > 600);
    // Three pages, and each one begins where the last one ended.
    let bytes = read();
    assert!(bytes < whole * 3 / 2, "{bytes} of {whole}");
    drop(copy);

    // The next process of the copy asks only for what is new.
    let copy = copy_on(&home, &store)?;
    let place = copy.group_place(id).await?;
    let taken = follow(&home, &copy, &group, place).await?;
    assert_eq!(taken, Some(0));
    let bytes = read();
    assert!(bytes < whole / 100, "{bytes} of {whole}");
    // It moves 600 others behind it, which the copy has already.
    home.send(&group, vec![late]).await?;
    let place = copy.group_place(id).await?;
    let taken = follow(&home, &copy, &group, place).await?;
    assert_eq!(taken, Some(1));

    // A home from an earlier backup can have another operation at the place.
    let mut place = copy.group_place(id).await?;
    place.operation = Some("another".into());
    let taken = follow(&home, &copy, &group, place).await?;
    assert_eq!(taken, Some(all + 1));
    // The place only saves work, so nothing waits for its repair.
    let mut damaged = Commit::default();
    damaged.put("reactor.group-place", id, json!("no place"));
    store.commit(damaged).await?;
    let place = copy.group_place(id).await?;
    let taken = follow(&home, &copy, &group, place).await?;
    assert_eq!(taken, Some(all + 1));
    Ok(())
}

/// The home had an earlier version for the first answer. That one sent each
/// operation where a replay put it last, and named no operation at the place.
#[tokio::test]
async fn a_copy_of_a_group_goes_on_after_an_update_of_the_home() -> Result<()> {
    let mut home = Lab::new()?;
    let group = home.create(GROUP_DOCUMENT_TYPE, "main").await?;
    let id = &group.document_id;
    let mut actions = vec![home.member("ADD_MEMBER", "0xgone")?];
    let late = home.member("ADD_MEMBER", "0xlate")?;
    for n in 0..298 {
        let name = Action::new("SET_GROUP_NAME", json!({"name":format!("Name {n}")}));
        actions.push(home.stamp(name)?);
    }
    actions.push(home.member("REMOVE_MEMBER", "0xgone")?);
    for part in actions.chunks(100) {
        home.send(&group, part.to_vec()).await?;
    }
    home.send(&group, vec![late]).await?;

    let log = home.store.document(id, "main", 0, 10_000).await?;
    let mut last = BTreeMap::new();
    for event in &log {
        last.insert(&event.operation_id, event.ordinal);
    }
    let mut old = log.iter().filter(|e| last[&e.operation_id] == e.ordinal);
    let events: Vec<_> = old.by_ref().take(256).collect();
    assert!(old.count() > 40);
    let through = events.last().context("no operation")?.ordinal;
    let rows = events.into_iter().map(event_row).collect::<Result<_>>()?;
    let place = GroupPlace {
        through,
        ..Default::default()
    };
    let page = GroupPage {
        place: place.clone(),
        rows,
        accounts: Default::default(),
    };
    let copy = copy_on(&home, &MemoryStore::default())?;
    copy.copy_group(id, page).await?;
    // It has the state of the home, without the member that left.
    assert!(follow(&home, &copy, &group, place).await? > Some(40));
    let state = copy.view(Subject::default()).unrestricted();
    let state = json!(state.require(&group).await?.state);
    assert!(!state.to_string().contains("0xgone"), "{state}");
    Ok(())
}

#[tokio::test]
async fn a_copy_of_a_group_loses_what_its_home_does_not_have() -> Result<()> {
    let before = MemoryStore::default();
    let mut home = Lab::on(before.clone(), person("0xowner"))?;
    let group = home.create(GROUP_DOCUMENT_TYPE, "main").await?;
    let id = &group.document_id;
    let stay = home.member("ADD_MEMBER", "0xstays")?;
    home.send(&group, vec![stay]).await?;
    let backup = MemoryStore::resume(before.export().await?)?;
    let extra = home.member("ADD_MEMBER", "0xextra")?;
    home.send(&group, vec![extra]).await?;
    let store = MemoryStore::default();
    let copy = copy_on(&home, &store)?;
    follow(&home, &copy, &group, GroupPlace::default()).await?;

    // The home goes back, and somebody changes the group there.
    let mut home = Lab::on(backup, home.owner.clone())?;
    let other = home.member("ADD_MEMBER", "0xother")?;
    home.send(&group, vec![other]).await?;
    let place = copy.group_place(id).await?;
    assert_eq!(follow(&home, &copy, &group, place).await?, None);
    let place = copy.group_place(id).await?;
    assert!(follow(&home, &copy, &group, place).await?.is_some());
    Ok(())
}
