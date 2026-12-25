//! What a group costs the documents that name it. Every shortcut must decide as
//! a full replay does, so each test counts the work or compares the results.
use anyhow::Result;
use async_trait::async_trait;
use ph_model::{Model, ModelBuilder, ModelType, Registry};
use ph_policy::GROUP_DOCUMENT_TYPE;
use ph_reactor::{Action, Config, Creation, DocumentKey, MemoryStore, Reactor, Store, Subject};
use ph_signing::{Identity, User};
use ph_store::{
    Commit, Entry, Event as Stored, Keys, Receipt, Record, Result as Read, Snapshot, StoreError,
    Stream, Visitor,
};
use ph_wire::{AUTH, DOCUMENT, GLOBAL, millis_iso, parse_millis, timestamp};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering::SeqCst},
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
        _ => model.with_upgrade(version - 1, |doc, _| Ok(doc.clone())),
    })
}

struct Call {
    /// The namespace and the key, or the document.
    place: String,
    bytes: usize,
}
/// A store that remembers every read. It can also fail.
struct Counted {
    inner: MemoryStore,
    calls: Mutex<Vec<Call>>,
    /// How many commits still succeed.
    commits: AtomicUsize,
}
impl Counted {
    fn new(inner: MemoryStore) -> Arc<Self> {
        Arc::new(Self {
            inner,
            calls: Mutex::default(),
            commits: AtomicUsize::new(usize::MAX),
        })
    }
    fn note(&self, place: String, bytes: usize) {
        self.calls.lock().unwrap().push(Call { place, bytes });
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
    async fn get(&self, namespace: &str, key: &str) -> Read<Record> {
        let record = self.inner.get(namespace, key).await?;
        self.note(format!("{namespace} {key}"), size(&record));
        Ok(record)
    }
    async fn lookup(&self, namespace: &str, keys: &[&str]) -> Read<Vec<Entry>> {
        let rows = self.inner.lookup(namespace, keys).await?;
        for row in &rows {
            self.note(format!("{namespace} {}", row.key), size(row));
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
        let rows = self.inner.scan(namespace, prefix, after, limit).await?;
        for row in &rows {
            self.note(format!("{namespace} {}", row.key), size(row));
        }
        Ok(rows)
    }
    async fn visit(&self, ranges: &[Keys<'_>], each: Visitor<'_>) -> Read<()> {
        let mut noted = |index: usize, row: Entry| {
            let place = format!("{} {}", ranges[index].namespace, row.key);
            self.note(place, size(&row));
            each(index, row);
        };
        self.inner.visit(ranges, &mut noted).await
    }
    async fn stream(&self, stream: &Stream, from: u64, limit: u32) -> Read<Vec<Stored>> {
        let rows = self.inner.stream(stream, from, limit).await?;
        self.note(stream.document_id.clone(), size(&rows));
        Ok(rows)
    }
    async fn document(&self, id: &str, branch: &str, after: u64, limit: u32) -> Read<Vec<Stored>> {
        let rows = self.inner.document(id, branch, after, limit).await?;
        self.note(id.to_owned(), size(&rows));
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
    Reactor::builder(registry)
        .config(config)
        .identity(owner.clone())
        .store(store)
        .build()
}

/// A reactor whose first signer owns every document.
struct Lab {
    store: Arc<Counted>,
    r: Reactor,
    owner: Identity,
    /// Every action gets its own time, so that a test can submit one late.
    now: i64,
}
impl Lab {
    fn new() -> Result<Self> {
        Self::on(MemoryStore::default(), person("0xowner"))
    }
    fn on(store: MemoryStore, owner: Identity) -> Result<Self> {
        let store = Counted::new(store);
        Ok(Self {
            r: open(store.clone(), &owner, &Arc::default())?,
            store,
            owner,
            now: parse_millis(&timestamp())? + 1000,
        })
    }
    fn stamp(&mut self, mut action: Action) -> Result<Action> {
        self.now += 10;
        action.timestamp_utc_ms = millis_iso(self.now)?;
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
        lab.r.project_pending().await?;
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
    let mut lab = Lab {
        now: lab.now,
        ..Lab::on(MemoryStore::resume(image)?, lab.owner)?
    };
    let edit = lab.fold(1)?;
    let refused = lab.send(&key, vec![edit.clone()]).await.unwrap_err();
    assert!(refused.to_string().contains("cannot be read"), "{refused}");
    lab.r.rebuild(&group).await?;
    lab.send(&key, vec![edit]).await?;
    assert_eq!(lab.denied(&key).await?, 0);
    lab.r.project_pending().await?;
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
    let image = earlier(&lab, &group).await?;

    let mut stops = 0;
    loop {
        let old = Lab::on(MemoryStore::resume(image.clone())?, lab.owner.clone())?;
        old.store.commits.store(stops, SeqCst);
        let first = old.r.verify_profile().await;
        let image = old.store.export().await?;
        let version = old.store.get("reactor.settings", "records").await?;
        // From the first commit on, the version before this one refuses it.
        assert_eq!(version.value, Some(json!(if stops == 0 { 1 } else { 2 })));
        let new = Lab::on(MemoryStore::resume(image)?, lab.owner.clone())?;
        let check = new.r.check().await?;
        check.passed()?;
        assert!(check.uncertain.is_empty());
        assert_eq!(new.r.replay(&key).await?.rows, expected.rows);
        assert_eq!(new.r.replay(&group).await?.membership, changes);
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
            new.r.project_pending().await?;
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
