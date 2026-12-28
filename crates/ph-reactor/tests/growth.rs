//! Records beside the log must not grow with its length, and what they answer
//! must equal a full replay. `fixtures/earlier-store.json` was written by the
//! version that kept every signer address in the head and in each keyframe.
use anyhow::{Context, Result};
use ph_model::{Model, ModelBuilder, ModelType, Registry};
use ph_reactor::{Action, Config, Creation, DocumentKey, Job, MemoryStore, Reactor, Store};
use ph_signing::{Identity, User};
use ph_store::{Commit, Snapshot};
use ph_wire::{
    AUTH, Coordinates, DOCUMENT, GLOBAL, LOCAL, Operation, Row, millis_iso, parse_millis, timestamp,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    cell::Cell,
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
};

const KIND: &str = "lab/mix";
const EARLIER: &str = include_str!("fixtures/earlier-store.json");

#[derive(Default, Serialize, Deserialize, ModelType)]
struct Mix {
    n: i64,
}
#[derive(Serialize, Deserialize, ModelType)]
struct Fold {
    by: i64,
}

/// The result depends on the order of the edits, on the version that reduced
/// each one and on the place of every upgrade.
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
            next["state"][GLOBAL]["n"] = json!(doc["state"][GLOBAL]["n"].as_i64().unwrap() + 7);
            Ok(next)
        }),
    })
}

fn open(store: Arc<dyn Store>) -> Result<Reactor> {
    open_counted(store, &Default::default())
}
fn open_counted(store: Arc<dyn Store>, calls: &Arc<AtomicUsize>) -> Result<Reactor> {
    let mut registry = Registry::new();
    registry.register_all([
        mix(1, calls)?,
        mix(2, calls)?,
        mix(3, calls)?,
        ph_system_models::group()?,
    ])?;
    let config = Config {
        keyframes: serde_json::from_value(json!({"default":{"interval":4}}))?,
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
        .build()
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
    fn fold(&mut self, by: i64) -> Result<Action> {
        self.stamp(Action::new("FOLD", json!({"by":by})))
    }
}

async fn send(r: &Reactor, key: &DocumentKey, action: Action) -> Result<()> {
    r.submit(key, vec![action]).await?.readable().await?;
    Ok(())
}
async fn create(r: &Reactor, kind: &str) -> Result<DocumentKey> {
    let version = (kind == KIND).then_some(1);
    let handle = r.create_at(kind, version, Creation::default()).await?;
    Ok(handle.document().await?.key())
}
async fn upgrade(r: &Reactor, key: &DocumentKey, clock: &mut Clock) -> Result<()> {
    let doc = r.replay(key).await?.document;
    let action = upgrading(key, doc.version(), json!(doc.revisions));
    r.execute(key, vec![clock.stamp(action)?])
        .await?
        .ensure_applied()
}
fn upgrading(key: &DocumentKey, from: u32, revision: Value) -> Action {
    let input = json!({"fromVersion":from,"toVersion":from+1,
        "revision":revision,"documentId":key.document_id,"model":KIND});
    Action::scoped(DOCUMENT, "UPGRADE_DOCUMENT", input)
}
async fn undo(r: &Reactor, key: &DocumentKey, clock: &mut Clock) -> Result<()> {
    let target = r.local().targets(key, GLOBAL).await?.undo_target;
    let input = json!({"target":target.context("nothing to undo")?});
    send(r, key, clock.stamp(Action::new("RETRACT", input))?).await
}

/// What a caller can observe of every document, at each point of its history.
async fn observe(r: &Reactor, keys: &BTreeMap<String, DocumentKey>) -> Result<Value> {
    let mut seen = json!({});
    let view = r.local().unrestricted();
    for (name, key) in keys {
        let mut past = BTreeMap::new();
        for event in r
            .store()
            .document(&key.document_id, "main", 0, 1024)
            .await?
        {
            if let Ok(doc) = r.document_through(key, event.ordinal).await {
                past.insert(event.ordinal, ph_wire::state_hash(&json!(doc))?);
            }
        }
        let mut targets = json!({});
        for scope in [GLOBAL, LOCAL] {
            targets[scope] = json!(view.targets(key, scope).await?);
        }
        seen[name] = json!({"document":view.require(key).await?,"targets":targets,
            "history":r.history(key).await?.streams,"past":past});
    }
    Ok(seen)
}

#[derive(Serialize, Deserialize)]
struct Earlier {
    keys: BTreeMap<String, DocumentKey>,
    seen: Value,
    store: Snapshot,
}

/// Run on the version before a change of these records, with the path of the
/// new fixture in `PH_FIXTURE`.
#[tokio::test]
#[ignore = "writes a fixture"]
async fn write_fixture() -> Result<()> {
    let store = Arc::new(MemoryStore::default());
    let r = open(store.clone())?;
    let mut clock = Clock::new()?;
    let plain = create(&r, KIND).await?;
    let late = clock.fold(3)?;
    for by in 0..9 {
        send(&r, &plain, clock.fold(by)?).await?;
    }
    undo(&r, &plain, &mut clock).await?;
    send(&r, &plain, late).await?;
    send(&r, &plain, clock.fold(5)?).await?;

    let upgraded = create(&r, KIND).await?;
    for _ in 0..2 {
        for by in 0..5 {
            send(&r, &upgraded, clock.fold(by)?).await?;
        }
        upgrade(&r, &upgraded, &mut clock).await?;
    }
    send(&r, &upgraded, clock.fold(8)?).await?;

    let me = r.identity().user().address.clone();
    let group = create(&r, ph_policy::GROUP_DOCUMENT_TYPE).await?;
    let member = |kind: &str, who: &str| Action::new(kind, json!({"address":who}));
    for who in [&me, "0x1", "0x2"] {
        send(&r, &group, clock.stamp(member("ADD_MEMBER", who))?).await?;
    }
    // Both verdicts need the address that was verified at admission.
    let mut documents = BTreeMap::new();
    for (name, principal) in [
        ("grouped", json!({"group":group.document_id})),
        ("addressed", json!({"address":me})),
    ] {
        let key = create(&r, KIND).await?;
        let grant = |scope: &str, can: &str| {
            json!({"id":format!("{can}-{scope}"),"effect":"allow","description":"",
            "principal":principal,"capability":{"can":can,"scope":scope}})
        };
        let grants = [
            grant(GLOBAL, "execute"),
            grant(DOCUMENT, "read"),
            grant(AUTH, "read"),
        ];
        let init = json!({"version":1,"grants":grants});
        let init = Action::scoped(AUTH, "INITIALIZE_AUTH", init);
        send(&r, &key, clock.stamp(init)?).await?;
        for by in 0..5 {
            send(&r, &key, clock.fold(by)?).await?;
        }
        documents.insert(name.to_owned(), key);
    }
    send(&r, &group, clock.stamp(member("REMOVE_MEMBER", "0x1"))?).await?;
    documents.extend([
        ("plain".to_owned(), plain),
        ("upgraded".to_owned(), upgraded),
        ("group".to_owned(), group),
    ]);
    assert_eq!(r.verify_projections().await?, documents.len());
    let fixture = Earlier {
        seen: observe(&r, &documents).await?,
        store: store.export().await?,
        keys: documents,
    };
    std::fs::write(std::env::var("PH_FIXTURE")?, serde_json::to_vec(&fixture)?)?;
    Ok(())
}

async fn earlier() -> Result<(Earlier, Arc<MemoryStore>, Reactor)> {
    let fixture: Earlier = serde_json::from_str(EARLIER)?;
    let store = Arc::new(MemoryStore::resume(fixture.store.clone())?);
    let r = open(store.clone())?;
    Ok((fixture, store, r))
}
#[tokio::test]
async fn an_earlier_store_reads_the_same() -> Result<()> {
    let (fixture, _, r) = earlier().await?;
    assert_eq!(observe(&r, &fixture.keys).await?, fixture.seen);
    let check = r.check().await?;
    check.passed()?;
    assert!(check.uncertain.is_empty(), "{:?}", check.uncertain);
    Ok(())
}

fn records<'a>(image: &'a Snapshot, namespace: &str) -> Vec<&'a Value> {
    let found = image.records.iter().filter(|r| r.namespace == namespace);
    found.filter_map(|r| r.value.as_ref()).collect()
}
fn bytes(image: &Snapshot, namespace: &str) -> usize {
    let values = records(image, namespace).into_iter();
    values.map(|value| value.to_string().len()).sum()
}

#[tokio::test]
async fn an_earlier_store_accepts_the_next_writes() -> Result<()> {
    for compacted in [false, true] {
        let (fixture, store, r) = earlier().await?;
        if compacted {
            r.compact(|| false).await?;
        }
        let mut clock = Clock::new()?;
        // The verdict on these replayed operations needs the address that
        // only the earlier version verified.
        let addressed = &fixture.keys["addressed"];
        let late = clock.fold(4)?;
        send(&r, addressed, clock.fold(5)?).await?;
        send(&r, addressed, late).await?;
        for name in ["plain", "upgraded", "grouped"] {
            send(&r, &fixture.keys[name], clock.fold(6)?).await?;
        }
        undo(&r, &fixture.keys["upgraded"], &mut clock).await?;
        for (name, key) in &fixture.keys {
            let full = r.replay(key).await?;
            assert!(full.rows.iter().all(|row| row.denied_reason.is_none()));
            assert!(
                r.validate_document(key).await?.is_consistent,
                "{name} {compacted}"
            );
            for event in r
                .store()
                .document(&key.document_id, "main", 0, 1024)
                .await?
            {
                if let Ok(past) = r.replay_through(key, event.ordinal).await {
                    let cached = r.document_through(key, event.ordinal).await?;
                    assert_eq!(cached, past.document, "{name} {}", event.ordinal);
                }
            }
            r.rebuild(key).await?;
            assert_eq!(r.replay(key).await?.document, full.document, "{name}");
        }
        assert_eq!(r.verify_projections().await?, fixture.keys.len());
        let heads = store.export().await?;
        let mut heads = records(&heads, "reactor.head").into_iter();
        assert!(heads.all(|head| head.get("bindings").is_none()));
    }
    Ok(())
}

#[tokio::test]
async fn compaction_can_stop_anywhere_and_run_again() -> Result<()> {
    let (fixture, store, r) = earlier().await?;
    let before = store.export().await?;
    let steps = Cell::new(0);
    let first = r
        .compact(|| {
            steps.set(steps.get() + 1);
            false
        })
        .await?;
    // The upgrade already replayed the group.
    assert_eq!(first.documents, fixture.keys.len() - 1);
    assert!(first.keyframes_rewritten > 0 && first.keyframes_removed > 0);
    let done = store.export().await?;
    for namespace in ["reactor.head", "reactor.keyframe"] {
        let (old, new) = (bytes(&before, namespace), bytes(&done, namespace));
        assert!(new < old, "{namespace}: {old} to {new}");
    }
    assert_eq!(json!(before.events), json!(done.events));
    assert_eq!(observe(&r, &fixture.keys).await?, fixture.seen);
    assert_eq!(r.compact(|| false).await?, Default::default());
    assert_eq!(json!(store.export().await?), json!(done));

    for stop in 0..steps.get() {
        let store = Arc::new(MemoryStore::resume(fixture.store.clone())?);
        let r = open(store.clone())?;
        let checks = Cell::new(0);
        let interrupted = r.compact(|| {
            checks.set(checks.get() + 1);
            checks.get() > stop
        });
        interrupted.await?;
        assert_eq!(
            observe(&r, &fixture.keys).await?,
            fixture.seen,
            "stop {stop}"
        );
        drop(r);
        let r = open(store.clone())?;
        r.compact(|| false).await?;
        // The whole compaction read the same with these records.
        let values = |image: &Snapshot| {
            ["reactor.head", "reactor.accounts", "reactor.keyframe"]
                .map(|namespace| json!(records(image, namespace)))
        };
        assert_eq!(values(&store.export().await?), values(&done));
    }
    Ok(())
}

#[tokio::test]
async fn a_purge_erases_the_accounts_of_an_earlier_version() -> Result<()> {
    let (fixture, store, r) = earlier().await?;
    r.compact(|| false).await?;
    let slot = fixture.keys["plain"].storage_key();
    assert!(store.get("reactor.accounts", &slot).await?.value.is_some());
    let id = &fixture.keys["plain"].document_id;
    let delete = Action::scoped(DOCUMENT, "DELETE_DOCUMENT", json!({"documentId":id}));
    r.execute(&fixture.keys["plain"], vec![delete])
        .await?
        .ensure_applied()?;
    r.purge(id).await?;
    let left = store.get("reactor.accounts", &slot).await?.value;
    assert_eq!(left, None);
    Ok(())
}

#[tokio::test]
async fn the_records_of_a_small_document_stay_small() -> Result<()> {
    let store = Arc::new(MemoryStore::default());
    let r = open(store.clone())?;
    let mut clock = Clock::new()?;
    let key = create(&r, KIND).await?;
    let mut measured = vec![];
    for edits in 1..=240 {
        send(&r, &key, clock.fold(1)?).await?;
        if edits % 80 == 0 {
            let image = store.export().await?;
            let head = bytes(&image, "reactor.head");
            measured.push((head, bytes(&image, "reactor.keyframe")));
        }
    }
    // Only the digits of the counters can grow.
    assert!(measured[2].0 < measured[0].0 + 100, "{measured:?}");
    let added = [measured[1].1 - measured[0].1, measured[2].1 - measured[1].1];
    assert!(added[1] < added[0] + added[0] / 20, "{measured:?}");
    Ok(())
}

/// Submit the action to `r`, and to a copy of the store whose checkpoints are
/// deleted, so that the copy replays the complete log. Compare what both store.
async fn both(r: &Reactor, keys: &[&DocumentKey], action: Action) -> Result<()> {
    compare(r, keys, async |r| {
        r.execute(keys[0], vec![action.clone()]).await
    })
    .await
}
async fn compare(
    r: &Reactor,
    keys: &[&DocumentKey],
    write: impl AsyncFn(&Reactor) -> Result<Job>,
) -> Result<()> {
    let copy = Arc::new(MemoryStore::resume(r.store().export().await?)?);
    let mut stripped = Commit::default();
    for key in keys {
        let slot = key.storage_key();
        let mut head = copy.get("reactor.head", &slot).await?.value.unwrap();
        head["checkpoint"] = Value::Null;
        stripped.put("reactor.head", slot, head);
    }
    copy.commit(stripped).await?;
    let full = open(copy)?.with_author(r.identity().clone(), || Ok(()));
    let expected = write(&full).await?;
    let result = write(r).await?;
    // A changed group also decides again about the documents that name it.
    full.refresh_groups().await?;
    r.refresh_groups().await?;
    assert_eq!(
        json!(result.result.unwrap().outcomes),
        json!(expected.result.unwrap().outcomes)
    );
    for key in keys {
        let (stored, wanted) = (stored(r, key).await?, stored(&full, key).await?);
        assert_eq!(stored, wanted);
        let replay = r.replay(key).await?;
        assert_eq!(stored["document"], json!(replay.document));
        assert_eq!(stored["targets"], json!(replay.targets));
        if !replay.membership.is_empty() {
            assert_eq!(stored["members"], json!(replay.membership));
        }
        assert!(r.validate_document(key).await?.is_consistent);
    }
    Ok(())
}
async fn stored(r: &Reactor, key: &DocumentKey) -> Result<Value> {
    let head = r.store().get("reactor.head", &key.storage_key()).await?;
    let mut head = head.value.context("missing head")?;
    // These documents have no links, which are stored apart from the document.
    assert_eq!(head["links"]["count"], 0);
    head["document"]["relationships"] = json!([]);
    head["document"]["folders"] = json!({});
    let group = format!("{}:{}:", key.document_id.len(), key.document_id);
    let changes = r.store().scan("reactor.group-change", &group, None, 1000);
    let members: Vec<_> = changes.await?.into_iter().map(|row| row.value).collect();
    let mut rows = vec![];
    for (scope, stream) in r.history(key).await?.streams {
        for op in stream {
            // Each host makes its own signature.
            rows.push(json!([
                scope,
                op.index,
                op.skip,
                op.action.id,
                op.hash,
                op.error,
                op.denied_reason
            ]));
        }
    }
    Ok(
        json!({"document":head["document"],"targets":head["targets"],"rows":rows,
        "hash":ph_wire::state_hash(&head["document"]["state"])?,
        "members":members}),
    )
}

#[tokio::test]
async fn writes_around_upgrades_equal_a_full_replay() -> Result<()> {
    let r = open(Arc::new(MemoryStore::default()))?;
    let mut clock = Clock::new()?;
    let key = create(&r, KIND).await?;
    let mut late = vec![];
    for from in 1..=3 {
        late.push(clock.fold(100 + i64::from(from))?);
        for by in 1..=3 {
            both(&r, &[&key], clock.fold(by)?).await?;
        }
        if from < 3 {
            let doc = r.replay(&key).await?.document;
            let upgrade = upgrading(&key, from, json!(doc.revisions));
            both(&r, &[&key], clock.stamp(upgrade)?).await?;
            assert_eq!(r.replay(&key).await?.document.version(), from + 1);
        }
    }
    // The fourth undo crosses the last upgrade, and the seventh the first.
    for _ in 0..7 {
        let targets = r.local().targets(&key, GLOBAL).await?;
        let input = json!({"target":targets.undo_target.context("nothing to undo")?});
        both(&r, &[&key], clock.stamp(Action::new("RETRACT", input))?).await?;
    }
    // After the last upgrade, between both, and before the first one.
    while let Some(action) = late.pop() {
        both(&r, &[&key], action).await?;
        both(&r, &[&key], clock.fold(9)?).await?;
    }
    assert_eq!(r.verify_projections().await?, 1);
    Ok(())
}

fn allow(id: &str, address: &str, scope: &str) -> Value {
    json!({"id":id,"effect":"allow","description":"","principal":{"address":address},
        "capability":{"can":"execute","scope":scope}})
}

/// An operation as another peer sends it, without the checks of a local write.
fn from_peer(author: &Reactor, key: &DocumentKey, mut action: Action) -> Result<Row> {
    let identity = author.identity();
    identity.sign_for(&key.document_id, &key.branch, &mut action, "")?;
    Ok(Row {
        context: Coordinates {
            document_id: key.document_id.clone(),
            document_type: KIND.into(),
            scope: action.scope.clone(),
            branch: key.branch.clone(),
            ordinal: 1,
        },
        operation: Operation::new(key, action),
    })
}

async fn arrive(r: &Reactor, key: &DocumentKey, row: Row) -> Result<()> {
    let rows = [row];
    compare(r, &[key], async |r| r.ingest("peer", &rows).await).await
}

/// Permissions follow the time also around an upgrade, and a refused upgrade
/// changes nothing. Every write and every past state equals a full replay.
#[tokio::test]
async fn permissions_around_upgrades_equal_a_full_replay() -> Result<()> {
    let r = open(Arc::new(MemoryStore::default()))?;
    let user = User {
        address: "0xguest".into(),
        ..r.identity().user().clone()
    };
    let guest_key = ph_identity::AppKey::generate();
    let guest_identity = Identity::from_key(guest_key.signing_key(), "guest", user);
    let bob = r.with_author(guest_identity, || Ok(()));
    let me = r.identity().user().address.clone();
    let guest = bob.identity().user().address.clone();
    let mut clock = Clock::new()?;
    let key = create(&r, KIND).await?;
    let auth = |kind: &str, input: Value| Action::scoped(AUTH, kind, input);
    let grants = [allow("a", &me, "*"), allow("b", &guest, GLOBAL)];
    let mut late = vec![clock.fold(1)?];
    let init = auth("INITIALIZE_AUTH", json!({"version":1,"grants":grants}));
    both(&r, &[&key], clock.stamp(init)?).await?;
    for from in 1..=2 {
        for by in 0..3 {
            arrive(&r, &key, from_peer(&bob, &key, clock.fold(by)?)?).await?;
        }
        late.push(clock.fold(20)?);
        let far = json!({GLOBAL:1_000_000_000,AUTH:1});
        let refused = from_peer(&bob, &key, clock.stamp(upgrading(&key, from, far))?)?;
        arrive(&r, &key, refused).await?;
        assert_eq!(r.replay(&key).await?.document.version(), from);
        let remove = auth("REMOVE_GRANT", json!({"id":"b"}));
        both(&r, &[&key], clock.stamp(remove)?).await?;
        late.push(clock.fold(30)?);
        arrive(&r, &key, from_peer(&bob, &key, clock.fold(4)?)?).await?;
        let revisions = json!(r.replay(&key).await?.document.revisions);
        both(&r, &[&key], clock.stamp(upgrading(&key, from, revisions))?).await?;
        assert_eq!(r.replay(&key).await?.document.version(), from + 1);
        arrive(&r, &key, from_peer(&bob, &key, clock.fold(5)?)?).await?;
        let back = auth("SET_GRANT", json!({"grant":allow("b", &guest, GLOBAL)}));
        both(&r, &[&key], clock.stamp(back)?).await?;
        arrive(&r, &key, from_peer(&bob, &key, clock.fold(6)?)?).await?;
        let target = r.local().targets(&key, GLOBAL).await?.undo_target;
        let undo = Action::new("RETRACT", json!({"target":target}));
        both(&r, &[&key], clock.stamp(undo)?).await?;
    }
    while let Some(action) = late.pop() {
        arrive(&r, &key, from_peer(&bob, &key, action)?).await?;
        arrive(&r, &key, from_peer(&bob, &key, clock.fold(9)?)?).await?;
    }
    // Two refused upgrades, two edits after each removal, and one late edit
    // after each of them.
    let rows = r.replay(&key).await?.rows;
    let denied = rows.iter().filter(|row| row.denied_reason.is_some());
    assert_eq!(denied.count(), 8);
    for event in r
        .store()
        .document(&key.document_id, "main", 0, 1024)
        .await?
    {
        if let Ok(past) = r.replay_through(&key, event.ordinal).await {
            let cached = r.document_through(&key, event.ordinal).await?;
            assert_eq!(cached, past.document, "{}", event.ordinal);
        }
    }
    r.check().await?.passed()
}

#[tokio::test]
async fn an_upgrade_that_names_missing_operations_equals_a_full_replay() -> Result<()> {
    let source = open(Arc::new(MemoryStore::default()))?;
    let mut clock = Clock::new()?;
    let key = create(&source, KIND).await?;
    // The author's clock went back before the upgrade.
    let mut revisions = json!(source.replay(&key).await?.document.revisions);
    revisions[GLOBAL] = json!(4);
    let upgrade = clock.stamp(upgrading(&key, 1, revisions))?;
    for by in 1..=4 {
        send(&source, &key, clock.fold(by)?).await?;
    }
    source
        .execute(&key, vec![upgrade])
        .await?
        .ensure_applied()?;
    for by in 5..=7 {
        send(&source, &key, clock.fold(by)?).await?;
    }
    let mut rows = vec![];
    for event in source.store().feed(0, 100).await? {
        rows.push(ph_reactor::event_row(&event)?);
    }
    // A peer can send the scope of the upgrade before the edits it names.
    rows.sort_by_key(|row| row.operation.action.scope != DOCUMENT);
    let r = open(Arc::new(MemoryStore::default()))?;
    r.ingest("peer", &rows[..3]).await?;
    assert_eq!(r.replay(&key).await?.document.version(), 2);
    for row in &rows[3..] {
        let rows = std::slice::from_ref(row);
        compare(&r, &[&key], async |r| r.ingest("peer", rows).await).await?;
    }
    let (sent, received) = (source.replay(&key).await?, r.replay(&key).await?);
    assert_eq!(sent.document.state, received.document.state);
    Ok(())
}

#[tokio::test]
async fn changing_members_equal_a_full_replay() -> Result<()> {
    let r = open(Arc::new(MemoryStore::default()))?;
    let mut clock = Clock::new()?;
    let group = create(&r, ph_policy::GROUP_DOCUMENT_TYPE).await?;
    let member = |kind: &str, who: &str| Action::new(kind, json!({"address":who}));
    let late = clock.stamp(member("ADD_MEMBER", "0x9"))?;
    let me = r.identity().user().address.clone();
    both(&r, &[&group], clock.stamp(member("ADD_MEMBER", &me))?).await?;
    // A document that asks the group for its verdicts.
    let guarded = create(&r, KIND).await?;
    let grants: Vec<_> = [(GLOBAL, "execute"), (DOCUMENT, "read"), (AUTH, "read")]
        .into_iter()
        .map(|(scope, can)| {
            json!({"id":format!("{can}-{scope}"),"effect":"allow","description":"",
                "principal":{"group":group.document_id},"capability":{"can":can,"scope":scope}})
        })
        .collect();
    let init = json!({"version":1,"grants":grants});
    let init = clock.stamp(Action::scoped(AUTH, "INITIALIZE_AUTH", init))?;
    both(&r, &[&guarded, &group], init).await?;
    let moved = clock.fold(2)?;
    for (kind, who) in [
        ("ADD_MEMBER", "0x1"),
        ("REMOVE_MEMBER", me.as_str()),
        ("ADD_MEMBER", "0x2"),
        ("REMOVE_MEMBER", "0x1"),
        ("ADD_MEMBER", me.as_str()),
    ] {
        both(&r, &[&group, &guarded], clock.stamp(member(kind, who))?).await?;
        // Only a peer can bring an edit that the members do not permit.
        let edit = [from_peer(&r, &guarded, clock.fold(3)?)?];
        compare(&r, &[&guarded, &group], async |r| {
            r.ingest("peer", &edit).await
        })
        .await?;
    }
    let row = clock.stamp(Action::new("SET_NAME", json!({"name":"Team"})));
    both(&r, &[&group], row?).await?;
    both(&r, &[&group, &guarded], late).await?;
    both(
        &r,
        &[&group, &guarded],
        clock.stamp(member("REMOVE_MEMBER", "0x9"))?,
    )
    .await?;
    // The rows after this one get new positions and keep their verdicts.
    both(&r, &[&guarded, &group], moved).await?;
    let denied = r.replay(&guarded).await?.rows;
    let denied = denied.iter().filter(|row| row.denied_reason.is_some());
    assert_eq!(denied.count(), 3);
    Ok(())
}

#[tokio::test]
async fn an_append_after_an_upgrade_reduces_only_itself() -> Result<()> {
    let calls = Arc::new(AtomicUsize::new(0));
    let r = open_counted(Arc::new(MemoryStore::default()), &calls)?;
    let mut clock = Clock::new()?;
    let key = create(&r, KIND).await?;
    for by in 0..20 {
        send(&r, &key, clock.fold(by)?).await?;
    }
    upgrade(&r, &key, &mut clock).await?;
    for by in 0..3 {
        let before = calls.load(SeqCst);
        send(&r, &key, clock.fold(by)?).await?;
        assert_eq!(calls.load(SeqCst), before + 1);
    }
    Ok(())
}

#[tokio::test]
async fn a_past_state_with_permissions_continues_from_a_keyframe() -> Result<()> {
    let (fixture, store, r) = earlier().await?;
    let mut clock = Clock::new()?;
    let key = &fixture.keys["addressed"];
    for by in 0..6 {
        send(&r, key, clock.fold(by)?).await?;
    }
    let present = r.replay(key).await?.document;
    let last = store.head().await?;
    let current = store.export().await?;
    // The same log as an earlier version left it, with the addresses apart.
    let mut apart = current.clone();
    let slot = key.storage_key();
    let accounts = apart
        .records
        .iter_mut()
        .find(|r| r.namespace == "reactor.accounts" && r.key == slot);
    let accounts = accounts.and_then(|r| r.value.as_mut()).context("moved")?;
    let mut moved = 0;
    for event in &mut apart.events {
        let payload = event.payload.as_object_mut().context("payload")?;
        if let Some(account) = payload.remove("account") {
            accounts[&event.operation_id] = account;
            moved += 1;
        }
    }
    assert_eq!(moved, 6);
    for image in [current, apart] {
        let calls = Arc::new(AtomicUsize::new(0));
        let r = open_counted(Arc::new(MemoryStore::resume(image)?), &calls)?;
        assert_eq!(r.document_through(key, last).await?, present);
        // The fourth new edit brought a keyframe, so two edits follow it.
        assert_eq!(calls.load(SeqCst), 2);
    }
    Ok(())
}
