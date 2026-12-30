//! The check of a store names every damaged document, and only those.
use crate::watched;
use anyhow::{Context, Result};
use ph_model::{Model, ModelBuilder, ModelType, Registry};
use ph_reactor::{
    Action, Admission, Check, Config, Creation, DocumentKey, MemoryStore, Problem, Reactor, Store,
};
use ph_store::{Commit, Snapshot};
use ph_system_models::document_drive;
use ph_wire::{
    AUTH, Coordinates, DOCUMENT, GLOBAL, Operation, Relationship, Row, millis_iso, parse_millis,
    timestamp,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::{Arc, atomic::Ordering::SeqCst};
use tokio::sync::Notify;
use watched::{Pause, Watched};

const KIND: &str = "lab/mix";

#[derive(Default, Serialize, Deserialize, ModelType)]
struct Mix {
    n: i64,
}
#[derive(Serialize, Deserialize, ModelType)]
struct Fold {
    by: i64,
}

fn mix(version: u32, factor: i64) -> Result<Model> {
    let model = ModelBuilder::new(KIND, "Mix", version, Mix::default())
        .global::<Fold>("m", "fold", move |s, i, _| {
            s.n = (s.n * factor + i.by) % 1_000_003;
            Ok(())
        })
        .build()?;
    Ok(match version {
        1 => model,
        _ => model.with_upgrade(1, |doc, _| {
            let mut next = doc.clone();
            next["state"][GLOBAL]["n"] = json!(doc["state"][GLOBAL]["n"].as_i64().unwrap() + 7);
            Ok(next)
        }),
    })
}

fn open_with(store: MemoryStore, factor: i64) -> Result<Reactor> {
    open_on(Arc::new(store), factor)
}
fn open_on(store: Arc<dyn Store>, factor: i64) -> Result<Reactor> {
    let mut registry = Registry::new();
    registry.register_all([
        mix(1, factor)?,
        mix(2, factor + 2)?,
        ph_system_models::group()?,
        document_drive::model()?,
        ph_system_models::drive()?,
    ])?;
    Reactor::builder(registry)
        .config(Config::default())
        .store(store)
        .build()
}
fn open(store: MemoryStore) -> Result<Reactor> {
    open_with(store, 31)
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
async fn create(r: &Reactor, kind: &str) -> Result<DocumentKey> {
    let version = (kind == KIND).then_some(1);
    let handle = r.create_at(kind, version, Creation::default()).await?;
    Ok(handle.document().await?.key())
}
async fn send(r: &Reactor, key: &DocumentKey, actions: Vec<Action>) -> Result<()> {
    let job = r.submit(key, actions).await?.readable().await?;
    job.ensure_applied()
}
async fn folds(r: &Reactor, clock: &mut Clock, count: i64) -> Result<DocumentKey> {
    let key = create(r, KIND).await?;
    for by in 1..=count {
        send(r, &key, vec![clock.fold(by)?]).await?;
    }
    Ok(key)
}

fn row<'a>(image: &'a mut Snapshot, key: &DocumentKey, scope: &str, index: u64) -> &'a mut Value {
    let mut events = image.events.iter_mut();
    let event = events.find(|e| {
        e.stream.document_id == key.document_id && e.stream.scope == scope && e.index == index
    });
    &mut event.unwrap().payload["operation"]
}
fn record<'a>(image: &'a mut Snapshot, namespace: &str, key: &DocumentKey) -> &'a mut Value {
    let mut records = image.records.iter_mut();
    let record = records.find(|r| r.namespace == namespace && r.key == key.storage_key());
    record.unwrap().value.as_mut().unwrap()
}
fn places(problems: &[Problem]) -> Vec<(DocumentKey, Option<(String, u64)>)> {
    let places = problems
        .iter()
        .map(|p| (p.document.clone(), p.position.clone()));
    places.collect()
}
fn at(key: &DocumentKey, scope: &str, index: u64) -> (DocumentKey, Option<(String, u64)>) {
    (key.clone(), Some((scope.into(), index)))
}
fn assert_sound(check: &Check) {
    assert!(check.problems.is_empty(), "{:?}", check.problems);
    assert!(check.hashes.is_empty(), "{:?}", check.hashes);
    assert!(check.uncertain.is_empty(), "{:?}", check.uncertain);
    check.passed().unwrap();
}
/// Whether a saved hash is not the one of a complete replay.
async fn has_older_hashes(r: &Reactor, key: &DocumentKey) -> Result<bool> {
    let history = r.history(key).await?;
    let rows = r.replay(key).await?.rows;
    Ok(rows
        .iter()
        .any(|row| history.streams[&row.action.scope][row.index as usize].hash != row.hash))
}

#[tokio::test]
async fn one_run_names_every_damaged_document() -> Result<()> {
    let r = open(MemoryStore::default())?;
    let mut clock = Clock::new()?;
    let mut keys = vec![];
    for _ in 0..7 {
        keys.push(folds(&r, &mut clock, 3).await?);
    }
    let check = r.check().await?;
    assert_eq!(check.documents, 7);
    assert_sound(&check);

    let mut image = r.store().export().await?;
    row(&mut image, &keys[0], GLOBAL, 1)["action"]["input"]["by"] = json!(99);
    row(&mut image, &keys[1], GLOBAL, 1)["hash"] = json!("bad");
    row(&mut image, &keys[2], DOCUMENT, 0)["hash"] = json!("bad");
    record(&mut image, "reactor.view", &keys[3])["state"][GLOBAL]["n"] = json!(5);
    record(&mut image, "reactor.head", &keys[4])["document"]["state"][GLOBAL]["n"] = json!(5);
    let gone = keys[5].storage_key();
    image
        .records
        .retain(|r| r.namespace != "reactor.head" || r.key != gone);
    let r = open(MemoryStore::resume(image)?)?;
    let check = r.check().await?;
    let mut found = places(&check.problems);
    found.sort();
    let mut expected = vec![
        at(&keys[0], GLOBAL, 1),
        (keys[3].clone(), None),
        (keys[4].clone(), None),
        (keys[5].clone(), None),
    ];
    expected.sort();
    assert_eq!(found, expected, "{:?}", check.problems);
    let mut found = places(&check.hashes);
    found.sort();
    let mut expected = vec![at(&keys[1], GLOBAL, 1), at(&keys[2], DOCUMENT, 0)];
    expected.sort();
    assert_eq!(found, expected);
    assert!(check.uncertain.is_empty());
    let error = check.passed().unwrap_err().to_string();
    for key in &keys[..6] {
        assert!(error.contains(&key.document_id), "{error}");
    }
    assert!(!error.contains(&keys[6].document_id), "{error}");
    let error = r.verify_projections().await.unwrap_err().to_string();
    assert!(error.contains(&keys[0].document_id), "{error}");
    assert!(!error.contains(&keys[1].document_id), "{error}");
    Ok(())
}

#[tokio::test]
async fn a_lost_or_unreadable_operation_is_named() -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let r = open_on(store.clone(), 31)?;
    let mut clock = Clock::new()?;
    let first = folds(&r, &mut clock, 3).await?;
    let second = folds(&r, &mut clock, 3).await?;
    let events = r.store().document(&first.document_id, "main", 0, 100);
    let mut events = events.await?.into_iter();
    let row = events.find(|e| e.stream.scope == GLOBAL && e.index == 1);
    let row = row.context("no such event")?.ordinal;
    for (damage, place) in [
        (&store.lost, at(&first, GLOBAL, 1)),
        (&store.unreadable, (first.clone(), None)),
        (&store.cut_event, (first.clone(), None)),
    ] {
        damage.store(row, SeqCst);
        let check = r.check().await?;
        assert_eq!(places(&check.problems), [place]);
        assert!(check.hashes.is_empty() && check.uncertain.is_empty());
        let error = check.passed().unwrap_err().to_string();
        assert!(!error.contains(&second.document_id), "{error}");
        damage.store(0, SeqCst);
    }
    Ok(())
}

/// Check the store with an edit during each look at a document.
async fn check_during(
    r: &Reactor,
    store: &Watched,
    edit: impl AsyncFn() -> Result<()>,
) -> Result<Check> {
    let (read, resume) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let pause = Pause {
        // The check reads it between the head and the operations.
        namespace: "reactor.keyframe-index",
        read: read.clone(),
        resume: resume.clone(),
    };
    *store.pause.lock().unwrap() = Some(pause.clone());
    let check = r.check();
    tokio::pin!(check);
    loop {
        tokio::select! {
            found = &mut check => {
                *store.pause.lock().unwrap() = None;
                return found;
            }
            _ = read.notified() => {
                edit().await?;
                *store.pause.lock().unwrap() = Some(pause.clone());
                resume.notify_one();
            }
        }
    }
}

/// Edits are no damage, and they do not hide the damage of another document.
#[tokio::test]
async fn edits_during_a_check_are_no_damage() -> Result<()> {
    let store = Arc::new(MemoryStore::default());
    // One server checks, and people edit on another one.
    let r = open_on(store.clone(), 31)?;
    let watched = Watched::new(store.clone());
    let checker = open_on(watched.clone(), 31)?;
    let mut clock = Clock::new()?;
    let edited = folds(&r, &mut clock, 2).await?;
    let during = async || {
        let edit = async || send(&r, &edited, vec![Action::new("FOLD", json!({"by":1}))]).await;
        check_during(&checker, &watched, edit).await
    };
    let check = during().await?;
    assert_eq!(check.problems, []);
    assert_eq!(places(&check.waiting), [(edited.clone(), None)]);
    let quiet = checker.check().await?;
    assert!(quiet.problems.is_empty() && quiet.waiting.is_empty());

    let damaged = folds(&r, &mut clock, 2).await?;
    let mut change = Commit::default();
    change.delete("reactor.view", damaged.storage_key());
    store.commit(change).await?;
    let mut found = places(&during().await?.problems);
    found.dedup();
    assert_eq!(found, [(damaged, None)]);
    Ok(())
}

/// A record with another form is one more problem, and its value stays secret.
#[tokio::test]
async fn a_malformed_record_does_not_end_the_check() -> Result<()> {
    let r = open(MemoryStore::default())?;
    let mut clock = Clock::new()?;
    let mut keys = vec![];
    for _ in 0..5 {
        keys.push(folds(&r, &mut clock, 2).await?);
    }
    let mut image = r.store().export().await?;
    row(&mut image, &keys[0], GLOBAL, 1)["index"] = json!("secret words");
    *record(&mut image, "reactor.view", &keys[1]) = json!(5);
    *record(&mut image, "reactor.head", &keys[2]) = json!({"document":"secret words"});
    let types = image.records.iter_mut();
    let mut types = types.filter(|r| r.namespace == "reactor.type");
    let entry = types.find(|r| r.value == Some(json!(keys[3].storage_key())));
    entry.context("no entry")?.value = Some(json!({}));
    // Another error text does not excuse the wrong hash.
    let last = row(&mut image, &keys[4], GLOBAL, 1);
    last["hash"] = json!("bad");
    last["error"] = json!("refused");
    let check = open(MemoryStore::resume(image)?)?.check().await?;
    let mut found = places(&check.problems);
    found.sort();
    let mut expected = vec![
        at(&keys[0], GLOBAL, 1),
        (keys[1].clone(), None),
        (keys[2].clone(), None),
        (keys[3].clone(), None),
    ];
    expected.sort();
    assert_eq!(found, expected, "{:?}", check.problems);
    assert_eq!(places(&check.hashes), [at(&keys[4], GLOBAL, 1)]);
    let error = check.passed().unwrap_err().to_string();
    assert!(!error.contains("secret"), "{error}");
    Ok(())
}

/// The rows of one scope keep their hashes when a late operation of another
/// scope changes the state behind them.
#[tokio::test]
async fn a_late_operation_is_no_damage() -> Result<()> {
    let r = open(MemoryStore::default())?;
    let mut clock = Clock::new()?;
    let key = create(&r, KIND).await?;
    // Each upgrade here sorts before folds that are stored already.
    let input = json!({"fromVersion":1,"toVersion":2,"documentId":key.document_id,"model":KIND});
    let upgrade = clock.stamp(Action::scoped(DOCUMENT, "UPGRADE_DOCUMENT", input))?;
    for by in 0..4 {
        send(&r, &key, vec![clock.fold(by)?]).await?;
    }
    send(&r, &key, vec![upgrade]).await?;
    for by in 4..6 {
        send(&r, &key, vec![clock.fold(by)?]).await?;
    }
    assert!(has_older_hashes(&r, &key).await?);
    assert_sound(&r.check().await?);

    // A changed hash is still found among them, before and after the upgrade.
    for index in [2, 5] {
        let mut image = r.store().export().await?;
        row(&mut image, &key, GLOBAL, index)["hash"] = json!("bad");
        let check = open(MemoryStore::resume(image)?)?.check().await?;
        assert_eq!(places(&check.hashes), [at(&key, GLOBAL, index)]);
        assert!(check.uncertain.is_empty(), "{:?}", check.uncertain);
    }
    Ok(())
}

/// An earlier version stored no hash for an upgrade that a policy refused.
#[tokio::test]
async fn a_refused_upgrade_without_a_hash_is_no_damage() -> Result<()> {
    let r = open(MemoryStore::default())?;
    let mut clock = Clock::new()?;
    let key = create(&r, KIND).await?;
    let me = json!({"address":r.identity().user().address});
    let grants = json!([{"id":"a","effect":"allow","description":"","principal":me,
        "capability":{"can":"execute","scope":AUTH}}]);
    let init = Action::scoped(
        AUTH,
        "INITIALIZE_AUTH",
        json!({"version":1,"grants":grants}),
    );
    send(&r, &key, vec![clock.stamp(init)?]).await?;
    let input = json!({"fromVersion":1,"toVersion":2,"documentId":key.document_id,"model":KIND});
    let mut upgrade = clock.stamp(Action::scoped(DOCUMENT, "UPGRADE_DOCUMENT", input))?;
    r.identity().sign(&key.document_id, &mut upgrade, "")?;
    let arrived = Row {
        context: Coordinates {
            document_id: key.document_id.clone(),
            document_type: KIND.into(),
            scope: DOCUMENT.into(),
            branch: key.branch.clone(),
            ordinal: 1,
        },
        operation: Operation::new(&key, upgrade),
    };
    r.ingest("peer", &[arrived]).await?.ensure_success()?;
    let mut image = r.store().export().await?;
    let refused = row(&mut image, &key, DOCUMENT, 2);
    assert!(refused["deniedReason"].is_string());
    assert_ne!(refused["hash"], "");
    assert_sound(&r.check().await?);

    refused["hash"] = json!("");
    let r = open(MemoryStore::resume(image.clone())?)?;
    assert_sound(&r.check().await?);
    row(&mut image, &key, DOCUMENT, 2)["hash"] = json!("bad");
    let check = open(MemoryStore::resume(image)?)?.check().await?;
    assert_eq!(places(&check.hashes), [at(&key, DOCUMENT, 2)]);
    Ok(())
}

/// Nor for the folders of a drive, whose operations are in the same scope.
#[tokio::test]
async fn a_folder_without_a_hash_is_no_damage() -> Result<()> {
    let r = open(MemoryStore::default())?;
    let mut clock = Clock::new()?;
    let key = create(&r, ph_drive::DRIVE).await?;
    let input = json!({"folderId":"a","name":"A"});
    let add = clock.stamp(Action::scoped(DOCUMENT, "ADD_FOLDER", input))?;
    send(&r, &key, vec![add]).await?;
    let mut image = r.store().export().await?;
    let folder = row(&mut image, &key, DOCUMENT, 2);
    assert_eq!(folder["action"]["type"], "ADD_FOLDER");
    // What a TypeScript Reactor stores for the same operation.
    assert_eq!(folder["hash"], "xY7c9LTQetDEgrquYl+LpCjZufE=");
    assert_sound(&r.check().await?);
    folder["hash"] = json!("");
    assert_sound(&open(MemoryStore::resume(image)?)?.check().await?);
    Ok(())
}

/// A member who left later loses earlier edits of a document that names the
/// group. A log without a second copy of these edits is no damage either.
#[tokio::test]
async fn a_changed_group_is_no_damage() -> Result<()> {
    let r = open(MemoryStore::default())?;
    let mut clock = Clock::new()?;
    let me = r.identity().user().address.clone();
    let group = create(&r, ph_policy::GROUP_DOCUMENT_TYPE).await?;
    let member = |kind: &str| Action::new(kind, json!({"address":me}));
    send(&r, &group, vec![clock.stamp(member("ADD_MEMBER"))?]).await?;
    let key = create(&r, KIND).await?;
    let grant = |scope: &str, can: &str| {
        json!({"id":format!("{can}-{scope}"),"effect":"allow","description":"",
        "principal":{"group":group.document_id},"capability":{"can":can,"scope":scope}})
    };
    let grants = [
        grant(GLOBAL, "execute"),
        grant(DOCUMENT, "read"),
        grant(AUTH, "read"),
    ];
    let init = json!({"version":1,"grants":grants});
    let init = Action::scoped(AUTH, "INITIALIZE_AUTH", init);
    send(&r, &key, vec![clock.stamp(init)?]).await?;
    let leave = clock.stamp(member("REMOVE_MEMBER"))?;
    for by in 1..4 {
        send(&r, &key, vec![clock.fold(by)?]).await?;
    }
    send(&r, &group, vec![leave]).await?;
    r.recover().await?;
    r.refresh_groups().await?;
    assert!(!has_older_hashes(&r, &key).await?);
    assert_sound(&r.check().await?);

    let mut image = r.store().export().await?;
    let is_copy =
        |e: &ph_store::Event| e.stream.document_id == key.document_id && ph_reactor::is_replay(e);
    image.events.retain(|event| !is_copy(event));
    image.head = image.events.last().unwrap().ordinal;
    let head = record(&mut image, "reactor.head", &key);
    head["document"]["revisions"][GLOBAL] = json!(3);
    head["checkpoint"] = Value::Null;
    record(&mut image, "reactor.view", &key)["revisions"][GLOBAL] = json!(3);
    let entries = image.records.iter_mut().filter_map(|r| r.value.as_mut());
    for entry in entries.filter(|entry| entry["id"] == key.document_id) {
        entry["revision"][GLOBAL] = json!(3);
    }
    let r = open(MemoryStore::resume(image)?)?;
    assert!(has_older_hashes(&r, &key).await?);
    assert_sound(&r.check().await?);
    // The next rebuild brings the log up to date.
    r.rebuild(&key).await?;
    assert!(!has_older_hashes(&r, &key).await?);
    assert_sound(&r.check().await?);
    Ok(())
}

#[tokio::test]
async fn hashes_of_an_earlier_reducer_are_uncertain() -> Result<()> {
    let r = open(MemoryStore::default())?;
    let mut clock = Clock::new()?;
    let key = folds(&r, &mut clock, 3).await?;
    // The same version of the model computes other states now.
    let r = open_with(MemoryStore::resume(r.store().export().await?)?, 37)?;
    let check = r.check().await?;
    assert!(check.hashes.is_empty(), "{:?}", check.hashes);
    assert!(check.passed().is_err());
    r.rebuild(&key).await?;
    let check = r.check().await?;
    check.passed()?;
    assert_eq!(
        places(&check.uncertain),
        [at(&key, GLOBAL, 1), at(&key, GLOBAL, 2)]
    );
    // What this reducer wrote after the rebuild is certain.
    send(&r, &key, vec![clock.fold(4)?]).await?;
    let mut image = r.store().export().await?;
    row(&mut image, &key, GLOBAL, 3)["hash"] = json!("bad");
    let r = open_with(MemoryStore::resume(image)?, 37)?;
    r.rebuild(&key).await?;
    let check = r.check().await?;
    assert_eq!(places(&check.hashes), [at(&key, GLOBAL, 3)]);
    Ok(())
}

/// A late operation replays the document with the reducer of today, which
/// leaves only the rows before it with the hashes of the earlier one.
#[tokio::test]
async fn a_late_operation_after_a_changed_reducer_is_no_damage() -> Result<()> {
    let r = open(MemoryStore::default())?;
    let mut clock = Clock::new()?;
    let key = create(&r, KIND).await?;
    for by in 1..4 {
        send(&r, &key, vec![clock.fold(by)?]).await?;
    }
    let late = clock.fold(4)?;
    send(&r, &key, vec![clock.fold(5)?]).await?;
    let r = open_with(MemoryStore::resume(r.store().export().await?)?, 37)?;
    send(&r, &key, vec![late]).await?;
    let check = r.check().await?;
    check.passed()?;
    assert_eq!(
        places(&check.uncertain),
        [at(&key, GLOBAL, 1), at(&key, GLOBAL, 2)]
    );
    Ok(())
}

/// Earlier versions stored other nodes in this drive, which a deletion hides.
#[tokio::test]
async fn a_drive_of_an_earlier_version_is_uncertain() -> Result<()> {
    let r = open(MemoryStore::default())?;
    let mut clock = Clock::new()?;
    let key = create(&r, document_drive::ID).await?;
    for (kind, input) in [
        ("ADD_FOLDER", json!({"id":"a","name":"A"})),
        ("DELETE_NODE", json!({"id":"a"})),
        ("ADD_FOLDER", json!({"id":"b","name":"B"})),
        ("ADD_FOLDER", json!({"id":"c","name":"C"})),
    ] {
        send(&r, &key, vec![clock.stamp(Action::new(kind, input))?]).await?;
    }
    assert_sound(&r.check().await?);
    let mut image = r.store().export().await?;
    row(&mut image, &key, GLOBAL, 0)["hash"] = json!("another shape");
    row(&mut image, &key, GLOBAL, 3)["hash"] = json!("bad");
    let check = open(MemoryStore::resume(image)?)?.check().await?;
    assert_eq!(places(&check.uncertain), [at(&key, GLOBAL, 0)]);
    assert_eq!(places(&check.hashes), [at(&key, GLOBAL, 3)]);
    let reason = &check.hashes.first().context("no problem")?.reason;
    assert!(reason.contains("ADD_FOLDER"), "{reason}");
    Ok(())
}

/// Earlier versions accepted a time with an offset from a client.
#[tokio::test]
async fn a_time_with_an_offset_stays_readable_and_is_named() -> Result<()> {
    let r = open_with(MemoryStore::default(), 2)?;
    let mut keys = vec![];
    for _ in 0..2 {
        let job = r.create(KIND, Creation::default()).await?;
        keys.push(job.document().await?.key());
    }
    let fold = |time: &str| {
        let mut action = Action::new("FOLD", json!({"by":1}));
        action.timestamp_utc_ms = time.into();
        action
    };
    let times = ["2100-01-02T03:04:05+02:00", "2100-01-02T03:04:05.678+00:00"];
    for time in times {
        let refused = r.execute(&keys[0], vec![fold(time)]).await.unwrap_err();
        let fault = ph_wire::Fault::INVALID_OPERATION_TIMESTAMP;
        assert!(fault.caused(&refused), "{refused:#}");
    }
    let mut actions = times.map(fold).to_vec();
    for action in &mut actions {
        r.identity().sign(&keys[0].document_id, action, "")?;
    }
    let peer = Admission::Peer {
        channel: "earlier".into(),
        document_type: KIND.into(),
    };
    let job = r.submit_as(&keys[0], actions, peer).await?;
    job.readable().await?.ensure_applied()?;

    let check = r.check().await?;
    check.passed()?;
    let [found] = check.times.as_slice() else {
        anyhow::bail!("{:?}", check.times);
    };
    assert_eq!(found.document, keys[0]);
    let text = found.to_string();
    assert!(text.contains(times[0]) && text.contains("1 more"), "{text}");
    r.execute(&keys[0], vec![Action::new("FOLD", json!({"by":1}))])
        .await?
        .ensure_applied()?;
    r.rebuild_all().await?;
    // The present version multiplies by 4 and adds 1, three times.
    assert_eq!(r.local().require(&keys[0]).await?.state[GLOBAL]["n"], 21);
    Ok(())
}

#[tokio::test]
async fn a_damaged_head_is_named_and_a_rebuild_repairs_it() -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let r = open_on(store.clone(), 31)?;
    let mut clock = Clock::new()?;
    let first = folds(&r, &mut clock, 3).await?;
    let second = folds(&r, &mut clock, 3).await?;
    let slot = first.storage_key();
    let head = store.get("reactor.head", &slot).await?.value;
    for namespace in ["reactor.view", "reactor.card", "reactor.access"] {
        store.damage(namespace, &slot);
    }
    store.damage("reactor.head", &slot);
    store.damage("identity.credentials", "a secret");
    store.damage("reactor.job", "a job");
    let (table, part) = ("sync.quarantine", "serve:a secret\nsprint-1\n0");
    let mut waiting = Commit::default();
    waiting.put(table, part, json!([]));
    store.commit(waiting).await?;
    store.damage(table, part);

    let check = r.check().await?;
    let named: Vec<_> = check.problems.iter().map(|p| &p.document).collect();
    assert!(!named.is_empty() && named.iter().all(|key| **key == first));
    assert_eq!(check.documents, 2);
    let error = check.passed().unwrap_err().to_string();
    assert!(error.contains("reactor.head"), "{error}");
    assert!(!error.contains("a secret"), "{error}");
    let waits = "sync.quarantine is damaged, of document sprint-1. ";
    assert!(error.contains(waits), "{error}");
    assert!(error.contains("syncClearDeadLetter"), "{error}");
    assert!(!error.contains(&second.document_id), "{error}");

    // The document is not a new one, and nobody can erase it like this.
    let edit = send(&r, &first, vec![clock.fold(1)?]).await;
    assert!(edit.is_err());
    assert!(
        store
            .damaged
            .lock()
            .unwrap()
            .contains(&("reactor.head".into(), slot.clone()))
    );
    send(&r, &second, vec![clock.fold(1)?]).await?;

    store
        .damaged
        .lock()
        .unwrap()
        .retain(|(space, _)| space.starts_with("reactor."));
    store
        .damaged
        .lock()
        .unwrap()
        .remove(&("reactor.job".into(), "a job".into()));
    let done = r.rebuild_all().await?;
    assert_eq!(done, 2);
    assert_eq!(store.get("reactor.head", &slot).await?.value, head);
    assert_sound(&r.check().await?);
    send(&r, &first, vec![clock.fold(1)?]).await
}

/// The operations tell everything that these say too.
#[tokio::test]
async fn damaged_links_do_not_end_the_check_and_a_rebuild_repairs_them() -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let r = open_on(store.clone(), 31)?;
    let mut clock = Clock::new()?;
    let (first, second) = (create(&r, KIND).await?, create(&r, KIND).await?);
    let link = Relationship::new(&first, &second.document_id, "child");
    let link = clock.stamp(link.action("ADD_RELATIONSHIP"))?;
    send(&r, &first, vec![link]).await?;
    let linked = json!(r.local().unrestricted().require(&first).await?);
    assert_ne!(linked["relationships"], json!([]));

    for namespace in ["reactor.link", "reactor.link-incoming", "reactor.type"] {
        let rows = store.scan(namespace, "", None, 10).await?;
        store.damage(namespace, &rows.first().context(namespace)?.key);
        let error = r.check().await?.passed().unwrap_err().to_string();
        let named = format!("a record in {namespace} is damaged");
        assert!(error.contains(&named), "{error}");
        assert_eq!(r.rebuild_all().await?, 2, "{namespace}");
        assert!(store.damaged.lock().unwrap().is_empty(), "{namespace}");
        assert_sound(&r.check().await?);
        let now = r.local().unrestricted().require(&first).await?;
        assert_eq!(json!(now), linked);
    }
    Ok(())
}

/// The entry of a file also says which drives have it.
#[tokio::test]
async fn a_repaired_entry_of_a_file_keeps_its_drives() -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let r = open_on(store.clone(), 31)?;
    let mut clock = Clock::new()?;
    let drive = create(&r, document_drive::ID).await?;
    let file = folds(&r, &mut clock, 1).await?;
    let link = Relationship::new(&drive, &file.document_id, "child");
    let link = link.metadata(ph_drive::metadata(KIND, None));
    let link = clock.stamp(link.action("ADD_RELATIONSHIP"))?;
    send(&r, &drive, vec![link]).await?;
    let node = json!({"id":file.document_id,"name":"File","documentType":KIND});
    let node = clock.stamp(Action::new("ADD_FILE", node))?;
    send(&r, &drive, vec![node]).await?;
    let slot = file.storage_key();
    let card = store.get("reactor.card", &slot).await?.value;
    let drives = card.context("no entry")?["drives"].clone();
    assert_eq!(drives, json!([drive.storage_key()]));

    store.damage("reactor.card", &slot);
    let name = Action::new("SET_NAME", json!({"name":"New name"}));
    let name = clock.stamp(name)?;
    send(&r, &file, vec![name]).await?;
    assert_sound(&r.check().await?);
    let now = store.get("reactor.card", &slot).await?.value;
    assert_eq!(now.context("no entry")?["drives"], drives);

    let folders = create(&r, ph_drive::DRIVE).await?;
    let folder = json!({"folderId":"a","name":"A"});
    let folder = clock.stamp(Action::scoped(DOCUMENT, "ADD_FOLDER", folder))?;
    send(&r, &folders, vec![folder]).await?;
    for namespace in [
        "reactor.drive-node",
        "reactor.drive-name",
        "reactor.drive-order",
    ] {
        let rows = store.scan(namespace, "", None, 10).await?;
        store.damage(namespace, &rows.first().context(namespace)?.key);
        r.rebuild_all().await?;
        assert!(store.damaged.lock().unwrap().is_empty(), "{namespace}");
        assert_sound(&r.check().await?);
    }
    Ok(())
}

/// One that nobody can rebuild does not hide behind the others, nor they behind
/// it.
#[tokio::test]
async fn a_rebuild_goes_on_after_a_document_that_it_cannot_repair() -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let r = open_on(store.clone(), 31)?;
    let mut clock = Clock::new()?;
    let mut keys = vec![];
    for _ in 0..3 {
        keys.push(folds(&r, &mut clock, 1).await?);
    }
    keys.sort_by_key(DocumentKey::storage_key);
    // The first one has no operations, and only the others can be repaired.
    let lost = DocumentKey::new("!", "main");
    let mut batch = Commit::default();
    batch.put("reactor.head", lost.storage_key(), json!({}));
    store.commit(batch).await?;
    for key in keys.iter().chain([&lost]) {
        store.damage("reactor.head", &key.storage_key());
    }
    let error = r.rebuild_all().await.unwrap_err().to_string();
    assert_eq!(
        error.matches("operations are missing").count(),
        1,
        "{error}"
    );
    let left: Vec<_> = store.damaged.lock().unwrap().iter().cloned().collect();
    assert_eq!(left, [("reactor.head".to_owned(), lost.storage_key())]);
    Ok(())
}

/// Nobody can wait for an operator here, and the operations tell everything.
#[tokio::test]
async fn a_write_repairs_the_damaged_pages_of_its_document() -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let r = open_on(store.clone(), 31)?;
    let mut clock = Clock::new()?;
    let first = folds(&r, &mut clock, 3).await?;
    let slot = first.storage_key();
    for namespace in ["reactor.view", "reactor.card"] {
        store.damage(namespace, &slot);
        send(&r, &first, vec![clock.fold(1)?]).await?;
        assert!(store.damaged.lock().unwrap().is_empty(), "{namespace}");
        assert_sound(&r.check().await?);
    }
    Ok(())
}

/// Then nothing tells what the document was.
#[tokio::test]
async fn a_damaged_head_without_operations_is_no_new_document() -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let r = open_on(store.clone(), 31)?;
    let key = DocumentKey::new("empty", "main");
    let mut batch = Commit::default();
    batch.put("reactor.head", key.storage_key(), json!({}));
    store.commit(batch).await?;
    store.damage("reactor.head", &key.storage_key());
    let error = r.rebuild(&key).await.unwrap_err().to_string();
    assert!(error.contains("operations are missing"), "{error}");
    assert!(!store.damaged.lock().unwrap().is_empty());
    Ok(())
}
