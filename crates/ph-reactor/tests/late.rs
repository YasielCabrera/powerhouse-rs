//! An edit that is older than the newest operation must give what a replay of
//! the whole history gives, without that replay. An action that the server
//! makes itself should not be older at all.
use crate::host::{Folder, Host};
use anyhow::{Context, Result};
use ph_model::{DomainError, Model, ModelBuilder, ModelType, Registry};
use ph_reactor::{Action, Config, Creation, DocumentKey, MemoryStore, Reactor, Store, is_replay};
use ph_signing::{Identity, User};
use ph_store::{embedded::EmbeddedStore, segments::Segments};
use ph_wire::{
    AUTH, Coordinates, GLOBAL, LOCAL, Operation, Row, millis_iso, parse_millis, timestamp,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering::SeqCst},
};

const KIND: &str = "lab/mix";

#[derive(Default, Serialize, Deserialize, ModelType)]
struct Mix {
    n: i64,
}
#[derive(Serialize, Deserialize, ModelType)]
struct Fold {
    by: i64,
}

/// The result depends on the order of the edits, and some of them fail.
fn mix(factor: i64, calls: &Arc<AtomicUsize>) -> Result<Model> {
    let count = |calls: &Arc<AtomicUsize>| {
        let calls = calls.clone();
        move |state: &mut Mix, input: Fold| {
            calls.fetch_add(1, SeqCst);
            if (state.n + input.by) % 7 == 3 {
                return Err(DomainError::new("SEVEN", "not this one"));
            }
            state.n = (state.n * factor + input.by) % 1_000_003;
            Ok(())
        }
    };
    let (global, local) = (count(calls), count(calls));
    let model = ModelBuilder::new(KIND, "Mix", 1, Mix::default())
        .local_state(Mix::default())
        .global::<Fold>("m", "fold", move |s, i, _| global(s, i))
        .local::<Fold>("m", "foldLocal", move |s, i, _| local(s, i))
        .build()?;
    Ok(model)
}
fn open(interval: u32, calls: &Arc<AtomicUsize>) -> Result<Reactor> {
    open_over(Arc::new(MemoryStore::default()), interval, 31, calls)
}
fn open_over(
    store: Arc<dyn Store>,
    interval: u32,
    factor: i64,
    calls: &Arc<AtomicUsize>,
) -> Result<Reactor> {
    let mut registry = Registry::new();
    registry.register_all([mix(factor, calls)?, ph_system_models::group()?])?;
    let config = Config {
        keyframes: serde_json::from_value(json!({"default":{"interval":interval}}))?,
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
/// An action by somebody else, so nobody here can change its time.
fn fold(who: &Identity, key: &DocumentKey, scope: &str, at: i64, by: i64) -> Result<Action> {
    let kind = if scope == LOCAL { "FOLD_LOCAL" } else { "FOLD" };
    let mut action = Action::scoped(scope, kind, json!({"by":by}));
    action.timestamp_utc_ms = millis_iso(at)?;
    who.sign(&key.document_id, &mut action, "")?;
    Ok(action)
}
/// A small generator with the same numbers on every computer.
struct Dice(u64);
impl Dice {
    fn roll(&mut self, sides: u64) -> i64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        ((self.0 >> 33) % sides) as i64
    }
}

#[tokio::test]
async fn late_edits_give_the_result_of_a_full_replay() -> Result<()> {
    let who = Identity::ephemeral();
    for seed in 0..2 {
        let mut dice = Dice(seed);
        let calls = Default::default();
        // Without keyframes the second one always replays everything.
        let (r, plain) = (open(4, &calls)?, open(u32::MAX, &Default::default())?);
        let key = r
            .create(KIND, Creation::default())
            .await?
            .document()
            .await?;
        let key = key.key();
        let origin = r.history(&key).await?;
        let first = origin
            .streams
            .values()
            .flatten()
            .map(|op| op.action.clone());
        plain.execute(&key, first.collect()).await?;
        let start = parse_millis(&timestamp())? + 1_000;
        for n in 0..50 {
            // Most edits are a little late, and few are far ahead.
            let offset = match dice.roll(12) {
                0 => 5_000 + dice.roll(400),
                1 | 2 => dice.roll(60) - 200,
                _ => dice.roll(60) - 30,
            };
            let mut job = vec![];
            for _ in 0..=dice.roll(3) {
                let scope = if dice.roll(3) == 0 { LOCAL } else { GLOBAL };
                let at = (start + 10 * n + offset + dice.roll(8)).max(start);
                job.push(fold(&who, &key, scope, at, dice.roll(100))?);
            }
            r.submit(&key, job.clone()).await?.readable().await?;
            plain.submit(&key, job).await?.readable().await?;
            if n % 7 == 0 {
                let (got, expected) = (r.history(&key).await?, plain.history(&key).await?);
                assert_eq!(got.streams, expected.streams, "{seed} {n}");
            }
            let document = r.local().require(&key).await?;
            assert_eq!(document, plain.local().require(&key).await?);
        }
        // Any point of the log reads the same with the stored states.
        let store = r.store();
        let events = store.document(&key.document_id, "main", 0, 1024).await?;
        for event in events.iter().step_by(37) {
            let replayed = r.replay_through(&key, event.ordinal).await?.document;
            assert_eq!(r.document_through(&key, event.ordinal).await?, replayed);
        }
        let before = r.local().require(&key).await?;
        assert_eq!(r.rebuild(&key).await?, before);
        assert!(r.check().await?.problems.is_empty());
    }
    Ok(())
}

#[tokio::test]
async fn a_late_edit_costs_the_same_in_a_long_history() -> Result<()> {
    let who = Identity::ephemeral();
    let mut most = vec![];
    // The operation from the future comes after the others, or first.
    for (length, early) in [(100, false), (300, false), (100, true), (300, true)] {
        let calls = Arc::new(AtomicUsize::new(0));
        let r = open(10, &calls)?;
        let key = r
            .create(KIND, Creation::default())
            .await?
            .document()
            .await?;
        let key = key.key();
        let start = parse_millis(&timestamp())? + 1_000;
        // The clock of somebody was one hour ahead.
        let ahead = fold(&who, &key, GLOBAL, start + 3_600_000, 1)?;
        if early {
            r.execute(&key, vec![ahead.clone()]).await?;
        }
        for n in 0..length {
            r.execute(&key, vec![fold(&who, &key, GLOBAL, start + n, n)?])
                .await?;
        }
        if !early {
            r.execute(&key, vec![ahead]).await?;
        }
        let mut highest = 0;
        for n in length..length + 30 {
            calls.store(0, SeqCst);
            r.execute(&key, vec![fold(&who, &key, GLOBAL, start + n, n)?])
                .await?;
            highest = highest.max(calls.load(SeqCst));
        }
        most.push(highest);
    }
    assert_eq!((most[0], most[2]), (most[1], most[3]));
    assert!(most.iter().all(|calls| *calls <= 40), "{most:?}");
    Ok(())
}

/// Old operations lie in files. A late edit before them reads them, and the
/// result and the limit are the same as without files.
#[tokio::test]
async fn an_edit_from_before_a_segment_is_like_any_late_edit() -> Result<()> {
    let folder = Folder::default();
    let store = EmbeddedStore::open(Host::new().await)?;
    let store = Arc::new(store.with_files(Arc::new(folder.clone())));
    let calls = Default::default();
    let r = open_over(store.clone(), 10, 31, &calls)?;
    let plain = open(10, &calls)?;
    let key = r
        .create(KIND, Creation::default())
        .await?
        .document()
        .await?;
    let key = key.key();
    let origin = r.history(&key).await?;
    let rows = origin.streams.values().flatten();
    plain
        .execute(&key, rows.map(|op| op.action.clone()).collect())
        .await?;
    let who = Identity::ephemeral();
    let start = parse_millis(&timestamp())? + 1_000;
    for n in 0..15 {
        let action = vec![fold(&who, &key, LOCAL, start - 100 + n, n)?];
        r.execute(&key, action.clone()).await?.ensure_success()?;
        plain.execute(&key, action).await?.ensure_success()?;
    }
    for part in 0..24 {
        let actions = (0..50).map(|n| part * 50 + n);
        let actions = actions.map(|n| fold(&who, &key, GLOBAL, start + 10 * n, n));
        let actions = actions.collect::<Result<Vec<_>>>()?;
        r.execute(&key, actions.clone()).await?.ensure_success()?;
        plain.execute(&key, actions).await?.ensure_success()?;
    }
    // The last 100 operations are new, and many keyframes are among them. The
    // only keyframe of the other scope is old.
    let through = store.head().await? - 100;
    let keyframe = r.last_keyframe(&key, through).await?;
    let keyframe = keyframe.context("a keyframe")?;
    let (id, mut moved) = (key.document_id.as_str(), 0);
    loop {
        match store.move_out(id, "main", keyframe - 1, 1).await? {
            0 => break,
            count => moved += count,
        }
    }
    assert!(moved > 1000, "{moved} operations");

    // The next edits and reads need no file, also in the next program.
    folder.reads.store(0, SeqCst);
    let r = {
        let store = EmbeddedStore::open(store.sql().clone())?;
        let store = store.with_files(Arc::new(folder.clone()));
        open_over(Arc::new(store), 10, 31, &calls)?
    };
    let now = start + 20_000;
    let next = vec![fold(&who, &key, GLOBAL, now, 5)?];
    r.execute(&key, next.clone()).await?.ensure_success()?;
    plain.execute(&key, next).await?.ensure_success()?;
    let document = r.local().require(&key).await?;
    assert_eq!(document, plain.local().require(&key).await?);
    assert_eq!(folder.reads.load(SeqCst), 0);

    // One belongs among the new operations. 100 operations are after the second
    // one, and more than 1,000 after the last one, which `maxRewind` does not
    // allow.
    for (at, allowed) in [(11_505, true), (11_005, true), (505, false)] {
        folder.reads.store(0, SeqCst);
        let late = vec![fold(&who, &key, GLOBAL, start + at, 77)?];
        let got = r.execute(&key, late.clone()).await;
        let got = got.and_then(|report| report.ensure_success());
        let document = r.local().require(&key).await?;
        if at > 11_100 {
            assert_eq!(folder.reads.load(SeqCst), 0);
        }
        let expected = plain.execute(&key, late).await;
        let expected = expected.and_then(|report| report.ensure_success());
        assert_eq!(got.is_ok(), allowed, "{got:?}");
        assert_eq!(format!("{got:?}"), format!("{expected:?}"));
        let (got, expected) = (r.history(&key).await?, plain.history(&key).await?);
        assert_eq!(got.streams, expected.streams);
        assert_eq!(document, plain.local().require(&key).await?);
    }
    // Someone sends an operation again that is only in a file, as an edit and as
    // a peer.
    let before = r.history(&key).await?;
    let first = before.stream(GLOBAL)[3].clone();
    let again = r.execute(&key, vec![first.action.clone()]).await?;
    again.ensure_success()?;
    let again = again.result.context("a result")?;
    assert_eq!((again.appended, again.duplicates), (0, 1));
    let rows = r.local().operations(&key, &Default::default()).await?;
    let row = rows.into_iter().find(|row| row.operation.id == first.id);
    r.ingest("peer", &[row.context("the operation")?]).await?;
    assert_eq!(r.history(&key).await?.streams, before.streams);
    assert_eq!(r.rebuild(&key).await?, r.local().require(&key).await?);
    assert!(r.check().await?.problems.is_empty());
    Ok(())
}

async fn repeated(r: &Reactor, key: &DocumentKey) -> Result<usize> {
    let events = r
        .store()
        .document(&key.document_id, "main", 0, 1024)
        .await?;
    Ok(events.iter().filter(|event| is_replay(event)).count())
}

#[tokio::test]
async fn new_actions_get_their_time_in_the_queue() -> Result<()> {
    let r = open(10, &Default::default())?;
    let key = r
        .create(KIND, Creation::default())
        .await?
        .document()
        .await?;
    let key = key.key();
    // All of them exist before the first one waits for the document.
    let actions = (0..40).map(|by| Action::new("FOLD", json!({"by":by})));
    let actions: Vec<_> = actions.collect();
    // The newest ones arrive first.
    let jobs = actions.chunks(2).rev().map(|pair| {
        let (r, key, pair) = (r.clone(), key.clone(), pair.to_vec());
        async move { r.execute(&key, pair).await?.ensure_success() }
    });
    futures::future::try_join_all(jobs).await?;
    assert_eq!(repeated(&r, &key).await?, 0);
    let history = r.history(&key).await?;
    let rows = history.stream(GLOBAL);
    assert_eq!(rows.len(), 40);
    let times: Vec<_> = rows.iter().map(|op| op.timestamp_utc_ms.clone()).collect();
    assert!(times.is_sorted());
    for op in rows {
        assert!(ph_signing::verify(&key.document_id, &op.action).is_ok());
    }
    // The order inside of a job stays.
    let by = |n: usize| rows[n].action.input["by"].as_i64();
    for n in (0..40).step_by(2) {
        assert!(by(n) < by(n + 1), "{n}");
    }
    assert_eq!(r.rebuild(&key).await?, r.local().require(&key).await?);
    Ok(())
}

#[tokio::test]
async fn a_chosen_or_signed_time_stays() -> Result<()> {
    let r = open(10, &Default::default())?;
    let key = r
        .create(KIND, Creation::default())
        .await?
        .document()
        .await?;
    let key = key.key();
    let now = parse_millis(&timestamp())?;
    let chosen = |at: i64| -> Result<Action> {
        let mut action = Action::new("FOLD", json!({"by":1}));
        action.timestamp_utc_ms = millis_iso(at)?;
        Ok(action)
    };
    let time = async |action: Action| -> Result<i64> {
        let id = action.id.clone();
        r.execute(&key, vec![action]).await?;
        let history = r.history(&key).await?;
        let mut rows = history.stream(GLOBAL).iter();
        let row = rows.find(|op| op.action.id == id).context("operation")?;
        parse_millis(&row.timestamp_utc_ms)
    };
    assert_eq!(time(chosen(now + 2_000)?).await?, now + 2_000);
    assert_eq!(time(chosen(now + 1_000)?).await?, now + 1_000);
    let signed = fold(&Identity::ephemeral(), &key, GLOBAL, now + 500, 1)?;
    assert_eq!(time(signed).await?, now + 500);
    // A new action follows a clock that is a little ahead.
    let followed = time(Action::new("FOLD", json!({"by":2}))).await?;
    assert_eq!(followed, now + 2_001);
    // It does not follow one that is far ahead. Otherwise an edit by somebody
    // with the right time would sort before what its author saw.
    assert_eq!(time(chosen(now + 3_600_000)?).await?, now + 3_600_000);
    let present = time(Action::new("FOLD", json!({"by":3}))).await?;
    assert!(present < now + 60_000);
    Ok(())
}

fn person(name: &str) -> Identity {
    let user = User {
        address: format!("0x{name}"),
        ..Identity::ephemeral().user().clone()
    };
    let key = ph_identity::AppKey::generate();
    Identity::from_key(key.signing_key(), name, user)
}
/// The same operations in a store that uses keyframes, and in one that always
/// replays everything because it never stores one.
struct Twins {
    late: Reactor,
    full: Reactor,
}
impl Twins {
    fn new(interval: u32) -> Result<Self> {
        Ok(Self {
            late: open(interval, &Default::default())?,
            full: open(u32::MAX, &Default::default())?,
        })
    }
    /// Continue with what `change` makes of the stores.
    async fn reopen(self, interval: u32, factor: i64, change: impl Fn(&mut Value)) -> Result<Self> {
        let again = async |r: &Reactor, interval| {
            let mut image = r.store().export().await?;
            for event in &mut image.events {
                change(&mut event.payload);
            }
            let store = Arc::new(MemoryStore::resume(image)?);
            open_over(store, interval, factor, &Default::default())
        };
        Ok(Self {
            late: again(&self.late, interval).await?,
            full: again(&self.full, u32::MAX).await?,
        })
    }
    async fn arrive(&self, key: &DocumentKey, kind: &str, actions: Vec<Action>) -> Result<()> {
        let rows = actions.into_iter().map(|action| Row {
            context: Coordinates {
                document_id: key.document_id.clone(),
                document_type: kind.into(),
                scope: action.scope.clone(),
                branch: key.branch.clone(),
                ordinal: 1,
            },
            operation: Operation::new(key, action),
        });
        let rows: Vec<_> = rows.collect();
        for r in [&self.late, &self.full] {
            r.ingest("peer", &rows).await?.ensure_success()?;
        }
        self.compare(key).await
    }
    async fn compare(&self, key: &DocumentKey) -> Result<()> {
        let (late, full) = (&self.late, &self.full);
        let (got, expected) = (late.history(key).await?, full.history(key).await?);
        assert_eq!(got.streams, expected.streams);
        let (got, expected) = (late.local(), full.local());
        assert_eq!(got.require(key).await?, expected.require(key).await?);
        Ok(())
    }
    async fn create(&self, kind: &str) -> Result<DocumentKey> {
        let key = self.late.create(kind, Creation::default()).await?;
        let key = key.document().await?.key();
        let origin = self.late.history(&key).await?;
        let rows = origin.streams.into_values().flatten();
        let actions = rows.map(|op| op.action).collect();
        self.full.execute(&key, actions).await?.ensure_success()?;
        self.compare(&key).await?;
        Ok(key)
    }
}
fn signed(who: &Identity, key: &DocumentKey, at: i64, mut action: Action) -> Result<Action> {
    action.timestamp_utc_ms = millis_iso(at)?;
    who.sign(&key.document_id, &mut action, "")?;
    Ok(action)
}
/// The owner can do everything, and `guest` can only change the global state.
fn grants(owner: &Identity, guest: Value) -> Action {
    let allow = |id: &str, who: Value, can: &str, scope: &str| {
        json!({"id":id,"effect":"allow","description":"","principal":who,
            "capability":{"can":can,"scope":scope}})
    };
    let grants = [
        allow("a", json!({"address":owner.user().address}), "execute", "*"),
        allow("b", guest, "execute", GLOBAL),
    ];
    let input = json!({"version":1,"grants":grants});
    Action::scoped(AUTH, "INITIALIZE_AUTH", input)
}

#[tokio::test]
async fn late_edits_keep_the_permissions_of_their_authors() -> Result<()> {
    let (guest, stranger) = (person("guest"), person("stranger"));
    for seed in 0..4 {
        let mut dice = Dice(seed);
        let twins = Twins::new(if seed < 2 { 4 } else { 1 })?;
        let owner = twins.late.identity().clone();
        let start = parse_millis(&timestamp())? + 1_000;
        let principal = if seed % 2 == 0 {
            json!({"address":guest.user().address})
        } else {
            let kind = ph_policy::GROUP_DOCUMENT_TYPE;
            let group = twins.create(kind).await?;
            let member = json!({"address":guest.user().address});
            let member = signed(&owner, &group, start, Action::new("ADD_MEMBER", member))?;
            twins.arrive(&group, kind, vec![member]).await?;
            json!({"group":group.document_id})
        };
        let key = twins.create(KIND).await?;
        let init = signed(&owner, &key, start, grants(&owner, principal))?;
        twins.arrive(&key, KIND, vec![init]).await?;
        for n in 0..30 {
            let offset = match dice.roll(12) {
                0 => 5_000 + dice.roll(400),
                1 | 2 => dice.roll(60) - 200,
                _ => dice.roll(60) - 30,
            };
            let mut job = vec![];
            for _ in 0..=dice.roll(3) {
                let who = [&owner, &guest, &guest, &stranger][dice.roll(4) as usize];
                let scope = if dice.roll(3) == 0 { LOCAL } else { GLOBAL };
                let at = (start + 10 * n + offset + dice.roll(8)).max(start + 1);
                job.push(fold(who, &key, scope, at, dice.roll(100))?);
            }
            twins.arrive(&key, KIND, job).await?;
        }
        let rows = twins.full.replay(&key).await?.rows;
        let denied = rows
            .iter()
            .filter(|row| row.denied_reason.is_some())
            .count();
        assert!(denied > 10 && denied < rows.len() - 10, "{denied}");
        assert!(twins.late.check().await?.problems.is_empty());
    }
    Ok(())
}

/// An earlier version did not store the account of a signer in the copies of
/// an operation that a late edit moves.
#[tokio::test]
async fn copies_without_an_account_keep_their_permissions() -> Result<()> {
    let guest = person("guest");
    for interval in [1, 2, 10] {
        for earlier in [0, 2, 4] {
            let mut twins = Twins::new(interval)?;
            let key = twins.create(KIND).await?;
            let owner = twins.late.identity().clone();
            let start = parse_millis(&timestamp())? + 1_000;
            let init = grants(&owner, json!({"address":guest.user().address}));
            let init = signed(&owner, &key, start, init)?;
            twins.arrive(&key, KIND, vec![init]).await?;
            let edit = |at: i64| fold(&guest, &key, GLOBAL, start + at, at);
            for at in (1..=6).chain([1_000]) {
                twins.arrive(&key, KIND, vec![edit(at)?]).await?;
            }
            for n in 0..5 {
                if n == earlier {
                    let forget = |payload: &mut Value| {
                        if payload["replayed"] == true {
                            payload.as_object_mut().unwrap().remove("account");
                        }
                    };
                    twins = twins.reopen(interval, 31, forget).await?;
                }
                twins.arrive(&key, KIND, vec![edit(100 + n)?]).await?;
            }
            let rows = twins.late.replay(&key).await?.rows;
            assert!(rows.iter().all(|row| row.denied_reason.is_none()));
            // Somebody else has no permission.
            let other = fold(&person("other"), &key, GLOBAL, start + 200, 1)?;
            twins.arrive(&key, KIND, vec![other]).await?;
            let rows = twins.late.replay(&key).await?.rows;
            let denied = rows.iter().filter(|row| row.denied_reason.is_some());
            assert_eq!(denied.count(), 1);
        }
    }
    Ok(())
}

/// A late edit after a change of the reducer without a new version repairs the
/// state as a full replay does, and it tells the readers to read again.
#[tokio::test]
async fn a_late_edit_after_another_reducer_replays_everything() -> Result<()> {
    let who = person("owner");
    let twins = Twins::new(8)?;
    let key = twins.create(KIND).await?;
    let start = parse_millis(&timestamp())? + 1_000;
    let edit = |at: i64| fold(&who, &key, GLOBAL, start + at, at);
    for n in 0..20 {
        twins.arrive(&key, KIND, vec![edit(10 * n)?]).await?;
    }
    let twins = twins.reopen(8, 37, |_| {}).await?;
    twins.arrive(&key, KIND, vec![edit(185)?]).await?;
    for r in [&twins.late, &twins.full] {
        assert_eq!(r.rebuilds().await?, 1);
        assert!(r.check().await?.problems.is_empty());
    }
    Ok(())
}

/// The nodes of this drive are apart from its state, also in a keyframe.
#[tokio::test]
async fn late_edits_of_a_document_drive_give_the_result_of_a_full_replay() -> Result<()> {
    use ph_system_models::document_drive;
    let open = |interval: u32| {
        let mut registry = Registry::new();
        registry.register(document_drive::model()?)?;
        let config = Config {
            keyframes: serde_json::from_value(json!({"default":{"interval":interval}}))?,
            ..Config::default()
        };
        Reactor::builder(registry).config(config).build()
    };
    let who = Identity::ephemeral();
    for seed in 0..2 {
        let mut dice = Dice(seed);
        let (r, plain) = (open(4)?, open(u32::MAX)?);
        let made = r.create(document_drive::ID, Creation::default()).await?;
        let key = made.document().await?.key();
        let origin = r.history(&key).await?;
        let first = origin.streams.values().flatten();
        let first = first.map(|op| op.action.clone()).collect();
        plain.execute(&key, first).await?;
        let start = parse_millis(&timestamp())? + 1_000;
        for n in 0..60 {
            let id = format!("n{}", dice.roll(12));
            let name = format!("Name {}", dice.roll(3));
            // Long times without a new node have late edits after a keyframe.
            let (kind, input) = match dice.roll(if n % 20 < 10 { 10 } else { 40 }) {
                0..=3 => ("ADD_FOLDER", json!({"id":id,"name":name})),
                4 | 5 => ("UPDATE_NODE", json!({"id":id,"name":name})),
                6 => ("DELETE_NODE", json!({"id":id})),
                _ => ("SET_DRIVE_NAME", json!({"name":name})),
            };
            let mut action = Action::new(kind, input);
            let at = start + 10 * n + dice.roll(60) - 30;
            action.timestamp_utc_ms = millis_iso(at.max(start))?;
            who.sign(&key.document_id, &mut action, "")?;
            for reactor in [&r, &plain] {
                let job = reactor.submit(&key, vec![action.clone()]).await?;
                job.readable().await?;
            }
            let document = r.local().require(&key).await?;
            assert_eq!(document, plain.local().require(&key).await?, "{seed} {n}");
            if n % 7 == 0 {
                let (got, expected) = (r.history(&key).await?, plain.history(&key).await?);
                assert_eq!(got.streams, expected.streams, "{seed} {n}");
            }
        }
        let before = r.local().require(&key).await?;
        assert!(
            before.state[GLOBAL]["nodes"]
                .as_array()
                .is_some_and(|n| !n.is_empty())
        );
        r.check().await?.passed()?;
        assert_eq!(r.rebuild(&key).await?, before);
        r.check().await?.passed()?;
    }
    Ok(())
}
