//! An edit that is older than the newest operation must give what a replay of
//! the whole history gives, without that replay. The same is true for an undo.
//! An action that the server makes itself should not be older at all.
use crate::host::{Folder, Host};
use anyhow::{Context, Result};
use ph_model::{DomainError, Model, ModelBuilder, ModelType, Registry};
use ph_reactor::{
    Action, Config, Creation, DocumentKey, MemoryStore, Reactor, Store, View, is_replay,
};
use ph_signing::{Identity, User};
use ph_store::{embedded::EmbeddedStore, segments::Segments};
use ph_wire::{
    AUTH, Coordinates, GLOBAL, HEADER, LOCAL, Operation, Row, millis_iso, parse_millis, timestamp,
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
/// The result also depends on the other scope, as in a JavaScript model.
fn linked(calls: &Arc<AtomicUsize>) -> Result<Model> {
    let base = mix(31, calls)?;
    let definition = base.definition().clone();
    let model = Model::new(definition, 1, move |state, action, context| {
        let other = match action["scope"] == LOCAL {
            true => GLOBAL,
            false => LOCAL,
        };
        let other = context["state"][other]["n"].as_i64().unwrap_or_default();
        let mut next = base.reduce(state, action, context)?;
        let own = next.state["n"].as_i64().unwrap_or_default();
        next.state["n"] = json!((own + 3 * other) % 1_000_003);
        Ok(next)
    })?;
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
    open_model(store, json!({"interval":interval}), mix(factor, calls)?)
}
fn open_model(store: Arc<dyn Store>, keyframes: Value, model: Model) -> Result<Reactor> {
    let mut registry = Registry::new();
    registry.register_all([model, ph_system_models::group()?])?;
    let config = Config {
        keyframes: serde_json::from_value(json!({"default":keyframes}))?,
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
    // An undo of one of the last edits needs none either.
    let undo = r.local().undo_group(&key, GLOBAL, false).await?;
    let undo = Action::new("RETRACT", json!({"target":undo[0]}));
    let undo = vec![signed(&who, &key, now + 1, undo)?];
    r.execute(&key, undo.clone()).await?.ensure_success()?;
    assert_eq!(folder.reads.load(SeqCst), 0);
    plain.execute(&key, undo).await?.ensure_success()?;
    let document = r.local().require(&key).await?;
    assert_eq!(document, plain.local().require(&key).await?);

    // One belongs among the new operations. 101 operations are after the second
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

/// An edit, its undo and its redo, again and again. Each of them starts at one
/// of the last keyframes.
#[tokio::test]
async fn an_undo_costs_less_than_a_replay() -> Result<()> {
    const INTERVAL: usize = 10;
    for reads_other_scopes in [false, true] {
        let calls = Arc::new(AtomicUsize::new(0));
        let model = match reads_other_scopes {
            true => linked(&calls)?,
            false => mix(31, &calls)?,
        };
        let store = Arc::new(MemoryStore::default());
        let r = open_model(store, json!({"interval":INTERVAL}), model)?;
        let key = r.create(KIND, Creation::default()).await?;
        let key = key.document().await?.key();
        let edit = |by: usize| Action::new("FOLD", json!({"by":by}));
        for n in 0..300 {
            r.execute(&key, vec![edit(n)]).await?;
        }
        let view = r.local();
        for n in 0..10 {
            // Each retraction reduces the rows before it again, so a tail with
            // many of them costs more.
            for by in 0..2 * INTERVAL + n {
                r.execute(&key, vec![edit(by)]).await?;
            }
            let before = r.local().require(&key).await?.state;
            for redo in [false, true] {
                calls.store(0, SeqCst);
                let targets = view.undo_group(&key, GLOBAL, redo).await?;
                assert_eq!(targets.len(), 1);
                let action = Action::new("RETRACT", json!({"target":targets[0]}));
                let job = r.execute(&key, vec![action]).await?;
                job.ensure_applied()?;
                let count = calls.load(SeqCst);
                assert!(count < 8 * INTERVAL, "{count} reductions");
                let after = r.local().require(&key).await?.state;
                assert_eq!(after == before, redo);
            }
            // The GraphQL API and the packages count the steps.
            calls.store(0, SeqCst);
            let undo = vec![Action::new("UNDO", json!({"count":2}))];
            let undo = view.expand_retractions(&key, undo).await?;
            assert_eq!(undo[0].len(), 2);
            let count = calls.load(SeqCst);
            assert!(count < 8 * INTERVAL, "{count} reductions");
        }
        let before = r.local().require(&key).await?;
        r.check().await?.passed()?;
        assert_eq!(r.rebuild(&key).await?, before);
    }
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
    /// The reductions of each one.
    calls: [Arc<AtomicUsize>; 2],
}
impl Twins {
    fn over(keyframes: Value, model: impl Fn(&Arc<AtomicUsize>) -> Result<Model>) -> Result<Self> {
        let calls: [Arc<AtomicUsize>; 2] = Default::default();
        let open = |keyframes: Value, calls: &Arc<AtomicUsize>| {
            let store = Arc::new(MemoryStore::default());
            open_model(store, keyframes, model(calls)?)
        };
        Ok(Self {
            late: open(keyframes, &calls[0])?,
            full: open(json!({"interval":u32::MAX}), &calls[1])?,
            calls,
        })
    }
    fn new(interval: u32) -> Result<Self> {
        Self::over(json!({"interval":interval}), |calls| mix(31, calls))
    }
    /// Continue with what `change` makes of the stores.
    async fn reopen(self, interval: u32, factor: i64, change: impl Fn(&mut Value)) -> Result<Self> {
        let again = async |r: &Reactor, interval, calls: &Arc<AtomicUsize>| {
            let mut image = r.store().export().await?;
            for event in &mut image.events {
                change(&mut event.payload);
            }
            let store = Arc::new(MemoryStore::resume(image)?);
            open_over(store, interval, factor, calls)
        };
        Ok(Self {
            late: again(&self.late, interval, &self.calls[0]).await?,
            full: again(&self.full, u32::MAX, &self.calls[1]).await?,
            calls: self.calls,
        })
    }
    /// Whether the store with keyframes needed fewer reductions.
    async fn arrive(&self, key: &DocumentKey, kind: &str, actions: Vec<Action>) -> Result<bool> {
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
        for calls in &self.calls {
            calls.store(0, SeqCst);
        }
        for r in [&self.late, &self.full] {
            r.ingest("peer", &rows).await?.ensure_success()?;
        }
        let [late, full] = [&self.calls[0], &self.calls[1]].map(|calls| calls.load(SeqCst));
        self.compare(key).await?;
        Ok(late < full)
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

/// Another computer can have a clock that is ahead. Then each change of rights
/// comes behind the last one, but not behind an edit that is even later.
#[tokio::test]
async fn two_changes_of_rights_follow_one_from_the_future() -> Result<()> {
    const HOUR: i64 = 3_600_000;
    let reactor = Twins::new(1)?.late;
    let owner = reactor.identity().clone();
    let key = reactor.create(KIND, Creation::default()).await?;
    let key = key.document().await?.key();
    let ahead = parse_millis(&timestamp())? + HOUR;
    let everybody = json!({"anyone":true});
    let init = signed(&owner, &key, ahead, grants(&owner, everybody.clone()))?;
    let edit = fold(&owner, &key, GLOBAL, ahead + HOUR, 1)?;
    for action in [init, edit] {
        reactor
            .execute(&key, vec![action])
            .await?
            .ensure_applied()?;
    }
    let grant = async |id: usize| {
        let grant = json!({"id":format!("new {id}"),"effect":"allow","description":"",
            "principal":everybody,"capability":{"can":"execute","scope":LOCAL}});
        let action = Action::scoped(AUTH, "SET_GRANT", json!({"grant":grant}));
        reactor.execute(&key, vec![action]).await?.ensure_applied()
    };
    futures::future::try_join_all((0..8).map(grant)).await?;
    let history = reactor.history(&key).await?;
    let times = history.streams[AUTH].iter();
    let times: Result<Vec<_>> = times.map(|op| parse_millis(&op.timestamp_utc_ms)).collect();
    assert_eq!(times?, Vec::from_iter(ahead..ahead + 9));
    Ok(())
}

/// What a client gets for its actions. The IDs of the new retractions differ,
/// so their places stand for them.
async fn expanded(view: &View, key: &DocumentKey, actions: &[Action]) -> Value {
    let groups = match view.expand_retractions(key, actions.to_vec()).await {
        Ok(groups) => groups,
        Err(error) => return json!(format!("{error:#}")),
    };
    let sizes: Vec<_> = groups.iter().map(Vec::len).collect();
    let every: Vec<_> = groups.into_iter().flatten().collect();
    let names = every.iter().map(|action| {
        let target = &action.input["target"];
        let place = every.iter().position(|other| *target == other.id);
        json!([action.kind, target, place]).to_string()
    });
    let mut names: Vec<_> = names.collect();
    for (at, action) in every.iter().enumerate() {
        for name in &mut names {
            *name = name.replace(&action.id, &format!("#{at}"));
        }
    }
    json!([sizes, names])
}

/// Edits, undo, redo and other retractions in a random order. Some are late,
/// some come before their target, and a guest may not change everything.
#[tokio::test]
async fn retractions_give_the_result_of_a_full_replay() -> Result<()> {
    let guest = person("guest");
    // Whether the model reads the other scope, whether the document has edits
    // there, and its permissions. The guest may only edit some states then.
    let when = json!({"gt":[{"attr":"doc.global.n"},{"lit":400_000}]});
    let cases = [
        (false, true, Some(None)),
        (false, true, Some(Some(when))),
        (false, true, None),
        (true, false, None),
        (true, true, None),
    ];
    let cases = cases.into_iter().cycle().take(10);
    for (seed, (reads, both, permissions)) in (0..).zip(cases) {
        let mut dice = Dice(seed);
        let keyframes = match seed < 5 {
            true => json!({"interval":3}),
            false => json!({"interval":4,"keep":3}),
        };
        let twins = match reads {
            true => Twins::over(keyframes, linked)?,
            false => Twins::over(keyframes, |calls| mix(31, calls))?,
        };
        let owner = twins.late.identity().clone();
        let key = twins.create(KIND).await?;
        let start = parse_millis(&timestamp())? + 1_000;
        if let Some(when) = permissions {
            let mut init = grants(&owner, json!({"address":guest.user().address}));
            if let Some(when) = when {
                init.input["grants"][1]["where"] = when;
            }
            let init = signed(&owner, &key, start, init)?;
            twins.arrive(&key, KIND, vec![init]).await?;
        }
        let views = [&twins.late, &twins.full].map(|r| r.local().unrestricted());
        let mut known: Vec<(&str, String)> = vec![];
        let mut waiting: Vec<Action> = vec![];
        let mut shorter = 0;
        for n in 0..70 {
            if dice.roll(20) == 0 {
                let editor = json!({"preferredEditor":format!("editor-{n}")});
                let editor = Action::scoped(HEADER, "SET_PREFERRED_EDITOR", editor);
                let editor = signed(&owner, &key, start + 10 * n, editor)?;
                twins.arrive(&key, KIND, vec![editor]).await?;
            }
            let who = [&owner, &owner, &guest][dice.roll(3) as usize];
            let scope = if both && dice.roll(3) == 0 {
                LOCAL
            } else {
                GLOBAL
            };
            let offset = if dice.roll(5) == 0 { dice.roll(150) } else { 0 };
            let at = (start + 10 * n + 9 - offset).max(start + 1);
            let step = dice.roll(10);
            let target = match step {
                4..=6 => {
                    let redo = step == 6;
                    let targets = views[0].undo_group(&key, scope, redo).await?;
                    assert_eq!(targets, views[1].undo_group(&key, scope, redo).await?);
                    targets.first().map(|id| (scope, id.clone()))
                }
                7 if !known.is_empty() => {
                    let (place, id) = known[dice.roll(known.len() as u64) as usize].clone();
                    // Sometimes the target is in another scope.
                    let place = if dice.roll(4) == 0 { scope } else { place };
                    Some((place, id))
                }
                8 => {
                    let action = fold(who, &key, scope, at, dice.roll(100))?;
                    let target = (scope, action.id.clone());
                    waiting.push(action);
                    Some(target)
                }
                _ => None,
            };
            let action = match target {
                Some((scope, target)) => {
                    let retract = Action::scoped(scope, "RETRACT", json!({"target":target}));
                    signed(who, &key, at, retract)?
                }
                None if step == 9 && !waiting.is_empty() => waiting.remove(0),
                None => fold(who, &key, scope, at, dice.roll(100))?,
            };
            let place = if action.scope == LOCAL { LOCAL } else { GLOBAL };
            known.push((place, action.id.clone()));
            let undoes = action.kind == "RETRACT";
            let fewer = twins.arrive(&key, KIND, vec![action]).await?;
            shorter += usize::from(undoes && fewer);
            for scope in [GLOBAL, LOCAL] {
                let targets = views[0].targets(&key, scope).await?;
                assert_eq!(targets, views[1].targets(&key, scope).await?, "{seed} {n}");
            }

            // A client can send several steps together with other actions.
            let (place, id) = known[dice.roll(known.len() as u64) as usize].clone();
            let undo = Action::scoped(place, "UNDO", json!({"count":1 + dice.roll(3)}));
            let redo = Action::scoped(place, "REDO", json!({}));
            let mut edit = fold(&owner, &key, place, start, 1)?;
            match dice.roll(3) {
                // An earlier retraction names this one, or it is there already.
                0 => edit.id = id.clone(),
                1 if !waiting.is_empty() => edit = waiting[0].clone(),
                _ => (),
            }
            let retract = Action::scoped(place, "RETRACT", json!({"target":id}));
            let batch = match dice.roll(5) {
                0 => vec![undo],
                1 => vec![redo],
                2 => vec![edit, undo, redo],
                3 => vec![retract, redo],
                _ => vec![undo, retract, edit, redo],
            };
            let got = expanded(&views[0], &key, &batch).await;
            let expected = expanded(&views[1], &key, &batch).await;
            assert_eq!(got, expected, "{seed} {n}");
        }
        // A model that reads both scopes needs every operation.
        assert!(shorter > 0 || (reads && both), "{seed}");
        for r in [&twins.late, &twins.full] {
            let before = r.local().require(&key).await?;
            assert!(r.check().await?.problems.is_empty());
            assert_eq!(r.rebuild(&key).await?, before);
        }
    }
    Ok(())
}

/// A target can be older than the keyframe of the last undo.
#[tokio::test]
async fn a_redo_after_an_old_retraction_belongs_to_it() -> Result<()> {
    let who = person("owner");
    let twins = Twins::new(4)?;
    let key = twins.create(KIND).await?;
    let start = parse_millis(&timestamp())? + 1_000;
    let mut ids = vec![];
    for n in 0..20 {
        let action = fold(&who, &key, GLOBAL, start + n, n)?;
        ids.push(action.id.clone());
        twins.arrive(&key, KIND, vec![action]).await?;
    }
    let undo = twins.late.local().undo_group(&key, GLOBAL, false).await?;
    let undo = Action::new("RETRACT", json!({"target":undo[0]}));
    let undo = signed(&who, &key, start + 100, undo)?;
    twins.arrive(&key, KIND, vec![undo]).await?;
    let old = Action::new("RETRACT", json!({"target":ids[0]}));
    let batch = [old.clone(), Action::new("REDO", json!({}))];
    for r in [&twins.late, &twins.full] {
        let groups = r.local().expand_retractions(&key, batch.to_vec()).await?;
        assert_eq!(groups[1][0].input["target"], old.id);
    }
    Ok(())
}

/// The other scope has all the edits, or nobody undid one of them.
#[tokio::test]
async fn a_search_without_a_result_costs_at_most_one_replay() -> Result<()> {
    let who = person("owner");
    let twins = Twins::new(4)?;
    let key = twins.create(KIND).await?;
    let start = parse_millis(&timestamp())? + 1_000;
    for n in 0..60 {
        let action = fold(&who, &key, LOCAL, start + n, n)?;
        twins.arrive(&key, KIND, vec![action]).await?;
    }
    let (r, calls) = (&twins.late, &twins.calls[0]);
    calls.store(0, SeqCst);
    r.replay(&key).await?;
    let whole = calls.load(SeqCst);
    let view = r.local();
    for (scope, redo, most) in [(GLOBAL, false, whole), (LOCAL, true, whole / 3)] {
        calls.store(0, SeqCst);
        assert!(view.undo_group(&key, scope, redo).await?.is_empty());
        let count = calls.load(SeqCst);
        assert!(count <= most, "{scope}: {count} of {whole}");
        let kind = if redo { "REDO" } else { "UNDO" };
        let action = vec![Action::scoped(scope, kind, json!({}))];
        calls.store(0, SeqCst);
        let error = view.expand_retractions(&key, action).await.unwrap_err();
        assert!(format!("{error:#}").contains("no applicable"), "{error:#}");
        let count = calls.load(SeqCst);
        assert!(count <= most, "{scope}: {count} of {whole}");
    }
    Ok(())
}

/// A client gets the same refusal for a target that is not there, or that is
/// undone already.
#[tokio::test]
async fn a_refused_undo_has_the_error_of_a_full_replay() -> Result<()> {
    let who = person("owner");
    let twins = Twins::new(4)?;
    let key = twins.create(KIND).await?;
    let start = parse_millis(&timestamp())? + 1_000;
    let mut ids = vec![];
    for n in 0..20 {
        let action = fold(&who, &key, GLOBAL, start + n, n)?;
        ids.push(action.id.clone());
        twins.arrive(&key, KIND, vec![action]).await?;
    }
    let retract = |at: i64, target: &str| {
        let action = Action::new("RETRACT", json!({"target":target}));
        signed(&who, &key, start + at, action)
    };
    let undo = retract(100, &ids[18])?;
    twins.arrive(&key, KIND, vec![undo]).await?;
    for (target, reason) in [(&*ids[18], "target-retracted"), ("other", "target-missing")] {
        let action = retract(200, target)?;
        for r in [&twins.late, &twins.full] {
            let error = r.execute(&key, vec![action.clone()]).await.unwrap_err();
            let error = format!("{error:#}");
            assert!(error.contains(reason), "{error}");
        }
    }
    twins.compare(&key).await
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
async fn late_edits_and_undos_of_a_document_drive_give_the_result_of_a_full_replay() -> Result<()> {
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
        let mut live: Vec<String> = vec![];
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
            if live.len() > 2 && dice.roll(6) == 0 {
                let target = live.remove(live.len() - 1 - dice.roll(2) as usize);
                action = Action::new("RETRACT", json!({"target":target}));
            } else {
                live.push(action.id.clone());
            }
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
