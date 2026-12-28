//! A store gets the rules of the group model once. `fixtures/records-7.json`
//! was written by the version whose group model had none.
use crate::watched::Watched;
use anyhow::{Context, Result};
use ph_model::Registry;
use ph_reactor::{Action, Config, Creation, DocumentKey, MemoryStore, Reactor, Store};
use ph_signing::{Identity, User};
use ph_store::{Commit, Moved, Snapshot};
use ph_wire::{AUTH, GLOBAL, Operation, millis_iso, parse_millis, timestamp};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::{Arc, atomic::Ordering::SeqCst};

const WITHOUT_RULES: &str = include_str!("fixtures/records-7.json");

fn open(store: Arc<dyn Store>) -> Result<Reactor> {
    let mut registry = Registry::new();
    registry.register_all([ph_examples::sprint()?, ph_system_models::group()?])?;
    let config = Config {
        keyframes: serde_json::from_value(json!({"default":{"interval":2}}))?,
        ..Config::default()
    };
    let builder = Reactor::builder(registry).config(config);
    builder.store(store).build()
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

/// Two groups with each kind of change, and a document that names the first.
async fn write(r: &Reactor) -> Result<Vec<DocumentKey>> {
    let mut keys = vec![];
    for kind in [
        ph_system_models::GROUP,
        ph_system_models::GROUP,
        ph_examples::SPRINT,
    ] {
        let job = r.create(kind, Creation::default()).await?;
        keys.push(job.document().await?.key());
    }
    let start = parse_millis(&timestamp())? + 1000;
    let at = |time: i64, mut action: Action| {
        action.timestamp_utc_ms = millis_iso(start + time)?;
        action.keep_time();
        anyhow::Ok(vec![action])
    };
    let send = async |time, key: &DocumentKey, kind: &str, input: Value| {
        r.execute(key, at(time, Action::new(kind, input))?).await?;
        anyhow::Ok(())
    };
    let member = |address: &str| json!({ "address": address });
    send(1, &keys[0], "SET_GROUP_NAME", json!({"name":" Team "})).await?;
    send(2, &keys[0], "SET_GROUP_NAME", json!({"name":" "})).await?;
    for (time, address) in [(3, "0xAb"), (4, "0xab"), (5, "0xCd")] {
        send(time, &keys[0], "ADD_MEMBER", member(address)).await?;
    }
    // The rules change nothing at the end of this one.
    for (time, address) in [(1, "0xEf"), (2, ""), (3, "0xef")] {
        send(time, &keys[1], "ADD_MEMBER", member(address)).await?;
    }
    send(4, &keys[1], "REMOVE_MEMBER", member("")).await?;

    let grant = |id: &str, principal: Value, can: &str| {
        json!({"id":id,"effect":"allow","description":"","principal":principal,
            "capability":{"can":can}})
    };
    let group = json!({"group":keys[0].document_id});
    let grants = [
        grant("all", json!({"anyone":true}), "read"),
        grant("group", group, "execute"),
        grant("owner", json!({"address":"0xowner"}), "execute"),
    ];
    let init = json!({"version":1,"grants":grants});
    let init = at(10, Action::scoped(AUTH, "INITIALIZE_AUTH", init))?;
    r.execute(&keys[2], init).await?.ensure_applied()?;
    for (time, address) in [(20, "0xab"), (21, "0xcd"), (40, "0xab"), (41, "0xcd")] {
        let author = r.with_author(person(address), || Ok(()));
        let goal = Action::new("SET_GOAL", json!({"goal":format!("{address} {time}")}));
        author
            .execute(&keys[2], at(time, goal)?)
            .await?
            .ensure_applied()?;
    }
    // Both members change before edits that the store already accepted. Without
    // the rules, the first one stays and the second one goes.
    for (time, kind, address) in [
        (11, "REMOVE_MEMBER", "0xCd"),
        (12, "ADD_MEMBER", " 0xCd "),
        (30, "REMOVE_MEMBER", " 0xAb"),
        (31, "REMOVE_MEMBER", " 0xAb"),
    ] {
        send(time, &keys[0], kind, member(address)).await?;
    }
    r.refresh_groups().await?;
    Ok(keys)
}
#[derive(Serialize, Deserialize)]
struct Earlier {
    keys: Vec<DocumentKey>,
    store: Snapshot,
}
#[tokio::test]
#[ignore = "writes a fixture"]
async fn write_fixture() -> Result<()> {
    let store = Arc::new(MemoryStore::default());
    let keys = write(&open(store.clone())?).await?;
    let store = store.export().await?;
    let fixture = serde_json::to_vec(&Earlier { keys, store })?;
    std::fs::write(std::env::var("PH_FIXTURE")?, fixture)?;
    Ok(())
}

/// The state of each document, and the operations that count for nothing.
async fn seen(r: &Reactor, keys: &[DocumentKey]) -> Result<Vec<Value>> {
    let mut found = vec![];
    for key in keys {
        let document = r.local().require(key).await?;
        let replay = r.replay(key).await?;
        assert_eq!(document, replay.document);
        let refused = replay.rows.iter().filter_map(|op| {
            let reason = op.error.as_ref().or(op.denied_reason.as_ref())?;
            Some(json!([op.action.input, reason]))
        });
        found.push(json!({"state":document.state["global"],"refused":refused.collect::<Vec<_>>()}));
    }
    Ok(found)
}

/// Each wrong hash is found, also behind an operation that is refused now. A
/// file of the group has the last hash of the earlier version.
async fn damage(r: &Reactor, snapshot: &Snapshot, key: &DocumentKey) -> Result<()> {
    let of_group = |index: &usize| snapshot.events[*index].stream.document_id == key.document_id;
    let rows: Vec<_> = (0..snapshot.events.len()).filter(of_group).collect();
    let mut file = vec![];
    for index in rows {
        let mut damaged = snapshot.clone();
        let row = &mut damaged.events[index];
        file.push(row_of(row)?);
        row.payload["operation"]["hash"] = json!("bad");
        let r = open(Arc::new(MemoryStore::resume(damaged)?))?;
        assert_eq!(r.check().await?.hashes.len(), 1, "{index}");
    }
    r.check_hashes(key, file.clone()).await?;
    let last = file.iter_mut().rfind(|op| op.action.scope == GLOBAL);
    last.context("no operation")?.hash = "bad".into();
    let refused = r.check_hashes(key, file).await.unwrap_err().to_string();
    assert!(refused.starts_with("HashMismatchError"), "{refused}");
    Ok(())
}
fn row_of(event: &ph_store::Event) -> Result<Operation> {
    Ok(ph_reactor::event_row(event)?.operation)
}

/// A store that moved away takes no change, and it still answers.
#[tokio::test]
async fn a_closed_store_gets_the_rules_when_it_opens_again() -> Result<()> {
    let earlier: Earlier = serde_json::from_str(WITHOUT_RULES)?;
    let store = Arc::new(MemoryStore::resume(earlier.store)?);
    let mut close = Commit::default();
    close.close(&Moved {
        id: "move".into(),
        to: "https://new.example".into(),
        at: 0,
        target: None,
    });
    store.commit(close).await?;
    let name = async |r: &Reactor| {
        r.verify_profile().await?;
        let group = r.local().require(&earlier.keys[0]).await?;
        anyhow::Ok(group.state[GLOBAL]["name"].clone())
    };
    let r = open(store.clone())?;
    assert_eq!(name(&r).await?, " ");
    let mut again = Commit::default();
    again.reopen();
    store.commit(again).await?;
    assert_eq!(name(&r).await?, "Team");
    Ok(())
}

#[tokio::test]
async fn an_earlier_store_gets_the_rules_and_their_decisions() -> Result<()> {
    let new = open(Arc::new(MemoryStore::default()))?;
    let keys = write(&new).await?;
    let expected = seen(&new, &keys).await?;
    assert_eq!(expected[0]["state"]["name"], "Team");
    assert_eq!(expected[0]["state"]["members"], json!(["0xCd"]));
    assert_eq!(expected[1]["state"]["members"], json!(["0xEf"]));
    assert_eq!(expected[2]["state"]["goal"], "0xcd 41");

    let mut stops = 0;
    loop {
        let earlier: Earlier = serde_json::from_str(WITHOUT_RULES)?;
        let store = Watched::new(Arc::new(MemoryStore::resume(earlier.store)?));
        // The first start ends after some commits, and the next one goes on.
        store.commits.store(stops, SeqCst);
        let first = open(store.clone())?;
        let finished = first.recover().await.is_ok() && first.refresh_groups().await.is_ok();
        store.commits.store(usize::MAX, SeqCst);
        let r = open(store.clone())?;
        r.recover().await?;
        r.refresh_groups().await?;
        assert_eq!(seen(&r, &earlier.keys).await?, expected, "{stops}");
        let check = r.check().await?;
        assert!(check.problems.is_empty(), "{:?}", check.problems);
        assert!(check.hashes.is_empty(), "{:?}", check.hashes);
        assert!(check.uncertain.is_empty(), "{:?}", check.uncertain);
        assert!(check.waiting.is_empty(), "{:?}", check.waiting);
        r.verify_projections().await?;
        if finished {
            let snapshot = store.export().await?;
            damage(&r, &snapshot, &earlier.keys[0]).await?;
            break;
        }
        stops += 1;
    }
    assert!(stops > 2, "{stops}");
    Ok(())
}
