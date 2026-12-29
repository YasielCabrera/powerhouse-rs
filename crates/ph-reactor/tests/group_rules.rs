//! A store gets the rules of the group model once. `fixtures/records-7.json`
//! was written by the version whose group model had none.
use crate::watched::Watched;
use anyhow::{Context, Result};
use ph_model::{Model, Registry};
use ph_reactor::{
    Action, Config, Creation, DocumentKey, Filter, MemoryStore, Reactor, Store, Subject,
};
use ph_signing::{Identity, User};
use ph_store::{Commit, Moved, Snapshot};
use ph_wire::{AUTH, Fault, GLOBAL, Operation, millis_iso, parse_millis, timestamp};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::{Arc, atomic::Ordering::SeqCst};

const WITHOUT_RULES: &str = include_str!("fixtures/records-7.json");

fn open(store: Arc<dyn Store>) -> Result<Reactor> {
    open_with(store, ph_system_models::group()?)
}
fn open_with(store: Arc<dyn Store>, group: Model) -> Result<Reactor> {
    let mut registry = Registry::new();
    registry.register_all([ph_examples::sprint()?, group])?;
    let config = Config {
        keyframes: serde_json::from_value(json!({"default":{"interval":2}}))?,
        ..Config::default()
    };
    // Every account in these tests is the one that the signature names.
    let trust = |action: &Action| {
        let user = &json!(action)["context"]["signer"]["user"];
        Ok(user["address"].as_str().map(str::to_owned))
    };
    let builder = Reactor::builder(registry).config(config);
    builder.store(store).trust(Arc::new(trust)).build()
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
    // Nothing is damaged, although the rules would change this group.
    let check = r.check().await?;
    assert!(check.problems.is_empty(), "{:?}", check.problems);
    assert!(check.hashes.is_empty(), "{:?}", check.hashes);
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

/// The first group of the earlier store, with an event that some reads miss.
fn damaged(failures: usize) -> Result<(Earlier, Arc<Watched>)> {
    damaged_for_one(failures).map(|(earlier, store, _)| (earlier, store))
}
/// Also the same store without the damage, as another server sees it.
fn damaged_for_one(failures: usize) -> Result<(Earlier, Arc<Watched>, Arc<MemoryStore>)> {
    let earlier: Earlier = serde_json::from_str(WITHOUT_RULES)?;
    let id = &earlier.keys[0].document_id;
    let of_group = |event: &&ph_store::Event| event.stream.document_id == *id;
    let last = earlier.store.events.iter().rfind(of_group);
    let last = last.context("no event")?.ordinal;
    let image = earlier.store.clone();
    let sound = Arc::new(MemoryStore::resume(image)?);
    let store = Watched::new(sound.clone());
    store.failures.store(failures, SeqCst);
    store.unreadable.store(last, SeqCst);
    Ok((earlier, store, sound))
}

#[tokio::test]
async fn a_read_that_fails_once_does_not_keep_the_earlier_members() -> Result<()> {
    let (earlier, store) = damaged(1)?;
    let r = open(store.clone())?;
    r.recover().await?;
    let group = r.local().require(&earlier.keys[0]).await?;
    assert_eq!(store.failures.load(SeqCst), 0);
    assert_eq!(group.state[GLOBAL]["members"], json!(["0xCd"]));
    r.refresh_groups().await?;
    r.check().await?.passed()
}

#[tokio::test]
async fn a_group_without_a_replay_has_no_members() -> Result<()> {
    let (earlier, store) = damaged(usize::MAX)?;
    let [group, other, document] = &earlier.keys[..] else {
        anyhow::bail!("other documents")
    };
    // The start goes on, and the other group has its rules.
    let r = open(store.clone())?;
    r.recover().await?;
    let members = r.local().require(other).await?.state[GLOBAL]["members"].clone();
    assert_eq!(members, json!(["0xEf"]));
    for start in 0..2 {
        let r = open(store.clone())?;
        r.recover().await?;
        // Nobody gets a right from the list that the earlier version stored.
        let state = r.local().unrestricted().require(document).await?.state;
        let error = r.groups(&state).await.unwrap_err().to_string();
        assert!(error.contains("cannot be replayed"), "{start}: {error}");
        let member = person("0xab");
        let author = r.with_author(member, || Ok(()));
        let goal = Action::new("SET_GOAL", json!({"goal":"mine"}));
        let written = author.execute(document, vec![goal]).await;
        let written = written.and_then(|job| job.ensure_applied());
        assert!(written.is_err(), "{start}");
        let check = r.check().await?;
        assert!(
            check.problems.iter().any(|found| found.document == *group),
            "{:?}",
            check.problems
        );
    }
    // A list leaves out only the document that names the group.
    let r = open(store.clone())?;
    let free = r.create(ph_examples::SPRINT, Creation::default()).await?;
    let free = free.document().await?.key();
    let view = r.view(Subject::default());
    let sprints = Filter {
        document_type: Some(ph_examples::SPRINT.into()),
        ..Filter::default()
    };
    let listed = async || {
        let found = view.find(&sprints).await?;
        let mut found: Vec<_> = found.iter().map(ph_reactor::Document::key).collect();
        found.sort();
        let mut small = vec![];
        let each = |one: ph_reactor::Listed| {
            if one.child.document_type == ph_examples::SPRINT {
                small.push(DocumentKey::main(one.id));
            }
        };
        view.list_all("main", each).await?;
        small.sort();
        assert_eq!(small, found);
        anyhow::Ok(found)
    };
    assert_eq!(listed().await?, std::slice::from_ref(&free));
    let error = view.require(document).await.unwrap_err();
    assert!(Fault::GROUP_CLOSED.caused(&error), "{error:#}");
    r.refresh_groups().await?;
    assert!(r.is_closed_group(&group.document_id).await?);

    // The background work opens the group again without a start.
    store.unreadable.store(0, SeqCst);
    r.refresh_groups().await?;
    assert!(!r.is_closed_group(&group.document_id).await?);
    let mut both = [free, document.clone()];
    both.sort();
    assert_eq!(listed().await?, both);
    let state = r.local().unrestricted().require(document).await?.state;
    let groups = r.groups(&state).await?;
    assert_eq!(groups[&group.document_id]["members"], json!(["0xCd"]));
    r.check().await?.passed()
}

/// Two servers share the store. Only the first one cannot read the group.
#[tokio::test]
async fn a_group_that_another_server_replayed_stays_open() -> Result<()> {
    let (earlier, store, sound) = damaged_for_one(usize::MAX)?;
    let group = &earlier.keys[0].document_id;
    let (r, other) = (open(store)?, open(sound)?);
    // The first server still waits for its store when the other one is done.
    let (first, second) = tokio::join!(r.recover(), async {
        ph_rt::time::sleep(std::time::Duration::from_millis(100)).await;
        other.recover().await
    });
    first.and(second)?;
    assert!(!r.is_closed_group(group).await?);
    let state = r.local().unrestricted().require(&earlier.keys[2]).await?;
    let groups = r.groups(&state.state).await?;
    assert_eq!(groups[group]["members"], json!(["0xCd"]));
    Ok(())
}

/// The last way out if nothing can repair the store.
#[tokio::test]
async fn a_closed_group_can_be_erased_although_a_document_names_it() -> Result<()> {
    let (earlier, store) = damaged(usize::MAX)?;
    let [group, other, document] = &earlier.keys[..] else {
        anyhow::bail!("other documents")
    };
    let r = open(store)?;
    r.recover().await?;
    let error = r.purge(&other.document_id).await.unwrap_err();
    assert!(Fault::DOCUMENT_NOT_DELETED.caused(&error), "{error:#}");
    r.purge(&group.document_id).await?;
    r.refresh_groups().await?;
    // The other grants count again.
    let goal = |goal: &str| vec![Action::new("SET_GOAL", json!({ "goal": goal }))];
    let owner = r.with_author(person("0xowner"), || Ok(()));
    let job = owner.execute(document, goal("mine")).await?;
    job.ensure_applied()?;
    let member = r.with_author(person("0xcd"), || Ok(()));
    let job = member.execute(document, goal("no")).await;
    assert!(job.and_then(|job| job.ensure_applied()).is_err());
    let doc = r.view(Subject::default()).require(document).await?;
    assert_eq!(doc.state[GLOBAL]["goal"], json!("mine"));
    r.check().await?.passed()
}

/// The import of a log compares each operation with the one of the source.
#[tokio::test]
async fn an_imported_log_can_have_the_decisions_of_an_earlier_group() -> Result<()> {
    let source = Arc::new(MemoryStore::default());
    let r = open_with(source.clone(), ph_system_models::group_without_rules()?)?;
    let group = r.create(ph_system_models::GROUP, Creation::default());
    let group = group.await?.document().await?.key();
    let document = r.create(ph_examples::SPRINT, Creation::default());
    let document = document.await?.document().await?.key();
    // The space made this another member, so the first one stayed.
    for (kind, address) in [("ADD_MEMBER", "0xAb"), ("REMOVE_MEMBER", " 0xAb")] {
        let action = Action::new(kind, json!({"address":address}));
        r.execute(&group, vec![action]).await?.ensure_applied()?;
    }
    let grant = |id: &str, principal: Value| {
        json!({"id":id,"effect":"allow","description":"","principal":principal,
            "capability":{"can":"execute"}})
    };
    let grants = [
        grant("group", json!({"group":group.document_id})),
        grant("owner", json!({"address":"0xowner"})),
    ];
    let init = json!({"version":1,"grants":grants});
    let init = Action::scoped(AUTH, "INITIALIZE_AUTH", init);
    r.execute(&document, vec![init]).await?.ensure_applied()?;
    let member = r.with_author(person("0xab"), || Ok(()));
    let goal = Action::new("SET_GOAL", json!({"goal":"mine"}));
    member
        .execute(&document, vec![goal])
        .await?
        .ensure_applied()?;

    let r = open(Arc::new(MemoryStore::default()))?;
    let mut explained = 0;
    for event in source.export().await?.events {
        let row = ph_reactor::event_row(&event)?;
        r.ingest("log", std::slice::from_ref(&row)).await?;
        let stored = r.store().feed(event.ordinal - 1, 1).await?;
        let stored = row_of(&stored[0])?;
        let same = |found: &Operation| {
            (&found.hash, &found.denied_reason, &found.error)
                == (
                    &row.operation.hash,
                    &row.operation.denied_reason,
                    &row.operation.error,
                )
        };
        if !same(&stored) {
            let earlier = r.replay_with_earlier_groups(&row.context.key()).await?;
            let mut rows = earlier.context("no earlier replay")?.rows.into_iter();
            let found = rows.find(|op| op.id == stored.id);
            assert!(same(&found.context("no operation")?), "{event:?}");
            explained += 1;
        }
    }
    // The removal of the member, and the edit of the document.
    assert_eq!(explained, 2);
    Ok(())
}
