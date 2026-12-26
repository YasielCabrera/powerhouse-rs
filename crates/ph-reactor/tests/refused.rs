//! What a store refuses for good fails its own job. The document takes the next
//! write, the other documents go on, and the store opens again.
use crate::idle;
use anyhow::{Context, Result};
use ph_model::{Model, ModelBuilder, ModelType, Registry, Value};
use ph_reactor::{
    Action, Admission, Creation, DocumentKey, Job, JobStatus, MemoryStore, Operation, Plan,
    PurgeOptions, Reactor, Row, Store, Subject,
};
use ph_store::{Commit, MAX_JSON_DEPTH};
use ph_wire::{AUTH, Coordinates, DOCUMENT, GLOBAL};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::sync::Arc;

const NEST: &str = "lab/nest";
/// The levels of the deepest input. Five others are around it in a finished job.
const FITS: usize = MAX_JSON_DEPTH as usize - 5;

#[derive(Default, Serialize, Deserialize, ModelType)]
struct Nest {
    value: Value,
}
#[derive(Serialize, Deserialize, ModelType)]
struct Wrap {
    times: u32,
}

/// A model whose state can grow by a level with each edit.
fn nest() -> Result<Model> {
    let empty = Nest { value: json!([]) };
    Ok(ModelBuilder::new(NEST, "Nest", 1, empty)
        .global::<Wrap>("wrap", "wrap", |state, input, _| {
            for _ in 0..input.times {
                state.value = json!([state.value.take()]);
            }
            Ok(())
        })
        .global::<Nest>("set", "set", |state, input, _| {
            state.value = input.value;
            Ok(())
        })
        .build()?)
}
fn open(store: &Arc<dyn Store>) -> Result<Reactor> {
    let mut registry: Registry = ph_examples::registry()?;
    registry.register(nest()?)?;
    Reactor::builder(registry).store(store.clone()).build()
}
fn memory() -> Arc<dyn Store> {
    Arc::new(MemoryStore::default())
}
async fn create(reactor: &Reactor, model: &str) -> Result<DocumentKey> {
    let handle = reactor.create(model, Creation::default()).await?;
    let key = handle.document().await?.key();
    idle::idle(reactor).await;
    Ok(key)
}
fn goal(text: &str) -> Action {
    Action::new("SET_GOAL", json!({ "goal": text }))
}
fn grant(group: &str) -> Action {
    let grant = json!({
        "id":"readers", "description":"", "effect":"allow",
        "principal":{"group":group}, "capability":{"can":"read"}
    });
    Action::scoped(AUTH, "SET_GRANT", json!({ "grant": grant }))
}
/// Lists in each other.
fn nested(levels: usize) -> Value {
    (0..levels).fold(json!("deep"), |value, _| json!([value]))
}
fn link(key: &DocumentKey, metadata: Value) -> Action {
    let input = json!({
        "sourceId":key.document_id, "targetId":"other",
        "relationshipType":"related", "metadata":{"note":metadata}
    });
    Action::scoped(DOCUMENT, "ADD_RELATIONSHIP", input)
}
fn sign(reactor: &Reactor, key: &DocumentKey, mut action: Action) -> Result<Action> {
    reactor
        .identity()
        .sign_for(&key.document_id, &key.branch, &mut action, "")?;
    Ok(action)
}
async fn goal_of(reactor: &Reactor, key: &DocumentKey) -> Result<Value> {
    Ok(reactor.local().require(key).await?.state[GLOBAL]["goal"].clone())
}

/// Leave a job in the store as an earlier version did, which accepted this
/// action and stopped in the middle of it.
async fn waiting(store: &Arc<dyn Store>, key: &DocumentKey, action: Action) -> Result<String> {
    let reactor = open(store)?;
    let action = sign(&reactor, key, action)?;
    let handle = reactor
        .accept(key, vec![goal("replaced")], Admission::Local)
        .await?;
    let mut batch = Commit::default();
    let mut input = store.get("reactor.input", &handle.id).await?.value.unwrap();
    input["actions"] = json!([action]);
    let mut job = store.get("reactor.job", &handle.id).await?.value.unwrap();
    job["status"] = json!("RUNNING");
    batch
        .put("reactor.input", &handle.id, input)
        .put("reactor.job", &handle.id, job);
    store.commit(batch).await?;
    Ok(handle.id)
}
async fn failed(reactor: &Reactor, id: &str) -> Result<Job> {
    let job = reactor.job(id).await?.context("no job")?;
    assert_eq!(job.status, JobStatus::Failed, "{job:?}");
    assert!(job.completed_at.is_some());
    Ok(job)
}

#[tokio::test]
async fn a_store_with_a_job_that_it_refuses_opens_and_the_document_goes_on() -> Result<()> {
    let long = "g".repeat(3_000);
    type Make<'a> = &'a dyn Fn(&DocumentKey) -> Action;
    let cases: [(&str, Make); 4] = [
        ("a NUL in a group", &|_| grant("secret\0group")),
        ("a long group", &|_| grant(&long)),
        ("a deep input", &|key| link(key, nested(114))),
        ("the deepest waiting input", &|key| link(key, nested(115))),
    ];
    for (name, action) in cases {
        let store = memory();
        let (key, other) = {
            let reactor = open(&store)?;
            let key = create(&reactor, ph_examples::SPRINT).await?;
            (key, create(&reactor, ph_examples::SPRINT).await?)
        };
        let id = waiting(&store, &key, action(&key)).await?;
        let (next, elsewhere) = {
            let reactor = open(&store)?;
            let next = reactor.accept(&key, vec![goal("next")], Admission::Local);
            let next = next.await?.id;
            let elsewhere = reactor.accept(&other, vec![goal("other")], Admission::Local);
            (next, elsewhere.await?.id)
        };

        let reactor = open(&store)?;
        assert_eq!(reactor.recover().await.context(name)?, 3, "{name}");
        let job = failed(&reactor, &id).await?;
        assert_eq!(job.error_name.as_deref(), Some("WriteRefusedError"));
        let stored = store.get("reactor.job", &id).await?.value.unwrap();
        let stored = stored.to_string();
        assert!(!stored.contains("secret"), "{name}: {stored}");
        assert!(!stored.contains("ggg") && !stored.contains("deep"));
        for id in [next, elsewhere] {
            reactor.handle(&id).await?.readable().await?;
        }
        assert_eq!(goal_of(&reactor, &key).await?, "next", "{name}");
        assert_eq!(goal_of(&reactor, &other).await?, "other", "{name}");
        reactor.execute(&key, vec![goal("again")]).await?;
        assert_eq!(goal_of(&reactor, &key).await?, "again", "{name}");
        assert!(reactor.check().await?.problems.is_empty(), "{name}");

        // An operator can erase it, together with the failed job.
        let delete = json!({"documentId":key.document_id});
        let delete = Action::scoped(DOCUMENT, "DELETE_DOCUMENT", delete);
        reactor.execute(&key, vec![delete]).await?;
        let options = PurgeOptions::default();
        reactor.purge_with(&key.document_id, options).await?;
        assert!(reactor.job(&id).await?.is_none(), "{name}");
        assert_eq!(open(&store)?.recover().await?, 0, "{name}");
    }
    Ok(())
}

#[tokio::test]
async fn a_new_write_that_cannot_be_stored_is_refused_at_once() -> Result<()> {
    let reactor = open(&memory())?;
    let key = create(&reactor, ph_examples::SPRINT).await?;
    let before = reactor.local().require(&key).await?;
    let relationship = |input: Value| Action::scoped(DOCUMENT, "ADD_RELATIONSHIP", input);
    let source = &key.document_id;
    let cases = [
        (grant("a\0b"), "input.grant.principal.group"),
        (grant(&"g".repeat(513)), "input.grant.principal.group"),
        (goal("a\0b"), "input.goal"),
        (
            Action::new("SET_GOAL", json!({"goal":"a","list":[1,{"x\0y":2}]})),
            r#"input.list[1]["x\u0000y"]"#,
        ),
        (link(&key, nested(114)), "input"),
        (link(&key, nested(400)), "input"),
        (
            relationship(json!({"sourceId":source,"relationshipType":"child"})),
            "input.targetId",
        ),
        (
            relationship(json!({"sourceId":source,"targetId":"other"})),
            "input.relationshipType",
        ),
        (
            relationship(json!({"targetId":"other","relationshipType":"child"})),
            "input.sourceId",
        ),
        (
            relationship(json!({"sourceId":source,"targetId":"","relationshipType":"child"})),
            "input.targetId",
        ),
        (
            relationship(json!({"sourceId":source,"targetId":"other","relationshipType":5})),
            "input.relationshipType",
        ),
    ];
    for (action, field) in cases {
        let signed = action.clone();
        let error = reactor.submit(&key, vec![goal("first"), action]).await;
        let error = error.err().context(field)?;
        let text = format!("{error:#}");
        assert!(text.starts_with("BAD_USER_INPUT: "), "{text}");
        assert!(text.contains(field), "{field}: {text}");
        assert!(text.len() < 400, "{text}");
        // The author signed it in another process.
        if let Ok(signed) = sign(&reactor, &key, signed) {
            let client = Admission::Client(Subject::default());
            assert!(reactor.submit_as(&key, vec![signed], client).await.is_err());
        }
    }
    let actions = vec![grant("a\0b")];
    let plan = Plan {
        key: "one".into(),
        document_id_or_slug: key.document_id.clone(),
        scope: GLOBAL.into(),
        branch: None,
        actions,
        depends_on: vec![],
    };
    let batch = reactor.submit_batch(vec![plan], Admission::Local).await;
    assert!(batch.is_err());
    assert_eq!(reactor.local().require(&key).await?, before);
    assert_eq!(reactor.queue_state().await?.total_pending, 0);
    Ok(())
}

#[tokio::test]
async fn the_deepest_input_that_is_accepted_is_also_stored() -> Result<()> {
    let store = memory();
    let reactor = open(&store)?;
    let key = create(&reactor, ph_examples::SPRINT).await?;
    // The input and its metadata have two more levels.
    let action = link(&key, nested(FITS - 2));
    reactor
        .execute(&key, vec![action])
        .await?
        .ensure_applied()?;
    let links = reactor.local().require(&key).await?.relationships;
    assert_eq!(links[0].metadata["note"], nested(FITS - 2));
    reactor.rebuild(&key).await?;
    assert!(reactor.check().await?.problems.is_empty());
    // A backup holds it as well.
    let backup = serde_json::to_string(&store.export().await?)?;
    let copy = MemoryStore::default();
    copy.restore(serde_json::from_str(&backup)?).await?;
    Ok(())
}

#[tokio::test]
async fn a_state_that_grows_too_deep_fails_its_job() -> Result<()> {
    let reactor = open(&memory())?;
    let key = create(&reactor, NEST).await?;
    let wrap = |times: u32| Action::new("WRAP", json!({ "times": times }));
    let state = async || -> Result<Value> {
        Ok(reactor.local().require(&key).await?.state[GLOBAL]["value"].clone())
    };
    reactor.execute(&key, vec![wrap(100)]).await?;
    let before = state().await?;
    // Small inputs reach the limit too, in one step or in many.
    for actions in [vec![wrap(100)], (0..2_000).map(|_| wrap(1)).collect()] {
        let handle = reactor.submit(&key, actions).await?;
        assert!(handle.written().await.is_err());
        let job = failed(&reactor, &handle.id).await?;
        assert_eq!(job.error_name.as_deref(), Some("WriteRefusedError"));
        assert!(job.consistency_token.coordinates.is_empty());
        assert_eq!(state().await?, before);
    }
    let set = Action::new("SET", json!({ "value": "flat" }));
    reactor.execute(&key, vec![set]).await?.ensure_applied()?;
    assert_eq!(state().await?, "flat");
    Ok(())
}

#[tokio::test]
async fn a_job_that_cannot_run_does_not_stop_the_start() -> Result<()> {
    let store = memory();
    let (broken, other) = {
        let reactor = open(&store)?;
        let broken = create(&reactor, ph_examples::SPRINT).await?;
        (broken, create(&reactor, ph_examples::SPRINT).await?)
    };
    let id = waiting(&store, &broken, goal("lost")).await?;
    let (follower, edit) = {
        let reactor = open(&store)?;
        let follower = reactor.accept(&broken, vec![goal("waits")], Admission::Local);
        let follower = follower.await?.id;
        let edit = reactor.accept(&other, vec![goal("other")], Admission::Local);
        (follower, edit.await?.id)
    };
    let input = store.get("reactor.input", &id).await?.value.unwrap();
    let mut damage = Commit::default();
    damage.put("reactor.input", &id, json!({"actions":"damaged"}));
    store.commit(damage).await?;

    let reactor = open(&store)?;
    reactor.hold_unrunnable().await?;
    assert_eq!(reactor.recover().await?, 1);
    reactor.handle(&edit).await?.readable().await?;
    // Nothing is lost, and the order stays.
    let job = reactor.job(&follower).await?.context("no job")?;
    assert_eq!(job.status, JobStatus::Pending);
    let mut repair = Commit::default();
    repair.put("reactor.input", &id, input);
    store.commit(repair).await?;
    let reactor = open(&store)?;
    assert_eq!(reactor.recover().await?, 2);
    assert_eq!(goal_of(&reactor, &broken).await?, "waits");
    Ok(())
}

#[tokio::test]
async fn accepted_history_with_a_nul_stays_readable() -> Result<()> {
    let store = memory();
    let reactor = open(&store)?;
    let key = create(&reactor, ph_examples::SPRINT).await?;
    let action = sign(&reactor, &key, goal("a\0b"))?;
    let row = Row {
        context: Coordinates {
            document_id: key.document_id.clone(),
            document_type: ph_examples::SPRINT.into(),
            branch: key.branch.clone(),
            scope: GLOBAL.into(),
            ordinal: 1,
        },
        operation: Operation::new(&key, action),
    };
    reactor.ingest("peer", &[row]).await?.ensure_applied()?;
    let reactor = open(&store)?;
    reactor.recover().await?;
    reactor.rebuild(&key).await?;
    assert_eq!(goal_of(&reactor, &key).await?, "a\0b");
    reactor.execute(&key, vec![goal("ab")]).await?;
    assert!(reactor.check().await?.problems.is_empty());
    Ok(())
}
