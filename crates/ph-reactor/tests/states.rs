//! The exact state after an operation, as a processor gets it.
use crate::watched;
use anyhow::{Context, Result};
use ph_reactor::{Action, Config, Creation, DocumentKey, Reactor, Subject};
use ph_store::MemoryStore;
use ph_wire::{millis_iso, parse_millis};
use serde_json::json;
use std::sync::{Arc, atomic::Ordering::SeqCst};
use watched::{Watched, Work};

fn open(state_cache: usize) -> Result<(Arc<Watched>, Reactor)> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let reactor = Reactor::builder(ph_examples::registry()?)
        .store(store.clone())
        .config(Config {
            state_cache,
            ..Default::default()
        })
        .build()?;
    Ok((store, reactor))
}
async fn sprint(r: &Reactor) -> Result<DocumentKey> {
    let job = r.create(ph_examples::SPRINT, Creation::default()).await?;
    Ok(job.document().await?.key())
}
fn goal(n: usize) -> Action {
    Action::new("SET_GOAL", json!({"goal":n.to_string()}))
}
/// The state that a processor gets is the one that a full replay gives.
async fn same_as_replay(r: &Reactor, key: &DocumentKey, ordinal: u64) -> Result<()> {
    let view = r.view(Subject::default()).unrestricted();
    let state = view.processor_state(key, Some(ordinal)).await?;
    let full = r.replay_through(key, ordinal).await?.document;
    assert_eq!(
        state.context("no state")?,
        full.without_links(),
        "ordinal {ordinal}"
    );
    Ok(())
}

#[tokio::test]
async fn the_nearest_keyframe_costs_the_same_in_a_long_history() -> Result<()> {
    let (store, r) = open(0)?;
    let key = sprint(&r).await?;
    // No job of ten operations ends at a multiple of ten, but each passes one.
    let mut costs = Vec::new();
    let mut done = 0;
    for count in [100, 1_000] {
        while done < count {
            let actions = (done..done + 10).map(goal).collect();
            r.execute(&key, actions).await?.ensure_applied()?;
            done += 10;
        }
        let head = r.store().head().await?;
        store.take();
        let found = r.document_through(&key, head).await?;
        costs.push(store.take().read);
        assert_eq!(found, r.replay_through(&key, head).await?.document);
        // A place in the middle needs a search, which grows by its halves.
        store.take();
        let found = r.document_through(&key, head / 2).await?;
        let cost = store.take();
        assert!(cost.read < 100, "{cost:?} at {}", head / 2);
        assert_eq!(found, r.replay_through(&key, head / 2).await?.document);
    }
    assert_eq!(costs[0], costs[1], "reads for the newest operation");
    Ok(())
}

#[tokio::test]
async fn a_live_operation_gets_the_state_of_its_writer() -> Result<()> {
    let (store, r) = open(1024 * 1024)?;
    let key = sprint(&r).await?;
    let view = r.view(Subject::default()).unrestricted();
    // The first question turns the memory on.
    view.processor_state(&key, Some(1)).await?;
    for n in 0..60 {
        r.execute(&key, vec![goal(n)]).await?.ensure_applied()?;
        let head = r.store().head().await?;
        store.take();
        let state = view.processor_state(&key, Some(head)).await?;
        let cost = store.take();
        assert_eq!(state.unwrap().state["global"]["goal"], n.to_string());
        let none = Work {
            read: 0,
            written: 0,
            bytes: 0,
        };
        assert_eq!(cost, none, "operation {n}");
    }
    // Without the writer, one more event costs that event only.
    let (store, follower) = {
        let store = Watched::new(r.store().clone());
        let config = Config::default();
        let follower = Reactor::builder(ph_examples::registry()?)
            .store(store.clone())
            .config(config);
        (store, follower.build()?)
    };
    let view = follower.view(Subject::default()).unrestricted();
    let head = r.store().head().await?;
    view.processor_state(&key, Some(head - 20)).await?;
    for ordinal in head - 19..=head {
        store.take();
        let state = view.processor_state(&key, Some(ordinal)).await?;
        assert!(state.is_some());
        let cost = store.take();
        assert!(cost.read <= 4, "{cost:?} at {ordinal}");
        same_as_replay(&follower, &key, ordinal).await?;
    }
    Ok(())
}

/// With other writers, the states stay only as long as somebody catches up.
#[tokio::test]
async fn a_shared_store_keeps_states_for_one_who_catches_up() -> Result<()> {
    const COUNT: usize = 2_000;
    let store = Watched::new(Arc::new(MemoryStore::default()));
    store.shares.store(true, SeqCst);
    let builder = Reactor::builder(ph_examples::registry()?).store(store.clone());
    let r = builder.build()?;
    let key = sprint(&r).await?;
    let view = r.view(Subject::default()).unrestricted();
    let first = r.store().head().await? + 1;
    let actions = (0..COUNT).map(goal).collect();
    r.execute(&key, actions).await?.ensure_applied()?;
    let head = r.store().head().await?;
    let cost = async |ordinal| -> Result<usize> {
        store.take();
        let state = view.processor_state(&key, Some(ordinal)).await?;
        assert!(state.is_some());
        Ok(store.take().read)
    };

    let reader = r.keep_states();
    let mut all = 0;
    for ordinal in first..=head {
        all += cost(ordinal).await?;
        if ordinal % 400 == 0 {
            same_as_replay(&r, &key, ordinal).await?;
        }
    }
    assert!(all < COUNT * 5, "{all} rows for {COUNT} operations");
    assert!(cost(head).await? < 5);
    // Another one can still be behind.
    let other = r.keep_states();
    drop(reader);
    assert!(cost(head).await? < 5);
    drop(other);
    for _ in 0..2 {
        assert!(cost(head - 1).await? > COUNT / 2);
    }
    Ok(())
}

#[tokio::test]
async fn every_state_survives_a_late_operation_and_an_undo() -> Result<()> {
    for limit in [0, 40_000, 32 * 1024 * 1024] {
        let (_, r) = open(limit)?;
        let key = sprint(&r).await?;
        same_as_replay(&r, &key, 2).await?;
        let created = r.document_through(&key, 2).await?.header.created_at_utc_iso;
        let start = parse_millis(&created)?;
        let at = |n: i64, time: i64| -> Result<Action> {
            let mut action = goal(n as usize);
            action.timestamp_utc_ms = millis_iso(start + time)?;
            Ok(action)
        };
        for n in 1..=20 {
            let action = at(n, n * 10)?;
            r.execute(&key, vec![action]).await?.ensure_applied()?;
        }
        let before = r.store().head().await?;
        same_as_replay(&r, &key, before).await?;
        r.execute(&key, vec![at(99, 55)?]).await?.ensure_applied()?;
        let view = r.local();
        let undo = view.expand_retractions(&key, vec![Action::new("UNDO", json!({"count":2}))]);
        let undo = undo.await?.into_iter().flatten().collect();
        r.execute(&key, undo).await?.ensure_applied()?;
        let head = r.store().head().await?;
        assert!(head > before + 2, "the late operation reordered the others");
        for ordinal in (2..=head).chain((2..=head).rev()) {
            same_as_replay(&r, &key, ordinal).await?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn an_erased_document_has_no_state() -> Result<()> {
    let (_, r) = open(1024 * 1024)?;
    let key = sprint(&r).await?;
    let view = r.view(Subject::default()).unrestricted();
    let head = r.store().head().await?;
    assert!(view.processor_state(&key, Some(head)).await?.is_some());
    let delete = json!({"documentId":key.document_id});
    let delete = Action::scoped("document", "DELETE_DOCUMENT", delete);
    r.execute(&key, vec![delete]).await?.ensure_applied()?;
    let deleted = r.store().head().await?;
    same_as_replay(&r, &key, deleted).await?;
    r.purge(&key.document_id).await?;
    for ordinal in [head, deleted] {
        assert!(view.processor_state(&key, Some(ordinal)).await?.is_none());
    }
    Ok(())
}

/// The store keeps the nodes of a document-drive apart from its state, and a
/// processor needs them.
#[tokio::test]
async fn the_state_of_a_document_drive_has_its_nodes() -> Result<()> {
    use ph_system_models::document_drive;
    for limit in [0, 60_000, 32 * 1024 * 1024] {
        let mut registry = ph_model::Registry::new();
        registry.register(ph_examples::sprint()?)?;
        registry.register(document_drive::model()?)?;
        let store = Watched::new(Arc::new(MemoryStore::default()));
        let config = Config {
            state_cache: limit,
            ..Default::default()
        };
        let builder = Reactor::builder(registry).store(store.clone());
        let r = builder.config(config).build()?;
        let job = r.create(document_drive::ID, Creation::default()).await?;
        let drive = job.document().await?;
        let key = drive.key();
        let start = parse_millis(&drive.header.created_at_utc_iso)?;
        let file = |n: usize, time: i64| -> Result<Action> {
            let input = json!({"id":format!("file-{n}"),"name":"Same name","documentType":ph_examples::SPRINT});
            let mut action = Action::new("ADD_FILE", input);
            action.timestamp_utc_ms = millis_iso(start + time)?;
            Ok(action)
        };
        let view = r.local().unrestricted();
        view.processor_state(&key, Some(1)).await?;
        let mut costs = Vec::new();
        for n in 1..=60 {
            let action = file(n, n as i64 * 10)?;
            r.execute(&key, vec![action]).await?.ensure_applied()?;
            let head = r.store().head().await?;
            store.take();
            let state = view.processor_state(&key, Some(head)).await?;
            costs.push(store.take().read);
            let nodes = state.context("no state")?.joined()?.state["global"]["nodes"].clone();
            assert_eq!(nodes.as_array().map(Vec::len), Some(n));
        }
        if limit > 60_000 {
            assert_eq!(costs, [0; 60]);
        }
        // This job does not need the nodes.
        let child = sprint(&r).await?;
        let edge = json!({"sourceId":key.document_id,"targetId":child.document_id,"relationshipType":"child"});
        let mut edge = Action::scoped("document", "ADD_RELATIONSHIP", edge);
        edge.timestamp_utc_ms = millis_iso(start + 700)?;
        r.execute(&key, vec![edge]).await?.ensure_applied()?;
        let head = r.store().head().await?;
        let state = view.processor_state(&key, Some(head)).await?;
        let nodes = state.context("no state")?.joined()?.state["global"]["nodes"].clone();
        assert_eq!(nodes.as_array().map(Vec::len), Some(60));
        r.execute(&key, vec![file(99, 55)?])
            .await?
            .ensure_applied()?;
        let undo = vec![Action::new("UNDO", json!({"count":2}))];
        let undo = r.local().expand_retractions(&key, undo).await?;
        let undo = undo.into_iter().flatten().collect();
        r.execute(&key, undo).await?.ensure_applied()?;
        for event in r.store().document(&key.document_id, "main", 0, 500).await? {
            let ordinal = event.ordinal;
            let state = view.processor_state(&key, Some(ordinal)).await?;
            let full = r.replay_through(&key, ordinal).await?.document;
            let state = state.context("no state")?;
            let text = serde_json::from_str::<serde_json::Value>(&state.state_text()?)?;
            assert_eq!(text, full.state, "ordinal {ordinal}");
            let state = state.joined()?;
            assert_eq!(state.state, full.state, "ordinal {ordinal}");
            assert_eq!(state.initial_state, full.initial_state);
            assert_eq!(state.hashes, full.hashes);
        }
    }
    Ok(())
}
