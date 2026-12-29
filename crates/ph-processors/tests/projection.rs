//! A table with an entry for each document, while somebody else writes.
use crate::every::{FILE, client, delete, goal};
use crate::watched::{Pause, Watched};
use ph_processors::{Projection, Result, Runner, forget_damaged, json, stored_processors};
use ph_sdk::reactor::MemoryStore;
use sha2::{Digest, Sha256};
use std::sync::Arc;
use tokio::sync::Notify;

fn table(name: &str) -> &'static str {
    let digest = Sha256::digest(name.as_bytes());
    format!("projection.{}", hex::encode(digest)).leak()
}
/// The next commit that writes to this table waits.
fn gate(store: &Watched, namespace: &'static str) -> (Arc<Notify>, Arc<Notify>) {
    let (read, resume) = <(Arc<Notify>, Arc<Notify>)>::default();
    *store.gate.lock().unwrap() = Some(Pause {
        namespace,
        read: read.clone(),
        resume: resume.clone(),
    });
    (read, resume)
}

#[tokio::test]
async fn an_edit_during_each_commit_does_not_stop_the_processor() -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let client = client(store.clone())?;
    let key = client.create_named(FILE, "Busy").await?.key();
    let rows = Projection::new(client.reactor().clone(), "busy", "1", |doc| {
        Ok(Some(doc.state["global"]["goal"].clone()))
    });
    let runner = Runner::new(client.reactor().clone(), rows.clone())?;
    runner.catch_up().await?;
    client.apply(&key, goal(0)).await?;

    let table = table("busy");
    let (read, resume) = gate(&store, table);
    let step = tokio::spawn({
        let runner = runner.clone();
        async move { runner.step().await }
    });
    let mut edits = 0;
    let (mut read, mut resume) = (read, resume);
    while !step.is_finished() {
        tokio::select! {
            () = read.notified() => {}
            () = tokio::time::sleep(std::time::Duration::from_millis(5)) => continue,
        }
        edits += 1;
        client.apply(&key, goal(edits)).await?;
        let next = gate(&store, table);
        resume.notify_one();
        (read, resume) = next;
    }
    step.await??;
    *store.gate.lock().unwrap() = None;
    // The event of the last edit corrects the entry.
    runner.catch_up().await?;
    let entry = rows.get(&key).await?.unwrap();
    assert_eq!(entry.data, json!(edits.to_string()));
    Ok(())
}

#[tokio::test]
async fn an_erasure_during_a_commit_leaves_no_entry() -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let client = client(store.clone())?;
    let key = client.create_named(FILE, "Secret").await?.key();
    let rows = Projection::new(client.reactor().clone(), "erased", "1", |doc| {
        Ok(Some(json!(doc.header.name)))
    });
    let runner = Runner::new(client.reactor().clone(), rows)?;
    let table = table("erased");
    let (read, resume) = gate(&store, table);
    let step = tokio::spawn({
        let runner = runner.clone();
        async move { runner.step().await }
    });
    read.notified().await;
    delete(&client, &key).await?;
    client.reactor().purge(&key.document_id).await?;
    resume.notify_one();
    step.await??;
    let store = client.reactor().store();
    assert!(store.scan(table, "", None, 10).await?.is_empty());
    runner.catch_up().await?;
    assert!(store.scan(table, "", None, 10).await?.is_empty());
    Ok(())
}

/// A processor that is behind catches up with the document and not with each of
/// its edits.
#[tokio::test]
async fn an_entry_is_not_written_for_each_edit_that_it_has() -> Result<()> {
    let client = client(Arc::new(MemoryStore::default()))?;
    let key = client.create_named(FILE, "Busy").await?.key();
    let rows = Projection::new(client.reactor().clone(), "behind", "1", |doc| {
        Ok(Some(doc.state["global"]["goal"].clone()))
    });
    let runner = Runner::new(client.reactor().clone(), rows.clone())?;
    for round in 1..=2 {
        for edit in 0..10 {
            client.apply(&key, goal(edit)).await?;
        }
        let head = client.reactor().store().head().await?;
        assert_eq!(runner.catch_up().await?.ordinal, head);
        let store = client.reactor().store();
        let entries = store.scan(table("behind"), "", None, 10).await?;
        // For the first of these edits and for the last.
        assert_eq!(entries[0].revision, 2 * round);
        assert_eq!(rows.get(&key).await?.unwrap().data, json!("9"));
    }
    Ok(())
}

/// The operator replays a processor because a row is wrong. The same event then
/// corrects a row that has a decision which no longer counts.
#[tokio::test]
async fn a_replay_corrects_an_entry() -> Result<()> {
    let client = client(Arc::new(MemoryStore::default()))?;
    let key = client.create_named(FILE, "Wrong").await?.key();
    for edit in 0..3 {
        client.apply(&key, goal(edit)).await?;
    }
    let rows = Projection::new(client.reactor().clone(), "wrong", "1", |doc| {
        Ok(Some(doc.state["global"]["goal"].clone()))
    });
    let runner = Runner::new(client.reactor().clone(), rows.clone())?;
    runner.catch_up().await?;
    let (store, table) = (client.reactor().store(), table("wrong"));
    let entry = store.scan(table, "", None, 1).await?.remove(0);
    let mut value = entry.value;
    value["data"] = json!("wrong");
    let mut batch = ph_store::Commit::default();
    batch.put(table, entry.key, value);
    store.commit(batch).await?;
    runner.rewind(0).await?;
    runner.catch_up().await?;
    assert_eq!(rows.get(&key).await?.unwrap().data, json!("2"));
    Ok(())
}

/// Nobody knows which operations the processor had. It does not guess, and only
/// a command of the operator starts it from the first operation.
#[tokio::test]
async fn a_damaged_position_waits_for_the_operator() -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let client = client(store.clone())?;
    let reactor = client.reactor();
    client.create_named(FILE, "Kept").await?;
    let mut runners = vec![];
    for name in ["cut", "sound"] {
        let rows = Projection::new(reactor.clone(), name, "1", |doc| {
            Ok(Some(json!(doc.header.name)))
        });
        let runner = Runner::new(reactor.clone(), rows)?;
        runner.catch_up().await?;
        runners.push(runner);
    }
    store.damage("processor.checkpoint", "cut");
    let error = runners[0].catch_up().await.unwrap_err();
    let damage = ph_sdk::reactor::damage(&error).expect("a damaged record");
    assert_eq!(damage.namespace, "processor.checkpoint");
    let listed = stored_processors(reactor).await?;
    let names: Vec<_> = listed.iter().map(|runner| runner.name()).collect();
    assert_eq!(names, ["sound"]);

    assert!(!forget_damaged(reactor, "sound").await?);
    assert!(forget_damaged(reactor, "cut").await?);
    let head = reactor.store().head().await?;
    assert_eq!(runners[0].catch_up().await?.ordinal, head);
    assert_eq!(stored_processors(reactor).await?.len(), 2);
    Ok(())
}
