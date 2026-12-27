//! A start with the accepted writes of many documents runs them in pages.
use anyhow::{Result, ensure};
use ph_reactor::{Action, Admission, Creation, DocumentKey, JobStatus, Reactor};
use ph_store::{MemoryStore, Store};
use serde_json::json;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

fn open(store: &Arc<MemoryStore>) -> Result<Reactor> {
    Reactor::builder(ph_examples::registry()?)
        .store(store.clone())
        .build()
}
fn goal(value: &str) -> Action {
    Action::new("SET_GOAL", json!({ "goal": value }))
}
/// A server ends after it accepted these documents, before it ran a job.
async fn accepted(count: usize) -> Result<(Arc<MemoryStore>, Vec<DocumentKey>)> {
    let store = Arc::new(MemoryStore::default());
    let ended = open(&store)?;
    let mut keys = vec![];
    for _ in 0..count {
        let made = Creation::default().prepare(&ph_examples::sprint()?, ended.identity())?;
        let job = ended.accept(&made.key, made.actions, Admission::Local);
        assert_eq!(job.await?.info().await?.status, JobStatus::Pending);
        keys.push(made.key);
    }
    Ok((store, keys))
}
async fn created(reactor: &Reactor, keys: &[DocumentKey]) -> Result<usize> {
    let mut count = 0;
    for key in keys {
        count += usize::from(reactor.local().get(key).await?.is_some());
    }
    Ok(count)
}

#[tokio::test]
async fn a_start_leaves_the_jobs_of_many_documents_to_passes() -> Result<()> {
    let (store, keys) = accepted(100).await?;
    let reactor = open(&store)?;
    reactor.recover_at_start().await?;
    assert_eq!(created(&reactor, &keys).await?, 0);
    let mut before = 0;
    let mut passes = 0;
    while !reactor.recover_rest(16, &|| false).await? {
        let now = created(&reactor, &keys).await?;
        ensure!(now <= before + 16, "a pass ran {} documents", now - before);
        before = now;
        passes += 1;
        ensure!(passes < 50, "the passes do not end");
        // Another part of the start asks again, and nothing begins again.
        reactor.recover_at_start().await?;
    }
    assert_eq!(created(&reactor, &keys).await?, 100);
    ensure!(passes >= 6, "only {passes} passes");
    let head = store.head().await?;
    ensure!(
        reactor.recover_rest(16, &|| false).await?,
        "nothing is left"
    );
    assert_eq!(reactor.recover().await?, 0);
    assert_eq!(store.head().await?, head);
    Ok(())
}

#[tokio::test]
async fn a_new_edit_of_a_waiting_document_comes_after_the_old_ones() -> Result<()> {
    let (store, keys) = accepted(100).await?;
    let reactor = open(&store)?;
    reactor.recover_at_start().await?;
    // A stop ends the pass between two documents.
    let asked = AtomicUsize::new(0);
    let stopped = || asked.fetch_add(1, Ordering::SeqCst) == 3;
    ensure!(!reactor.recover_rest(16, &stopped).await?);
    assert_eq!(created(&reactor, &keys).await?, 3);
    // The last document in the order of the pages.
    let mut keys = keys;
    keys.sort_by_key(DocumentKey::storage_key);
    let last = &keys[99];
    ensure!(reactor.local().get(last).await?.is_none());
    let edit = vec![goal("After the start")];
    let job = reactor.accept(last, edit, Admission::Local).await?;
    while !reactor.recover_rest(16, &|| false).await? {}
    assert_eq!(job.readable().await?.status, JobStatus::ReadReady);
    let document = reactor.local().require(last).await?;
    assert_eq!(document.state["global"]["goal"], "After the start");
    Ok(())
}

#[tokio::test]
async fn a_start_runs_the_jobs_of_few_documents_itself() -> Result<()> {
    let (store, keys) = accepted(10).await?;
    let reactor = open(&store)?;
    reactor.recover_at_start().await?;
    assert_eq!(created(&reactor, &keys).await?, 10);
    ensure!(
        reactor.recover_rest(16, &|| false).await?,
        "nothing is left"
    );
    Ok(())
}
