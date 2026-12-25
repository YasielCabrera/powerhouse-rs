//! What a writer does after the connection to its store breaks.
#[path = "common/outage.rs"]
mod outage;
use anyhow::Result;
use outage::{Outage, WRITER};
use ph_runtime::{Builder, Config, Runtime, Writer};
use ph_sdk::{Action, Admission};
use ph_store::{Commit, Store, StoreError};
use serde_json::json;
use std::{
    sync::{Arc, atomic::Ordering::SeqCst},
    time::Duration,
};
use tokio::time::{sleep, timeout};

const LIMIT: Duration = Duration::from_secs(20);

async fn open(store: &Arc<Outage>) -> Result<Runtime> {
    open_for(store, 1000).await
}
async fn open_for(store: &Arc<Outage>, lease_ms: u64) -> Result<Runtime> {
    let mut config = Config::in_memory();
    config.lease_ms = lease_ms;
    Builder::new(config).store(store.clone()).open().await
}
async fn put(node: &Runtime, value: &str) -> ph_store::Result<()> {
    let mut batch = Commit::default();
    batch.put("test", "value", json!(value));
    node.store().commit(batch).await.map(|_| ())
}
async fn until(what: &str, mut done: impl FnMut() -> bool) {
    let wait = async {
        while !done() {
            sleep(Duration::from_millis(5)).await;
        }
    };
    timeout(LIMIT, wait).await.expect(what);
}
async fn stored(store: &Outage) -> serde_json::Value {
    let record = store.inner.get("test", "value").await.unwrap();
    record.value.unwrap_or_default()
}

#[tokio::test]
async fn a_writer_continues_after_an_outage_that_is_longer_than_its_lease() -> Result<()> {
    let store = Outage::new();
    let node = open(&store).await?;
    let regained = node.regained();
    put(&node, "before").await?;
    let before = store.stored().await;

    store.down.store(true, SeqCst);
    until("the lease ends", || !node.store().writable()).await;
    // A write is refused here, and does not wait for the database.
    let refused = timeout(Duration::from_millis(500), put(&node, "during")).await?;
    assert!(matches!(refused, Err(StoreError::LeaseLost(_))));
    assert!(!node.lost().is_cancelled());
    let writer = node.writer();
    until("the outage is known", || {
        *writer.borrow() == Writer::Waiting
    })
    .await;

    store.down.store(false, SeqCst);
    until("the lease comes back", || node.store().writable()).await;
    until("the end is known", || *writer.borrow() == Writer::Ready).await;
    assert!(regained.has_changed()?);
    put(&node, "after").await?;
    assert_eq!(stored(&store).await, "after");
    let after = store.stored().await;
    assert_eq!(after.owner, before.owner);
    assert!(after.fence > before.fence);
    let sprint = node.client.create_named(ph_examples::SPRINT, "Team").await;
    assert_eq!(sprint?.header.name, "Team");
    node.close().await?;
    Ok(())
}

#[tokio::test]
async fn a_renewal_waits_for_a_commit_on_its_way() -> Result<()> {
    let store = Outage::new();
    // The first renewal is due after one second.
    let node = open_for(&store, 3000).await?;
    let first = store.stored().await.fence;
    store.delay.store(1500, SeqCst);
    let mut batch = Commit::default();
    batch.put("slow", "value", json!(1));
    node.store().commit(batch).await?;
    let mut fence = first;
    while fence == first {
        sleep(Duration::from_millis(20)).await;
        fence = timeout(LIMIT, store.stored()).await?.fence;
    }
    assert!(node.store().writable());
    node.close().await?;
    Ok(())
}

/// Lose the store, let another process write, and return.
async fn replaced(release: bool) -> Result<()> {
    let store = Outage::new();
    let node = open(&store).await?;
    store.down.store(true, SeqCst);
    let other = timeout(LIMIT, store.take("another process", 60_000)).await?;
    let mut batch = Commit::default();
    batch.fence(&other).put("test", "value", json!("other"));
    store.inner.commit(batch).await?;
    if release {
        store.inner.release_lease(&other).await?;
    }
    store.down.store(false, SeqCst);
    until("the writer stops", || node.lost().is_cancelled()).await;
    assert_eq!(*node.writer().borrow(), Writer::Taken);
    assert!(!node.store().writable());
    let sent = store.commits.load(SeqCst);
    assert!(matches!(
        put(&node, "late").await,
        Err(StoreError::LeaseLost(_))
    ));
    assert!(node.close().await.is_err());
    assert_eq!(
        store.commits.load(SeqCst),
        sent,
        "nothing reached the store"
    );
    assert_eq!(stored(&store).await, "other");
    let now = store.inner.lease(WRITER).await?;
    // The first writer leaves the lease of the second one alone.
    assert_eq!(
        now.map(|lease| lease.fence),
        (!release).then_some(other.fence)
    );
    Ok(())
}

#[tokio::test]
async fn a_writer_never_writes_again_after_another_process_took_the_lease() -> Result<()> {
    replaced(false).await
}

#[tokio::test]
async fn a_writer_never_writes_again_after_another_process_wrote_and_left() -> Result<()> {
    replaced(true).await
}

#[tokio::test]
async fn a_store_that_needs_a_new_start_ends_the_writer() -> Result<()> {
    let store = Outage::new();
    let node = open(&store).await?;
    assert_eq!(*node.writer().borrow(), Writer::Ready);
    store.broken.store(true, SeqCst);
    store.down.store(true, SeqCst);
    until("the writer stops", || node.lost().is_cancelled()).await;
    assert_eq!(*node.writer().borrow(), Writer::Broken);
    Ok(())
}

#[tokio::test]
async fn a_renewal_without_an_answer_keeps_the_lease() -> Result<()> {
    let store = Outage::new();
    let node = open(&store).await?;
    let first = store.stored().await.fence;
    // The database gets the renewal, and its fence replaces the known one.
    store.lose("$ph/lease");
    until("the renewal", || store.is_silent(None)).await;
    assert!(store.stored().await.fence > first);
    let mut regained = node.regained();
    timeout(LIMIT, regained.changed()).await??;
    assert!(!node.lost().is_cancelled());
    until("the lease", || node.store().writable()).await;
    put(&node, "after").await?;
    assert_eq!(stored(&store).await, "after");
    node.close().await?;
    Ok(())
}

#[tokio::test]
async fn an_accepted_write_runs_after_an_outage_between_two_renewals() -> Result<()> {
    let store = Outage::new();
    let node = open(&store).await?;
    let sprint = node
        .client
        .create_named(ph_examples::SPRINT, "Team")
        .await?;
    let action = Action::new("SET_GOAL", json!({"goal": "later"}));
    let reactor = node.reactor();
    let key = sprint.key();
    let job = reactor.accept(&key, vec![action], Admission::Local).await?;
    // Only this write notices the outage, and it stays without an answer.
    store.lose("test");
    let error = put(&node, "uncertain").await.unwrap_err();
    assert!(matches!(error, StoreError::Backend(_)), "{error}");
    // Nobody asks for the accepted job, and the server does not restart.
    let done = async {
        loop {
            let document = node.client.read().require(&key).await.unwrap();
            if document.state["global"]["goal"] == "later" {
                return;
            }
            sleep(Duration::from_millis(20)).await;
        }
    };
    timeout(LIMIT, done).await?;
    assert_eq!(node.reactor().handle(&job.id).await?.key, key);
    assert!(!node.lost().is_cancelled());
    node.close().await?;
    Ok(())
}
