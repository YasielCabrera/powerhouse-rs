//! What a change costs with many subscribers.
use anyhow::{Context, Result};
use futures::StreamExt;
use ph_sdk::{Action, ChangeSearch, Client, GLOBAL, Reactor};
use ph_store::MemoryStore;
use serde_json::json;
use std::sync::{Arc, atomic::Ordering::SeqCst};

#[path = "../../ph-store/tests/common/watched.rs"]
mod watched;
use watched::Watched;

#[tokio::test]
async fn subscribers_of_the_same_change_share_its_reads() -> Result<()> {
    let mut reads = vec![];
    for subscribers in [2, 100] {
        let store = Watched::new(Arc::new(MemoryStore::default()));
        let reactor = Reactor::builder(ph_examples::registry()?);
        let client = Client::new(reactor.store(store.clone()).build()?);
        let key = client.create_named("lab/sprint", "Plan").await?.key();
        let mut feeds: Vec<_> = (0..subscribers)
            .map(|_| client.changes(ChangeSearch::default()))
            .collect();
        let edit = Action::new("SET_GOAL", json!({"goal":"Ship"}));
        client.apply(&key, edit).await?;
        store.take();
        store.slow.store(true, SeqCst);
        let all = futures::future::join_all(feeds.iter_mut().map(|feed| feed.next())).await;
        for change in all {
            let change = change.context("the feed ended")??;
            assert_eq!(change.documents[0].state[GLOBAL]["goal"], "Ship");
        }
        reads.push(store.take().read);
    }
    assert!(reads[1] <= 2 * reads[0], "{reads:?}");
    Ok(())
}

#[tokio::test]
async fn a_subscriber_that_falls_behind_learns_that_it_missed_changes() -> Result<()> {
    let client = Client::new(Reactor::memory(ph_examples::registry()?)?);
    let key = client.create_named("lab/sprint", "Plan").await?.key();
    let mut feed = client.changes(ChangeSearch::default());
    // More events than the Reactor keeps for a subscriber.
    for edit in 0..1100 {
        let edit = Action::new("SET_GOAL", json!({"goal":edit.to_string()}));
        client.apply(&key, edit).await?;
    }
    let error = feed.next().await.context("the feed ended")?.unwrap_err();
    assert!(
        ph_wire::Fault::SUBSCRIPTION_LAGGED.caused(&error),
        "{error}"
    );
    assert!(feed.next().await.is_none());
    Ok(())
}
