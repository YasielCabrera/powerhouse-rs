//! What a change costs with many subscribers.
use anyhow::{Context, Result};
use futures::StreamExt;
use ph_sdk::{
    Action, CancellationToken, ChangeSearch, Client, GLOBAL, Reactor, Relationship, Update,
};
use ph_store::MemoryStore;
use serde_json::json;
use std::sync::{Arc, atomic::Ordering::SeqCst};

use crate::{closed::close, watched};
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

#[tokio::test]
async fn the_changes_below_a_parent_are_those_of_its_children() -> Result<()> {
    let client = Client::new(Reactor::memory(ph_examples::registry()?)?);
    let parent = client.create_named("lab/sprint", "Parent").await?.key();
    let mentioned = client.create_named("lab/sprint", "Mentioned").await?.key();
    let child = client.create_named("lab/sprint", "Child").await?.key();
    for (target, kind) in [(&mentioned, "reference"), (&child, "child")] {
        let edge = Relationship::new(&parent, &target.document_id, kind);
        client.link(&edge).await?;
    }
    let mut feed = client.changes(ChangeSearch {
        parent_id: Some(parent.document_id.clone()),
        ..ChangeSearch::default()
    });
    for key in [&mentioned, &child] {
        let edit = Action::new("SET_GOAL", json!({"goal":"Ship"}));
        client.apply(key, edit).await?;
    }
    let change = feed.next().await.context("the feed ended")??;
    assert_eq!(change.documents[0].key(), child);
    Ok(())
}

/// A drive names all of its documents at each change.
#[tokio::test]
async fn a_closed_group_does_not_end_a_subscription() -> Result<()> {
    let mut registry = ph_examples::registry()?;
    registry.register(ph_sdk::system_models::group()?)?;
    let client = Client::new(Reactor::memory(registry)?);
    let drive = client.create_named(ph_examples::DRIVE, "Hub").await?.key();
    let files = client.drive(&drive);
    let guarded = files.create(ph_examples::SPRINT, "Guarded", None).await?;
    let group = client.create_named(ph_sdk::system_models::GROUP, "Team");
    let group = group.await?.key();
    let member = Action::new("ADD_MEMBER", json!({"address":"0xmember"}));
    client.apply(&group, member).await?;
    let grant = |id: &str, principal: serde_json::Value| {
        json!({"id":id,"effect":"allow","description":"","principal":principal,
            "capability":{"can":"read"}})
    };
    let grants = [
        grant("team", json!({"group":group.document_id})),
        grant("all", json!({"anyone":true})),
    ];
    let init = json!({"version":1,"grants":grants});
    let init = Action::scoped(ph_sdk::AUTH, "INITIALIZE_AUTH", init);
    client.apply(&guarded.key(), init).await?;
    let reactor = client.reactor();
    reactor.refresh_groups().await?;
    let store = reactor.store().as_ref();
    close(store, &group.document_id, &group.storage_key()).await?;

    let mut changes = client.changes(ChangeSearch::default());
    let mut updates = client.watch(None, CancellationToken::new());
    let free = files.create(ph_examples::SPRINT, "Free", None).await?;
    // An event about the closed document itself, too.
    let link = Relationship::new(&free.key(), &guarded.header.id, "related");
    client.link(&link).await?;
    client.apply(&drive, rename("Drive")).await?;
    let mut last = None;
    while last.as_ref().is_none_or(|name| name != "Drive") {
        let change = changes.next().await.context("the feed ended")??;
        let Some(document) = change.documents.into_iter().next() else {
            continue;
        };
        let edges = &document.relationships;
        assert!(edges.iter().all(|edge| edge.target_id != guarded.header.id));
        last = Some(document.header.name);
    }
    loop {
        let update = updates.next().await.context("the feed ended")??;
        if let Update::Changed { document, .. } = update {
            assert_ne!(document.header.id, guarded.header.id);
            if document.header.name == "Drive" {
                return Ok(());
            }
        }
    }
}
fn rename(name: &str) -> Action {
    Action::new("SET_NAME", json!({ "name": name }))
}
