//! What a change costs with many subscribers.
use anyhow::{Context, Result};
use futures::StreamExt;
use ph_sdk::{
    Action, Admission, CancellationToken, Change, ChangeFeed, ChangeSearch, Client, DocumentChange,
    DocumentKey, GLOBAL, Reactor, Relationship, Update,
    system_models::{self, document_drive},
};
use ph_store::MemoryStore;
use serde_json::json;
use std::sync::{Arc, atomic::Ordering::SeqCst};

use crate::{closed::close, idle::idle, watched};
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

fn registry() -> Result<ph_sdk::Registry> {
    let mut registry = ph_examples::registry()?;
    registry.register_all([system_models::drive()?, document_drive::model()?])?;
    Ok(registry)
}
/// Every change until the one of this document.
async fn until(feed: &mut ChangeFeed, last: &DocumentKey) -> Result<Vec<DocumentChange>> {
    let mut changes = vec![];
    loop {
        let change = feed.next().await.context("the feed ended")??;
        if change.documents.iter().any(|doc| doc.key() == *last) {
            return Ok(changes);
        }
        changes.push(change);
    }
}

#[tokio::test]
async fn a_new_file_costs_a_subscriber_the_same_in_a_large_drive() -> Result<()> {
    for kind in [ph_examples::DRIVE, system_models::DRIVE, document_drive::ID] {
        let mut reads = vec![];
        for files in [2, 40] {
            let store = Watched::new(Arc::new(MemoryStore::default()));
            let client = Client::new(Reactor::builder(registry()?).store(store.clone()).build()?);
            let drive = client.create_named(kind, "Hub").await?.key();
            let last = client.create_named("lab/sprint", "Last").await?.key();
            let hub = client.drive(&drive);
            for file in 0..files {
                hub.create("lab/sprint", &format!("File {file}"), None)
                    .await?;
            }
            let mut feed = client.changes(ChangeSearch::default());
            hub.create("lab/sprint", "New", None).await?;
            client.rename(&drive, "Renamed").await?;
            client.rename(&last, "Last one").await?;
            idle(client.reactor()).await;
            store.take_reads();
            store.take();
            let changes = until(&mut feed, &last).await?;
            // The questions and the records in their answers.
            reads.push((store.take_reads(), store.take().read, changes.len()));
        }
        assert_eq!(reads[0], reads[1], "{kind}");
    }
    Ok(())
}

/// Packages and GraphQL get the complete document, without a word about its
/// relationships.
#[tokio::test]
async fn a_change_has_the_same_document_as_a_read() -> Result<()> {
    for kind in [ph_examples::DRIVE, system_models::DRIVE, document_drive::ID] {
        let client = Client::new(Reactor::memory(registry()?)?);
        let drive = client.create_named(kind, "Hub").await?.key();
        let last = client.create_named("lab/sprint", "Last").await?.key();
        let mut feed = client.changes(ChangeSearch::default());
        let file = client
            .drive(&drive)
            .create("lab/sprint", "New", None)
            .await?;
        client.rename(&drive, "Renamed").await?;
        client.rename(&last, "Last one").await?;
        let changes = until(&mut feed, &last).await?;
        let mut seen = std::collections::BTreeSet::new();
        for change in &changes {
            for document in &change.documents {
                let complete = client.read().require(&document.key()).await?;
                let mut expected = change.clone();
                expected.documents = vec![complete];
                assert_eq!(
                    change.as_ph_event().to_string(),
                    expected.as_ph_event().to_string()
                );
                seen.insert(document.key());
            }
        }
        assert_eq!(seen, [drive, file.key()].into());
        let added = changes.iter().filter(|c| c.kind == Change::ChildAdded);
        let added: Vec<_> = added.filter_map(|c| c.context.as_ref()).collect();
        assert_eq!(added.len(), 1);
        assert_eq!(added[0].child_id, file.header.id);
    }
    Ok(())
}

/// A peer can send a document whose ID is the slug of another one here. Nobody
/// can look for this ID, but it must not end the feed of everybody.
#[tokio::test]
async fn an_id_that_is_also_a_slug_ends_no_feed() -> Result<()> {
    let peer = Client::new(Reactor::memory(ph_examples::registry()?)?);
    let client = Client::new(Reactor::memory(ph_examples::registry()?)?);
    let key = peer.create_named("lab/sprint", "Plan").await?.key();
    let other = client.create_named("lab/sprint", "Other").await?.key();
    let slug = Action::scoped("header", "SET_SLUG", json!({"slug":key.document_id}));
    client.apply(&other, slug).await?;
    let mut feed = client.changes(ChangeSearch::default());

    let history = peer.reactor().history(&key).await?;
    let mut operations: Vec<_> = history.streams.into_values().flatten().collect();
    operations.sort_by_key(|row| (row.action.kind != "CREATE_DOCUMENT", row.index));
    let actions = operations.into_iter().map(|row| row.action).collect();
    let from = Admission::Peer {
        channel: "peer".into(),
        document_type: "lab/sprint".into(),
    };
    let job = client.reactor().submit_as(&key, actions, from).await?;
    job.readable().await?.ensure_applied()?;
    assert!(client.reactor().resolve(&key).await.is_err());
    assert!(until(&mut feed, &key).await?.is_empty());
    client.rename(&other, "Renamed").await?;
    until(&mut feed, &other).await?;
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

    let mut changes = client.changes(ChangeSearch {
        relationships: true,
        ..ChangeSearch::default()
    });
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
        let complete = client.read().get(&document.key()).await?;
        let complete = complete.context("the document is gone")?;
        let seen = complete.relationships.iter();
        let seen = seen.filter(|edge| edge.target_id != guarded.header.id);
        assert!(edges.iter().eq(seen));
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
