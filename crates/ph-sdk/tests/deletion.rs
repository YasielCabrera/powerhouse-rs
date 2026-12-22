use anyhow::Result;
use futures::StreamExt;
use ph_sdk::{
    Action, Change, ChangeSearch, Client, Creation, DocumentKey, GLOBAL, Grant, Principal,
    Propagation, Reactor, Relationship, Subject, deletion_plan, document_changes,
};
use serde_json::json;
use std::time::Duration;
use tokio::time::timeout;

fn client() -> Result<Client> {
    Ok(Client::new(Reactor::memory(ph_examples::registry()?)?))
}

async fn doc(c: &Client, name: &str) -> Result<DocumentKey> {
    Ok(c.create_named("lab/sprint", name).await?.key())
}

async fn link(c: &Client, from: &DocumentKey, to: &DocumentKey, kind: &str) -> Result<()> {
    c.link(&Relationship::new(from, &to.document_id, kind))
        .await?;
    Ok(())
}

#[tokio::test]
async fn cascade_expands_diamonds_but_protects_shared_children_and_placements() -> Result<()> {
    let c = client()?;
    let root = doc(&c, "Project").await?;
    let left = doc(&c, "Left").await?;
    let right = doc(&c, "Right").await?;
    let both = doc(&c, "Joined").await?;
    let shared = doc(&c, "Shared").await?;
    let foreign = doc(&c, "Other owner").await?;
    let file = doc(&c, "Visible in the drive").await?;
    for (parent, child, kind) in [
        (&root, &left, "child"),
        (&root, &right, "child"),
        (&right, &both, "child"),
        (&left, &both, "child"),
        (&root, &shared, "child"),
        (&foreign, &shared, "references"),
        (&root, &file, "drive/child"),
    ] {
        link(&c, parent, child, kind).await?;
    }
    let hidden = foreign.document_id.clone();
    let restricted = c.read().with_permissions(move |_, id| id != hidden);
    let roots = std::slice::from_ref(&root);
    let targets = restricted
        .deletion_targets(roots, Propagation::Cascade)
        .await?;
    assert_eq!(targets.len(), 4);
    assert!(targets.iter().all(|t| t.key != shared && t.key != file));
    assert_eq!(
        restricted
            .deletion_targets(roots, Propagation::CascadeFiles)
            .await?
            .len(),
        5
    );
    let inaccessible = deletion_plan(
        &restricted,
        std::slice::from_ref(&shared),
        Propagation::Orphan,
        false,
    )
    .await;
    assert!(
        !inaccessible
            .unwrap_err()
            .to_string()
            .contains(&foreign.document_id)
    );
    assert_eq!(
        timeout(
            Duration::from_secs(5),
            c.delete(&root, Propagation::Cascade)
        )
        .await??,
        4
    );
    for key in [&root, &left, &right, &both] {
        assert!(c.read().get(key).await?.is_none());
    }
    for key in [&foreign, &shared, &file] {
        assert!(c.read().get(key).await?.is_some());
    }
    Ok(())
}

#[tokio::test]
async fn delete_precedes_incoming_cleanup_and_local_purge_cannot_delete_twice() -> Result<()> {
    let c = client()?;
    let parent = doc(&c, "Origin").await?;
    let child = doc(&c, "Linked").await?;
    link(&c, &parent, &child, "references").await?;
    let mut events = c.changes(ChangeSearch::default());
    c.delete(&child, Propagation::Orphan).await?;
    async fn change(feed: &mut ph_sdk::ChangeFeed) -> Result<ph_sdk::DocumentChange> {
        timeout(Duration::from_secs(3), feed.next())
            .await?
            .expect("open change stream")
    }
    let event = change(&mut events).await?;
    assert_eq!(
        event.as_ph_event(),
        json!({"type":"deleted","documents":[],"context":{"childId":child.document_id}})
    );
    let event = change(&mut events).await?;
    assert_eq!(
        event.as_ph_event(),
        json!({"type":"child_removed","documents":[],"context":{"parentId":parent.document_id,"childId":child.document_id}})
    );
    assert!(c.read().require(&parent).await?.relationships.is_empty());
    c.reactor().purge(&child.document_id).await?;
    c.apply(
        &parent,
        Action::new("SET_GOAL", json!({"goal":"after purge"})),
    )
    .await?;
    assert_eq!(change(&mut events).await?.kind, Change::Updated);
    Ok(())
}

#[tokio::test]
async fn events_recheck_access_after_enqueue_and_gate_both_ends_of_an_edge() -> Result<()> {
    let c = client()?;
    let public = doc(&c, "Visible").await?;
    let child = c
        .create_protected("lab/sprint", Creation::default())
        .await?
        .document()
        .await?
        .key();
    let viewed = c.as_subject(Subject {
        address: Some("0xabc".into()),
        key: None,
    });
    let sharing = c.sharing(&child);
    sharing
        .set(Grant::read(
            "view",
            Principal::Address("0xabc".into()),
            GLOBAL,
        ))
        .await?;
    let mut events = document_changes(viewed, ChangeSearch::default());
    c.apply(&child, Action::new("SET_GOAL", json!({"goal":"internal"})))
        .await?;
    sharing.remove("view").await?;
    link(&c, &public, &child, "child").await?;
    c.apply(&public, Action::new("SET_GOAL", json!({"goal":"public"})))
        .await?;
    let event = timeout(Duration::from_secs(3), events.next())
        .await?
        .unwrap()?;
    assert_eq!(event.kind, Change::Updated);
    assert_eq!(event.documents[0].key(), public);
    assert!(event.documents[0].relationships.is_empty());
    assert!(!event.as_ph_event().to_string().contains(&child.document_id));
    Ok(())
}

#[tokio::test]
async fn refusing_a_single_source_cancels_the_entire_plan_before_admission() -> Result<()> {
    let c = client()?;
    let parent = doc(&c, "Locked").await?;
    let child = doc(&c, "File").await?;
    link(&c, &parent, &child, "child").await?;
    let hidden = parent.document_id.clone();
    let view = c.read().with_permissions(move |_, id| id != hidden);
    assert!(
        deletion_plan(
            &view,
            std::slice::from_ref(&child),
            Propagation::Orphan,
            false
        )
        .await
        .is_err()
    );
    assert!(c.read().get(&child).await?.is_some());
    assert_eq!(c.read().require(&parent).await?.relationships.len(), 1);
    Ok(())
}
