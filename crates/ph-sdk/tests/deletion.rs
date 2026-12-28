use crate::watched::{Pause, Watched};
use anyhow::Result;
use futures::StreamExt;
use ph_sdk::{
    Action, Change, ChangeSearch, Client, Creation, DocumentKey, GLOBAL, Grant, Principal,
    Propagation, Reactor, Relationship, Subject, deletion_plan, document_changes,
};
use ph_store::{MemoryStore, Store};
use serde_json::json;
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering::SeqCst},
    },
    time::Duration,
};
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

const INCOMING: &str = "reactor.link-incoming";

async fn watched_drive(files: usize) -> Result<(Arc<Watched>, Client, DocumentKey)> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let reactor = Reactor::builder(ph_examples::registry()?)
        .store(store.clone())
        .build()?;
    let c = Client::new(reactor);
    let root = doc(&c, "Project").await?;
    for n in 0..files {
        let file = doc(&c, &format!("File {n}")).await?;
        link(&c, &root, &file, "child").await?;
    }
    Ok((store, c, root))
}

#[tokio::test]
async fn a_large_deletion_does_not_wait_for_a_pause_of_the_server() -> Result<()> {
    const FILES: usize = 200;
    let (store, c, root) = watched_drive(FILES).await?;
    let busy = doc(&c, "Busy").await?;
    let roots = std::slice::from_ref(&root);
    let mut reads = vec![];
    store.take_namespaces();
    c.read()
        .deletion_targets(roots, Propagation::Cascade)
        .await?;
    reads.push(store.take_namespaces()[INCOMING]);

    let stop = Arc::new(AtomicBool::new(false));
    let edits = tokio::spawn({
        let (c, stop) = (c.clone(), stop.clone());
        async move {
            let mut edits = 0;
            while !stop.load(SeqCst) {
                let goal = Action::new("SET_GOAL", json!({"goal":edits.to_string()}));
                c.execute(&busy, vec![goal])
                    .await?
                    .readable()
                    .await?
                    .ensure_applied()?;
                edits += 1;
            }
            anyhow::Ok(edits)
        }
    });
    let head = store.head().await?;
    let view = c.read();
    let targets = view.deletion_targets(roots, Propagation::Cascade);
    assert_eq!(targets.await?.len(), FILES + 1);
    assert!(store.head().await? > head, "nobody edited meanwhile");
    reads.push(store.take_namespaces()[INCOMING]);
    assert_eq!(reads[0], reads[1]);

    c.delete(&root, Propagation::Cascade).await?;
    stop.store(true, SeqCst);
    assert!(edits.await?? > 0);
    let left = c.read().find(&Default::default()).await?;
    assert_eq!(left.len(), 1);
    Ok(())
}

#[tokio::test]
async fn a_document_that_gets_another_parent_meanwhile_stays() -> Result<()> {
    let (store, c, root) = watched_drive(2).await?;
    let other = doc(&c, "Other owner").await?;
    let children = c.read().edges(&root, false, None).await?;
    let pause = Pause {
        namespace: INCOMING,
        read: Arc::default(),
        resume: Arc::default(),
    };
    *store.pause.lock().unwrap() = Some(pause.clone());
    let view = c.read();
    let targets = tokio::spawn({
        let root = root.clone();
        async move { view.deletion_targets(&[root], Propagation::Cascade).await }
    });
    pause.read.notified().await;
    for child in &children {
        let child = DocumentKey::main(&child.target_id);
        link(&c, &other, &child, "child").await?;
    }
    pause.resume.notify_one();
    let targets = targets.await??;
    let targets: Vec<_> = targets.iter().map(|target| &target.key).collect();
    assert_eq!(targets, [&root]);
    Ok(())
}

#[tokio::test]
async fn a_document_that_moves_inside_the_deletion_goes_too() -> Result<()> {
    let (store, c, root) = watched_drive(2).await?;
    let children = c.read().edges(&root, false, None).await?;
    let children = children
        .iter()
        .map(|edge| DocumentKey::main(&edge.target_id));
    let mut children: Vec<_> = children.collect();
    children.sort();
    let [first, second] = children.try_into().unwrap();
    let (stays, moves) = (doc(&c, "Stays").await?, doc(&c, "Moves").await?);
    link(&c, &first, &stays, "child").await?;
    link(&c, &second, &moves, "child").await?;
    let stop = async |namespace, from: Option<Pause>| {
        let pause = Pause {
            namespace,
            read: Arc::default(),
            resume: Arc::default(),
        };
        *store.pause.lock().unwrap() = Some(pause.clone());
        if let Some(from) = from {
            from.resume.notify_one();
            pause.read.notified().await;
        }
        pause
    };
    // First until the children of the root are known, then until the ones of
    // the first child are.
    let known = stop(INCOMING, None).await;
    let view = c.read();
    let targets = tokio::spawn({
        let root = root.clone();
        async move { view.deletion_targets(&[root], Propagation::Cascade).await }
    });
    known.read.notified().await;
    let known = stop("reactor.link", Some(known)).await;
    let edge = ph_sdk::Relationship::new(&second, &moves.document_id, "child");
    c.move_link(&edge, &first).await?;
    known.resume.notify_one();
    let targets = targets.await??;
    let targets: std::collections::BTreeSet<_> = targets.iter().map(|t| &t.key).collect();
    assert_eq!(targets, [&root, &first, &second, &stays, &moves].into());
    Ok(())
}
