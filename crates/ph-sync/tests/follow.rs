//! An app of a person takes the erasures of its servers.
use anyhow::Result;
use ph_reactor::{Admission, Reactor, Subject};
use ph_sdk::{Action, Client, DocumentKey, GLOBAL, Propagation};
use ph_sync::{Envelope, Remote, Role, Row, SyncManager};
use ph_wire::{Coordinates, DOCUMENT, MAIN};
use serde_json::json;
use std::{sync::Arc, time::Duration};

const LIMIT: Duration = Duration::from_secs(6);

fn node() -> Result<(Client, SyncManager)> {
    let r = Reactor::memory(ph_examples::registry()?)?;
    Ok((Client::new(r.clone()), SyncManager::new(r)))
}
async fn sprint(server: &Client, drive: &DocumentKey, name: &str) -> Result<DocumentKey> {
    let drive = server.drive(drive);
    let sprint = drive.create(ph_examples::SPRINT, name, None).await?;
    Ok(sprint.key())
}
async fn erase(server: &Client, key: &DocumentKey) -> Result<()> {
    server.delete(key, Propagation::Orphan).await?;
    server.reactor().purge(&key.document_id).await
}
fn goal(text: &str) -> Action {
    Action::new("SET_GOAL", json!({"goal":text}))
}
async fn is_erased(client: &Client, key: &DocumentKey) -> Result<bool> {
    let store = client.reactor().store();
    Ok(store.is_purged(&key.document_id).await?)
}
/// How many operations of the document the store has.
async fn rows(client: &Client, key: &DocumentKey) -> Result<usize> {
    let store = client.reactor().store();
    let rows = store.document(&key.document_id, &key.branch, 0, 256);
    Ok(rows.await?.len())
}

#[tokio::test]
async fn an_erasure_during_an_absence_removes_the_history_and_an_unsent_edit() -> Result<()> {
    let (server, hub) = node()?;
    let (client, sync) = node()?;
    let sync = sync.follow_erasures();
    let peer = hub.peer(Subject::default());
    let drive = server.create_named(ph_examples::DRIVE, "Team").await?.key();
    let gone = sprint(&server, &drive, "Gone").await?;
    let kept = sprint(&server, &drive, "Kept").await?;
    server.apply(&gone, goal("first text")).await?;
    let remote = Remote::drive("team", &drive.document_id);
    sync.sync(&remote, &peer, LIMIT).await?;
    assert!(rows(&client, &gone).await? > 0);

    client.apply(&gone, goal("unsent text")).await?;
    client.apply(&kept, goal("other text")).await?;
    erase(&server, &gone).await?;
    // The app starts again.
    let sync = SyncManager::new(client.reactor().clone()).follow_erasures();
    sync.recover().await?;
    sync.sync(&remote, &peer, LIMIT).await?;

    assert!(is_erased(&client, &gone).await?);
    assert_eq!(rows(&client, &gone).await?, 0);
    assert!(client.read().get(&gone).await?.is_none());
    let stored = serde_json::to_string(&client.reactor().store().export().await?)?;
    assert!(!stored.contains("first text") && !stored.contains("unsent text"));
    assert!(client.apply(&gone, goal("late text")).await.is_err());
    // The edit of the other document arrived.
    let doc = server.read().require(&kept).await?;
    assert_eq!(doc.state[GLOBAL]["goal"], "other text");
    assert!(hub.marker_pending(&gone.document_id).await?.is_empty());
    assert_eq!(sync.sync(&remote, &peer, LIMIT).await?.received, 0);
    Ok(())
}

#[tokio::test]
async fn an_erasure_waits_for_an_edit_in_the_queue() -> Result<()> {
    let (server, hub) = node()?;
    let (client, sync) = node()?;
    let sync = sync.follow_erasures();
    let peer = hub.peer(Subject::default());
    let drive = server.create_named(ph_examples::DRIVE, "Team").await?.key();
    let gone = sprint(&server, &drive, "Gone").await?;
    let remote = Remote::drive("team", &drive.document_id);
    sync.sync(&remote, &peer, LIMIT).await?;

    // Nobody runs this edit yet.
    let edit = vec![goal("queued text")];
    let edit = client.reactor().accept(&gone, edit, Admission::Local);
    drop(edit.await?);
    erase(&server, &gone).await?;
    let error = sync.sync(&remote, &peer, LIMIT).await.unwrap_err();
    assert!(format!("{error:#}").contains("PurgeBusyError"), "{error:#}");
    let state = sync.load(Role::Request, "team").await?;
    assert!(state.dead_letters.is_empty());

    assert_eq!(client.reactor().run(&gone).await?, 1);
    sync.sync(&remote, &peer, LIMIT).await?;
    assert!(is_erased(&client, &gone).await?);
    assert_eq!(rows(&client, &gone).await?, 0);
    Ok(())
}

#[tokio::test]
async fn a_document_that_left_the_drive_goes_after_the_drive_too() -> Result<()> {
    let (server, hub) = node()?;
    let (client, sync) = node()?;
    let sync = sync.follow_erasures();
    let peer = hub.peer(Subject::default());
    let drive = server.create_named(ph_examples::DRIVE, "Team").await?.key();
    let remote = Remote::drive("team", &drive.document_id);
    sync.sync(&remote, &peer, LIMIT).await?;
    let left = sprint(&client, &drive, "Left").await?;
    sync.sync(&remote, &peer, LIMIT).await?;
    let edges = server.read().sources(&left, None).await?;
    assert!(!edges.is_empty());
    for edge in edges {
        let input = json!({"sourceId":edge.source_id,"targetId":edge.target_id,
            "relationshipType":edge.relationship_type});
        let remove = Action::scoped(DOCUMENT, "REMOVE_RELATIONSHIP", input);
        server.apply(&drive, remove).await?;
    }
    sync.sync(&remote, &peer, LIMIT).await?;
    assert!(rows(&client, &left).await? > 0);

    // The erasure of the drive arrives first.
    for key in [&drive, &left] {
        let page = page(&client, &sync, key).await?;
        let receipt = sync.receive(Role::Request, "team", &[page]).await?;
        assert_eq!((receipt.applied, receipt.rejected), (1, 0));
        assert!(is_erased(&client, key).await?);
    }
    Ok(())
}

#[tokio::test]
async fn a_drive_and_its_documents_go_in_any_order() -> Result<()> {
    let (server, hub) = node()?;
    let (client, sync) = node()?;
    let sync = sync.follow_erasures();
    // Each marker has a page of its own.
    let peer = hub.with_page_size(1).peer(Subject::default());
    let drive = server.create_named(ph_examples::DRIVE, "Team").await?.key();
    let mut all = vec![];
    for i in 0..6 {
        all.push(sprint(&server, &drive, &format!("Sprint {i}")).await?);
    }
    all.push(drive.clone());
    let remote = Remote::drive("team", &drive.document_id);
    sync.sync(&remote, &peer, LIMIT).await?;
    for key in &all {
        assert!(rows(&client, key).await? > 0);
    }
    for key in &all {
        erase(&server, key).await?;
    }
    let result = sync.sync(&remote, &peer, LIMIT).await?;
    assert_eq!(result.rejected, 0);
    for key in &all {
        assert!(is_erased(&client, key).await?);
        assert_eq!(rows(&client, key).await?, 0);
    }
    Ok(())
}

/// The page of a server with the marker of a document that `client` has.
async fn page(client: &Client, sync: &SyncManager, key: &DocumentKey) -> Result<Envelope> {
    let history = client.read().operations(key, &Default::default()).await?;
    let model = history[0].context.document_type.clone();
    let (other, _) = node()?;
    other.reactor().ingest("copy", &history).await?;
    erase(&other, key).await?;
    let record = other.reactor().marker(&key.document_id).await?.unwrap();
    let row = Row {
        context: Coordinates {
            document_id: key.document_id.clone(),
            document_type: model,
            scope: DOCUMENT.into(),
            branch: MAIN.into(),
            ordinal: 1000,
        },
        operation: record.marker,
    };
    let state = sync.load(Role::Request, "team").await?;
    let channel = state.transport_id();
    Ok(Envelope::operations(
        channel,
        "page".into(),
        vec![],
        vec![row],
    ))
}

#[tokio::test]
async fn a_server_erases_only_what_it_shares() -> Result<()> {
    let (server, hub) = node()?;
    let (second, other_hub) = node()?;
    let (client, sync) = node()?;
    let sync = sync.follow_erasures();
    let drive = server.create_named(ph_examples::DRIVE, "Team").await?;
    let shared = sprint(&server, &drive.key(), "Shared").await?;
    let other = second.create_named(ph_examples::DRIVE, "Other").await?;
    let theirs = sprint(&second, &other.key(), "Theirs").await?;
    let own = client.create_named(ph_examples::SPRINT, "Own").await?.key();
    let team = Remote::drive("team", &drive.header.id);
    let remote = Remote::drive("other", &other.header.id);
    let peer = other_hub.peer(Subject::default());
    sync.sync(&team, &hub.peer(Subject::default()), LIMIT)
        .await?;
    sync.sync(&remote, &peer, LIMIT).await?;

    for key in [&theirs, &own] {
        let page = page(&client, &sync, key).await?;
        let receipt = sync.receive(Role::Request, "team", &[page]).await?;
        assert_eq!((receipt.applied, receipt.rejected), (0, 1));
        assert!(!is_erased(&client, key).await?);
        assert!(rows(&client, key).await? > 0);
        let state = sync.load(Role::Request, "team").await?;
        let letters = state.dead_letters.into_iter();
        let letters: Vec<_> = letters.map(|l| (l.document_id, l.error_type)).collect();
        assert!(letters.contains(&(key.document_id.clone(), "MARKER_REFUSED".into())));
    }
    let page = page(&client, &sync, &shared).await?;
    let receipt = sync.receive(Role::Request, "team", &[page]).await?;
    assert_eq!((receipt.applied, receipt.rejected), (1, 0));
    assert!(is_erased(&client, &shared).await?);
    // The server of the other document can erase it.
    erase(&second, &theirs).await?;
    sync.sync(&remote, &peer, LIMIT).await?;
    assert!(is_erased(&client, &theirs).await?);
    Ok(())
}

#[tokio::test]
async fn a_host_that_asks_for_accounts_refuses_a_key_without_one() -> Result<()> {
    let (server, hub) = node()?;
    let peer = hub.peer(Subject::default());
    let drive = server.create_named(ph_examples::DRIVE, "Team").await?.key();
    let gone = sprint(&server, &drive, "Gone").await?;
    let trust = |action: &Action| {
        anyhow::ensure!(action.kind != ph_reactor::PURGE_ACTION, "no account");
        Ok(None::<String>)
    };
    let reactor = Reactor::builder(ph_examples::registry()?)
        .trust(Arc::new(trust))
        .build()?;
    let client = Client::new(reactor.clone());
    let sync = SyncManager::new(reactor).follow_erasures();
    let remote = Remote::drive("team", &drive.document_id);
    sync.sync(&remote, &peer, LIMIT).await?;
    erase(&server, &gone).await?;
    assert_eq!(sync.sync(&remote, &peer, LIMIT).await?.rejected, 1);
    assert!(!is_erased(&client, &gone).await?);
    assert!(rows(&client, &gone).await? > 0);
    Ok(())
}

/// Another client of this app sends an erasure to it, as to a server.
#[tokio::test]
async fn a_client_of_the_app_erases_nothing() -> Result<()> {
    let (app, sync) = node()?;
    let (guest, other) = node()?;
    let peer = sync.follow_erasures().peer(Subject::default());
    let other = other.follow_erasures();
    let drive = app.create_named(ph_examples::DRIVE, "Team").await?.key();
    let kept = sprint(&app, &drive, "Kept").await?;
    let remote = Remote::drive("app", &drive.document_id);
    other.sync(&remote, &peer, LIMIT).await?;
    erase(&guest, &kept).await?;
    other.sync(&remote, &peer, LIMIT).await?;
    assert!(is_erased(&guest, &kept).await?);
    assert!(!is_erased(&app, &kept).await?);
    assert!(app.read().get(&kept).await?.is_some());
    Ok(())
}
