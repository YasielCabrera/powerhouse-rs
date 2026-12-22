//! A server restarts with other features, an older copy of its data or a new
//! store. Its clients continue without help.
use anyhow::Result;
use ph_sdk::{Action, Client, DocumentKey, GLOBAL, Reactor, Subject};
use ph_sync::{LocalPeer, Manifest, Remote, Role, SyncManager, Touch, Transport};
use serde_json::json;
use std::time::Duration;

const TIME: Duration = Duration::from_secs(10);

fn app() -> Result<(Client, SyncManager)> {
    let reactor = Reactor::memory(ph_examples::registry()?)?;
    Ok((reactor.clone().into(), SyncManager::new(reactor)))
}
fn peer(server: &SyncManager) -> LocalPeer {
    server.peer(Subject::default())
}
async fn wait_for_next_start() {
    tokio::time::sleep(Duration::from_millis(3)).await;
}
async fn goal(client: &Client, key: &DocumentKey, goal: &str) -> Result<()> {
    let action = Action::new("SET_GOAL", json!({ "goal": goal }));
    client.apply(key, action).await?;
    Ok(())
}
async fn current(client: &Client, key: &DocumentKey) -> Result<String> {
    let doc = client.read().require(key).await?;
    Ok(doc.state[GLOBAL]["goal"].as_str().unwrap_or("").into())
}
async fn sprint(host: &Client) -> Result<(DocumentKey, DocumentKey)> {
    let drive = host.create_named(ph_examples::DRIVE, "Hub").await?.key();
    let hub = host.drive(&drive);
    let sprint = hub.create(ph_examples::SPRINT, "Sprint", None).await?.key();
    Ok((drive, sprint))
}

#[tokio::test]
async fn a_restart_without_a_feature_keeps_its_peers() -> Result<()> {
    let (host, server) = app()?;
    let (drive, key) = sprint(&host).await?;
    let authority = host.reactor().identity().did().to_owned();
    let server = server.with_purge_authorities([authority])?;
    let (client, sync) = app()?;
    let remote = Remote::drive("laptop", &drive.document_id);
    sync.sync(&remote, &peer(&server), TIME).await?;

    wait_for_next_start().await;
    let restarted = SyncManager::new(host.reactor().clone());
    goal(&host, &key, "after the restart").await?;
    let exchange = sync.sync(&remote, &peer(&restarted), TIME).await?;
    assert_eq!(exchange.applied, 1);
    assert_eq!(current(&client, &key).await?, "after the restart");
    goal(&client, &key, "answered").await?;
    sync.sync(&remote, &peer(&restarted), TIME).await?;
    assert_eq!(current(&host, &key).await?, "answered");
    let held = sync.load(Role::Request, "laptop").await?.peer.unwrap();
    assert!(!held.supports("document-purge", 1));
    Ok(())
}

#[tokio::test]
async fn an_older_manifest_is_ignored_and_the_peers_still_sync() -> Result<()> {
    let (host, server) = app()?;
    let (drive, key) = sprint(&host).await?;
    let (client, sync) = app()?;
    let remote = Remote::drive("laptop", &drive.document_id);
    sync.sync(&remote, &peer(&server), TIME).await?;
    let held = sync.load(Role::Request, "laptop").await?.peer;

    // The clock of the next server is behind.
    let older = Manifest::new(5, held.as_ref().unwrap().app_key.clone());
    sync.set_peer_manifest(Role::Request, "laptop", Some(older.clone()))
        .await?;
    assert_eq!(sync.load(Role::Request, "laptop").await?.peer, held);
    let behind = SyncManager::new(host.reactor().clone()).with_manifest(older)?;
    goal(&host, &key, "from the server").await?;
    sync.sync(&remote, &peer(&behind), TIME).await?;
    assert_eq!(current(&client, &key).await?, "from the server");
    goal(&client, &key, "from the client").await?;
    sync.sync(&remote, &peer(&behind), TIME).await?;
    assert_eq!(current(&host, &key).await?, "from the client");
    Ok(())
}

#[tokio::test]
async fn a_push_that_crosses_a_restart_is_accepted() -> Result<()> {
    let (host, server) = app()?;
    let (drive, key) = sprint(&host).await?;
    let (client, sync) = app()?;
    let remote = Remote::drive("laptop", &drive.document_id);
    sync.sync(&remote, &peer(&server), TIME).await?;
    goal(&client, &key, "sent early").await?;
    let rows = client.read().operations(&key, &Default::default()).await?;
    let mut row = rows.last().unwrap().clone();
    row.context.ordinal = 1;
    let page = ph_sync::Envelope::operations("laptop", "a".into(), vec![], vec![row]);

    wait_for_next_start().await;
    let restarted = SyncManager::new(host.reactor().clone());
    let revision = server.manifest().revision.clone();
    assert_ne!(revision, restarted.manifest().revision);
    // A TypeScript client gives up such operations if they are refused.
    assert!(peer(&restarted).push(vec![page], Some(revision)).await?);
    assert_eq!(current(&host, &key).await?, "sent early");
    Ok(())
}

#[tokio::test]
async fn a_new_registration_with_an_older_manifest_is_no_error() -> Result<()> {
    let (host, server) = app()?;
    let (drive, _) = sprint(&host).await?;
    let mut input = Touch {
        id: "m".into(),
        name: "m".into(),
        collection_id: format!("drive.main.{}", drive.document_id),
        filter: ph_sync::Filter::all("main"),
        since_timestamp_utc_ms: "0".into(),
        manifest: Some(Manifest::new(9, None)),
    };
    let user = Subject::default();
    server.touch(&user, input.clone()).await?;
    input.manifest = Some(Manifest::new(8, None));
    assert!(server.touch(&user, input).await?.success);
    let held = server.load(Role::Serve, "m").await?.peer.unwrap();
    assert_eq!(held.sequence, 9);
    Ok(())
}

#[tokio::test]
async fn a_client_whose_clock_went_back_still_syncs_both_ways() -> Result<()> {
    let (host, server) = app()?;
    let (drive, key) = sprint(&host).await?;
    let (client, sync) = app()?;
    let app_key = sync.manifest().app_key.clone();
    let later = sync.manifest().sequence + 7_200_000;
    let ahead = sync
        .clone()
        .with_manifest(Manifest::new(later, app_key.clone()))?;
    let remote = Remote::drive("laptop", &drive.document_id);
    ahead.sync(&remote, &peer(&server), TIME).await?;

    goal(&host, &key, "from the server").await?;
    // A TypeScript client polls once, with the revision that it announced.
    let input = Touch {
        id: "laptop".into(),
        name: "laptop".into(),
        collection_id: remote.collection_id.clone(),
        filter: remote.filter.clone(),
        since_timestamp_utc_ms: "0".into(),
        manifest: Some(sync.manifest().clone()),
    };
    peer(&server).touch(input).await?;
    let held = sync.load(Role::Request, "laptop").await?.progress;
    let poll = ph_sync::Poll {
        channel_id: "laptop".into(),
        outbox_ack: held.processed,
        outbox_latest: held.seen,
        manifest_revision: Some(sync.manifest().revision.clone()),
        refusals: None,
    };
    assert_eq!(peer(&server).poll(poll).await?.envelopes.len(), 1);

    sync.sync(&remote, &peer(&server), TIME).await?;
    assert_eq!(current(&client, &key).await?, "from the server");
    goal(&client, &key, "from the client").await?;
    sync.sync(&remote, &peer(&server), TIME).await?;
    assert_eq!(current(&host, &key).await?, "from the client");
    Ok(())
}
