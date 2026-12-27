//! A server restarts with other features, an older copy of its data or a new
//! store. Its clients continue without help.
use anyhow::Result;
use ph_sdk::{Action, Client, DocumentKey, GLOBAL, Reactor, Registry, Subject};
use ph_store::{MemoryStore, Store};
use ph_sync::{LocalPeer, Manifest, Remote, Role, SyncManager, Touch, Transport};
use serde_json::json;
use std::{sync::Arc, time::Duration};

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
async fn clients_continue_after_the_data_of_a_server_is_replaced() -> Result<()> {
    let (host, server) = app()?;
    let (drive, key) = sprint(&host).await?;
    let (client, sync) = app()?;
    let remote = Remote::drive("laptop", &drive.document_id);
    sync.sync(&remote, &peer(&server), TIME).await?;
    let backup = host.reactor().store().export().await?;
    for n in 0..4 {
        goal(&host, &key, &format!("lost {n}")).await?;
    }
    sync.sync(&remote, &peer(&server), TIME).await?;

    // An older copy of the data, then a new server that got it from a peer.
    let (older, first) = app()?;
    older.reactor().store().restore(backup).await?;
    let (fresh, second) = app()?;
    second
        .sync(
            &Remote::drive("copy", &drive.document_id),
            &peer(&first),
            TIME,
        )
        .await?;
    for (n, (host, server)) in [(older, first), (fresh, second)].iter().enumerate() {
        let edit = format!("server {n}");
        goal(host, &key, &edit).await?;
        let exchange = sync.sync(&remote, &peer(server), TIME).await?;
        assert_eq!(exchange.applied, 1, "only the new edit is new");
        assert_eq!(current(&client, &key).await?, edit);
        let answer = format!("client {n}");
        goal(&client, &key, &answer).await?;
        sync.sync(&remote, &peer(server), TIME).await?;
        assert_eq!(current(host, &key).await?, answer);
        let idle = sync.sync(&remote, &peer(server), TIME).await?;
        assert_eq!((idle.received, idle.pushed, idle.dead_letters), (0, 0, 0));
    }
    let rows = client.read().operations(&key, &Default::default()).await?;
    let unique: std::collections::BTreeSet<_> = rows.iter().map(|r| &r.operation.id).collect();
    assert_eq!(unique.len(), rows.len());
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
    let known = server.load(Role::Serve, "laptop").await?.peer.unwrap();
    assert_eq!(known.sequence, later);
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

#[tokio::test]
async fn a_restored_server_still_sends_a_deletion() -> Result<()> {
    let (host, server) = app()?;
    let (drive, key) = sprint(&host).await?;
    let (client, sync) = app()?;
    let remote = Remote::drive("laptop", &drive.document_id);
    sync.sync(&remote, &peer(&server), TIME).await?;
    // The backup holds the deletion, which the client has not received.
    host.drive(&drive).remove(&key.document_id, true).await?;
    let backup = host.reactor().store().export().await?;
    let (_, restored) = app()?;
    restored.reactor().store().restore(backup).await?;
    let position = 1_000;
    let page = peer(&restored)
        .poll(ph_sync::Poll {
            channel_id: "laptop".into(),
            outbox_ack: position,
            outbox_latest: position,
            manifest_revision: Some(sync.manifest().revision.clone()),
            refusals: None,
        })
        .await?;
    let kinds: Vec<_> = page
        .envelopes
        .iter()
        .flat_map(|e| e.rows())
        .filter(|r| r.context.document_id == key.document_id)
        .map(|r| r.operation.action.kind.as_str())
        .collect();
    assert!(kinds.contains(&"DELETE_DOCUMENT"), "{kinds:?}");
    assert!(client.read().get(&key).await?.is_some());
    Ok(())
}

/// The next start of a server with this store, the key of `same` and these
/// models.
async fn start(store: &Arc<dyn Store>, same: &Reactor, models: Registry) -> Result<Manifest> {
    wait_for_next_start().await;
    let reactor = Reactor::builder(models).store(store.clone());
    let reactor = reactor.identity(same.identity().clone()).build()?;
    let sync = SyncManager::new(reactor);
    sync.join().await?;
    Ok(sync.manifest().clone())
}

#[tokio::test]
async fn a_server_announces_a_new_manifest_only_after_a_change() -> Result<()> {
    let store: Arc<dyn Store> = Arc::new(MemoryStore::default());
    let same = Reactor::memory(Registry::new())?;
    let first = start(&store, &same, ph_examples::registry()?).await?;
    assert_eq!(start(&store, &same, ph_examples::registry()?).await?, first);

    // Peers offer again what the server refused for want of a model.
    let fewer = start(&store, &same, Registry::new()).await?;
    assert!(fewer.sequence > first.sequence);
    assert_ne!(fewer.revision, first.revision);
    let back = start(&store, &same, ph_examples::registry()?).await?;
    assert!(back.sequence > fewer.sequence);

    // Peers can know a later one than an older copy of the store has.
    let mut restore = ph_store::Commit::default();
    restore.delete("sync.manifest", "sync.manifest");
    store.commit(restore).await?;
    let restored = start(&store, &same, ph_examples::registry()?).await?;
    assert!(restored.sequence > back.sequence);
    Ok(())
}
