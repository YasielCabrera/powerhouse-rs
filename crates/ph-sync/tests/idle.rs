//! What a connection costs while nothing changes in its drive.
use crate::watched::Watched;
use anyhow::Result;
use async_trait::async_trait;
use ph_reactor::{MemoryStore, Store};
use ph_sdk::{Action, Client, DocumentKey, GLOBAL, Propagation, Reactor, Subject};
use ph_sync::{
    Envelope, LocalPeer, Manifest, Page, Poll, Remote, Role, SyncManager, Touch, Touched, Transport,
};
use serde_json::json;
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
    time::Duration,
};

const TIME: Duration = Duration::from_secs(10);

fn node(store: Arc<dyn Store>) -> Result<(Client, SyncManager)> {
    let reactor = Reactor::builder(ph_examples::registry()?).store(store);
    let reactor = reactor.build()?;
    Ok((reactor.clone().into(), SyncManager::new(reactor)))
}
fn watched() -> Arc<Watched> {
    Watched::new(Arc::new(MemoryStore::default()))
}
async fn add(client: &Client, drive: &DocumentKey, name: &str) -> Result<DocumentKey> {
    let drive = client.drive(drive);
    Ok(drive.create(ph_examples::SPRINT, name, None).await?.key())
}
fn goal(goal: &str) -> Action {
    Action::new("SET_GOAL", json!({"goal":goal}))
}

struct Touches(LocalPeer, AtomicUsize);
#[async_trait]
impl Transport for Touches {
    async fn touch(&self, input: Touch) -> Result<Touched> {
        self.1.fetch_add(1, SeqCst);
        self.0.touch(input).await
    }
    async fn poll(&self, input: Poll) -> Result<Page> {
        self.0.poll(input).await
    }
    async fn push(&self, page: Vec<Envelope>, revision: Option<String>) -> Result<bool> {
        self.0.push(page, revision).await
    }
}
fn touches(server: &SyncManager) -> Touches {
    Touches(server.peer(Subject::default()), AtomicUsize::new(0))
}

#[tokio::test]
async fn work_in_another_drive_costs_a_poll_no_search() -> Result<()> {
    let store = watched();
    let (host, server) = node(store.clone())?;
    let busy = host.create_named(ph_examples::DRIVE, "Busy").await?.key();
    let quiet = host.create_named(ph_examples::DRIVE, "Quiet").await?.key();
    let file = add(&host, &quiet, "File").await?;
    let (client, sync) = node(Arc::new(MemoryStore::default()))?;
    let remote = Remote::drive("quiet", &quiet.document_id);
    let peer = server.peer(Subject::default());
    sync.sync(&remote, &peer, TIME).await?;
    // A walk reads at least the drive.
    let own = [&quiet, &file].map(DocumentKey::storage_key);
    for n in 0..3 {
        let new = add(&host, &busy, &format!("New {n}")).await?;
        host.apply(&new, goal("elsewhere")).await?;
        host.delete(&new, Propagation::Orphan).await?;
        store.take_heads();
        store.take_collections();
        sync.sync(&remote, &peer, TIME).await?;
        let read = store.take_heads();
        assert!(!read.iter().any(|key| own.contains(key)), "{read:?}");
        assert_eq!(store.take_collections(), 0);
    }
    // A document that moves here arrives, and one that leaves gets no more edits.
    let moved = add(&host, &busy, "Moved").await?;
    sync.sync(&remote, &peer, TIME).await?;
    let doc = host.read().require(&moved).await?;
    host.drive(&quiet).add(&doc, None).await?;
    host.apply(&file, goal("here")).await?;
    sync.sync(&remote, &peer, TIME).await?;
    assert!(client.read().get(&moved).await?.is_some());
    let copy = client.read().require(&file).await?;
    assert_eq!(copy.state[GLOBAL]["goal"], "here");
    Ok(())
}

/// The first process of a server, or one of several, saw other events.
#[tokio::test]
async fn a_new_process_finds_what_happened_before_it() -> Result<()> {
    let store = watched();
    let (host, server) = node(store.clone())?;
    let drive = host.create_named(ph_examples::DRIVE, "Drive").await?.key();
    let file = add(&host, &drive, "File").await?;
    let (client, sync) = node(Arc::new(MemoryStore::default()))?;
    let remote = Remote::drive("laptop", &drive.document_id);
    sync.sync(&remote, &server.peer(Subject::default()), TIME)
        .await?;
    let (_, other) = node(store.clone())?;
    let other = other.with_manifest(server.manifest().clone())?;
    let mut servers = [server, other].into_iter().cycle();
    for n in 0..6 {
        let name = format!("Goal {n}");
        host.apply(&file, goal(&name)).await?;
        let new = add(&host, &drive, &name).await?;
        let server = servers.next().expect("a cycle");
        sync.sync(&remote, &server.peer(Subject::default()), TIME)
            .await?;
        let copy = client.read().require(&file).await?;
        assert_eq!(copy.state[GLOBAL]["goal"], name);
        assert!(client.read().get(&new).await?.is_some());
    }
    Ok(())
}

#[tokio::test]
async fn ten_quiet_exchanges_need_one_touch_and_one_commit() -> Result<()> {
    let (host, server) = node(Arc::new(MemoryStore::default()))?;
    let drive = host.create_named(ph_examples::DRIVE, "Drive").await?.key();
    let file = add(&host, &drive, "File").await?;
    let store = watched();
    let (client, sync) = node(store.clone())?;
    let remote = Remote::drive("laptop", &drive.document_id);
    let peer = touches(&server);
    sync.sync(&remote, &peer, TIME).await?;
    peer.1.store(0, SeqCst);
    store.take();
    for _ in 0..10 {
        sync.sync(&remote, &peer, TIME).await?;
    }
    let commits = store.take().written;
    assert!(commits <= 1, "{commits}");
    assert!(peer.1.load(SeqCst) <= 1);

    // The edits of both sides still arrive.
    host.apply(&file, goal("from the server")).await?;
    sync.sync(&remote, &peer, TIME).await?;
    let copy = client.read().require(&file).await?;
    assert_eq!(copy.state[GLOBAL]["goal"], "from the server");
    client.apply(&file, goal("from the client")).await?;
    sync.sync(&remote, &peer, TIME).await?;
    let copy = host.read().require(&file).await?;
    assert_eq!(copy.state[GLOBAL]["goal"], "from the client");
    assert!(peer.1.load(SeqCst) <= 1);
    Ok(())
}

#[tokio::test]
async fn a_server_with_another_manifest_or_without_the_channel_is_touched_again() -> Result<()> {
    let store = Arc::new(MemoryStore::default());
    let (host, server) = node(store.clone())?;
    let drive = host.create_named(ph_examples::DRIVE, "Drive").await?.key();
    let (_, sync) = node(Arc::new(MemoryStore::default()))?;
    let remote = Remote::drive("laptop", &drive.document_id);
    sync.sync(&remote, &server.peer(Subject::default()), TIME)
        .await?;

    let mut manifest: Manifest = server.manifest().clone();
    manifest.features.insert("example".into(), [1].into());
    manifest.sequence += 1;
    manifest.refresh();
    let (_, next) = node(store)?;
    let next = next.with_manifest(manifest)?;
    let peer = touches(&next);
    sync.sync(&remote, &peer, TIME).await?;
    assert_eq!(peer.1.swap(0, SeqCst), 1);
    let known = sync.load(Role::Request, "laptop").await?.peer;
    assert_eq!(
        known.expect("a manifest").revision,
        next.manifest().revision
    );

    let file = add(&host, &drive, "File").await?;
    next.remove(Role::Serve, "laptop").await?;
    sync.sync(&remote, &peer, TIME).await?;
    assert_eq!(peer.1.load(SeqCst), 1);
    assert!(sync.reactor().local().get(&file).await?.is_some());
    Ok(())
}
