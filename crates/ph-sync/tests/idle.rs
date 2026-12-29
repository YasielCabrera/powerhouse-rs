//! What a connection costs while nothing changes in its drive.
use crate::watched::Watched;
use anyhow::Result;
use async_trait::async_trait;
use ph_reactor::{MemoryStore, PURGED, PurgeOptions, Store};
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
    async fn push(&self, page: &[Envelope], revision: Option<String>) -> Result<bool> {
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

#[tokio::test]
async fn an_edit_costs_a_poll_a_look_at_one_document() -> Result<()> {
    for files in [2, 30] {
        let store = watched();
        let (host, server) = node(store.clone())?;
        let drive = host.create_named(ph_examples::DRIVE, "Drive").await?.key();
        let mut file = drive.clone();
        for n in 0..files {
            file = add(&host, &drive, &format!("File {n}")).await?;
        }
        let (client, sync) = node(Arc::new(MemoryStore::default()))?;
        let remote = Remote::drive("laptop", &drive.document_id);
        let peer = server.peer(Subject::default());
        sync.sync(&remote, &peer, TIME).await?;
        for edit in ["one", "two"] {
            host.apply(&file, goal(edit)).await?;
            store.take_selected();
            sync.sync(&remote, &peer, TIME).await?;
            assert_eq!(store.take_selected(), 1);
            let copy = client.read().require(&file).await?;
            assert_eq!(copy.state[GLOBAL]["goal"], edit);
        }
    }
    Ok(())
}

/// A poll sends the operations that it just found. It keeps only a few of them
/// in memory for that.
#[tokio::test]
async fn a_poll_reads_a_new_edit_once() -> Result<()> {
    let store = watched();
    let (host, server) = node(store.clone())?;
    let drive = host.create_named(ph_examples::DRIVE, "Drive").await?.key();
    let file = add(&host, &drive, "File").await?;
    let (client, sync) = node(Arc::new(MemoryStore::default()))?;
    let remote = Remote::drive("laptop", &drive.document_id);
    let peer = server.peer(Subject::default());
    sync.sync(&remote, &peer, TIME).await?;
    for (edits, again) in [(1, 0), (32, 0), (33, 33)] {
        let goals = (1..=edits).map(|n| goal(&format!("{n} of {edits}")));
        let edit = host.execute(&file, goals.collect()).await?;
        edit.written().await?;
        store.take_fetched();
        sync.sync(&remote, &peer, TIME).await?;
        assert_eq!(store.take_fetched(), again, "{edits} edits");
        let copy = client.read().require(&file).await?;
        assert_eq!(copy.state[GLOBAL]["goal"], format!("{edits} of {edits}"));
    }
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
async fn an_idle_poll_reads_no_erasure() -> Result<()> {
    let store = watched();
    let (host, server) = node(store.clone())?;
    let drive = host.create_named(ph_examples::DRIVE, "Drive").await?.key();
    let erase = async |name: &str| {
        let file = add(&host, &drive, name).await?;
        host.delete(&file, Propagation::Orphan).await?;
        let id = file.document_id;
        let all = PurgeOptions::default();
        host.reactor().purge_with(&id, all).await?;
        anyhow::Ok(id)
    };
    let first = erase("First").await?;
    let record = store.get(PURGED, &first).await?.value.expect("a record");
    let mut batch = ph_store::Commit::default();
    for n in 0..1000 {
        let mut record = record.clone();
        record["marker"]["action"]["input"]["documentId"] = json!(format!("other-{n}"));
        record["collections"] = json!(["elsewhere"]);
        batch.put(PURGED, format!("other-{n}"), record);
    }
    store.commit(batch).await?;
    let (_, sync) = node(Arc::new(MemoryStore::default()))?;
    let sync = sync.with_purge_authorities([host.reactor().identity().did().into()])?;
    let remote = Remote::drive("laptop", &drive.document_id);
    let peer = server.peer(Subject::default());
    sync.sync(&remote, &peer, TIME).await?;
    sync.sync(&remote, &peer, TIME).await?;
    assert!(sync.reactor().store().is_purged(&first).await?);
    store.take_namespaces();
    sync.sync(&remote, &peer, TIME).await?;
    assert_eq!(store.take_namespaces().get(PURGED), None);
    // Another process of the server does not hear of the erasure at once.
    let second = erase("Second").await?;
    sync.sync(&remote, &peer, TIME).await?;
    assert!(sync.reactor().store().is_purged(&second).await?);
    assert!(server.marker_pending(&second).await?.is_empty());
    Ok(())
}

/// The server cannot open the documents of the client.
#[tokio::test]
async fn an_idle_poll_costs_the_same_with_many_dead_letters() -> Result<()> {
    let mut reads = vec![];
    for files in [2, 40] {
        let store = watched();
        let mut models = ph_sdk::Registry::new();
        models.register(ph_examples::drive()?)?;
        let reactor = Reactor::builder(models).store(store.clone()).build()?;
        let (host, server) = (Client::from(reactor.clone()), SyncManager::new(reactor));
        let drive = host.create_named(ph_examples::DRIVE, "Drive").await?.key();
        let (client, sync) = node(Arc::new(MemoryStore::default()))?;
        let remote = Remote::drive("laptop", &drive.document_id);
        let peer = server.peer(Subject::default());
        sync.sync(&remote, &peer, TIME).await?;
        for n in 0..files {
            add(&client, &drive, &format!("File {n}")).await?;
        }
        let known = async || {
            let letters = sync.load(Role::Request, "laptop").await?.dead_letters;
            anyhow::Ok(letters.len())
        };
        while known().await? < files {
            sync.sync(&remote, &peer, TIME).await?;
        }
        for _ in 0..3 {
            sync.sync(&remote, &peer, TIME).await?;
        }
        let mut poll = Poll {
            channel_id: "laptop".into(),
            manifest_revision: Some(sync.manifest().revision.clone()),
            ..serde_json::from_value(json!({"channelId":"laptop","outboxAck":0,"outboxLatest":0}))?
        };
        let state = sync.load(Role::Request, "laptop").await?.info().progress;
        (poll.outbox_ack, poll.outbox_latest) = (state.processed, state.seen);
        peer.poll(poll.clone()).await?;
        store.take_reads();
        let page = peer.poll(poll).await?;
        assert_eq!(page.dead_letters.len(), files);
        reads.push(store.take_reads());
    }
    assert_eq!(reads[0], reads[1]);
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

/// A server and a client that has what is there.
struct Pair {
    store: Arc<Watched>,
    host: Client,
    server: SyncManager,
    drive: DocumentKey,
    client: Client,
    sync: SyncManager,
}
impl Pair {
    async fn new() -> Result<Self> {
        let store = watched();
        let (host, server) = node(store.clone())?;
        let server = server.with_purge_authorities([host.reactor().identity().did().into()])?;
        let drive = host.create_named(ph_examples::DRIVE, "Drive").await?.key();
        let (client, sync) = node(Arc::new(MemoryStore::default()))?;
        let sync = sync.with_purge_authorities([host.reactor().identity().did().into()])?;
        let pair = Self {
            store,
            host,
            server,
            drive,
            client,
            sync,
        };
        pair.poll().await?;
        Ok(pair)
    }
    async fn poll(&self) -> Result<()> {
        let remote = Remote::drive("laptop", &self.drive.document_id);
        let peer = self.server.peer(Subject::default());
        self.sync.sync(&remote, &peer, TIME).await?;
        Ok(())
    }
    async fn arrives(&self, host: &Client, file: &DocumentKey, text: &str) -> Result<()> {
        host.apply(file, goal(text)).await?;
        let new = add(host, &self.drive, text).await?;
        self.poll().await?;
        let copy = self.client.read().require(file).await?;
        assert_eq!(copy.state[GLOBAL]["goal"], text);
        assert!(self.client.read().get(&new).await?.is_some(), "{text}");
        Ok(())
    }
}

#[tokio::test]
async fn a_channel_that_is_far_behind_gets_every_change() -> Result<()> {
    let pair = Pair::new().await?;
    let file = add(&pair.host, &pair.drive, "File").await?;
    pair.arrives(&pair.host, &file, "first").await?;
    // The changes in the drive are the oldest ones.
    pair.host.apply(&file, goal("second")).await?;
    let new = add(&pair.host, &pair.drive, "New").await?;
    for part in 0..9 {
        let mut batch = ph_store::Commit::default();
        for n in 0..1000 {
            batch.append(ph_store::Append {
                stream: ph_store::Stream {
                    document_id: format!("other-{part}-{n}"),
                    branch: "main".into(),
                    scope: "document".into(),
                },
                index: 0,
                operation_id: format!("operation-{part}-{n}"),
                payload: json!({"documentType":ph_examples::SPRINT}),
                source_peer: None,
            });
        }
        pair.store.commit(batch).await?;
        // Another channel asks all the time.
        pair.host.reactor().structure().await?;
    }
    pair.poll().await?;
    let copy = pair.client.read().require(&file).await?;
    assert_eq!(copy.state[GLOBAL]["goal"], "second");
    assert!(pair.client.read().get(&new).await?.is_some());
    pair.arrives(&pair.host, &file, "third").await
}

/// An erasure leaves a position without an operation.
#[tokio::test]
async fn a_gap_in_the_log_hides_no_change() -> Result<()> {
    let pair = Pair::new().await?;
    let file = add(&pair.host, &pair.drive, "File").await?;
    let erased = add(&pair.host, &pair.drive, "Erased").await?;
    pair.arrives(&pair.host, &file, "before").await?;
    pair.host.delete(&erased, Propagation::Orphan).await?;
    pair.host.apply(&file, goal("between")).await?;
    let id = &erased.document_id;
    let all = PurgeOptions::default();
    pair.host.reactor().purge_with(id, all).await?;
    pair.arrives(&pair.host, &file, "after").await?;
    assert!(pair.sync.reactor().store().is_purged(id).await?);
    pair.arrives(&pair.host, &file, "later").await
}

#[tokio::test]
async fn a_failed_commit_hides_no_change() -> Result<()> {
    let pair = Pair::new().await?;
    let file = add(&pair.host, &pair.drive, "File").await?;
    pair.arrives(&pair.host, &file, "before").await?;
    // The change of the server fails, and then the save of the channel.
    pair.store.commits.store(0, SeqCst);
    assert!(add(&pair.host, &pair.drive, "Lost").await.is_err());
    assert!(pair.host.apply(&file, goal("lost")).await.is_err());
    pair.store.commits.store(usize::MAX, SeqCst);
    pair.host.apply(&file, goal("kept")).await?;
    let new = add(&pair.host, &pair.drive, "Kept").await?;
    pair.store.commits.store(0, SeqCst);
    assert!(pair.poll().await.is_err());
    pair.store.commits.store(usize::MAX, SeqCst);
    pair.poll().await?;
    assert!(pair.client.read().get(&new).await?.is_some());
    pair.arrives(&pair.host, &file, "after").await
}

/// A database can lose its last commits when another computer takes it over.
/// The same positions of the log then get other operations.
#[tokio::test]
async fn a_store_that_goes_back_hides_no_change() -> Result<()> {
    let pair = Pair::new().await?;
    let file = add(&pair.host, &pair.drive, "File").await?;
    pair.arrives(&pair.host, &file, "before").await?;
    let older = MemoryStore::default();
    older.restore(pair.store.export().await?).await?;
    let elsewhere = pair.host.create_named(ph_examples::SPRINT, "Lost").await?;
    for _ in 0..20 {
        pair.host.apply(&elsewhere.key(), goal("lost")).await?;
    }
    pair.host.reactor().structure().await?;
    let before = pair.store.head().await?;
    let older: Arc<dyn Store> = Arc::new(older);
    assert!(pair.store.other.set(older.clone()).is_ok());
    pair.poll().await?;
    let (other, _) = node(older)?;
    other.apply(&file, goal("one of many")).await?;
    let new = add(&other, &pair.drive, "New").await?;
    let elsewhere = other.create_named(ph_examples::SPRINT, "More").await?;
    while pair.store.head().await? <= before {
        other.apply(&elsewhere.key(), goal("more")).await?;
    }
    pair.poll().await?;
    assert!(pair.client.read().get(&new).await?.is_some());
    let copy = pair.client.read().require(&file).await?;
    assert_eq!(copy.state[GLOBAL]["goal"], "one of many");
    pair.arrives(&other, &file, "after").await
}
