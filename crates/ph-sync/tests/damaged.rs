//! A document with a record that nobody can read. Everything else of the channel
//! goes on, and the peer never hears that the document is gone.
use crate::watched::Watched;
use anyhow::Result;
use async_trait::async_trait;
use ph_reactor::MemoryStore;
use ph_sdk::{Action, Client, DocumentKey, GLOBAL, Propagation, Reactor, Subject};
use ph_store::{Commit, Store};
use ph_sync::{
    DeadLetter, Envelope, LocalPeer, Page, Poll, Remote, Repair, Role, SyncManager, Touch, Touched,
    Transport,
};
use ph_wire::Fault;
use serde_json::json;
use std::{
    sync::{Arc, atomic::Ordering::SeqCst},
    time::{Duration, SystemTime},
};

const TIME: Duration = Duration::from_secs(20);
const NAME: &str = "laptop";

fn app(store: Arc<Watched>) -> Result<(Client, SyncManager)> {
    let reactor = Reactor::builder(ph_examples::registry()?).store(store);
    let reactor = reactor.build()?;
    Ok((reactor.clone().into(), SyncManager::new(reactor)))
}
struct Bench {
    store: Arc<Watched>,
    host: Client,
    server: SyncManager,
    client: Client,
    /// The store of the client.
    local: Arc<Watched>,
    sync: SyncManager,
    remote: Remote,
    hub: DocumentKey,
    /// The one with the damage.
    first: DocumentKey,
    other: DocumentKey,
}
impl Bench {
    async fn new() -> Result<Self> {
        let store = Watched::new(Arc::new(MemoryStore::default()));
        let (host, server) = app(store.clone())?;
        let hub = host.create_named(ph_examples::DRIVE, "Hub").await?.key();
        let drive = host.drive(&hub);
        let first = drive.create(ph_examples::SPRINT, "First", None);
        let first = first.await?.key();
        let other = drive.create(ph_examples::SPRINT, "Other", None);
        let other = other.await?.key();
        let local = Watched::new(Arc::new(MemoryStore::default()));
        let (client, sync) = app(local.clone())?;
        let sync = sync.follow_erasures();
        let remote = Remote::drive(NAME, &hub.document_id);
        let mut bench = Self {
            store,
            host,
            server,
            client,
            local,
            sync,
            remote,
            hub,
            first,
            other,
        };
        let keys = bench.keys();
        bench.server = bench.server.with_purge_authorities(keys)?;
        set(&bench.host, &bench.first, "before").await?;
        bench.exchange().await?;
        assert_eq!(goal(&bench.client, &bench.first).await?, "before");
        Ok(bench)
    }
    fn keys(&self) -> [String; 2] {
        [&self.host, &self.client].map(|app| app.reactor().identity().did().into())
    }
    async fn exchange(&self) -> Result<()> {
        let peer = self.server.peer(Subject::default());
        self.sync.sync(&self.remote, &peer, TIME).await?;
        Ok(())
    }
    /// Edits of the other document reach the other side, in both directions.
    async fn others_go_on(&self, text: &str) -> Result<()> {
        set(&self.host, &self.other, text).await?;
        self.exchange().await?;
        assert_eq!(goal(&self.client, &self.other).await?, text);
        let back = format!("{text} back");
        set(&self.client, &self.other, &back).await?;
        self.exchange().await?;
        assert_eq!(goal(&self.host, &self.other).await?, back);
        // The peer still has the damaged one, and its drive still names it.
        assert!(!self.client.read().require(&self.first).await?.deleted());
        let drive = self.client.drive(&self.hub);
        assert!(drive.has_file(&self.first.document_id).await?);
        Ok(())
    }
}
/// A server that takes no operations now.
struct Refuses(LocalPeer);
#[async_trait]
impl Transport for Refuses {
    async fn touch(&self, input: Touch) -> Result<Touched> {
        self.0.touch(input).await
    }
    async fn push(&self, _: &[Envelope], _: Option<String>) -> Result<bool> {
        anyhow::bail!("connection refused")
    }
    async fn poll(&self, input: Poll) -> Result<Page> {
        self.0.poll(input).await
    }
}
/// What the server says about the documents that wait.
async fn letters(server: &SyncManager) -> Result<Vec<DeadLetter>> {
    Ok(server.load(Role::Serve, NAME).await?.dead_letters)
}
async fn set(client: &Client, key: &DocumentKey, text: &str) -> Result<()> {
    let action = Action::new("SET_GOAL", json!({"goal": text}));
    client.apply(key, action).await?;
    Ok(())
}
/// Until nothing waits any more.
async fn retry(sync: &SyncManager) -> Result<()> {
    while let Some(at) = sync.next_retry() {
        if sync.retry_step().await?.is_none() {
            let wait = at.duration_since(SystemTime::now()).unwrap_or_default();
            tokio::time::sleep(wait).await;
        }
    }
    Ok(())
}
async fn goal(client: &Client, key: &DocumentKey) -> Result<String> {
    let doc = client.read().require(key).await?;
    Ok(doc.state[GLOBAL]["goal"].as_str().unwrap().into())
}

#[tokio::test]
async fn a_damaged_head_stops_only_its_document_until_the_repair() -> Result<()> {
    let b = Bench::new().await?;
    b.store.damage("reactor.head", &b.first.storage_key());
    b.others_go_on("one").await?;

    // A new edit does not start the document again from nothing, on neither
    // side. It waits, and the letter shows a peer no more than the kind.
    assert!(set(&b.host, &b.first, "lost").await.is_err());
    set(&b.client, &b.first, "mine").await?;
    b.others_go_on("two").await?;
    let letters = b.server.load(Role::Serve, NAME).await?.dead_letters;
    assert_eq!(letters.len(), 1);
    assert_eq!(letters[0].document_id, b.first.document_id);
    assert_eq!(letters[0].error, "RECORD_DAMAGED");
    assert!(
        b.sync
            .load(Role::Request, NAME)
            .await?
            .dead_letters
            .is_empty()
    );

    // The repair needs no new start, and then everything arrives.
    b.host.reactor().rebuild(&b.first).await?;
    assert_eq!(goal(&b.host, &b.first).await?, "before");
    retry(&b.server).await?;
    assert_eq!(goal(&b.host, &b.first).await?, "mine");
    set(&b.host, &b.first, "after").await?;
    b.others_go_on("three").await?;
    assert_eq!(goal(&b.client, &b.first).await?, "after");
    let letters = b.server.load(Role::Serve, NAME).await?.dead_letters;
    assert!(letters.is_empty(), "{letters:?}");
    Ok(())
}

#[tokio::test]
async fn a_damaged_operation_stops_only_its_document() -> Result<()> {
    let b = Bench::new().await?;
    set(&b.host, &b.first, "after").await?;
    b.store.cut_event.store(b.store.head().await?, SeqCst);
    b.others_go_on("one").await?;
    b.others_go_on("two").await?;
    assert_eq!(goal(&b.client, &b.first).await?, "before");

    // Somebody put the operation back.
    b.store.cut_event.store(0, SeqCst);
    b.exchange().await?;
    assert_eq!(goal(&b.client, &b.first).await?, "after");
    Ok(())
}

/// The same if the operation waits for the peer already.
#[tokio::test]
async fn a_waiting_operation_with_damage_stops_only_its_document() -> Result<()> {
    let mut b = Bench::new().await?;
    set(&b.client, &b.first, "mine").await?;
    let damaged = b.local.head().await?;
    set(&b.client, &b.other, "mine").await?;
    let peer = Refuses(b.server.peer(Subject::default()));
    assert!(b.sync.sync(&b.remote, &peer, TIME).await.is_err());
    assert!(b.sync.load(Role::Request, NAME).await?.info().pending > 0);

    b.local.cut_event.store(damaged, SeqCst);
    b.sync = SyncManager::new(b.client.reactor().clone());
    b.exchange().await?;
    assert_eq!(goal(&b.host, &b.other).await?, "mine");
    b.others_go_on("one").await?;
    assert_eq!(goal(&b.host, &b.first).await?, "before");

    b.local.cut_event.store(0, SeqCst);
    b.exchange().await?;
    assert_eq!(goal(&b.host, &b.first).await?, "mine");
    Ok(())
}

/// The operations that wait for a document are not in its log yet, so only a
/// backup has them. An operator can also give them up.
#[tokio::test]
async fn damaged_waiting_operations_stop_only_their_document() -> Result<()> {
    for restored in [true, false] {
        let mut b = Bench::new().await?;
        b.store.damage("reactor.head", &b.first.storage_key());
        set(&b.client, &b.first, "lost").await?;
        b.exchange().await?;
        let table = "sync.quarantine";
        let parts = b.store.scan(table, "", None, 9).await?;
        assert_eq!(parts.len(), 1);
        b.host.reactor().rebuild(&b.first).await?;
        b.store.damage(table, &parts[0].key);

        // A later edit waits behind them, also after a new start.
        set(&b.client, &b.first, "later").await?;
        b.others_go_on("one").await?;
        b.server = SyncManager::new(b.host.reactor().clone());
        b.server.recover().await?;
        b.others_go_on("two").await?;
        assert_eq!(goal(&b.host, &b.first).await?, "before");
        let letter = letters(&b.server).await?.remove(0);
        assert_eq!(letter.document_id, b.first.document_id);
        assert_eq!(letter.error, "RECORD_DAMAGED");

        if restored {
            b.store.damaged.lock().unwrap().clear();
            retry(&b.server).await?;
            assert_eq!(goal(&b.host, &b.first).await?, "later");
            assert_eq!(letters(&b.server).await?, []);
        } else {
            let clear = Repair::ClearDiagnostic(&letter.job_id);
            b.server.repair(Role::Serve, NAME, clear).await?;
            assert!(b.store.damaged.lock().unwrap().is_empty());
            // The later one does not need them.
            assert_eq!(goal(&b.host, &b.first).await?, "later");
            assert_eq!(letters(&b.server).await?, []);
        }
        b.others_go_on("three").await?;
    }
    Ok(())
}

/// The peers only have to negotiate again, so this is no reason to stop.
#[tokio::test]
async fn a_damaged_manifest_is_written_again() -> Result<()> {
    let b = Bench::new().await?;
    b.server.join().await?;
    b.store.damage("sync.manifest", "sync.manifest");
    let (_, next) = app(b.store.clone())?;
    next.join().await?;
    assert!(b.store.damaged.lock().unwrap().is_empty());
    let peer = next.peer(Subject::default());
    b.sync.sync(&b.remote, &peer, TIME).await?;
    Ok(())
}

/// Only its own peer has to register again.
#[tokio::test]
async fn a_damaged_channel_does_not_hide_the_others() -> Result<()> {
    let b = Bench::new().await?;
    let other = Remote::drive("desk", &b.hub.document_id);
    let peer = b.server.peer(Subject::default());
    b.sync.sync(&other, &peer, TIME).await?;
    let channel = Role::Serve.key(NAME);
    for other_form in [false, true] {
        if other_form {
            let mut batch = Commit::default();
            batch.put("sync.channel", channel.clone(), json!({"id": 5}));
            b.store.commit(batch).await?;
        } else {
            b.store.damage("sync.channel", &channel);
        }
        let error = b.exchange().await.unwrap_err();
        assert!(ph_reactor::damage(&error).is_some(), "{error:#}");
        let ids = b.server.states().await?.into_iter().map(|ch| ch.id);
        assert_eq!(ids.collect::<Vec<_>>(), ["desk"]);
        let mut after = None;
        while b
            .server
            .recover_channels_page(&mut after, 1)
            .await?
            .is_some()
        {}
        let text = format!("after {other_form}");
        set(&b.host, &b.other, &text).await?;
        b.sync.sync(&other, &peer, TIME).await?;
        assert_eq!(goal(&b.client, &b.other).await?, text);
    }
    Ok(())
}

/// The document must not outlive its erasure, and nobody sends the marker again.
#[tokio::test]
async fn an_erasure_waits_for_the_repair_of_the_document() -> Result<()> {
    let b = Bench::new().await?;
    let id = &b.first.document_id;
    b.local.damage("reactor.head", &b.first.storage_key());
    b.host.delete(&b.first, Propagation::Orphan).await?;
    b.host.reactor().purge(id).await?;
    set(&b.host, &b.other, "one").await?;
    b.exchange().await?;
    b.exchange().await?;
    assert_eq!(goal(&b.client, &b.other).await?, "one");
    assert!(!b.client.reactor().store().is_purged(id).await?);
    // The server knows that the peer still has it.
    assert_eq!(b.server.marker_pending(id).await?.len(), 1);

    // It offers the marker again to another version of the peer.
    let key = b.client.reactor().identity().did().into();
    let next = b.sync.clone().with_purge_authorities([key])?;
    let peer = b.server.peer(Subject::default());
    for _ in 0..3 {
        next.sync(&b.remote, &peer, TIME).await?;
    }
    assert_eq!(b.server.marker_pending(id).await?.len(), 1);

    b.client.reactor().rebuild(&b.first).await?;
    retry(&next).await?;
    assert!(b.client.reactor().store().is_purged(id).await?);
    let left = b.sync.load(Role::Request, NAME).await?;
    assert!(left.dead_letters.is_empty(), "{:?}", left.dead_letters);
    Ok(())
}

/// The same if a client erases the document.
#[tokio::test]
async fn an_erasure_of_a_client_waits_for_the_repair_on_the_server() -> Result<()> {
    let b = Bench::new().await?;
    let id = &b.first.document_id;
    b.client.delete(&b.first, Propagation::Orphan).await?;
    b.exchange().await?;
    b.store.damage("reactor.head", &b.first.storage_key());
    b.client.reactor().purge(id).await?;
    b.exchange().await?;
    b.exchange().await?;
    assert!(!b.host.reactor().store().is_purged(id).await?);
    assert_eq!(b.sync.marker_pending(id).await?.len(), 1);

    b.host.reactor().rebuild(&b.first).await?;
    retry(&b.server).await?;
    assert!(b.host.reactor().store().is_purged(id).await?);
    Ok(())
}

/// It has children, so it stands for all of them. Nothing falls out of the
/// channel until the repair, and the other drives go on.
#[tokio::test]
async fn a_damaged_drive_waits_with_all_that_is_below_it() -> Result<()> {
    for on_client in [false, true] {
        let mut b = Bench::new().await?;
        let second = b.host.create_named(ph_examples::DRIVE, "Second").await?;
        let file = b.host.drive(&second.key());
        let file = file.create(ph_examples::SPRINT, "File", None).await?.key();
        let second = Remote::drive("second", &second.header.id);
        let peer = b.server.peer(Subject::default());
        b.sync.sync(&second, &peer, TIME).await?;
        set(&b.client, &b.other, "mine").await?;

        // A new start has to look for the documents of the channel again.
        let hub = b.hub.storage_key();
        let (role, manager) = match on_client {
            true => {
                b.local.damage("reactor.head", &hub);
                let sync = SyncManager::new(b.client.reactor().clone());
                b.sync = sync.follow_erasures().with_purge_authorities(b.keys())?;
                (Role::Request, b.sync.clone())
            }
            false => {
                b.store.damage("reactor.head", &hub);
                b.server = SyncManager::new(b.host.reactor().clone());
                (Role::Serve, b.server.clone())
            }
        };
        let documents = async || {
            let channel = manager.load(role, NAME).await?;
            let documents = channel.candidates().map(|(id, _)| id.to_owned());
            anyhow::Ok(documents.collect::<Vec<_>>())
        };
        let before = documents().await?;
        assert!(before.contains(&b.other.document_id));
        for _ in 0..2 {
            let error = b.exchange().await.unwrap_err();
            assert!(Fault::SERVER_BUSY.caused(&error), "{error:#}");
        }
        assert_eq!(documents().await?, before);
        set(&b.host, &file, "after").await?;
        let peer = b.server.peer(Subject::default());
        b.sync.sync(&second, &peer, TIME).await?;
        assert_eq!(goal(&b.client, &file).await?, "after");

        manager.reactor().rebuild(&b.hub).await?;
        b.exchange().await?;
        assert_eq!(goal(&b.host, &b.other).await?, "mine");
        let left = b.sync.load(Role::Request, NAME).await?.dead_letters;
        assert!(left.is_empty(), "{left:?}");
    }
    Ok(())
}

/// The head still tells what is below the drive.
#[tokio::test]
async fn a_damaged_operation_of_a_drive_stops_only_the_drive() -> Result<()> {
    let b = Bench::new().await?;
    let drive = b.host.drive(&b.hub);
    drive.remove(&b.first.document_id, false).await?;
    b.store.cut_event.store(b.store.head().await?, SeqCst);
    for text in ["one", "two"] {
        set(&b.host, &b.other, text).await?;
        b.exchange().await?;
        assert_eq!(goal(&b.client, &b.other).await?, text);
    }
    assert!(
        b.client
            .drive(&b.hub)
            .has_file(&b.first.document_id)
            .await?
    );
    b.store.cut_event.store(0, SeqCst);
    b.exchange().await?;
    assert!(
        !b.client
            .drive(&b.hub)
            .has_file(&b.first.document_id)
            .await?
    );
    Ok(())
}

/// The peer may keep what it has of the document, but no more.
#[tokio::test]
async fn a_document_that_left_the_drive_stays_out_beside_a_damaged_one() -> Result<()> {
    let b = Bench::new().await?;
    b.store.damage("reactor.head", &b.first.storage_key());
    set(&b.host, &b.other, "shared").await?;
    b.exchange().await?;
    let drive = b.host.drive(&b.hub);
    drive.remove(&b.other.document_id, false).await?;
    b.exchange().await?;
    set(&b.host, &b.other, "secret").await?;
    b.exchange().await?;
    assert_eq!(goal(&b.client, &b.other).await?, "shared");
    Ok(())
}

/// The peer of a damaged channel can have the document.
#[tokio::test]
async fn an_erasure_does_not_end_without_a_damaged_channel() -> Result<()> {
    let b = Bench::new().await?;
    let id = &b.first.document_id;
    b.host.delete(&b.first, Propagation::Orphan).await?;
    let channel = Role::Serve.key(NAME);
    b.store.damage("sync.channel", &channel);
    assert!(b.server.delete_pending(id).await.is_err());
    b.host.reactor().purge(id).await?;
    assert!(b.server.scrub_purged(id).await.is_err());
    assert!(b.server.marker_pending(id).await.is_err());
    Ok(())
}

#[tokio::test]
async fn a_damaged_record_of_an_erasure_does_not_stop_a_new_peer() -> Result<()> {
    let b = Bench::new().await?;
    b.host.delete(&b.first, Propagation::Orphan).await?;
    b.host.reactor().purge(&b.first.document_id).await?;
    b.store.damage("reactor.purged", &b.first.document_id);
    let (client, sync) = app(Watched::new(Arc::new(MemoryStore::default())))?;
    let peer = b.server.peer(Subject::default());
    sync.sync(&Remote::drive("desk", &b.hub.document_id), &peer, TIME)
        .await?;
    client.read().require(&b.other).await?;
    Ok(())
}
