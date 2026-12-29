use anyhow::Result;
use ph_reactor::{PurgeOptions, Reactor, Subject, validate_marker};
use ph_sdk::{Action, Client, GLOBAL, Propagation};
use ph_store::{MemoryStore, Store};
use ph_sync::{LocalPeer, Remote, Role, SyncManager};
use serde_json::json;
use std::{
    sync::{Arc, Mutex, atomic::Ordering::SeqCst},
    time::Duration,
};

use crate::watched::Watched;

const LIMIT: Duration = Duration::from_secs(6);
fn node() -> Result<(Client, SyncManager)> {
    let r = Reactor::memory(ph_examples::registry()?)?;
    Ok((Client::new(r.clone()), SyncManager::new(r)))
}
/// The channel of each peer, its state and whether it refused.
fn states(peers: Vec<ph_sync::Unconfirmed>) -> Vec<(String, &'static str, bool)> {
    let peers = peers.into_iter();
    peers.map(|p| (p.channel, p.state, p.refused)).collect()
}

#[tokio::test]
async fn negotiated_marker_releases_a_hold_scrubs_every_copy_and_prevents_revival() -> Result<()> {
    let (a, hub) = node()?;
    let (b, old) = node()?;
    let source = hub.peer(Subject::default());
    let drive = a.create_named(ph_examples::DRIVE, "drive").await?;
    let file = a
        .drive(&drive.key())
        .create(ph_examples::SPRINT, "Private file", None)
        .await?;
    let id = &file.header.id;
    a.apply(
        &file.key(),
        ph_sdk::Action::new("SET_GOAL", serde_json::json!({"goal":"do not retain"})),
    )
    .await?;
    let remote = Remote::drive("erase", &drive.header.id);
    old.sync(&remote, &source, LIMIT).await?;
    assert_eq!(
        b.read().require(&file.key()).await?.state[GLOBAL]["goal"],
        "do not retain"
    );
    let stale = b
        .read()
        .operations(&file.key(), &Default::default())
        .await?;
    assert!(a.reactor().purge(id).await.is_err());
    a.delete(&file.key(), Propagation::Orphan).await?;
    let options = PurgeOptions {
        max_operations: 1,
        ..Default::default()
    };
    assert!(a.reactor().purge_with(id, options.clone()).await.is_err());
    let record = a
        .reactor()
        .purge_with(
            id,
            PurgeOptions {
                allow_large: true,
                ..options
            },
        )
        .await?;
    validate_marker(id, &record.marker)?;
    assert!(record.collections.contains(&drive.header.id));
    assert!(
        !serde_json::to_string(&a.reactor().store().export().await?)?.contains("do not retain")
    );
    old.sync(&remote, &source, LIMIT).await?;
    let channel = hub.load(Role::Serve, "erase").await?;
    let holds = hub.holds_of(&channel).await?;
    assert_eq!((holds.len(), &holds[0].document_id), (1, id));
    assert_eq!(holds[0].reason.protocol, "document-purge");
    assert!(b.read().get(&file.key()).await?.is_some());
    assert_eq!(
        states(hub.marker_pending(id).await?),
        [("serve:erase".into(), "held", false)]
    );
    let new = old.with_purge_authorities([a.reactor().identity().did().into()])?;
    let result = new.sync(&remote, &source, LIMIT).await?;
    assert_eq!(result.received, 1);
    assert!(b.reactor().store().is_purged(id).await?);
    assert!(b.read().get(&file.key()).await?.is_none());
    assert_eq!(b.reactor().marker(id).await?.unwrap().marker, record.marker);
    assert!(
        !serde_json::to_string(&b.reactor().store().export().await?)?.contains("do not retain")
    );
    assert!(hub.marker_pending(id).await?.is_empty());
    assert!(b.reactor().ingest("stale", &stale).await.is_err());
    assert_eq!(new.sync(&remote, &source, LIMIT).await?.received, 0);

    let (c, fresh) = node()?;
    let fresh = fresh.with_purge_authorities([a.reactor().identity().did().into()])?;
    fresh
        .sync(&Remote::drive("cold", &drive.header.id), &source, LIMIT)
        .await?;
    assert!(c.reactor().store().is_purged(id).await?);
    assert!(c.reactor().history(&file.key()).await?.streams.is_empty());
    assert!(c.read().get(&file.key()).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn wrong_authority_never_deletes_a_live_replica_or_counts_as_verified_delivery() -> Result<()>
{
    let (a, hub) = node()?;
    let (b, target) = node()?;
    let hub = hub.with_purge_authorities([b.reactor().identity().did().into()])?;
    let peer = hub.peer(Subject::default());
    let target = target.with_purge_authorities([b.reactor().identity().did().into()])?;
    let doc = a.create_named(ph_examples::DRIVE, "shared").await?;
    let id = &doc.header.id;
    let remote = Remote::drive("peer", id);
    target.sync(&remote, &peer, LIMIT).await?;
    a.delete(&doc.key(), Propagation::Orphan).await?;
    a.reactor().purge(id).await?;
    let result = target.sync(&remote, &peer, LIMIT).await?;
    assert_eq!(result.rejected, 1);
    assert!(b.read().get(&doc.key()).await?.is_some());
    assert!(!b.reactor().store().is_purged(id).await?);
    let refused = states(hub.marker_pending(id).await?);
    assert_eq!(refused.len(), 1);
    assert!(refused[0].0 == "serve:peer" && refused[0].2);
    assert!(
        hub.load(Role::Serve, "peer")
            .await?
            .marker_refusals
            .contains(id)
    );
    assert_eq!(
        target.load(Role::Request, "peer").await?.dead_letters[0].error_type,
        "MARKER_REFUSED"
    );
    Ok(())
}

#[tokio::test]
async fn push_to_a_trusted_peer_and_hold_while_offline() -> Result<()> {
    let (a, hub) = node()?;
    let (b, client) = node()?;
    let hub = hub.with_purge_authorities([b.reactor().identity().did().into()])?;
    let peer = hub.peer(Subject::default());
    let doc = a.create_named(ph_examples::DRIVE, "shared").await?;
    let remote = Remote::drive("offline", &doc.header.id);
    client.sync(&remote, &peer, LIMIT).await?;
    b.delete(&doc.key(), Propagation::Orphan).await?;
    b.reactor().purge(&doc.header.id).await?;
    assert_eq!(
        states(client.marker_pending(&doc.header.id).await?),
        [("request:offline".into(), "connected", false)]
    );
    let exchange = client.sync(&remote, &peer, LIMIT).await?;
    assert_eq!(exchange.pushed, 1);
    assert!(client.marker_pending(&doc.header.id).await?.is_empty());
    assert!(a.reactor().store().is_purged(&doc.header.id).await?);
    Ok(())
}

/// How many refusals each poll has.
struct Polls(LocalPeer, Mutex<Vec<usize>>);
#[async_trait::async_trait]
impl ph_sync::Transport for Polls {
    async fn touch(&self, input: ph_sync::Touch) -> Result<ph_sync::Touched> {
        self.0.touch(input).await
    }
    async fn push(&self, page: &[ph_sync::Envelope], revision: Option<String>) -> Result<bool> {
        self.0.push(page, revision).await
    }
    async fn poll(&self, input: ph_sync::Poll) -> Result<ph_sync::Page> {
        let refusals = input.refusals.as_ref().map_or(0, Vec::len);
        self.1.lock().unwrap().push(refusals);
        self.0.poll(input).await
    }
}

/// A TypeScript server reads the first 100 of a poll and drops the others.
#[tokio::test]
async fn a_poll_has_no_more_refusals_than_typescript_reads() -> Result<()> {
    let (a, hub) = node()?;
    let (b, client) = node()?;
    let drive = a.create_named(ph_examples::DRIVE, "shared").await?;
    let remote = Remote::drive("peer", &drive.header.id);
    let peer = Polls(hub.peer(Subject::default()), Mutex::default());
    client.sync(&remote, &peer, LIMIT).await?;

    let mut state = client.load(Role::Request, "peer").await?;
    state.refusals = (0..150)
        .map(|i| ph_wire::Refusal {
            document_id: format!("erased-{i}"),
            branch: "main".into(),
            kind: Some("marker".into()),
        })
        .collect();
    let mut batch = ph_store::Commit::default();
    batch.put(
        "sync.channel",
        state.storage_key(),
        serde_json::json!(state),
    );
    b.reactor().store().commit(batch).await?;
    let client = SyncManager::new(b.reactor().clone());
    peer.1.lock().unwrap().clear();
    for _ in 0..3 {
        client.sync(&remote, &peer, LIMIT).await?;
    }
    let polls = peer.1.lock().unwrap().clone();
    let polls: Vec<_> = polls.into_iter().filter(|n| *n > 0).collect();
    assert_eq!(polls, [100, 50]);
    Ok(())
}

/// Nobody reads these documents.
#[derive(Default)]
struct Hides(Mutex<Vec<String>>);
impl ph_sync::Access for Hides {
    fn read(&self, _: &Subject, id: &str) -> Result<bool> {
        Ok(!self.0.lock().unwrap().iter().any(|hidden| hidden == id))
    }
    fn write(&self, actor: &Subject, id: &str, _: &str) -> Result<bool> {
        self.read(actor, id)
    }
}
/// The client loses its permissions as soon as a push has arrived.
struct Revokes(LocalPeer, Arc<Hides>, Vec<String>);
#[async_trait::async_trait]
impl ph_sync::Transport for Revokes {
    async fn touch(&self, input: ph_sync::Touch) -> Result<ph_sync::Touched> {
        self.0.touch(input).await
    }
    async fn push(&self, page: &[ph_sync::Envelope], revision: Option<String>) -> Result<bool> {
        let answer = self.0.push(page, revision).await;
        self.1.0.lock().unwrap().extend(self.2.iter().cloned());
        answer
    }
    async fn poll(&self, input: ph_sync::Poll) -> Result<ph_sync::Page> {
        self.0.poll(input).await
    }
}

/// A server, a client of it and a remote for its drive.
struct Pair {
    host: Client,
    client: Client,
    sync: SyncManager,
    drive: ph_sdk::DocumentKey,
    remote: Remote,
}
impl Pair {
    async fn new() -> Result<Self> {
        Self::with(ph_examples::registry()?).await
    }
    async fn with(models: ph_sdk::Registry) -> Result<Self> {
        Self::of(Client::new(Reactor::memory(models)?)).await
    }
    async fn of(host: Client) -> Result<Self> {
        let (client, sync) = node()?;
        let drive = host.create_named(ph_examples::DRIVE, "Hub").await?.key();
        let remote = Remote::drive("peer", &drive.document_id);
        Ok(Self {
            host,
            client,
            sync,
            drive,
            remote,
        })
    }
    /// The next start of the server, which takes the erasures of these keys.
    async fn server(&self, keys: &[&str]) -> Result<SyncManager> {
        let server = SyncManager::new(self.host.reactor().clone());
        let server = server.with_purge_authorities(keys.iter().map(|key| (*key).into()))?;
        server.join().await?;
        Ok(server)
    }
    async fn file(&self, name: &str) -> Result<ph_sdk::DocumentKey> {
        let drive = self.host.drive(&self.drive);
        Ok(drive.create(ph_examples::SPRINT, name, None).await?.key())
    }
}
async fn erase(client: &Client, file: &ph_sdk::DocumentKey) -> Result<()> {
    client.delete(file, Propagation::Orphan).await?;
    client.reactor().purge(&file.document_id).await
}

#[tokio::test]
async fn a_client_hears_of_a_refused_erasure_after_it_lost_its_access() -> Result<()> {
    // The server has no model for the other document.
    let mut models = ph_sdk::Registry::new();
    models.register(ph_examples::drive()?)?;
    let pair = Pair::with(models).await?;
    let hides = Arc::new(Hides::default());
    let own = pair.host.reactor().identity().did();
    let server = pair.server(&[own]).await?.with_access(hides.clone());
    let inner = pair.host.drive(&pair.drive);
    let gone = inner.create(ph_examples::DRIVE, "Gone", None).await?.key();
    let peer = server.peer(Subject::default());
    pair.sync.sync(&pair.remote, &peer, LIMIT).await?;
    let inner = pair.client.drive(&pair.drive);
    let other = inner
        .create(ph_examples::SPRINT, "Other", None)
        .await?
        .key();
    pair.sync.sync(&pair.remote, &peer, LIMIT).await?;
    let letters = async |hidden: &[&ph_sdk::DocumentKey]| {
        *hides.0.lock().unwrap() = hidden.iter().map(|key| key.document_id.clone()).collect();
        let progress = pair.sync.load(Role::Request, "peer").await?.progress;
        let poll = ph_sync::Poll {
            channel_id: "peer".into(),
            outbox_ack: progress.processed,
            outbox_latest: progress.seen,
            manifest_revision: Some(pair.sync.manifest().revision.clone()),
            refusals: None,
        };
        let page = ph_sync::Transport::poll(&peer, poll).await?;
        let ids = page.dead_letters.iter().map(|letter| &letter["documentId"]);
        anyhow::Ok(
            ids.map(|id| id.as_str().unwrap().to_owned())
                .collect::<Vec<_>>(),
        )
    };
    assert_eq!(
        letters(&[]).await?,
        std::slice::from_ref(&other.document_id)
    );
    assert!(letters(&[&other]).await?.is_empty());
    letters(&[]).await?;

    erase(&pair.client, &gone).await?;
    let ids = [&gone, &other].map(|key| key.document_id.clone());
    let revokes = Revokes(server.peer(Subject::default()), hides.clone(), ids.into());
    pair.sync.sync(&pair.remote, &revokes, LIMIT).await?;
    assert!(pair.host.read().get(&gone).await?.is_some());
    let pending = pair.sync.marker_pending(&gone.document_id).await?;
    assert!(pending.len() == 1 && pending[0].refused, "{pending:?}");
    assert_eq!(letters(&[&gone, &other]).await?, [gone.document_id]);
    Ok(())
}

#[tokio::test]
async fn a_server_that_takes_another_key_gets_a_refused_erasure_again() -> Result<()> {
    let pair = Pair::new().await?;
    let own = pair.host.reactor().identity().did().to_owned();
    let theirs = pair.client.reactor().identity().did().to_owned();
    let server = pair.server(&[&own]).await?;
    let file = pair.file("Gone").await?;
    let exchange = async |server: &SyncManager| {
        let peer = server.peer(Subject::default());
        pair.sync.sync(&pair.remote, &peer, LIMIT).await
    };
    exchange(&server).await?;
    erase(&pair.client, &file).await?;
    for server in [&server, &server, &pair.server(&[&own]).await?] {
        exchange(server).await?;
        let pending = pair.sync.marker_pending(&file.document_id).await?;
        assert!(pending.len() == 1 && pending[0].refused, "{pending:?}");
    }

    let server = pair.server(&[&own, &theirs]).await?;
    exchange(&server).await?;
    assert!(
        pair.host
            .reactor()
            .store()
            .is_purged(&file.document_id)
            .await?
    );
    exchange(&server).await?;
    assert_eq!(pair.sync.marker_pending(&file.document_id).await?, []);
    for (sync, role) in [(&server, Role::Serve), (&pair.sync, Role::Request)] {
        assert_eq!(sync.load(role, "peer").await?.dead_letters, []);
    }
    Ok(())
}

/// The server never gets the marker, because it refuses the request with it. It
/// takes the later edits, and confirms a higher position with them.
#[tokio::test]
async fn an_erasure_without_access_is_not_confirmed_by_later_edits() -> Result<()> {
    let pair = Pair::new().await?;
    let [own, theirs] = [&pair.host, &pair.client].map(|c| c.reactor().identity().did());
    let hides = Arc::new(Hides::default());
    let server = pair.server(&[own, theirs]).await?;
    let server = server.with_access(hides.clone());
    let peer = server.peer(Subject::default());
    let (gone, other) = (pair.file("Gone").await?, pair.file("Other").await?);
    pair.sync.sync(&pair.remote, &peer, LIMIT).await?;

    hides.0.lock().unwrap().push(gone.document_id.clone());
    erase(&pair.client, &gone).await?;
    for name in ["First", "Second", "Third"] {
        pair.client.rename(&other, name).await?;
        pair.sync.sync(&pair.remote, &peer, LIMIT).await?;
        let there = pair.host.read().require(&other).await?;
        assert_eq!(there.header.name, name);
        let channel = pair.sync.load(Role::Request, "peer").await?;
        let letters = channel.dead_letters.iter();
        let letters: Vec<_> = letters.map(|d| (&d.document_id, &*d.error_type)).collect();
        assert_eq!(letters, [(&gone.document_id, "MARKER_REFUSED")]);
        let pending = pair.sync.marker_pending(&gone.document_id).await?;
        assert!(pending.len() == 1 && pending[0].refused, "{pending:?}");
    }
    assert!(pair.host.read().get(&gone).await?.is_some());

    // The user can read it again, and asks for another attempt.
    hides.0.lock().unwrap().clear();
    let again = ph_sync::Repair::Rebuild;
    pair.sync.repair(Role::Request, "peer", again).await?;
    for _ in 0..2 {
        pair.sync.sync(&pair.remote, &peer, LIMIT).await?;
    }
    assert!(
        pair.host
            .reactor()
            .store()
            .is_purged(&gone.document_id)
            .await?
    );
    assert_eq!(pair.sync.marker_pending(&gone.document_id).await?, []);
    let channel = pair.sync.load(Role::Request, "peer").await?;
    assert_eq!(channel.dead_letters, []);
    Ok(())
}

/// The server takes the erasure now, but a write to the document runs.
#[tokio::test]
async fn an_erasure_that_waits_is_not_refused() -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let host = Reactor::builder(ph_examples::registry()?);
    let pair = Pair::of(Client::new(host.store(store.clone()).build()?)).await?;
    let own = pair.host.reactor().identity().did().to_owned();
    let theirs = pair.client.reactor().identity().did().to_owned();
    let server = pair.server(&[&own]).await?;
    let file = pair.file("Gone").await?;
    let exchange = async |server: &SyncManager| {
        let peer = server.peer(Subject::default());
        pair.sync.sync(&pair.remote, &peer, LIMIT).await
    };
    exchange(&server).await?;
    erase(&pair.client, &file).await?;
    exchange(&server).await?;

    let server = pair.server(&[&own, &theirs]).await?;
    store.held.store(true, SeqCst);
    let write = Action::new("SET_GOAL", json!({ "goal": "late" }));
    let write = pair.host.apply(&file, write);
    let exchanges = async {
        store.waiting.notified().await;
        for _ in 0..2 {
            exchange(&server).await?;
            assert!(!store.is_purged(&file.document_id).await?);
            let pending = pair.sync.marker_pending(&file.document_id).await?;
            assert!(pending.len() == 1 && !pending[0].refused, "{pending:?}");
        }
        store.held.store(false, SeqCst);
        anyhow::Ok(())
    };
    let (write, exchanges) = tokio::join!(write, exchanges);
    exchanges?;
    write?;
    for _ in 0..2 {
        exchange(&server).await?;
    }
    assert!(store.is_purged(&file.document_id).await?);
    assert_eq!(pair.sync.marker_pending(&file.document_id).await?, []);
    Ok(())
}

#[tokio::test]
async fn a_client_lists_only_some_of_many_refused_erasures() -> Result<()> {
    let pair = Pair::new().await?;
    let hub = pair.host.reactor().identity().did();
    let server = pair.server(&[hub]).await?;
    let own = pair.client.reactor().identity().did().to_owned();
    let sync = pair.sync.clone().with_purge_authorities([own])?;
    let peer = server.peer(Subject::default());
    let mut files = vec![];
    for n in 0..103 {
        files.push(pair.file(&format!("File {n}")).await?);
    }
    sync.sync(&pair.remote, &peer, LIMIT).await?;
    for file in &files {
        erase(&pair.host, file).await?;
    }
    for _ in 0..3 {
        sync.sync(&pair.remote, &peer, LIMIT).await?;
    }
    let channel = sync.load(Role::Request, "peer").await?;
    assert_eq!(channel.dead_letters.len(), 100);
    assert_eq!(channel.progress.unlisted_refusals, 3);
    assert_eq!(channel.refusals, []);
    // The server hears of each.
    for file in &files {
        assert!(pair.client.read().get(file).await?.is_some());
        let pending = server.marker_pending(&file.document_id).await?;
        assert!(pending.len() == 1 && pending[0].refused, "{pending:?}");
    }
    Ok(())
}
