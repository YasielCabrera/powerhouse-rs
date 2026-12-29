//! What earlier erasures cost a channel, and that its peer hears of each once.
use crate::watched::{Pause, Watched};
use anyhow::Result;
use ph_reactor::{MemoryStore, PURGED, PurgeOptions, Store};
use ph_sdk::{Action, Client, DocumentKey, Propagation, Reactor, Subject};
use ph_store::Commit;
use ph_sync::{
    Access, Exchange, Hold, LocalPeer, Manifest, Page, Poll, Remote, Role, SyncManager, Touch,
    Transport,
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};

const TIME: Duration = Duration::from_secs(20);
const CHANNEL: &str = "sync.channel";
const KEY: &str = "serve:laptop";

fn node(store: Arc<dyn Store>) -> Result<(Client, SyncManager)> {
    let reactor = Reactor::builder(ph_examples::registry()?).store(store);
    let reactor = reactor.build()?;
    Ok((reactor.clone().into(), SyncManager::new(reactor)))
}

/// The permissions in a process that started after the erasures. It knows only
/// this drive.
struct Later(String);
impl Access for Later {
    fn read(&self, _: &Subject, id: &str) -> Result<bool> {
        Ok(id == self.0)
    }
    fn write(&self, actor: &Subject, id: &str, _: &str) -> Result<bool> {
        self.read(actor, id)
    }
}

/// A server, and a client that maybe takes erasures.
struct Pair {
    store: Arc<Watched>,
    host: Client,
    server: SyncManager,
    drive: DocumentKey,
    sync: SyncManager,
}
impl Pair {
    async fn new(takes: bool) -> Result<Self> {
        let store = Watched::new(Arc::new(MemoryStore::default()));
        let (host, server) = node(store.clone())?;
        let drive = host.create_named(ph_examples::DRIVE, "Drive").await?.key();
        let (_, sync) = node(Arc::new(MemoryStore::default()))?;
        let mut pair = Self {
            store,
            host,
            server,
            drive,
            sync,
        };
        pair.take_erasures(takes)?;
        pair.poll().await?;
        Ok(pair)
    }
    fn take_erasures(&mut self, takes: bool) -> Result<()> {
        let key = self.host.reactor().identity().did().to_owned();
        let keys = takes.then_some(key);
        self.sync = self.sync.clone().with_purge_authorities(keys)?;
        Ok(())
    }
    /// Another process with the same store.
    fn restart(&mut self) -> Result<()> {
        let manifest = self.server.manifest().clone();
        let (host, server) = node(self.store.clone())?;
        let key = self.host.reactor().identity().did().to_owned();
        self.sync = self
            .sync
            .clone()
            .with_purge_authorities([key, host.reactor().identity().did().into()])?;
        (self.host, self.server) = (host, server.with_manifest(manifest)?);
        Ok(())
    }
    async fn poll(&self) -> Result<Exchange> {
        let remote = Remote::drive("laptop", &self.drive.document_id);
        let peer = self.server.peer(Subject::default());
        self.sync.sync(&remote, &peer, TIME).await
    }
    async fn add(&self, name: &str) -> Result<DocumentKey> {
        let drive = self.host.drive(&self.drive);
        Ok(drive.create(ph_examples::SPRINT, name, None).await?.key())
    }
    async fn purge(&self, file: &DocumentKey) -> Result<()> {
        self.host.delete(file, Propagation::Orphan).await?;
        let all = PurgeOptions::default();
        self.host
            .reactor()
            .purge_with(&file.document_id, all)
            .await?;
        Ok(())
    }
    async fn erase(&self, name: &str) -> Result<String> {
        let file = self.add(name).await?;
        self.purge(&file).await?;
        Ok(file.document_id)
    }
    async fn holds(&self) -> Result<Vec<Hold>> {
        let channel = self.server.load(Role::Serve, "laptop").await?;
        let holds = self.server.holds_of(&channel).await?;
        assert_eq!(channel.held(), holds.len());
        Ok(holds)
    }
    async fn record(&self) -> Result<Value> {
        let record = self.store.get(CHANNEL, KEY).await?;
        Ok(record.value.expect("a channel"))
    }
    async fn knows(&self, id: &str) -> Result<bool> {
        Ok(self.sync.reactor().store().is_purged(id).await?)
    }
}

#[tokio::test]
async fn a_held_erasure_keeps_its_time_and_ten_idle_polls_change_at_most_one_record() -> Result<()>
{
    let mut pair = Pair::new(false).await?;
    let first = pair.erase("First").await?;
    pair.poll().await?;
    let held = pair.holds().await?;
    assert_eq!(held.len(), 1);
    assert_eq!(held[0].document_id, first);
    assert_eq!(held[0].reason.protocol, "document-purge");

    // The clock moves on, so a new time would be another one.
    tokio::time::sleep(Duration::from_millis(5)).await;
    pair.store.take();
    for _ in 0..10 {
        pair.poll().await?;
    }
    let changed = pair.store.take().written;
    assert!(changed <= 1, "{changed}");
    assert_eq!(pair.holds().await?, held);
    // This changes the drive, so the channel looks for its documents again.
    pair.add("Another").await?;
    pair.poll().await?;
    assert_eq!(pair.holds().await?, held);
    let second = pair.erase("Second").await?;
    pair.poll().await?;
    let both = pair.holds().await?;
    assert_eq!(both.len(), 2);
    assert!(both.contains(&held[0]));

    pair.take_erasures(true)?;
    assert_eq!(pair.poll().await?.received, 2);
    assert!(pair.knows(&first).await? && pair.knows(&second).await?);
    assert_eq!(pair.poll().await?.received, 0);
    assert!(pair.holds().await?.is_empty());
    for id in [first, second] {
        assert!(pair.server.marker_pending(&id).await?.is_empty());
    }
    Ok(())
}

#[tokio::test]
async fn earlier_erasures_make_no_channel_and_no_poll_larger() -> Result<()> {
    for takes in [true, false] {
        let mut costs = vec![];
        for count in [5, 60] {
            let pair = Pair::new(takes).await?;
            for n in 0..count {
                pair.erase(&format!("File {n}")).await?;
            }
            for _ in 0..3 {
                pair.poll().await?;
            }
            let held = if takes { 0 } else { count };
            assert_eq!(pair.holds().await?.len(), held);
            pair.store.take_namespaces();
            pair.store.take();
            pair.poll().await?;
            let read = pair.store.take().read;
            assert_eq!(pair.store.take_namespaces().get(PURGED), None);
            costs.push((read, pair.record().await?.to_string().len()));
        }
        let [(few, small), (many, large)] = costs[..] else {
            panic!("two costs")
        };
        assert_eq!(few, many, "takes: {takes}");
        // Some positions have more digits.
        assert!(small.abs_diff(large) < 64, "takes: {takes}, {costs:?}");
    }
    Ok(())
}

/// The record names no erased document that the peer knows or cannot take. One
/// small record tells that the peer had it.
#[tokio::test]
async fn a_channel_does_not_repeat_the_ids_of_erased_documents() -> Result<()> {
    for takes in [true, false] {
        let pair = Pair::new(takes).await?;
        let file = pair.add("File").await?;
        pair.poll().await?;
        pair.purge(&file).await?;
        for _ in 0..3 {
            pair.poll().await?;
        }
        assert_eq!(pair.knows(&file.document_id).await?, takes);
        for (namespace, count) in [(CHANNEL, 0), ("sync.visible", 0), ("sync.created", 1)] {
            let rows = pair.store.scan(namespace, "", None, 100).await?;
            let texts = rows.iter().map(|row| format!("{} {}", row.key, row.value));
            let named = texts.filter(|text| text.contains(&file.document_id));
            assert_eq!(named.count(), count, "{namespace}");
        }
    }
    Ok(())
}

/// An erased document has no permissions, so a process that starts later cannot
/// tell from them that the client had it.
#[tokio::test]
async fn a_server_that_starts_after_an_erasure_still_holds_it() -> Result<()> {
    let mut pair = Pair::new(false).await?;
    let file = pair.add("File").await?;
    pair.poll().await?;
    pair.purge(&file).await?;
    pair.poll().await?;
    let id = &file.document_id;
    let held = pair.holds().await?;
    assert_eq!(held.len(), 1);

    pair.restart()?;
    let access = Later(pair.drive.document_id.clone());
    pair.server = pair.server.clone().with_access(Arc::new(access));
    assert_eq!(pair.holds().await?, held);
    assert_eq!(pair.server.marker_pending(id).await?[0].state, "held");
    assert_eq!(pair.poll().await?.received, 1);
    assert!(pair.knows(id).await?);
    assert!(pair.server.marker_pending(id).await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn a_sent_marker_waits_for_its_confirmation_after_a_restart() -> Result<()> {
    let store: Arc<dyn Store> = Arc::new(MemoryStore::default());
    let (host, server) = node(store.clone())?;
    let key: String = host.reactor().identity().did().into();
    let server = server.with_purge_authorities([key.clone()])?;
    let drive = host.create_named(ph_examples::DRIVE, "Drive").await?.key();
    let file = host.drive(&drive);
    let file = file.create(ph_examples::SPRINT, "File", None).await?.key();
    let peer = server.peer(Subject::default());
    peer.touch(laptop(server.manifest(), &drive)?).await?;
    let mut client = Counter::default();
    while client.poll(&peer, &server).await? {}

    host.delete(&file, Propagation::Orphan).await?;
    let id = file.document_id;
    let all = PurgeOptions::default();
    let marker = host.reactor().purge_with(&id, all).await?.marker.id;
    assert!(client.poll(&peer, &server).await?);
    assert_eq!(client.got.get(&marker), Some(&1));
    let (_, later) = node(store.clone())?;
    let later = later
        .with_purge_authorities([key])?
        .with_manifest(server.manifest().clone())?
        .with_access(Arc::new(Later(drive.document_id)));
    for server in [&server, &later] {
        assert_eq!(server.marker_pending(&id).await?.len(), 1);
    }
    let peer = later.peer(Subject::default());
    while client.poll(&peer, &later).await? {}
    assert!(later.marker_pending(&id).await?.is_empty());
    assert_eq!(client.got.get(&marker), Some(&1));
    Ok(())
}

/// The client stops to take erasures and starts again, with an update between.
#[tokio::test]
async fn a_peer_that_changes_its_mind_hears_of_each_erasure_once() -> Result<()> {
    let mut pair = Pair::new(true).await?;
    let first = pair.erase("First").await?;
    assert!(pair.poll().await?.received > 0);
    assert!(pair.knows(&first).await?);
    pair.poll().await?;
    pair.take_erasures(false)?;
    let second = pair.erase("Second").await?;
    pair.poll().await?;
    let held = pair.holds().await?;
    assert_eq!(held.len(), 1);
    assert_eq!(held[0].document_id, second);
    assert_eq!(pair.server.marker_pending(&second).await?[0].state, "held");
    pair.restart()?;
    assert_eq!(pair.poll().await?.received, 1);
    assert!(pair.knows(&second).await?);
    assert_eq!(pair.poll().await?.received, 0);
    assert!(pair.holds().await?.is_empty());
    Ok(())
}

/// An earlier version kept each confirmed erasure in the record.
#[tokio::test]
async fn the_confirmations_of_an_earlier_version_count_and_go() -> Result<()> {
    let mut pair = Pair::new(true).await?;
    let mut ids = vec![];
    for n in 0..20 {
        ids.push(pair.erase(&format!("File {n}")).await?);
    }
    for _ in 0..2 {
        pair.poll().await?;
    }
    let mut old = pair.record().await?;
    let size = old.to_string().len();
    old.as_object_mut().expect("a record").remove("erasures");
    let acks: BTreeMap<_, _> = ids.iter().zip(1_u64..).collect();
    old["markerAcks"] = json!(acks);
    let mut batch = Commit::default();
    batch.put(CHANNEL, KEY, old);
    pair.store.commit(batch).await?;

    // The client was away for this one.
    let last = pair.erase("Last").await?;
    pair.restart()?;
    // The client would have each of the others twice.
    assert_eq!(pair.poll().await?.duplicates, 0);
    assert!(pair.knows(&last).await?);
    for id in ids.iter().chain([&last]) {
        assert!(pair.server.marker_pending(id).await?.is_empty());
    }
    pair.poll().await?;
    let new = pair.record().await?;
    assert_eq!(new["markerAcks"], Value::Null);
    assert!(new.to_string().len() < size + 64, "{new}");
    Ok(())
}

#[tokio::test]
async fn the_holds_of_an_earlier_version_go_into_a_number() -> Result<()> {
    let mut pair = Pair::new(false).await?;
    let mut ids = vec![];
    for n in 0..20 {
        ids.push(pair.erase(&format!("File {n}")).await?);
    }
    pair.poll().await?;
    let mut old = pair.record().await?;
    let size = old.to_string().len();
    old.as_object_mut().expect("a record").remove("erasures");
    let holds = pair.holds().await?.into_iter();
    let holds: BTreeMap<_, _> = holds.map(|hold| (hold.document_id.clone(), hold)).collect();
    old["holds"] = json!(holds);
    let mut batch = Commit::default();
    batch.put(CHANNEL, KEY, old);
    pair.store.commit(batch).await?;

    let (_, server) = node(pair.store.clone())?;
    pair.server = server.with_manifest(pair.server.manifest().clone())?;
    assert_eq!(pair.holds().await?.len(), 20);
    pair.poll().await?;
    assert_eq!(pair.holds().await?.len(), 20);
    let new = pair.record().await?;
    assert_eq!(new["holds"], json!({}));
    assert!(new.to_string().len() < size + 64, "{new}");
    pair.take_erasures(true)?;
    pair.poll().await?;
    for id in &ids {
        assert!(pair.knows(id).await?);
    }
    Ok(())
}

/// Everybody can read everything. After the walk of a channel read this
/// document, the next question for the end of the log waits.
struct Walks {
    id: String,
    store: Arc<Watched>,
    left: Mutex<Vec<Pause>>,
}
impl Access for Walks {
    fn read(&self, _: &Subject, id: &str) -> Result<bool> {
        // It asks before and after it reads the document.
        let mut left = self.left.lock().unwrap();
        if id == self.id
            && let Some(pause) = left.pop()
            && left.is_empty()
        {
            *self.store.pause.lock().unwrap() = Some(pause);
        }
        Ok(true)
    }
    fn write(&self, _: &Subject, _: &str, _: &str) -> Result<bool> {
        Ok(true)
    }
}

/// The walk still finds the new document, and the look at the erasures after it
/// already has the erasure.
#[tokio::test]
async fn a_marker_survives_an_erasure_during_the_walk() -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let (host, server) = node(store.clone())?;
    let key: String = host.reactor().identity().did().into();
    let server = server.with_purge_authorities([key])?;
    let drive = host.create_named(ph_examples::DRIVE, "Drive").await?.key();
    let add = async |name: &str| {
        let drive = host.drive(&drive);
        anyhow::Ok(drive.create(ph_examples::SPRINT, name, None).await?.key())
    };
    let erase = async |file: &DocumentKey| {
        host.delete(file, Propagation::Orphan).await?;
        let (id, all) = (&file.document_id, PurgeOptions::default());
        anyhow::Ok(host.reactor().purge_with(id, all).await?.marker.id)
    };
    let gone = add("Gone").await?;
    let peer = server.peer(Subject::default());
    peer.touch(laptop(server.manifest(), &drive)?).await?;
    let mut client = Counter::default();
    while client.poll(&peer, &server).await? {}

    let first = erase(&gone).await?;
    let new = add("New").await?;
    let pause = Pause {
        namespace: "head",
        read: Arc::default(),
        resume: Arc::default(),
    };
    let server = server.with_access(Arc::new(Walks {
        id: new.document_id.clone(),
        store: store.clone(),
        left: Mutex::new(vec![pause.clone(), pause.clone()]),
    }));
    let peer = server.peer(Subject::default());
    let race = async {
        tokio::time::timeout(TIME, pause.read.notified()).await?;
        let marker = erase(&new).await?;
        pause.resume.notify_one();
        anyhow::Ok(marker)
    };
    let (_, second) = tokio::try_join!(client.poll(&peer, &server), race)?;
    // The walk was before the erasure.
    let visible = store.get("sync.visible", KEY).await?.value;
    assert!(json!(visible).to_string().contains(&new.document_id));
    while client.poll(&peer, &server).await? {}
    for marker in [first, second] {
        assert_eq!(client.got.get(&marker), Some(&1));
    }
    for id in [gone.document_id, new.document_id] {
        assert!(server.marker_pending(&id).await?.is_empty());
    }
    Ok(())
}

/// The client got a marker and starts again without support for it.
#[tokio::test]
async fn a_client_can_confirm_a_marker_after_it_stops_to_take_them() -> Result<()> {
    let (host, server) = node(Arc::new(MemoryStore::default()))?;
    let key: String = host.reactor().identity().did().into();
    let server = server.with_purge_authorities([key.clone()])?;
    let drive = host.create_named(ph_examples::DRIVE, "Drive").await?.key();
    let peer = server.peer(Subject::default());
    peer.touch(laptop(server.manifest(), &drive)?).await?;
    let mut client = Counter::default();
    while client.poll(&peer, &server).await? {}
    let erase = async |name: &str| {
        let file = host.drive(&drive);
        let file = file.create(ph_examples::SPRINT, name, None).await?.key();
        host.delete(&file, Propagation::Orphan).await?;
        let (id, all) = (file.document_id, PurgeOptions::default());
        let marker = host.reactor().purge_with(&id, all).await?.marker.id;
        anyhow::Ok((id, marker))
    };
    let (id, marker) = erase("File").await?;
    assert!(client.poll(&peer, &server).await?);
    assert_eq!(client.got.get(&marker), Some(&1));

    let quiet = server.clone().with_purge_authorities(None)?;
    peer.touch(laptop(quiet.manifest(), &drive)?).await?;
    client.poll(&peer, &quiet).await?;
    assert!(server.marker_pending(&id).await?.is_empty());
    assert_eq!(server.load(Role::Serve, "laptop").await?.held(), 0);
    let takes = quiet.with_purge_authorities([key.clone()])?;
    peer.touch(laptop(takes.manifest(), &drive)?).await?;
    while client.poll(&peer, &takes).await? {}
    assert_eq!(client.got.get(&marker), Some(&1));

    // It refuses this one, and takes it back.
    let (id, marker) = erase("Refused").await?;
    assert!(client.poll(&peer, &takes).await?);
    let poll: Poll = serde_json::from_value(json!({
        "channelId": "laptop", "outboxAck": client.ack, "outboxLatest": client.ack,
        "manifestRevision": takes.manifest().revision,
        "refusals": [{"documentId": id, "branch": "main", "kind": "marker"}],
    }))?;
    peer.poll(poll).await?;
    assert!(server.marker_pending(&id).await?[0].refused);
    let quiet = takes.with_purge_authorities(None)?;
    peer.touch(laptop(quiet.manifest(), &drive)?).await?;
    let takes = quiet.with_purge_authorities([key.clone()])?;
    peer.touch(laptop(takes.manifest(), &drive)?).await?;
    // The answer with the marker gets lost, and then it takes none again.
    let ack = client.ack;
    assert!(client.poll(&peer, &takes).await?);
    assert_eq!(client.got.get(&marker), Some(&2));
    client.ack = ack;
    let quiet = takes.with_purge_authorities(None)?;
    peer.touch(laptop(quiet.manifest(), &drive)?).await?;
    client.poll(&peer, &quiet).await?;
    let pending = server.marker_pending(&id).await?;
    assert_eq!((pending[0].state, pending[0].refused), ("held", false));
    let channel = server.load(Role::Serve, "laptop").await?;
    assert_eq!(channel.held(), 1);
    assert_eq!(server.holds_of(&channel).await?[0].document_id, id);
    let takes = quiet.with_purge_authorities([key])?;
    peer.touch(laptop(takes.manifest(), &drive)?).await?;
    while client.poll(&peer, &takes).await? {}
    assert_eq!(client.got.get(&marker), Some(&3));
    assert!(server.marker_pending(&id).await?.is_empty());
    Ok(())
}

/// The first call of a client with this manifest.
fn laptop(manifest: &Manifest, drive: &DocumentKey) -> Result<Touch> {
    Ok(serde_json::from_value(json!({
        "id": "laptop", "name": "laptop",
        "collectionId": format!("drive.main.{}", drive.document_id),
        "filter": {"documentId": [], "scope": [], "branch": "main"},
        "sinceTimestampUtcMs": "0", "manifest": manifest,
    }))?)
}
/// A client that only counts what it gets.
#[derive(Default)]
struct Counter {
    ack: u64,
    got: BTreeMap<String, usize>,
}
impl Counter {
    async fn poll(&mut self, peer: &LocalPeer, server: &SyncManager) -> Result<bool> {
        let poll: Poll = serde_json::from_value(json!({
            "channelId": "laptop", "outboxAck": self.ack, "outboxLatest": self.ack,
            "manifestRevision": server.manifest().revision,
        }))?;
        let page: Page = peer.poll(poll).await?;
        let before = self.ack;
        for row in page.envelopes.iter().flat_map(|e| e.rows()) {
            assert!(row.context.ordinal > self.ack);
            self.ack = row.context.ordinal;
            *self.got.entry(row.operation.id.clone()).or_default() += 1;
        }
        Ok(self.ack > before)
    }
}

/// The server starts again at any time, and its pages are smaller than what
/// waits.
#[tokio::test]
async fn each_marker_arrives_once_whenever_the_server_starts_again() -> Result<()> {
    for seed in 1..=8_u64 {
        let mut state = seed * 0x9E37_79B9;
        let mut next = |limit: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % limit
        };
        let store: Arc<dyn Store> = Arc::new(MemoryStore::default());
        let (host, server) = node(store.clone())?;
        let key: String = host.reactor().identity().did().into();
        let mut server = server
            .with_purge_authorities([key.clone()])?
            .with_page_size(2);
        let drive = host.create_named(ph_examples::DRIVE, "Drive").await?.key();
        let touch = laptop(server.manifest(), &drive)?;
        server.peer(Subject::default()).touch(touch).await?;
        let mut client = Counter::default();
        let (mut files, mut erased) = (vec![], vec![]);
        for step in 0..80 {
            match next(6) {
                0 | 1 => {
                    let drive = host.drive(&drive);
                    let name = format!("File {step}");
                    let file = drive.create(ph_examples::SPRINT, &name, None).await?;
                    files.push(file.key());
                }
                2 if !files.is_empty() => {
                    let file = files.remove(next(files.len() as u64) as usize);
                    host.delete(&file, Propagation::Orphan).await?;
                    let id = file.document_id;
                    let all = PurgeOptions::default();
                    let record = host.reactor().purge_with(&id, all).await?;
                    erased.push((id, record.marker.id));
                }
                3 => {
                    let manifest = server.manifest().clone();
                    let (_, other) = node(store.clone())?;
                    let other = other.with_purge_authorities([key.clone()])?;
                    server = other.with_manifest(manifest)?.with_page_size(2);
                }
                4 => {
                    let goal = json!({"goal": format!("Goal {step}")});
                    if let Some(file) = files.last() {
                        host.apply(file, Action::new("SET_GOAL", goal)).await?;
                    }
                }
                _ => {
                    client
                        .poll(&server.peer(Subject::default()), &server)
                        .await?;
                }
            }
        }
        while client
            .poll(&server.peer(Subject::default()), &server)
            .await?
        {}
        assert!(!erased.is_empty());
        for (id, marker) in &erased {
            assert_eq!(client.got.get(marker), Some(&1), "seed {seed}: {id}");
            assert!(server.marker_pending(id).await?.is_empty());
        }
    }
    Ok(())
}
