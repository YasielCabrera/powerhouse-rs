//! What the store has of a channel, and what the log gives again.
use crate::watched::{Pause, Watched};
use anyhow::{Context, Result};
use ph_reactor::{MemoryStore, Store};
use ph_sdk::{AUTH, Action, Client, DocumentKey, Propagation, Reactor, Relationship, Subject};
use ph_store::Commit;
use ph_sync::{
    Envelope, LocalPeer, Page, Poll, Remote, Role, Silence, SyncManager, Touch, Transport,
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    sync::{Arc, atomic::Ordering::SeqCst},
    time::Duration,
};

const TIME: Duration = Duration::from_secs(30);
const ID: &str = "laptop";
const CHANNEL: &str = "sync.channel";
const KEY: &str = "serve:laptop";
const PURGED: &str = "reactor.purged";
/// What a channel has beside its state, one record for each item.
const REST: [&str; 3] = ["sync.created", "sync.inbox", "sync.quarantine"];

fn node(store: Arc<dyn Store>) -> Result<(Client, SyncManager)> {
    let reactor = Reactor::builder(ph_examples::registry()?).store(store);
    let reactor = reactor.build()?;
    Ok((reactor.clone().into(), SyncManager::new(reactor)))
}
/// Another process of the same server.
fn restart(store: &Arc<dyn Store>, before: &SyncManager) -> Result<SyncManager> {
    let (_, next) = node(store.clone())?;
    next.with_purge_authorities([before.reactor().identity().did().into()])?
        .with_manifest(before.manifest().clone())
}
fn goal(n: usize) -> Action {
    Action::new("SET_GOAL", json!({"goal":format!("Goal {n}")}))
}
async fn add(client: &Client, drive: &DocumentKey, name: &str) -> Result<DocumentKey> {
    let drive = client.drive(drive);
    Ok(drive.create(ph_examples::SPRINT, name, None).await?.key())
}
async fn edit(client: &Client, key: &DocumentKey, count: usize) -> Result<()> {
    let mut left = count;
    while left > 0 {
        let part = left.min(100);
        let job = client.execute(key, (0..part).map(goal).collect()).await?;
        job.document().await?;
        left -= part;
    }
    Ok(())
}
async fn record(store: &Arc<dyn Store>, key: &str) -> Result<Value> {
    Ok(store.get(CHANNEL, key).await?.value.expect("a channel"))
}

/// A client that keeps what it got.
#[derive(Clone)]
struct Laptop {
    ack: u64,
    /// How often each operation came, by its id.
    got: BTreeMap<String, usize>,
    /// The operation at each position.
    places: BTreeMap<u64, String>,
}
impl Laptop {
    async fn open(server: &SyncManager, drive: &DocumentKey) -> Result<Self> {
        let touch: Touch = serde_json::from_value(json!({
            "id": ID, "name": ID, "collectionId": format!("drive.main.{}", drive.document_id),
            "filter": {"documentId": [], "scope": [], "branch": "main"},
            "sinceTimestampUtcMs": "0", "manifest": server.manifest(),
        }))?;
        server.peer(Subject::default()).touch(touch).await?;
        let (got, places) = Default::default();
        Ok(Self {
            ack: 0,
            got,
            places,
        })
    }
    async fn page(&self, peer: &LocalPeer, server: &SyncManager) -> Result<Page> {
        let poll: Poll = serde_json::from_value(json!({
            "channelId": ID, "outboxAck": self.ack, "outboxLatest": self.ack,
            "manifestRevision": server.manifest().revision,
        }))?;
        peer.poll(poll).await
    }
    /// Take the next operations. False if there were none.
    async fn poll(&mut self, server: &SyncManager) -> Result<bool> {
        let page = self.page(&server.peer(Subject::default()), server).await?;
        let rows = page.envelopes.iter().flat_map(|e| e.rows());
        let before = self.ack;
        for row in rows {
            assert!(row.context.ordinal > self.ack);
            self.ack = row.context.ordinal;
            self.places.insert(self.ack, row.operation.id.clone());
            *self.got.entry(row.operation.id.clone()).or_default() += 1;
        }
        Ok(self.ack > before)
    }
}

#[tokio::test]
async fn a_long_queue_stays_out_of_the_record_of_the_channel() -> Result<()> {
    let store: Arc<dyn Store> = Arc::new(MemoryStore::default());
    let (host, server) = node(store.clone())?;
    let drive = host.create_named(ph_examples::DRIVE, "Drive").await?.key();
    let file = add(&host, &drive, "File").await?;
    let mut laptop = Laptop::open(&server, &drive).await?;
    while laptop.poll(&server).await? {}
    let known = laptop.got.len();
    edit(&host, &file, 8192).await?;
    let mut largest = 0;
    while laptop.poll(&server).await? {
        let size = record(&store, KEY).await?.to_string().len();
        largest = largest.max(size);
    }
    assert!(largest < 16 * 1024, "{largest}");
    assert_eq!(laptop.got.len(), known + 8192);
    assert!(laptop.got.values().all(|times| *times == 1));
    Ok(())
}

/// The client asks again, because the answer did not arrive. The server that
/// answers now has only the store.
#[tokio::test]
async fn another_process_sends_the_same_operations_at_the_same_places() -> Result<()> {
    let store: Arc<dyn Store> = Arc::new(MemoryStore::default());
    let (host, server) = node(store.clone())?;
    let drive = host.create_named(ph_examples::DRIVE, "Drive").await?.key();
    let mut laptop = Laptop::open(&server, &drive).await?;
    for n in 0..4 {
        let file = add(&host, &drive, &format!("File {n}")).await?;
        edit(&host, &file, 100).await?;
    }
    laptop.poll(&server).await?;
    let lost = laptop
        .page(&server.peer(Subject::default()), &server)
        .await?;
    assert!(!lost.envelopes.is_empty());

    // One process goes on, and with a copy of its store another one starts for
    // each poll.
    let copy = MemoryStore::default();
    copy.restore(store.export().await?).await?;
    let copy: Arc<dyn Store> = Arc::new(copy);
    let mut other = laptop.clone();
    let next = restart(&copy, &server)?;
    let again = other.page(&next.peer(Subject::default()), &next).await?;
    assert_eq!(json!(lost.envelopes), json!(again.envelopes));
    while laptop.poll(&server).await? {}
    while other.poll(&restart(&copy, &server)?).await? {}
    assert!(laptop.places.len() > 400);
    assert_eq!(laptop.places, other.places);
    Ok(())
}

/// An earlier version stored the whole queue.
#[tokio::test]
async fn the_queue_of_an_earlier_version_goes_on() -> Result<()> {
    let store: Arc<dyn Store> = Arc::new(MemoryStore::default());
    let (host, server) = node(store.clone())?;
    let drive = host.create_named(ph_examples::DRIVE, "Drive").await?.key();
    let file = add(&host, &drive, "File").await?;
    edit(&host, &file, 300).await?;
    let mut laptop = Laptop::open(&server, &drive).await?;
    laptop.poll(&server).await?;
    laptop.poll(&server).await?;

    let head = store.head().await?;
    let mut old = record(&store, KEY).await?;
    let first = old["progress"]["scanned"].as_u64().unwrap() + 1;
    let mut last = old["progress"]["emitted"].as_u64().unwrap();
    for event in store.events_at(&(first..=head).collect::<Vec<_>>()).await? {
        last += 1;
        let pointer = json!({"marker":false,"source":event.ordinal,"ordinal":last,
            "id":event.stream.document_id,"scope":event.stream.scope,"sent":false});
        old["outbox"].as_array_mut().unwrap().push(pointer);
    }
    old.as_object_mut().unwrap().remove("unsent");
    old["progress"]["scanned"] = head.into();
    old["progress"]["allocated"] = last.into();
    // It also kept the documents that the client made.
    let made: Vec<_> = (0..1000).map(|n| format!("made-{n}")).collect();
    old["created"] = json!(made);
    let mut batch = Commit::default();
    batch.put(CHANNEL, KEY, old);
    store.commit(batch).await?;

    edit(&host, &file, 200).await?;
    let server = restart(&store, &server)?;
    while laptop.poll(&server).await? {}
    let all: Vec<_> = (1..=store.head().await?).collect();
    assert_eq!(laptop.got.len(), store.events_at(&all).await?.len());
    assert!(laptop.got.values().all(|times| *times == 1));
    assert!(record(&store, KEY).await?.to_string().len() < 16 * 1024);
    let created = store.scan("sync.created", "", None, 2000).await?;
    assert_eq!(created.len(), 1000);
    assert!(
        server
            .peers_of_drive(&drive.document_id)
            .await?
            .created
            .len()
            == 1000
    );
    Ok(())
}

/// Documents come, go and change while the client takes page after page, and
/// the server starts again at any time.
#[tokio::test]
async fn each_operation_arrives_once_whenever_the_server_starts_again() -> Result<()> {
    for seed in 1..=12_u64 {
        let mut state = seed * 0x9E37_79B9;
        let mut next = |limit: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % limit
        };
        let store: Arc<dyn Store> = Arc::new(MemoryStore::default());
        let (host, server) = node(store.clone())?;
        let mut server = server.with_page_size(8);
        let drive = host.create_named(ph_examples::DRIVE, "Drive").await?.key();
        let mut laptop = Laptop::open(&server, &drive).await?;
        let mut files = vec![add(&host, &drive, "First").await?];
        let mut apart = vec![];
        for step in 0..60 {
            match next(8) {
                0 => files.push(add(&host, &drive, &format!("File {step}")).await?),
                1 => apart.push(host.create_named(ph_examples::SPRINT, "Apart").await?.key()),
                2 if !apart.is_empty() => {
                    // Its history begins before what the client has.
                    let file = apart.remove(next(apart.len() as u64) as usize);
                    let doc = host.read().require(&file).await?;
                    host.drive(&drive).add(&doc, None).await?;
                    files.push(file);
                }
                3 if !apart.is_empty() => {
                    let file = &apart[next(apart.len() as u64) as usize];
                    edit(&host, file, 5).await?;
                }
                4 => server = restart(&store, &server)?.with_page_size(8),
                5 | 6 => drop(laptop.poll(&server).await?),
                _ => {
                    let file = &files[next(files.len() as u64) as usize];
                    edit(&host, file, 1 + next(12) as usize).await?;
                }
            }
        }
        while laptop.poll(&server).await? {}
        let mut expected = 0;
        for key in files.iter().chain([&drive]) {
            let events = store.document(&key.document_id, "main", 0, 10_000).await?;
            for event in &events {
                let times = laptop.got.get(&event.operation_id);
                assert_eq!(times, Some(&1), "seed {seed}: {event:?}");
            }
            expected += events.len();
        }
        assert_eq!(laptop.got.len(), expected, "seed {seed}");
    }
    Ok(())
}

#[tokio::test]
async fn the_documents_that_a_client_made_stay_out_of_the_record() -> Result<()> {
    let store: Arc<dyn Store> = Arc::new(MemoryStore::default());
    let (host, server) = node(store.clone())?;
    let server = server.with_purge_authorities([host.reactor().identity().did().into()])?;
    let drive = host.create_named(ph_examples::DRIVE, "Drive").await?.key();
    let (client, sync) = node(Arc::new(MemoryStore::default()))?;
    let sync = sync.with_purge_authorities([host.reactor().identity().did().into()])?;
    let remote = Remote::drive(ID, &drive.document_id);
    let exchange = async |server: &SyncManager| {
        let peer = server.peer(Subject::default());
        sync.sync(&remote, &peer, TIME).await
    };
    exchange(&server).await?;
    let mut sizes = vec![];
    let mut last = None;
    for _ in 0..2 {
        for n in 0..60 {
            last = Some(add(&client, &drive, &format!("File {n}")).await?);
        }
        exchange(&server).await?;
        exchange(&server).await?;
        sizes.push(record(&store, KEY).await?.to_string().len());
    }
    assert!(sizes[0].abs_diff(sizes[1]) < 100, "{sizes:?}");
    assert!(sizes[1] < 4096, "{sizes:?}");
    let created = store.scan("sync.created", "", None, 1000).await?;
    assert_eq!(created.len(), 120);

    // The client made this document and left it. It still gets the marker.
    let file = last.expect("a document");
    host.delete(&file, Propagation::Orphan).await?;
    let id = file.document_id;
    let pending = server.delete_pending(&id).await?;
    assert_eq!(pending.len(), 1);
    exchange(&server).await?;
    exchange(&server).await?;
    assert!(server.delete_pending(&id).await?.is_empty());
    host.reactor()
        .purge_with(&id, ph_reactor::PurgeOptions::default())
        .await?;
    assert_eq!(server.marker_pending(&id).await?.len(), 1);
    let server = restart(&store, &server)?.with_purge_authorities([host
        .reactor()
        .identity()
        .did()
        .into()])?;
    exchange(&server).await?;
    exchange(&server).await?;
    assert!(sync.reactor().store().is_purged(&id).await?);
    assert!(server.marker_pending(&id).await?.is_empty());

    server.remove(Role::Serve, ID).await?;
    for namespace in ["sync.created", "sync.visible", CHANNEL] {
        assert!(store.scan(namespace, "", None, 1).await?.is_empty());
    }
    Ok(())
}

/// Put the last exchange of all channels this number of days back.
async fn age(store: &Arc<dyn Store>, days: i64) -> Result<()> {
    let mut batch = Commit::default();
    for mut entry in store.scan(CHANNEL, "", None, 1000).await? {
        for time in ["lastExchangeAt", "peerReceivedAt"] {
            if let Some(at) = entry.value[time].as_i64() {
                entry.value[time] = (at - days * DAY).into();
            }
        }
        batch.put(CHANNEL, entry.key, entry.value);
    }
    store.commit(batch).await?;
    Ok(())
}
const DAY: i64 = 24 * 60 * 60 * 1000;
const SWEEP: &str = "sync.sweep";

fn silence() -> Silence {
    let days = |days: u64| Duration::from_secs(days * 24 * 60 * 60);
    Silence {
        age: days(90),
        grace: days(7),
        erasing: Default::default(),
    }
}
async fn pass(server: &SyncManager, silence: &Silence) -> Result<usize> {
    let (mut count, mut after) = (0, None);
    while let Some(removed) = server.forget_silent_page(silence, &mut after, 2).await? {
        count += removed.removed;
    }
    Ok(count)
}
/// The server looked at the channels yesterday, and each day before.
async fn yesterday(server: &SyncManager) -> Result<()> {
    let now = ph_wire::parse_millis(&ph_wire::timestamp())?;
    let mut batch = Commit::default();
    batch.put(SWEEP, "pass", json!({"at": now - DAY, "from": now - DAY}));
    server.reactor().store().commit(batch).await?;
    Ok(())
}
/// Look at all channels. Returns the number of the removed ones.
async fn sweep(server: &SyncManager) -> Result<usize> {
    yesterday(server).await?;
    pass(server, &silence()).await
}
async fn namespaces(store: &Arc<dyn Store>) -> Result<Vec<&'static str>> {
    let mut found = vec![];
    for namespace in [CHANNEL, "sync.visible", "sync.created", "sync.drive"] {
        if !store.scan(namespace, "", None, 1).await?.is_empty() {
            found.push(namespace);
        }
    }
    Ok(found)
}

#[tokio::test]
async fn the_channel_of_a_silent_client_goes_and_the_client_can_return() -> Result<()> {
    let store: Arc<dyn Store> = Arc::new(MemoryStore::default());
    let (host, server) = node(store.clone())?;
    let drive = host.create_named(ph_examples::DRIVE, "Drive").await?.key();
    let file = add(&host, &drive, "File").await?;
    let (client, sync) = node(Arc::new(MemoryStore::default()))?;
    let remote = Remote::drive(ID, &drive.document_id);
    let peer = server.peer(Subject::default());
    sync.sync(&remote, &peer, TIME).await?;
    let own = add(&client, &drive, "Made there").await?;
    sync.sync(&remote, &peer, TIME).await?;
    assert_eq!(server.totals().await?.channels, 1);

    age(&store, 89).await?;
    assert_eq!(sweep(&server).await?, 0);
    age(&store, 2).await?;
    let known = namespaces(&store).await?;
    assert_eq!(known.len(), 4, "{known:?}");
    assert_eq!(sweep(&server).await?, 1);
    assert_eq!(namespaces(&store).await?, [""; 0]);
    assert_eq!(server.totals().await?.channels, 0);

    host.apply(&file, goal(7)).await?;
    let new = add(&host, &drive, "New").await?;
    client.apply(&own, goal(8)).await?;
    sync.sync(&remote, &peer, TIME).await?;
    let goal_of = async |client: &Client, key: &DocumentKey| {
        let state = client.read().require(key).await?.state;
        anyhow::Ok(state[ph_sdk::GLOBAL]["goal"].clone())
    };
    assert_eq!(goal_of(&client, &file).await?, "Goal 7");
    assert_eq!(goal_of(&host, &own).await?, "Goal 8");
    assert!(client.read().get(&new).await?.is_some());
    assert_eq!(server.totals().await?.channels, 1);

    // A device that lost its data under the same name.
    let (fresh, sync) = node(Arc::new(MemoryStore::default()))?;
    age(&store, 91).await?;
    assert_eq!(sweep(&server).await?, 1);
    sync.sync(&remote, &peer, TIME).await?;
    for key in [&drive, &file, &own, &new] {
        assert!(fresh.read().get(key).await?.is_some());
    }
    Ok(())
}

#[tokio::test]
async fn a_silent_channel_with_something_to_do_stays() -> Result<()> {
    let store: Arc<dyn Store> = Arc::new(MemoryStore::default());
    let (host, server) = node(store.clone())?;
    let server = server.with_purge_authorities([host.reactor().identity().did().into()])?;
    let drive = host.create_named(ph_examples::DRIVE, "Drive").await?.key();
    let file = add(&host, &drive, "File").await?;
    let (_, sync) = node(Arc::new(MemoryStore::default()))?;
    let peer = server.peer(Subject::default());
    let remote = Remote::drive(ID, &drive.document_id);
    sync.sync(&remote, &peer, TIME).await?;

    let set = async |field: &str, value: Value| {
        let mut channel = record(&store, KEY).await?;
        channel[field] = value;
        let mut batch = Commit::default();
        batch.put(CHANNEL, KEY, channel);
        store.commit(batch).await?;
        anyhow::Ok(())
    };
    age(&store, 100).await?;
    set("staged", json!(3)).await?;
    assert_eq!(sweep(&server).await?, 0);
    set("staged", json!(0)).await?;

    // The client was gone at the time of the deletion and of the erasure.
    let id = file.document_id.clone();
    host.delete(&file, Propagation::Orphan).await?;
    assert_eq!(server.delete_pending(&id).await?.len(), 1);
    assert_eq!(sweep(&server).await?, 0);
    age(&store, 250).await?;
    assert_eq!(sweep(&server).await?, 0);
    let all = ph_reactor::PurgeOptions::default();
    host.reactor().purge_with(&id, all).await?;
    assert_eq!(server.marker_pending(&id).await?.len(), 1);
    assert_eq!(sweep(&server).await?, 0);

    // The erasure does not wait for ever, if it is not a part of a request.
    let mut marker = store.get(PURGED, &id).await?.value.expect("a marker");
    marker["erasedAt"] = (marker["erasedAt"].as_i64().unwrap() - 8 * DAY).into();
    let mut batch = Commit::default();
    batch.put(PURGED, &id, marker);
    store.commit(batch).await?;
    let server = restart(&store, &server)?;
    yesterday(&server).await?;
    let mut silence = silence();
    silence.erasing.insert(id);
    assert_eq!(pass(&server, &silence).await?, 0);
    silence.erasing.clear();
    assert_eq!(pass(&server, &silence).await?, 1);
    Ok(())
}

/// The deletion that a client did not hear of keeps its channel for four times
/// the age, and an erasure that did not end still keeps it then.
#[tokio::test]
async fn a_deletion_keeps_a_silent_channel_for_a_year() -> Result<()> {
    let store: Arc<dyn Store> = Arc::new(MemoryStore::default());
    let (host, server) = node(store.clone())?;
    let drive = host.create_named(ph_examples::DRIVE, "Drive").await?.key();
    let file = add(&host, &drive, "File").await?;
    let mut laptop = Laptop::open(&server, &drive).await?;
    while laptop.poll(&server).await? {}
    host.delete(&file, Propagation::Orphan).await?;
    age(&store, 359).await?;
    assert_eq!(sweep(&server).await?, 0);
    age(&store, 2).await?;
    yesterday(&server).await?;
    let mut silence = silence();
    silence.erasing.insert(file.document_id);
    assert_eq!(pass(&server, &silence).await?, 0);
    silence.erasing.clear();
    assert_eq!(pass(&server, &silence).await?, 1);
    Ok(())
}

/// A page reads the heads of the documents that each client has.
#[tokio::test]
async fn a_page_ends_after_enough_documents() -> Result<()> {
    let store: Arc<dyn Store> = Arc::new(MemoryStore::default());
    let (host, server) = node(store.clone())?;
    let drive = host.create_named(ph_examples::DRIVE, "Drive").await?.key();
    for n in 0..10 {
        add(&host, &drive, &format!("File {n}")).await?;
    }
    for n in 0..6 {
        let (_, sync) = node(Arc::new(MemoryStore::default()))?;
        let remote = Remote::drive(&format!("laptop-{n}"), &drive.document_id);
        sync.sync(&remote, &server.peer(Subject::default()), TIME)
            .await?;
    }
    age(&store, 100).await?;
    yesterday(&server).await?;
    let (mut place, mut pages) = (None, vec![]);
    while let Some(page) = server
        .forget_silent_page(&silence(), &mut place, 20)
        .await?
    {
        pages.push((page.removed, page.rows));
    }
    // Two clients with 11 documents each, and the channels that are left.
    assert_eq!(pages, [(2, 22 + 6), (2, 22 + 4), (2, 22 + 2)]);
    Ok(())
}

/// The search for the documents that a client made reads a record for each
/// erasure, also if there is none.
#[tokio::test]
async fn a_page_counts_the_erasures_that_it_looks_for() -> Result<()> {
    let store: Arc<dyn Store> = Arc::new(MemoryStore::default());
    let (host, server) = node(store.clone())?;
    let drive = host.create_named(ph_examples::DRIVE, "Drive").await?.key();
    for n in 0..4 {
        let (_, sync) = node(Arc::new(MemoryStore::default()))?;
        let remote = Remote::drive(&format!("laptop-{n}"), &drive.document_id);
        let peer = server.peer(Subject::default());
        sync.sync(&remote, &peer, TIME).await?;
    }
    age(&store, 361).await?;
    yesterday(&server).await?;
    let mut silence = silence();
    let erasing = (0..30).map(|n| format!("erased-{n}"));
    silence.erasing.extend(erasing);
    let page = server.forget_silent_page(&silence, &mut None, 20).await?;
    assert_eq!(
        page.map(|page| (page.removed, page.rows)),
        Some((1, 30 + 4))
    );
    Ok(())
}

/// One channel can be more than a Worker can do before it ends.
#[tokio::test]
async fn a_next_start_goes_on_after_the_channel_that_ended_it() -> Result<()> {
    let watched = Watched::new(Arc::new(MemoryStore::default()));
    let store: Arc<dyn Store> = watched.clone();
    let (host, server) = node(store.clone())?;
    let drive = host.create_named(ph_examples::DRIVE, "Drive").await?.key();
    for n in 0..3 {
        let (_, sync) = node(Arc::new(MemoryStore::default()))?;
        let remote = Remote::drive(&format!("laptop-{n}"), &drive.document_id);
        let peer = server.peer(Subject::default());
        sync.sync(&remote, &peer, TIME).await?;
    }
    age(&store, 100).await?;
    yesterday(&server).await?;
    // The program ends while it looks at the second channel.
    let left = async || {
        let left = store.scan(CHANNEL, "", None, 9).await?;
        let left = left.into_iter().map(|entry| entry.key);
        anyhow::Ok(left.collect::<Vec<_>>())
    };
    assert_eq!(left().await?.len(), 3);
    let (mut place, silence) = (None, silence());
    server.forget_silent_page(&silence, &mut place, 1).await?;
    assert_eq!(left().await?.len(), 2);
    watched.commits.store(1, SeqCst);
    let ended = server.forget_silent_page(&silence, &mut place, 1).await;
    assert!(ended.is_err());
    watched.commits.store(usize::MAX, SeqCst);
    let next = restart(&store, &server)?;
    assert_eq!(pass(&next, &silence).await?, 1);
    assert_eq!(left().await?, ["serve:laptop-1"]);
    // The next round looks at all of them.
    assert_eq!(pass(&next, &silence).await?, 1);
    assert!(left().await?.is_empty());
    Ok(())
}

/// The clock jumps after the first page.
#[tokio::test]
async fn a_round_keeps_its_time() -> Result<()> {
    let store: Arc<dyn Store> = Arc::new(MemoryStore::default());
    let (host, server) = node(store.clone())?;
    let drive = host.create_named(ph_examples::DRIVE, "Drive").await?.key();
    let peer = server.peer(Subject::default());
    for n in 0..2 {
        let (_, sync) = node(Arc::new(MemoryStore::default()))?;
        let remote = Remote::drive(&format!("laptop-{n}"), &drive.document_id);
        sync.sync(&remote, &peer, TIME).await?;
    }
    yesterday(&server).await?;
    let mut place = None;
    // A moment is enough for this age.
    let silence = Silence {
        age: Duration::from_millis(1),
        ..silence()
    };
    let remote = Remote::drive("laptop-1", &drive.document_id);
    server.forget_silent_page(&silence, &mut place, 1).await?;
    tokio::time::sleep(Duration::from_millis(5)).await;
    let (_, sync) = node(Arc::new(MemoryStore::default()))?;
    sync.sync(&remote, &peer, TIME).await?;
    tokio::time::sleep(Duration::from_millis(5)).await;
    let page = server.forget_silent_page(&silence, &mut place, 1).await?;
    assert_eq!(page.map(|page| page.removed), Some(0));
    Ok(())
}

/// The client registers and pushes at another server while this one removes
/// the rest of the old channel.
#[tokio::test]
async fn the_records_of_a_new_channel_stay_while_the_old_one_goes() -> Result<()> {
    let watched = Watched::new(Arc::new(MemoryStore::default()));
    let store: Arc<dyn Store> = watched.clone();
    let (host, server) = node(store.clone())?;
    let drive = host.create_named(ph_examples::DRIVE, "Drive").await?.key();
    let put = async |name: &str| {
        let mut batch = Commit::default();
        for namespace in REST {
            batch.put(namespace, format!("{KEY}\n{name}"), json!(true));
        }
        store.commit(batch).await
    };
    let other = restart(&store, &server)?;
    for registers in [false, true] {
        if !registers {
            Laptop::open(&server, &drive).await?;
        }
        put("old").await?;
        let pause = Pause {
            namespace: "sync.quarantine",
            read: Default::default(),
            resume: Default::default(),
        };
        *watched.pause.lock().unwrap() = Some(pause.clone());
        let work = async {
            match registers {
                true => Laptop::open(&server, &drive).await.map(drop),
                false => server.remove(Role::Serve, ID).await,
            }
        };
        let rival = async {
            pause.read.notified().await;
            Laptop::open(&other, &drive).await?;
            put("new").await?;
            pause.resume.notify_one();
            anyhow::Ok(())
        };
        let (done, second) = tokio::join!(work, rival);
        second?;
        // Only servers that share a store begin again.
        assert_eq!(done.is_err(), registers);
        for namespace in REST {
            let left = store.scan(namespace, "", None, 9).await?;
            let left: Vec<_> = left.into_iter().map(|entry| entry.key).collect();
            assert_eq!(left, [format!("{KEY}\nnew")], "{namespace}");
        }
        server.remove(Role::Serve, ID).await?;
        assert!(store.scan(SWEEP, "removed:", None, 1).await?.is_empty());
    }
    Ok(())
}

/// The client confirmed the deletion, and the erasure waits for others.
#[tokio::test]
async fn a_silent_channel_stays_for_a_requested_erasure() -> Result<()> {
    let store: Arc<dyn Store> = Arc::new(MemoryStore::default());
    let (host, server) = node(store.clone())?;
    let drive = host.create_named(ph_examples::DRIVE, "Drive").await?.key();
    let file = add(&host, &drive, "File").await?;
    let (_, sync) = node(Arc::new(MemoryStore::default()))?;
    let peer = server.peer(Subject::default());
    let remote = Remote::drive(ID, &drive.document_id);
    sync.sync(&remote, &peer, TIME).await?;
    host.delete(&file, Propagation::Orphan).await?;
    for _ in 0..2 {
        sync.sync(&remote, &peer, TIME).await?;
    }
    let id = file.document_id;
    assert!(server.delete_pending(&id).await?.is_empty());
    age(&store, 100).await?;
    yesterday(&server).await?;
    let mut silence = silence();
    silence.erasing.insert(id);
    assert_eq!(pass(&server, &silence).await?, 0);
    silence.erasing.clear();
    assert_eq!(pass(&server, &silence).await?, 1);
    Ok(())
}

/// The server was off, its store is an old copy, or its clock jumped.
#[tokio::test]
async fn clients_have_a_week_to_return_after_a_gap() -> Result<()> {
    let store: Arc<dyn Store> = Arc::new(MemoryStore::default());
    let (host, server) = node(store.clone())?;
    let drive = host.create_named(ph_examples::DRIVE, "Drive").await?.key();
    Laptop::open(&server, &drive).await?;
    age(&store, 100).await?;
    let silence = silence();
    assert_eq!(pass(&server, &silence).await?, 0, "the first pass");
    assert_eq!(pass(&server, &silence).await?, 0);
    // How many days ago the last pass was, and from when channels can go.
    for (at, from, removed) in [(3, 90, 0), (-1, 90, 0), (1, -1, 0), (1, 1, 1)] {
        let now = ph_wire::parse_millis(&ph_wire::timestamp())?;
        let mut batch = Commit::default();
        let last = json!({"at": now - at * DAY, "from": now - from * DAY});
        batch.put(SWEEP, "pass", last);
        store.commit(batch).await?;
        assert_eq!(pass(&server, &silence).await?, removed, "{at} {from}");
        let next = store.get(SWEEP, "pass").await?.value.expect("a pass");
        assert!(next["at"].as_i64() >= Some(now));
        if !(0..=2).contains(&at) {
            assert!(next["from"].as_i64() >= Some(now + 7 * DAY));
        }
    }
    Ok(())
}

/// The client asks another server while this one removes its channel.
#[tokio::test]
async fn a_poll_at_another_server_keeps_all_records_of_the_channel() -> Result<()> {
    let watched = Watched::new(Arc::new(MemoryStore::default()));
    let store: Arc<dyn Store> = watched.clone();
    let (host, server) = node(store.clone())?;
    let drive = host.create_named(ph_examples::DRIVE, "Drive").await?.key();
    let mut laptop = Laptop::open(&server, &drive).await?;
    let mut batch = Commit::default();
    for namespace in REST {
        batch.put(namespace, format!("{KEY}\nleft"), json!(true));
    }
    store.commit(batch).await?;
    age(&store, 100).await?;
    *watched.rival.lock().unwrap() = Some((CHANNEL.into(), KEY.into()));
    assert_eq!(sweep(&server).await?, 0);
    assert!(watched.rival.lock().unwrap().is_none());
    for namespace in REST {
        assert_eq!(store.scan(namespace, "", None, 9).await?.len(), 1);
    }
    let mut batch = Commit::default();
    batch.delete("sync.quarantine", format!("{KEY}\nleft"));
    batch.delete("sync.inbox", format!("{KEY}\nleft"));
    store.commit(batch).await?;
    while laptop.poll(&server).await? {}
    assert!(!laptop.got.is_empty());
    Ok(())
}

/// The process ends right after the commit that removes the channel.
#[tokio::test]
async fn the_records_of_a_removed_channel_go_after_a_crash() -> Result<()> {
    let watched = Watched::new(Arc::new(MemoryStore::default()));
    let store: Arc<dyn Store> = watched.clone();
    let (host, server) = node(store.clone())?;
    let drive = host.create_named(ph_examples::DRIVE, "Drive").await?.key();
    let made = async || {
        Laptop::open(&server, &drive).await?;
        let mut batch = Commit::default();
        for namespace in REST {
            batch.put(namespace, format!("{KEY}\nleft"), json!(true));
        }
        store.commit(batch).await?;
        anyhow::Ok(())
    };
    let left = async || {
        let mut left = vec![];
        for namespace in REST {
            left.extend(store.scan(namespace, "", None, 1).await?);
        }
        anyhow::Ok(left.len())
    };
    for removed in [false, true] {
        made().await?;
        watched.commits.store(usize::from(removed), SeqCst);
        assert!(server.remove(Role::Serve, ID).await.is_err());
        watched.commits.store(usize::MAX, SeqCst);
        let channel = store.get(CHANNEL, KEY).await?.value;
        assert_eq!(channel.is_none(), removed);
        assert_eq!(left().await?, REST.len());
    }
    let next = restart(&store, &server)?;
    next.recover_channels().await?;
    assert_eq!(left().await?, 0);
    assert!(store.scan(SWEEP, "", None, 1).await?.is_empty());

    // An earlier version removes only the records that it knows.
    made().await?;
    let mut batch = Commit::default();
    batch.delete(CHANNEL, KEY).delete("sync.visible", KEY);
    store.commit(batch).await?;
    Laptop::open(&server, &drive).await?;
    assert_eq!(left().await?, 0);
    Ok(())
}

/// The question comes with the menu for a new document.
#[tokio::test]
async fn the_protocols_of_a_new_document_need_only_the_channels_of_its_drive() -> Result<()> {
    let mut reads = vec![];
    for others in [10, 1000] {
        let store = Watched::new(Arc::new(MemoryStore::default()));
        let (host, server) = node(store.clone())?;
        let peer = server.peer(Subject::default());
        let mut drives = vec![];
        for name in ["Own", "Other"] {
            drives.push(host.create_named(ph_examples::DRIVE, name).await?.key());
        }
        let file = add(&host, &drives[0], "File").await?;
        let touch = |id: &str, drive: &DocumentKey, manifest: Value| -> Result<Touch> {
            Ok(serde_json::from_value(json!({
                "id": id, "name": id, "collectionId": format!("drive.main.{}", drive.document_id),
                "filter": {"documentId": [], "scope": [], "branch": "main"},
                "sinceTimestampUtcMs": "0", "manifest": manifest,
            }))?)
        };
        for n in 0..others {
            peer.touch(touch(&format!("other-{n}"), &drives[1], Value::Null)?)
                .await?;
        }
        peer.touch(touch("own", &drives[0], json!(server.manifest()))?)
            .await?;
        // Channels of an earlier version are not in the list of their drive.
        let saved_by_an_earlier_version = async || {
            let mut batch = Commit::default();
            for mut entry in store.scan(CHANNEL, "", None, 2000).await? {
                let drive = entry.value["drive"].as_str().unwrap();
                batch.delete("sync.drive", format!("{drive}\n{}", entry.key));
                entry.value.as_object_mut().unwrap().remove("listed");
                batch.put(CHANNEL, entry.key, entry.value);
            }
            store.commit(batch).await
        };
        saved_by_an_earlier_version().await?;
        let view = host.reactor().view(Subject::default());
        let doc = host.read().require(&file).await?;
        let ask = async || server.creation_protocols(&view, true, Some(&doc)).await;
        assert_eq!(ask().await?["base-reducer"], 3);
        server.recover().await?;
        assert_eq!(ask().await?["base-reducer"], 3);
        store.take();
        assert_eq!(ask().await?["base-reducer"], 3);
        reads.push(store.take().read);
        peer.touch(touch("old", &drives[0], Value::Null)?).await?;
        assert_eq!(ask().await?["base-reducer"], 2);
        // It can also run again after the list was complete.
        saved_by_an_earlier_version().await?;
        server.recover().await?;
        assert_eq!(ask().await?["base-reducer"], 2);
        // Nobody can tell which drive it is in, so there is no answer.
        store.damage("reactor.access", &drives[0].storage_key());
        assert!(ask().await.is_err());
        store.damaged.lock().unwrap().clear();
        server.remove(Role::Serve, "old").await?;
        assert_eq!(ask().await?["base-reducer"], 3);
    }
    assert_eq!(reads[0], reads[1]);
    Ok(())
}

/// Then the list of the drives has no record of a channel that it made.
#[tokio::test]
async fn an_earlier_version_can_run_between_two_starts() -> Result<()> {
    const DRIVES: &str = "sync.drive";
    let store: Arc<dyn Store> = Arc::new(MemoryStore::default());
    let (client, server) = node(store.clone())?;
    let drive = client.create_named(ph_examples::DRIVE, "Drive").await?;
    let drive = drive.key();
    server.recover_channels().await?;
    Laptop::open(&server, &drive).await?;
    let mut state = store.get(CHANNEL, KEY).await?.value.context("no channel")?;
    let fields = state.as_object_mut().context("no state")?;
    fields.remove("listed").context("not listed")?;
    let mut batch = Commit::default();
    batch.put(CHANNEL, KEY, state);
    // An unreleased version noted there that the list was complete.
    batch.put(DRIVES, "complete", json!(true));
    for entry in store.scan(DRIVES, &drive.document_id, None, 10).await? {
        batch.delete(DRIVES, &entry.key);
    }
    store.commit(batch).await?;

    let next = restart(&store, &server)?;
    let collection = format!("drive.main.{}", drive.document_id);
    for listed in [0, 1] {
        let found = next.states_in(&collection).await?;
        assert_eq!(found.len(), 1);
        let records = store.scan(DRIVES, &drive.document_id, None, 10).await?;
        assert_eq!(records.len(), listed);
        next.recover_channels().await?;
    }
    Ok(())
}

/// A server with this store that counts its commits.
async fn counted() -> Result<(Arc<Watched>, Client, SyncManager, DocumentKey, DocumentKey)> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let (host, server) = node(store.clone())?;
    let server = server.with_purge_authorities([host.reactor().identity().did().into()])?;
    let drive = host.create_named(ph_examples::DRIVE, "Drive").await?.key();
    let file = add(&host, &drive, "File").await?;
    Ok((store, host, server, drive, file))
}

#[tokio::test]
async fn the_confirmation_of_an_edit_waits_for_the_next_commit() -> Result<()> {
    let (watched, host, server, drive, file) = counted().await?;
    let store: Arc<dyn Store> = watched.clone();
    let mut laptop = Laptop::open(&server, &drive).await?;
    while laptop.poll(&server).await? {}
    let revision = async || anyhow::Ok(store.get(CHANNEL, KEY).await?.revision);
    let mut before = revision().await?;
    for n in 0..3 {
        edit(&host, &file, 1).await?;
        assert!(laptop.poll(&server).await?);
        assert_eq!(server.totals().await?.pending, 1);
        assert!(!laptop.poll(&server).await?);
        assert!(!laptop.poll(&server).await?);
        assert_eq!(revision().await?, before + 1, "edit {n}");
        before += 1;
        // This process knows it, also after it read all channels again.
        assert_eq!(server.totals().await?.pending, 0);
        server.recount();
        assert_eq!(server.totals().await?.pending, 0);
        let state = server.load(Role::Serve, ID).await?.info();
        assert_eq!(state.progress.acknowledged, laptop.ack);
        assert_eq!(server.states().await?[0].info().pending, 0);
    }
    // Another one learns it from the client, and nothing comes twice.
    let other = restart(&store, &server)?;
    assert_eq!(other.totals().await?.pending, 1);
    assert!(!laptop.poll(&other).await?);
    assert_eq!(other.totals().await?.pending, 0);
    assert_eq!(revision().await?, before);

    // After a minute the store has it.
    let record = store.get(CHANNEL, KEY).await?;
    let mut old = record.value.context("no channel")?;
    let last = old["lastExchangeAt"].as_i64().context("no time")?;
    old["lastExchangeAt"] = json!(last - 60_000);
    let mut batch = Commit::default();
    batch.put(CHANNEL, KEY, old);
    store.commit(batch).await?;
    assert!(!laptop.poll(&other).await?);
    let third = restart(&store, &server)?;
    assert_eq!(third.totals().await?.pending, 0);
    assert!(laptop.got.values().all(|times| *times == 1));
    Ok(())
}

/// The next request can come to another server with the same store.
#[tokio::test]
async fn servers_that_take_turns_send_each_edit_once() -> Result<()> {
    let (watched, host, server, drive, file) = counted().await?;
    let store: Arc<dyn Store> = watched.clone();
    watched.shares.store(true, SeqCst);
    let servers = [restart(&store, &server)?, restart(&store, &server)?];
    let mut laptop = Laptop::open(&server, &drive).await?;
    while laptop.poll(&server).await? {}
    // The edit comes between any two of the requests.
    for n in 0..24 {
        if n % 3 == 0 || n % 4 == 0 {
            edit(&host, &file, 1).await?;
        }
        if n % 5 == 0 {
            // The answer does not arrive.
            let peer = servers[(n + 1) % 2].peer(Subject::default());
            laptop.page(&peer, &server).await?;
        }
        laptop.poll(&servers[n % 2]).await?;
    }
    while laptop.poll(&servers[0]).await? {}
    let events = store.document(&file.document_id, "main", 0, 1000).await?;
    for event in events {
        assert_eq!(laptop.got.get(&event.operation_id), Some(&1), "{event:?}");
    }
    assert!(laptop.got.values().all(|times| *times == 1));
    Ok(())
}

/// Another server ends the wait for a peer when the store has its answer.
#[tokio::test]
async fn the_confirmation_of_a_deletion_is_stored_at_once() -> Result<()> {
    let (watched, host, server, drive, file) = counted().await?;
    let store: Arc<dyn Store> = watched.clone();
    let mut laptop = Laptop::open(&server, &drive).await?;
    while laptop.poll(&server).await? {}
    let id = &file.document_id;
    host.delete(&file, Propagation::Orphan).await?;
    assert!(laptop.poll(&server).await?);
    let waits = async || restart(&store, &server)?.delete_pending(id).await;
    assert_eq!(waits().await?.len(), 1);
    laptop.poll(&server).await?;
    assert!(waits().await?.is_empty());

    host.reactor().purge(id).await?;
    assert!(laptop.poll(&server).await?);
    let waits = async || restart(&store, &server)?.marker_pending(id).await;
    assert_eq!(waits().await?.len(), 1);
    laptop.poll(&server).await?;
    assert!(waits().await?.is_empty());
    Ok(())
}

/// So is that of an edit that comes after the deletion, from a client that did
/// not know about it.
#[tokio::test]
async fn the_confirmation_of_a_late_edit_is_stored_at_once_too() -> Result<()> {
    let (watched, host, server, drive, file) = counted().await?;
    let store: Arc<dyn Store> = watched.clone();
    let mut laptop = Laptop::open(&server, &drive).await?;
    let (tablet, sync) = node(Arc::new(MemoryStore::default()))?;
    let remote = Remote::drive("tablet", &drive.document_id);
    let peer = server.peer(Subject::default());
    sync.sync(&remote, &peer, TIME).await?;
    edit(&tablet, &file, 1).await?;
    // The drive still has a link to it.
    let id = json!({"documentId":file.document_id});
    let delete = Action::scoped("document", "DELETE_DOCUMENT", id);
    host.execute(&file, vec![delete]).await?.written().await?;
    while laptop.poll(&server).await? {}
    let known = laptop.got.len();
    sync.sync(&remote, &peer, TIME).await?;
    assert!(laptop.poll(&server).await?);
    assert_eq!(laptop.got.len(), known + 1);
    let waiting = async || {
        let channel = restart(&store, &server)?.load(Role::Serve, ID).await?;
        anyhow::Ok(channel.info().pending)
    };
    assert_eq!(waiting().await?, 1);
    laptop.poll(&server).await?;
    assert_eq!(waiting().await?, 0);
    Ok(())
}

/// And so is that of an edit from before the deletion. The client made the
/// deletion itself here, so it gets no other operation of the document.
#[tokio::test]
async fn the_confirmation_of_an_edit_before_the_deletion_is_stored_at_once() -> Result<()> {
    for restarted in [false, true] {
        let (watched, host, server, drive, file) = counted().await?;
        let store: Arc<dyn Store> = watched.clone();
        let mut laptop = Laptop::open(&server, &drive).await?;
        while laptop.poll(&server).await? {}
        let copy = MemoryStore::default();
        copy.restore(store.export().await?).await?;
        let (own, _) = node(Arc::new(copy))?;
        let before = laptop.ack;
        edit(&host, &file, 1).await?;
        assert!(laptop.poll(&server).await?);

        let id = json!({"documentId":file.document_id});
        let delete = Action::scoped("document", "DELETE_DOCUMENT", id);
        own.execute(&file, vec![delete]).await?.written().await?;
        let mut rows = own.read().operations(&file, &Default::default()).await?;
        rows.retain(|row| row.operation.action.kind == "DELETE_DOCUMENT");
        assert_eq!(rows.len(), 1);
        rows[0].context.ordinal = 1;
        let push = Envelope::operations(ID, "a".into(), vec![], rows);
        let peer = server.peer(Subject::default());
        assert!(peer.push(&[push], None).await?);

        // This poll finds the deletion. The client got the edit, but it did not
        // store it yet.
        let poll: Poll = serde_json::from_value(json!({
            "channelId": ID, "outboxAck": before, "outboxLatest": laptop.ack,
            "manifestRevision": server.manifest().revision,
        }))?;
        peer.poll(poll).await?;
        let waits = async || {
            let other = restart(&store, &server)?;
            other.delete_pending(&file.document_id).await
        };
        assert_eq!(waits().await?.len(), 1);
        let next = match restarted {
            true => restart(&store, &server)?,
            false => server.clone(),
        };
        laptop.poll(&next).await?;
        assert!(waits().await?.is_empty(), "restarted: {restarted}");
    }
    Ok(())
}

/// A client can confirm one page in many steps.
#[tokio::test]
async fn the_store_never_lacks_many_confirmations() -> Result<()> {
    let (watched, host, server, drive, file) = counted().await?;
    let store: Arc<dyn Store> = watched.clone();
    let mut laptop = Laptop::open(&server, &drive).await?;
    while laptop.poll(&server).await? {}
    edit(&host, &file, 12).await?;
    let first = laptop.ack;
    assert!(laptop.poll(&server).await?);
    assert_eq!(laptop.ack, first + 12);
    for (step, stored) in [(4, 12), (8, 12), (12, 0)] {
        laptop.ack = first + step;
        let peer = server.peer(Subject::default());
        laptop.page(&peer, &server).await?;
        let waiting = server.totals().await?.pending;
        assert_eq!(waiting as u64, 12 - step);
        assert_eq!(restart(&store, &server)?.totals().await?.pending, stored);
    }
    Ok(())
}

/// A server that saw all events asks for the documents that changed. One that
/// has just started asks for all of them.
#[tokio::test]
async fn a_look_at_the_changed_documents_finds_what_a_look_at_all_finds() -> Result<()> {
    let (mut few, mut all) = (0, 0);
    for seed in 1..=4_u64 {
        let mut state = seed * 0x9E37_79B9;
        let mut next = |limit: usize| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state % limit as u64) as usize
        };
        let (watched, host, server, drive, file) = counted().await?;
        let store: Arc<dyn Store> = watched.clone();
        // In half of the runs, another server edits the same documents.
        watched.shares.store(seed % 2 == 0, SeqCst);
        let colleague = match seed % 2 {
            0 => node(store.clone())?.0,
            _ => host.clone(),
        };
        let guarded = add(&host, &drive, "Guarded").await?;
        let grant = |id: &str, principal: Value, can: &str| {
            json!({"id":id,"effect":"allow","description":"","principal":principal,
                "capability":{"can":can}})
        };
        let owner = grant("owner", json!({"address":"0xdef"}), "execute");
        let init = json!({"version":1,"grants":[owner]});
        let init = Action::scoped(AUTH, "INITIALIZE_AUTH", init);
        host.apply(&guarded, init).await?;
        let (mut readable, mut linked) = (false, false);
        let elsewhere = host.create_named(ph_examples::SPRINT, "Apart").await?.key();
        let server = server.with_page_size(8);
        // Each of the two has its own copy of the channel.
        let mut one = Laptop::open(&server, &drive).await?;
        let mut files = vec![file];
        for step in 0..60 {
            match next(12) {
                0 => files.push(add(&host, &drive, &format!("File {step}")).await?),
                1 if files.len() > 2 => {
                    let file = files.remove(next(files.len()));
                    host.delete(&file, Propagation::Orphan).await?;
                    host.reactor().purge(&file.document_id).await?;
                }
                2 => edit(&host, &elsewhere, 1).await?,
                3 | 4 => {
                    let copy = MemoryStore::default();
                    copy.restore(store.export().await?).await?;
                    let copy = Watched::new(Arc::new(copy));
                    let copied: Arc<dyn Store> = copy.clone();
                    let fresh = restart(&copied, &server)?.with_page_size(8);
                    let mut other = one.clone();
                    watched.take_selected();
                    while one.poll(&server).await? {}
                    while other.poll(&fresh).await? {}
                    assert_eq!(one.places, other.places, "seed {seed}, step {step}");
                    few += watched.take_selected();
                    all += copy.take_selected();
                }
                5 | 6 => {
                    let edge = Relationship::new(&drive, &elsewhere.document_id, "child");
                    match linked {
                        true => host.unlink(&edge).await?,
                        false => host.link(&edge).await?,
                    };
                    linked = !linked;
                }
                7 => {
                    let all = grant("all", json!({"anyone":true}), "read");
                    let action = match readable {
                        true => Action::scoped(AUTH, "REMOVE_GRANT", json!({"id":"all"})),
                        false => Action::scoped(AUTH, "SET_GRANT", json!({ "grant": all })),
                    };
                    host.apply(&guarded, action).await?;
                    readable = !readable;
                }
                8 => edit(&host, &guarded, 1).await?,
                9 => edit(&colleague, &files[next(files.len())], 1).await?,
                _ => edit(&host, &files[next(files.len())], 1 + next(3)).await?,
            }
        }
        assert!(one.places.len() > 40);
    }
    assert!(few < all, "{few} of {all}");
    Ok(())
}
