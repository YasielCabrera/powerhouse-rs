//! A push that arrives in pages has the result of the same push as a whole.
use anyhow::{Result, bail};
use async_trait::async_trait;
use ph_reactor::Config;
use ph_sdk::{Action, Client, DocumentKey, Reactor, Subject};
use ph_store::{
    Commit, Damage, Entry, Event, Keys, MemoryStore, Receipt, Record, Snapshot, Space, Store,
    StoreError, Stream, Visitor,
};
use ph_sync::{
    Access, Channel, Envelope, Place, Poll, Remote, Repair, Role, Row, Rows, SyncManager,
};
use ph_wire::Fault;
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
    },
    time::Duration,
};

const TIME: Duration = Duration::from_secs(5);
const CHANNEL: &str = "offline";

struct Held(Vec<Envelope>);
#[async_trait]
impl Rows for Held {
    async fn read(&self, places: &[Place]) -> Result<Vec<Row>> {
        let row = |&(envelope, row): &Place| self.0[envelope as usize].rows()[row as usize].clone();
        Ok(places.iter().map(row).collect())
    }
}
/// Its program ends at the third step.
struct Killed<'a>(&'a Held, AtomicUsize);
#[async_trait]
impl Rows for Killed<'_> {
    async fn read(&self, places: &[Place]) -> Result<Vec<Row>> {
        if self.1.fetch_add(1, SeqCst) == 2 {
            bail!("the program ends");
        }
        self.0.read(places).await
    }
}

/// A server that knows the channel, with a drive that is equal in each of them.
async fn server(drive: &[Row]) -> Result<(Client, SyncManager, SyncManager)> {
    let reactor = Reactor::memory(ph_examples::registry()?)?;
    let sync = SyncManager::new(reactor.clone());
    for row in drive {
        reactor.ingest("test", std::slice::from_ref(row)).await?;
    }
    let host = Client::from(reactor);
    let (_, client) = app()?;
    let remote = Remote::drive(CHANNEL, &drive[0].context.document_id);
    let peer = sync.peer(Subject::default());
    client.sync(&remote, &peer, TIME).await?;
    Ok((host, sync.clone(), sync.with_steps()))
}
fn app() -> Result<(Client, SyncManager)> {
    let reactor = Reactor::memory(ph_examples::registry()?)?;
    Ok((reactor.clone().into(), SyncManager::new(reactor)))
}
async fn log(client: &Client, key: &DocumentKey) -> Result<Vec<Row>> {
    client.read().operations(key, &Default::default()).await
}
async fn drive() -> Result<Vec<Row>> {
    let (hub, _) = app()?;
    let drive = hub.create_named(ph_examples::DRIVE, "Hub").await?;
    log(&hub, &drive.key()).await
}
/// 1,500 edits of three documents, in envelopes that depend on each other and
/// do not arrive in their order.
async fn edits() -> Result<(Vec<DocumentKey>, Vec<Envelope>)> {
    let (client, _) = app()?;
    let (mut keys, mut envelopes, mut ordinal) = (vec![], vec![], 0);
    let mut parts = vec![];
    for name in ["One", "Two", "Three"] {
        let key = client.create_named(ph_examples::SPRINT, name).await?.key();
        for part in 0..2 {
            let goal = |n| Action::new("SET_GOAL", json!({"goal":format!("{name} {part}-{n}")}));
            let handle = client.execute(&key, (0..250).map(goal).collect()).await?;
            handle.written().await?;
        }
        let rows = log(&client, &key).await?;
        parts.push(rows.chunks(200).map(<[_]>::to_vec).collect::<Vec<_>>());
        keys.push(key);
    }
    for turn in 0..3 {
        for (document, parts) in parts.iter().enumerate() {
            let mut rows = parts[turn].clone();
            for row in &mut rows {
                ordinal += 1;
                row.context.ordinal = ordinal;
            }
            let name = |turn: usize| format!("{document}/{turn}");
            let after = turn.checked_sub(1).map(name).into_iter().collect();
            envelopes.push(Envelope::operations(CHANNEL, name(turn), after, rows));
        }
    }
    envelopes.reverse();
    Ok((keys, envelopes))
}
/// Hand the envelopes over in pages of at most this many rows.
async fn hand_over(
    sync: &SyncManager,
    envelopes: &[Envelope],
    most: usize,
    rows: &dyn Rows,
) -> Result<bool> {
    let count = envelopes.iter().map(|e| e.rows().len()).sum();
    let user = Subject::default();
    let begin = sync.begin_push(&user, CHANNEL, count, envelopes.len());
    let mut intake = begin.await?;
    for (number, envelope) in envelopes.iter().enumerate() {
        for (part, rows) in envelope.rows().chunks(most).enumerate() {
            let mut page = envelope.clone();
            page.operations = Some(rows.to_vec());
            let first = (u32::try_from(number)?, u32::try_from(part * most)?);
            intake.page(first, vec![page]).await;
        }
    }
    intake.end(rows).await
}
/// What a peer can see of the channel, without its times.
fn seen(channel: &Channel) -> serde_json::Value {
    let mut progress = json!(channel.progress);
    progress["emitted"].take();
    json!([progress, channel.staged, channel.dead_letters])
}
/// The documents and the channel of a server.
async fn result(
    host: &Client,
    sync: &SyncManager,
    keys: &[DocumentKey],
) -> Result<serde_json::Value> {
    let mut documents = BTreeMap::new();
    for key in keys {
        let log: Vec<_> = log(host, key)
            .await?
            .into_iter()
            .map(|r| r.operation)
            .collect();
        let state = host.read().get(key).await?.map(|document| document.state);
        documents.insert(key.document_id.clone(), json!([state, log]));
    }
    let channel = sync.load(Role::Serve, CHANNEL).await?;
    Ok(json!([documents, seen(&channel)]))
}

#[tokio::test]
async fn a_push_in_pages_equals_the_same_push_as_a_whole() -> Result<()> {
    let drive = drive().await?;
    let (keys, valid) = edits().await?;
    let change = |edit: fn(&mut Vec<Envelope>)| {
        let mut changed = valid.clone();
        edit(&mut changed);
        changed
    };
    fn at(all: &mut [Envelope], envelope: usize, row: usize) -> &mut Row {
        &mut all[envelope].operations.as_mut().unwrap()[row]
    }
    let cases = [
        ("valid", valid.clone()),
        (
            "a signature",
            change(|all| {
                at(all, 1, 70).operation.action.input = json!({"goal":"changed"});
            }),
        ),
        (
            "a position",
            change(|all| at(all, 2, 9).context.ordinal = 0),
        ),
        (
            "a position twice",
            change(|all| {
                at(all, 2, 9).context.ordinal = 5;
            }),
        ),
        (
            "a branch",
            change(|all| at(all, 0, 3).context.branch = "other".into()),
        ),
        (
            "a cycle",
            change(|all| all[8].depends_on = Some(vec!["0/2".into()])),
        ),
        ("a key twice", change(|all| all[1].key = Some("0/0".into()))),
        (
            "another channel",
            change(|all| all[1].channel_meta.id = "another".into()),
        ),
        // The cycle is found first.
        (
            "two mistakes",
            change(|all| {
                at(all, 0, 3).context.branch = "other".into();
                all[8].depends_on = Some(vec!["0/2".into()]);
            }),
        ),
    ];
    let mut stored = 0;
    for (name, push) in cases {
        let (host, whole, _) = server(&drive).await?;
        let peer = whole.peer(Subject::default());
        let expected = ph_sync::Transport::push(&peer, &push, None).await;
        let expected = expected.map_err(|error| format!("{error:#}"));
        let expected = (expected, result(&host, &whole, &keys).await?);

        let (host, _, steps) = server(&drive).await?;
        let held = Held(push);
        let answer = hand_over(&steps, &held.0, 70, &held).await;
        let answer = answer.map_err(|error| format!("{error:#}"));
        let mut rows = 0;
        while let Some(count) = steps.apply_step().await? {
            assert!(count <= 256);
            rows += count;
        }
        stored += usize::from(rows > 0);
        let answer = (answer, result(&host, &steps, &keys).await?);
        assert!(
            answer == expected,
            "{name}: {:?} {:?}",
            answer.0,
            expected.0
        );
    }
    assert_eq!(stored, 2);
    Ok(())
}

#[tokio::test]
async fn a_push_that_ends_in_the_middle_leaves_nothing() -> Result<()> {
    let drive = drive().await?;
    let (keys, push) = edits().await?;
    let (host, whole, _) = server(&drive).await?;
    let peer = whole.peer(Subject::default());
    assert!(ph_sync::Transport::push(&peer, &push, None).await?);
    let expected = result(&host, &whole, &keys).await?;

    let (host, _, steps) = server(&drive).await?;
    let store = host.reactor().store();
    let held = Held(push);
    let killed = Killed(&held, Default::default());
    assert!(hand_over(&steps, &held.0, 100, &killed).await.is_err());
    let records = || store.scan("sync.inbox", "", None, 100);
    assert_eq!(records().await?.len(), 2);
    assert_eq!(steps.apply_step().await?, None);
    // The next program has nothing to apply, and removes the rest.
    let next = SyncManager::new(host.reactor().clone()).with_steps();
    assert_eq!(next.recover_channels().await?, 0);
    assert!(records().await?.is_empty());

    assert!(hand_over(&next, &held.0, 100, &held).await?);
    // A second push has to wait, and a poll does not apply the first one.
    let error = hand_over(&next, &held.0, 100, &held).await.unwrap_err();
    assert!(error.to_string().starts_with("SERVER_BUSY"), "{error}");
    let known = next.load(Role::Serve, CHANNEL).await?.peer;
    let poll = Poll {
        channel_id: CHANNEL.into(),
        // A client says each time what it has.
        outbox_ack: 2,
        outbox_latest: 2,
        manifest_revision: known.map(|manifest| manifest.revision),
        refusals: None,
    };
    let peer = next.peer(Subject::default());
    let answer = ph_sync::Transport::poll(&peer, poll).await?;
    assert_eq!(answer.ack_ordinal, 0);
    assert!(next.apply_step().await?.is_some());
    // Another program goes on with the rest, and each operation is there once.
    let last = SyncManager::new(host.reactor().clone()).with_steps();
    assert_eq!(last.recover_channels().await?, 0);
    while last.apply_step().await?.is_some() {}
    assert_eq!(result(&host, &last, &keys).await?, expected);
    Ok(())
}

/// A store that loses its connection for some of the calls.
#[derive(Default)]
struct Faulty {
    inner: MemoryStore,
    fails: AtomicUsize,
    pages: AtomicUsize,
    /// How often somebody asked for the waiting rows.
    retries: AtomicUsize,
}
const NOTHING: usize = 0;
/// The third page of a push.
const PAGE: usize = 1;
/// The operations of a document.
const OPERATIONS: usize = 2;
/// The state of a channel.
const CHANNELS: usize = 3;
/// Nothing fails, but the database is nearly full.
const FULL: usize = 4;
/// The operations of a push that wait.
const DAMAGED: usize = 5;
type Answer<T> = std::result::Result<T, StoreError>;
fn lost<T>() -> Answer<T> {
    Err(StoreError::Backend("connection refused".into()))
}
#[async_trait]
impl Store for Faulty {
    fn space(&self) -> Option<Space> {
        let used = if self.fails.load(SeqCst) == FULL {
            95
        } else {
            94
        };
        Some(Space { used, limit: 100 })
    }
    async fn get(&self, namespace: &str, key: &str) -> Answer<Record> {
        if self.fails.load(SeqCst) == CHANNELS && namespace.starts_with("sync.") {
            return lost();
        }
        if self.fails.load(SeqCst) == DAMAGED && namespace == "sync.inbox" {
            return Err(Damage::new(namespace, key, 1).into());
        }
        self.inner.get(namespace, key).await
    }
    async fn scan(
        &self,
        namespace: &str,
        prefix: &str,
        after: Option<&str>,
        limit: u32,
    ) -> Answer<Vec<Entry>> {
        if namespace == "sync.quarantine" {
            self.retries.fetch_add(1, SeqCst);
        }
        self.inner.scan(namespace, prefix, after, limit).await
    }
    async fn visit(&self, ranges: &[Keys<'_>], each: Visitor<'_>) -> Answer<()> {
        self.inner.visit(ranges, each).await
    }
    async fn stream(&self, stream: &Stream, from: u64, limit: u32) -> Answer<Vec<Event>> {
        self.inner.stream(stream, from, limit).await
    }
    async fn document(&self, id: &str, branch: &str, after: u64, limit: u32) -> Answer<Vec<Event>> {
        self.inner.document(id, branch, after, limit).await
    }
    async fn feed(&self, after: u64, limit: u32) -> Answer<Vec<Event>> {
        self.inner.feed(after, limit).await
    }
    async fn head(&self) -> Answer<u64> {
        self.inner.head().await
    }
    async fn is_purged(&self, id: &str) -> Answer<bool> {
        self.inner.is_purged(id).await
    }
    async fn commit(&self, batch: Commit) -> Answer<Receipt> {
        let page = |(namespace, _, value): &(String, String, Option<_>)| {
            namespace == "sync.inbox" && value.is_some()
        };
        let fails = match self.fails.load(SeqCst) {
            PAGE => batch.changes.iter().any(page) && self.pages.fetch_add(1, SeqCst) == 2,
            OPERATIONS => !batch.appends.is_empty(),
            _ => false,
        };
        if fails {
            return lost();
        }
        self.inner.commit(batch).await
    }
    async fn export(&self) -> Answer<Snapshot> {
        self.inner.export().await
    }
    async fn restore(&self, snapshot: Snapshot) -> Answer<()> {
        self.inner.restore(snapshot).await
    }
    async fn now_ms(&self) -> Answer<u64> {
        self.inner.now_ms().await
    }
}
/// A server on such a store that knows the channel.
async fn faulty() -> Result<(Arc<Faulty>, Client, SyncManager)> {
    let store = Arc::new(Faulty::default());
    let builder = Reactor::builder(ph_examples::registry()?);
    let config = Config {
        // How long a write waits for the lost store. The other jobs must end
        // in this time too, also on a busy computer.
        read_timeout: Duration::from_secs(1),
        ..Default::default()
    };
    let reactor = builder.store(store.clone()).config(config).build()?;
    let drive = drive().await?;
    for row in &drive {
        reactor.ingest("test", std::slice::from_ref(row)).await?;
    }
    let sync = SyncManager::new(reactor.clone());
    let (_, client) = app()?;
    let remote = Remote::drive(CHANNEL, &drive[0].context.document_id);
    let peer = sync.peer(Subject::default());
    client.sync(&remote, &peer, TIME).await?;
    Ok((store, reactor.into(), sync.with_steps()))
}
async fn count(host: &Client, keys: &[DocumentKey]) -> Result<usize> {
    let mut count = 0;
    for key in keys {
        count += log(host, key).await.map_or(0, |rows| rows.len());
    }
    Ok(count)
}

#[tokio::test]
async fn a_failed_large_push_does_not_remove_the_next_small_one() -> Result<()> {
    let (store, host, sync) = faulty().await?;
    let (keys, push) = edits().await?;
    let held = Held(push);
    store.fails.store(PAGE, SeqCst);
    assert!(hand_over(&sync, &held.0, 100, &held).await.is_err());
    // The first envelope of each document, which one step can hold.
    let small = held.0[6..7].to_vec();
    let rows = small[0].rows().len();
    store.fails.store(OPERATIONS, SeqCst);
    let peer = sync.peer(Subject::default());
    let answer = ph_sync::Transport::push(&peer, &small, None).await;
    store.fails.store(NOTHING, SeqCst);
    assert!(answer?);
    assert_eq!(count(&host, &keys).await?, 0);

    let next = SyncManager::new(host.reactor().clone()).with_steps();
    next.recover_channels().await?;
    while next.apply_step().await?.is_some() {}
    assert_eq!(count(&host, &keys).await?, rows);
    assert!(store.scan("sync.staging", "", None, 9).await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn a_step_waits_for_a_store_that_does_not_answer() -> Result<()> {
    let (store, host, sync) = faulty().await?;
    let (keys, push) = edits().await?;
    let rows: usize = push.iter().map(|envelope| envelope.rows().len()).sum();
    let held = Held(push);
    assert!(hand_over(&sync, &held.0, 100, &held).await?);
    for fails in [CHANNELS, OPERATIONS] {
        store.fails.store(fails, SeqCst);
        assert!(sync.apply_step().await.is_err());
    }
    store.fails.store(NOTHING, SeqCst);
    // A damaged record does not end its turn, and a new request does not wait
    // for the end of the pause.
    store.fails.store(DAMAGED, SeqCst);
    assert_eq!(sync.apply_step().await?, Some(0));
    assert_eq!(sync.apply_step().await?, None);
    assert!(sync.next_step().is_some());
    store.fails.store(NOTHING, SeqCst);
    let peer = sync.peer(Subject::default());
    let poll = Poll {
        channel_id: CHANNEL.into(),
        outbox_ack: 0,
        outbox_latest: 0,
        manifest_revision: None,
        refusals: None,
    };
    ph_sync::Transport::poll(&peer, poll).await?;
    while sync.apply_step().await?.is_some() {}
    assert_eq!(count(&host, &keys).await?, rows);
    assert!(sync.next_step().is_none());
    Ok(())
}

/// Nobody may write after the answer.
#[derive(Default)]
struct Ends(AtomicBool);
impl Access for Ends {
    fn read(&self, _: &Subject, _: &str) -> Result<bool> {
        Ok(true)
    }
    fn write(&self, _: &Subject, _: &str, _: &str) -> Result<bool> {
        Ok(!self.0.load(SeqCst))
    }
}
/// Without steps, the operations are stored before anybody can take the
/// permission away.
#[tokio::test]
async fn an_accepted_push_keeps_its_permission() -> Result<()> {
    let drive = drive().await?;
    let (keys, push) = edits().await?;
    let rows: usize = push.iter().map(|envelope| envelope.rows().len()).sum();
    let (host, _, steps) = server(&drive).await?;
    let access = Arc::new(Ends::default());
    let steps = steps.with_access(access.clone());
    let held = Held(push);
    assert!(hand_over(&steps, &held.0, 100, &held).await?);
    access.0.store(true, SeqCst);
    while steps.apply_step().await?.is_some() {}
    assert_eq!(count(&host, &keys).await?, rows);
    Ok(())
}

/// Nobody can decide, or only the owner of the server may write.
#[derive(Default)]
struct Unsure(AtomicBool);
impl Access for Unsure {
    fn read(&self, _: &Subject, _: &str) -> Result<bool> {
        Ok(true)
    }
    fn write(&self, _: &Subject, _: &str, _: &str) -> Result<bool> {
        let damage = Damage::new("reactor.head", "main:YQ", 1);
        match self.0.load(SeqCst) {
            true => Err(StoreError::from(damage).into()),
            false => Ok(true),
        }
    }
}
/// The peer does not send them again, so a refusal would lose them.
#[tokio::test]
async fn an_accepted_push_waits_until_somebody_can_decide_about_it() -> Result<()> {
    for has_waiting in [false, true] {
        let drive = drive().await?;
        let (keys, push) = edits().await?;
        let rows: usize = push.iter().map(|envelope| envelope.rows().len()).sum();
        let (host, _, steps) = server(&drive).await?;
        let mut held = Held(push);
        if has_waiting {
            // Later edits already wait for the beginning of each document.
            let mut later: Vec<_> = held.0.drain(..3).collect();
            for envelope in &mut later {
                envelope.depends_on = None;
            }
            let later = Held(later);
            assert!(hand_over(&steps, &later.0, 100, &later).await?);
            while steps.apply_step().await?.is_some() {}
        }
        let letters = async |sync: &SyncManager| {
            let channel = sync.load(Role::Serve, CHANNEL).await?;
            anyhow::Ok((channel.staged > 0, channel.dead_letters.len()))
        };
        let waiting = if has_waiting { 3 } else { 0 };
        assert_eq!(letters(&steps).await?, (false, waiting));
        assert!(hand_over(&steps, &held.0, 100, &held).await?);

        // The next program checks the permissions again.
        let access = Arc::new(Unsure::default());
        access.0.store(true, SeqCst);
        let next = SyncManager::new(host.reactor().clone()).with_steps();
        let next = next.with_access(access.clone());
        next.recover_channels().await?;
        // The channels of others go on, so this is no error for all of them.
        while next.apply_step().await?.is_some() {}
        assert_eq!(letters(&next).await?, (true, waiting));
        assert_eq!(count(&host, &keys).await?, 0);

        access.0.store(false, SeqCst);
        next.recover_channels().await?;
        while next.apply_step().await?.is_some() {}
        assert_eq!(letters(&next).await?, (false, 0));
        // An edit that comes late writes the later ones again.
        let mut actions = BTreeSet::new();
        for key in &keys {
            let log = log(&host, key).await?.into_iter();
            actions.extend(log.map(|row| row.operation.action.id));
        }
        assert_eq!(actions.len(), rows);
    }
    Ok(())
}

#[tokio::test]
async fn a_full_store_takes_no_new_documents() -> Result<()> {
    let (store, host, sync) = faulty().await?;
    let (keys, push) = edits().await?;
    let peer = sync.peer(Subject::default());
    // The first envelope of the first document.
    let known = push[8..].to_vec();
    assert!(ph_sync::Transport::push(&peer, &known, None).await?);
    while sync.apply_step().await?.is_some() {}

    store.fails.store(FULL, SeqCst);
    let error = host.create_named(ph_examples::SPRINT, "New").await;
    let error = error.expect_err("a new document");
    assert!(Fault::STORE_FULL.caused(&error), "{error:#}");
    host.execute(
        &keys[0],
        vec![Action::new("SET_GOAL", json!({"goal":"mine"}))],
    )
    .await?
    .written()
    .await?;

    // The other documents go on, and the new ones of a peer wait.
    let rows: usize = push.iter().map(|envelope| envelope.rows().len()).sum();
    ph_sync::Transport::push(&peer, &push, None).await?;
    while sync.apply_step().await?.is_some() {}
    assert!(count(&host, &keys[..1]).await? > rows / 3);
    assert_eq!(count(&host, &keys[1..]).await?, 0);
    let letters = sync.load(Role::Serve, CHANNEL).await?.dead_letters;
    assert_eq!(letters.len(), 2);
    for letter in &letters {
        assert!(letter.error.contains("StoreFullError"), "{}", letter.error);
    }

    // A start does not try them again before there is room.
    let start = || SyncManager::new(host.reactor().clone()).with_steps();
    store.retries.store(0, SeqCst);
    assert_eq!(start().recover_channels().await?, 0);
    assert_eq!(store.retries.load(SeqCst), 0);
    store.fails.store(NOTHING, SeqCst);
    let retry = Repair::Retry(&letters[0].job_id);
    sync.repair(Role::Serve, CHANNEL, retry).await?;
    assert_eq!(count(&host, &keys[1..]).await?, rows / 3);
    assert_eq!(start().recover_channels().await?, 1);
    assert_eq!(count(&host, &keys[1..]).await?, rows / 3 * 2);
    Ok(())
}
