//! The first exchange of a client with a document of many operations.
use crate::watched::Watched;
use anyhow::{Result, bail, ensure};
use ph_reactor::Config;
use ph_rt::async_trait;
use ph_rt::duty::{Budget, CancellationToken};
use ph_sdk::{Action, Client, Document, DocumentKey, GLOBAL, Reactor, Subject};
use ph_store::MemoryStore;
use ph_sync::{
    Envelope, Exchange, LocalPeer, Page, Poll, Remote, SyncManager, Touch, Touched, Transport,
};
use serde_json::json;
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
    },
    time::Duration,
};
use tokio::sync::Notify;

const TIME: Duration = Duration::from_secs(20);
const PAGE: usize = 16;
const EDITS: usize = 150;

fn node(store: &Arc<Watched>) -> Result<(Client, SyncManager)> {
    let config = Config {
        // A job of a store that stopped does not end.
        read_timeout: Duration::from_secs(2),
        ..Default::default()
    };
    let reactor = Reactor::builder(ph_examples::registry()?).store(store.clone());
    let reactor = reactor.config(config).build()?;
    let sync = SyncManager::new(reactor.clone()).with_page_size(PAGE);
    Ok((reactor.into(), sync))
}
fn watched() -> Arc<Watched> {
    Watched::new(Arc::new(MemoryStore::default()))
}
/// A server with one long document.
struct Server {
    store: Arc<Watched>,
    peer: Peer,
    host: Client,
    drive: DocumentKey,
    file: DocumentKey,
}
impl Server {
    async fn new() -> Result<Self> {
        let store = watched();
        let (host, sync) = node(&store)?;
        let drive = host.create_named(ph_examples::DRIVE, "Drive").await?.key();
        let drives = host.drive(&drive);
        let file = drives
            .create(ph_examples::SPRINT, "Long", None)
            .await?
            .key();
        let edit = |n| Action::new("SET_GOAL", json!({"goal":format!("Goal {n}")}));
        let edits = host.execute(&file, (0..EDITS).map(edit).collect()).await?;
        edits.readable().await?.ensure_applied()?;
        Ok(Self {
            store,
            peer: Peer::new(sync.peer(Subject::default())),
            host,
            drive,
            file,
        })
    }
    async fn exchange(&self, client: &SyncManager) -> Result<Exchange> {
        self.exchange_over(&self.peer, "laptop", client).await
    }
    async fn exchange_over(&self, peer: &Peer, name: &str, to: &SyncManager) -> Result<Exchange> {
        let remote = Remote::drive(name, &self.drive.document_id);
        to.sync(&remote, peer, TIME).await
    }
    async fn expect(&self, client: &Client) -> Result<()> {
        let read =
            async |from: &Client| -> Result<Document> { from.read().require(&self.file).await };
        let (own, copy) = (read(&self.host).await?, read(client).await?);
        ensure!(own.hash(GLOBAL) == copy.hash(GLOBAL), "another state");
        let count = async |from: &Client| from.reactor().history(&self.file).await;
        let (own, copy) = (count(&self.host).await?, count(client).await?);
        assert_eq!(own.stream(GLOBAL).len(), copy.stream(GLOBAL).len());
        Ok(())
    }
}
type Change = fn(&mut Vec<Envelope>);
/// The connection to the server. It notes each poll.
struct Peer {
    server: LocalPeer,
    /// What each poll confirmed, and what it had received.
    polls: Mutex<Vec<(u64, u64)>>,
    asked: Notify,
    /// The answers that get lost, by the number of the poll.
    lost: Mutex<Option<usize>>,
    /// This store applies nothing more after the poll with this number.
    holds: Mutex<Option<(usize, Arc<Watched>)>>,
    /// The answer to the poll with this number has nothing, and is the last one.
    /// The rest of the document is no longer for this client.
    ends: Mutex<Option<usize>>,
    /// What happens to the answer of the poll with this number.
    change: Mutex<Option<(usize, Change)>>,
    /// The store of the client gets no answer to a commit after this poll.
    unanswered: Mutex<Option<(usize, Arc<Watched>)>>,
    /// A version that knows nothing of pages ahead.
    earlier: AtomicBool,
    /// Such a version answers the polls, but not the touch.
    behind: AtomicBool,
}
impl Peer {
    fn new(server: LocalPeer) -> Self {
        Self {
            server,
            polls: Mutex::default(),
            asked: Notify::new(),
            lost: Mutex::default(),
            holds: Mutex::default(),
            ends: Mutex::default(),
            change: Mutex::default(),
            unanswered: Mutex::default(),
            earlier: AtomicBool::new(false),
            behind: AtomicBool::new(false),
        }
    }
    fn polls(&self) -> Vec<(u64, u64)> {
        std::mem::take(&mut self.polls.lock().unwrap())
    }
}
#[async_trait]
impl Transport for Peer {
    async fn touch(&self, mut input: Touch) -> Result<Touched> {
        if self.earlier.load(SeqCst)
            && let Some(manifest) = &mut input.manifest
        {
            manifest.reads_ahead = false;
        }
        self.server.touch(input).await
    }
    async fn poll(&self, mut input: Poll) -> Result<Page> {
        let number = {
            let mut polls = self.polls.lock().unwrap();
            polls.push((input.outbox_ack, input.outbox_latest));
            polls.len()
        };
        if let Some((_, store)) = self.holds.lock().unwrap().take_if(|(at, _)| *at == number) {
            store.held.store(true, SeqCst);
        }
        let unanswered = self
            .unanswered
            .lock()
            .unwrap()
            .take_if(|(at, _)| *at == number);
        if let Some((_, store)) = unanswered {
            *store.unanswered.lock().unwrap() = Some("sync.inbox");
        }
        self.asked.notify_one();
        if self.behind.load(SeqCst) {
            input.outbox_latest = input.outbox_ack;
        }
        let mut page = self.server.poll(input).await?;
        let ends = *self.ends.lock().unwrap();
        if ends.is_some_and(|end| number >= end) {
            page.envelopes = Default::default();
            page.has_more = false;
        }
        if let Some((_, change)) = self.change.lock().unwrap().take_if(|(at, _)| *at == number) {
            change(&mut page.envelopes);
        }
        if self
            .lost
            .lock()
            .unwrap()
            .take_if(|lost| *lost == number)
            .is_some()
        {
            bail!("the answer got lost");
        }
        Ok(page)
    }
    async fn push(&self, envelopes: &[Envelope], revision: Option<String>) -> Result<bool> {
        self.server.push(envelopes, revision).await
    }
}
/// Counts the commits of a store.
fn count(store: &Watched) -> Arc<AtomicUsize> {
    let count = Arc::new(AtomicUsize::new(0));
    let commits = count.clone();
    let counts = Box::new(move |_: &_| {
        commits.fetch_add(1, SeqCst);
    });
    assert!(store.committing.set(counts).is_ok());
    count
}

/// With a page in each commit of its own, a disk that needs long for a commit
/// decides how long the first exchange takes.
#[tokio::test]
async fn each_page_needs_few_commits() -> Result<()> {
    let server = Server::new().await?;
    let store = watched();
    let (client, sync) = node(&store)?;
    let (own, theirs) = (count(&store), count(&server.store));
    let result = server.exchange(&sync).await?;
    assert_eq!(result.duplicates, 0);
    server.expect(&client).await?;
    // The page with its edits, and the document. A larger job also has one for
    // the queue.
    let pages = EDITS / PAGE;
    let (own, theirs) = (own.load(SeqCst), theirs.load(SeqCst));
    assert!(own < 2 * pages + 12, "{own} commits for {pages} pages");
    assert!(theirs < pages + 6, "{theirs} commits for {pages} pages");
    Ok(())
}

#[tokio::test]
async fn the_next_page_comes_while_the_last_one_is_stored() -> Result<()> {
    let server = Server::new().await?;
    let store = watched();
    let (client, sync) = node(&store)?;
    *server.peer.holds.lock().unwrap() = Some((2, store.clone()));
    let exchange = server.exchange(&sync);
    let watch = async {
        // The second page is not applied yet.
        while server.peer.polls.lock().unwrap().len() < 3 {
            server.peer.asked.notified().await;
        }
        let polls = server.peer.polls.lock().unwrap().clone();
        let first = polls[1].0;
        assert_eq!(polls[..2], [(0, 0), (first, first)]);
        assert_eq!(polls[2].0, first, "it confirms only what is stored");
        assert!(polls[2].1 >= first + PAGE as u64);
        store.held.store(false, SeqCst);
    };
    let both = async { tokio::join!(exchange, watch) };
    let (result, ()) = tokio::time::timeout(TIME, both).await?;
    result?;
    server.expect(&client).await
}

/// The server can wait for this, for example to erase a document.
#[tokio::test]
async fn an_exchange_confirms_its_last_page_although_nothing_follows() -> Result<()> {
    let server = Server::new().await?;
    let (_, sync) = node(&watched())?;
    *server.peer.ends.lock().unwrap() = Some(3);
    let result = server.exchange(&sync).await?;
    assert!(result.processed > 0);
    let last = server.peer.polls().pop();
    assert_eq!(last, Some((result.processed, result.processed)));
    Ok(())
}

/// A host that ends does not wait for the page that came early.
#[tokio::test]
async fn a_part_that_ends_leaves_the_page_ahead_to_the_next_one() -> Result<()> {
    let server = Server::new().await?;
    let store = watched();
    let (client, sync) = node(&store)?;
    *server.peer.holds.lock().unwrap() = Some((2, store.clone()));
    let stop = CancellationToken::new();
    let budget = Budget::unlimited().stopped_by(stop.clone());
    let remote = Remote::drive("laptop", &server.drive.document_id);
    let exchange = sync.sync_within(&remote, &server.peer, TIME, &budget);
    let watch = async {
        while server.peer.polls.lock().unwrap().len() < 3 {
            server.peer.asked.notified().await;
        }
        stop.cancel();
        store.held.store(false, SeqCst);
    };
    let both = async { tokio::join!(exchange, watch) };
    let (result, ()) = tokio::time::timeout(TIME, both).await?;
    let result = result?;
    assert!(result.paused);
    let polls = server.peer.polls();
    assert_eq!(polls.len(), 3);
    assert_eq!(result.processed, polls[2].1, "only what came before");
    let result = server.exchange(&sync).await?;
    assert_eq!(result.duplicates, 0);
    server.expect(&client).await
}

/// During an update, an earlier version can answer behind the same address.
/// It sends again what it has no confirmation for.
#[tokio::test]
async fn nothing_comes_ahead_from_a_server_that_repeats_its_pages() -> Result<()> {
    let server = Server::new().await?;
    let (client, sync) = node(&watched())?;
    server.peer.behind.store(true, SeqCst);
    let result = server.exchange(&sync).await?;
    assert!(result.duplicates <= 2 * PAGE, "{}", result.duplicates);
    server.expect(&client).await
}

/// The peer hears of a page only after the store has all of it.
#[tokio::test]
async fn a_stop_at_any_commit_loses_nothing() -> Result<()> {
    let server = Server::new().await?;
    let stop_after = async |commits: usize| {
        let (store, peer) = (watched(), Peer::new(server.peer.server.clone()));
        let name = format!("laptop-{commits}");
        let (_, sync) = node(&store)?;
        store.commits.store(commits, SeqCst);
        let stopped = server.exchange_over(&peer, &name, &sync).await.is_err();
        // The process ends here, and another one opens the store.
        store.commits.store(usize::MAX, SeqCst);
        let (client, sync) = node(&store)?;
        let known = sync.channels().await?;
        let known = known.first().map_or(0, |ch| ch.progress.processed);
        let confirmed = peer.polls().into_iter().map(|poll| poll.0).max();
        assert!(confirmed.unwrap_or(0) <= known, "after {commits} commits");
        server.exchange_over(&peer, &name, &sync).await?;
        server.expect(&client).await?;
        anyhow::Ok(stopped)
    };
    // The first ones are about the document, and the others about its pages.
    let stopped = futures::future::try_join_all((0..20).map(stop_after)).await?;
    assert_eq!(stopped, [true; 20]);
    Ok(())
}

#[tokio::test]
async fn a_lost_answer_comes_again() -> Result<()> {
    for number in [2, 4] {
        let server = Server::new().await?;
        let (client, sync) = node(&watched())?;
        *server.peer.lost.lock().unwrap() = Some(number);
        assert!(server.exchange(&sync).await.is_err());
        let result = server.exchange(&sync).await?;
        assert_eq!(result.duplicates, 0);
        server.expect(&client).await?;
    }
    Ok(())
}

/// The next page is already here when its predecessor ends. The server hears of
/// that one although nothing can use the next one.
#[tokio::test]
async fn a_page_that_is_refused_does_not_hide_the_one_before() -> Result<()> {
    let server = Server::new().await?;
    let store = watched();
    let (_, sync) = node(&store)?;
    // Two envelopes with one key.
    *server.peer.change.lock().unwrap() = Some((3, |page| page.push(page[0].clone())));
    assert!(server.exchange(&sync).await.is_err());
    let asked = server.peer.polls();
    // Another process opens the store.
    let (client, sync) = node(&store)?;
    let known = sync.channels().await?[0].progress.processed;
    assert_eq!(known, asked[2].1);
    assert_eq!(server.exchange(&sync).await?.duplicates, 0);
    server.expect(&client).await
}

#[tokio::test]
async fn a_commit_without_an_answer_loses_no_page() -> Result<()> {
    for number in [2, 3, 5] {
        let server = Server::new().await?;
        let store = watched();
        let (_, sync) = node(&store)?;
        *server.peer.unanswered.lock().unwrap() = Some((number, store.clone()));
        // Either an error, or the client looked what the store has.
        let _ = server.exchange(&sync).await;
        assert!(store.unanswered.lock().unwrap().is_none());
        // This process, or another one after a crash.
        let (client, other) = node(&store)?;
        let sync = if number == 3 { sync } else { other };
        server.exchange(&sync).await?;
        server.expect(&client).await?;
    }
    Ok(())
}

/// The letter is stored with its page, also while the next one comes.
#[tokio::test]
async fn a_dead_letter_of_a_page_stays_while_the_next_one_comes() -> Result<()> {
    let server = Server::new().await?;
    let store = watched();
    let (_, sync) = node(&store)?;
    *server.peer.change.lock().unwrap() = Some((2, |page| {
        let rows = page.iter_mut().filter_map(|e| e.operations.as_mut());
        let row = rows.flatten().next().expect("no operation");
        row.operation.action.input = json!({"goal":"Not what was signed"});
    }));
    *server.peer.lost.lock().unwrap() = Some(3);
    assert!(server.exchange(&sync).await.is_err());
    let (_, sync) = node(&store)?;
    let known = sync.channels().await?;
    assert_eq!(known[0].dead_letters.len(), 1);
    assert_eq!(known[0].progress.processed, server.peer.polls()[2].1);
    Ok(())
}

/// A client that did not announce it gets the same answer to the same poll, as
/// from an earlier version. The answer to its touch has nothing new either.
#[tokio::test]
async fn only_who_asks_for_it_gets_a_page_ahead() -> Result<()> {
    let server = Server::new().await?;
    let (client, sync) = node(&watched())?;
    server.peer.earlier.store(true, SeqCst);
    server.exchange(&sync).await?;
    server.expect(&client).await?;
    assert!(
        server
            .peer
            .polls()
            .iter()
            .all(|(ack, latest)| ack == latest)
    );

    let remote = Remote::drive("other", &server.drive.document_id);
    let mut touch = remote.touch(&sync);
    for ahead in [false, true] {
        touch.id = format!("ahead-{ahead}");
        if let Some(manifest) = &mut touch.manifest {
            manifest.reads_ahead = ahead;
        }
        let peer = &server.peer.server;
        let touched = json!(peer.touch(touch.clone()).await?);
        assert_eq!(touched["manifest"].get("readsAhead").is_some(), ahead);
        let poll = |latest| Poll {
            channel_id: touch.id.clone(),
            outbox_ack: 0,
            outbox_latest: latest,
            manifest_revision: touch.manifest.as_ref().map(|m| m.revision.clone()),
            refusals: None,
        };
        let last = |page: &Page| {
            let rows = page.envelopes.iter().flat_map(|e| e.rows());
            rows.map(|row| row.context.ordinal).max().unwrap_or(0)
        };
        let first = peer.poll(poll(0)).await?;
        let second = peer.poll(poll(last(&first))).await?;
        assert_eq!(json!(first) == json!(second), !ahead);
        // It did not get the second page.
        let again = peer.poll(poll(last(&first))).await?;
        assert_eq!(json!(again), json!(second));
    }
    Ok(())
}
