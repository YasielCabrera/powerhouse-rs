//! A TypeScript server answers the first touch of a channel before it has the
//! operations of the channel, and adds them in parts.
use anyhow::Result;
use ph_rt::async_trait;
use ph_rt::duty::Budget;
use ph_sdk::{Action, Client, DocumentKey, Reactor, Subject};
use ph_sync::{Envelope, LocalPeer, Page, Poll, Remote, SyncManager, Touch, Touched, Transport};
use serde_json::json;
use std::{
    sync::{
        Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
    },
    time::{Duration, Instant},
};

const TIME: Duration = Duration::from_secs(20);
const EDITS: usize = 60;

/// The channel gets its next part only so long after the last one was read.
struct Server {
    peer: LocalPeer,
    host: Client,
    drive: DocumentKey,
    file: DocumentKey,
    gap: Duration,
    /// A Rust server, which has everything at once.
    complete: bool,
    /// Somebody edits before each answer.
    busy: AtomicBool,
    polls: AtomicUsize,
    /// This client edits the file before each answer.
    user: Mutex<Option<Client>>,
    asked: Mutex<Option<Instant>>,
}
impl Server {
    async fn new(gap: Duration) -> Result<Self> {
        let reactor = Reactor::builder(ph_examples::registry()?).build()?;
        let sync = SyncManager::new(reactor.clone()).with_page_size(4);
        let host = Client::from(reactor);
        let drive = host.create_named(ph_examples::DRIVE, "Drive").await?.key();
        let files = host.drive(&drive);
        let file = files.create(ph_examples::SPRINT, "Long", None).await?.key();
        let edit = |n| Action::new("SET_GOAL", json!({"goal":format!("Goal {n}")}));
        let edits = host.execute(&file, (0..EDITS).map(edit).collect()).await?;
        edits.readable().await?.ensure_applied()?;
        Ok(Self {
            peer: sync.peer(Subject::default()),
            host,
            drive,
            file,
            gap,
            complete: false,
            busy: AtomicBool::new(false),
            polls: AtomicUsize::new(0),
            user: Mutex::default(),
            asked: Mutex::default(),
        })
    }
    fn remote(&self) -> Remote {
        Remote::drive("laptop", &self.drive.document_id)
    }
    async fn expect(&self, client: &Client) -> Result<()> {
        let count = async |from: &Client| anyhow::Ok(from.reactor().history(&self.file).await?);
        let (own, copy) = (count(&self.host).await?, count(client).await?);
        assert_eq!(own.stream("global").len(), copy.stream("global").len());
        Ok(())
    }
}
#[async_trait]
impl Transport for Server {
    async fn touch(&self, mut input: Touch) -> Result<Touched> {
        if let Some(manifest) = input.manifest.as_mut().filter(|_| !self.complete) {
            manifest.reads_ahead = false;
        }
        self.peer.touch(input).await
    }
    async fn poll(&self, input: Poll) -> Result<Page> {
        self.polls.fetch_add(1, SeqCst);
        let user = self.user.lock().unwrap().clone();
        let host = self.busy.load(SeqCst).then(|| self.host.clone());
        for editor in user.into_iter().chain(host) {
            let edit = Action::new("SET_GOAL", json!({"goal":"Again"}));
            let edit = editor.execute(&self.file, vec![edit]).await?;
            edit.readable().await?.ensure_applied()?;
        }
        let mut page = self.peer.poll(input).await?;
        if self.complete {
            return Ok(page);
        }
        let mut asked = self.asked.lock().unwrap();
        if asked.get_or_insert_with(Instant::now).elapsed() < self.gap {
            page.envelopes = Default::default();
        } else {
            *asked = None;
        }
        page.has_more = false;
        Ok(page)
    }
    async fn push(&self, envelopes: &[Envelope], revision: Option<String>) -> Result<bool> {
        self.peer.push(envelopes, revision).await
    }
}
fn client() -> Result<(Client, SyncManager)> {
    let reactor = Reactor::builder(ph_examples::registry()?).build()?;
    let sync = SyncManager::new(reactor.clone());
    Ok((reactor.into(), sync))
}

#[tokio::test]
async fn one_exchange_waits_for_all_parts_of_a_new_channel() -> Result<()> {
    let server = Server::new(Duration::from_millis(60)).await?;
    let (client, sync) = client()?;
    let result = sync.sync(&server.remote(), &server, TIME).await?;
    assert!(result.received > EDITS);
    server.expect(&client).await
}

/// The next part of the exchange goes on with the same wait.
#[tokio::test]
async fn a_pause_does_not_end_the_wait_for_the_next_part() -> Result<()> {
    let server = Server::new(Duration::from_millis(60)).await?;
    let (client, sync) = client()?;
    let mut parts = 0;
    loop {
        let remote = server.remote();
        let budget = Budget::unlimited().within(Duration::from_millis(100));
        let part = sync.sync_within(&remote, &server, TIME, &budget);
        parts += 1;
        if !part.await?.paused {
            break;
        }
    }
    assert!(parts > 1);
    server.expect(&client).await
}

#[tokio::test]
async fn a_server_without_the_drive_does_not_hold_up_the_exchange() -> Result<()> {
    let mut server = Server::new(Duration::ZERO).await?;
    let remote = Remote::drive("laptop", "unknown");
    let (_, sync) = client()?;
    let began = Instant::now();
    let limit = Duration::from_secs(3);
    let result = sync.sync(&remote, &server, limit).await?;
    assert_eq!(result.received, 0);
    assert!(result.notice.is_some());
    assert!(began.elapsed() < limit);

    // A Rust server says everything in its first answer.
    server.complete = true;
    server.polls.store(0, SeqCst);
    let remote = Remote::drive("another", "unknown");
    let result = sync.sync(&remote, &server, limit).await?;
    assert!(result.notice.is_none());
    assert_eq!(server.polls.load(SeqCst), 1);
    Ok(())
}

#[tokio::test]
async fn edits_that_others_make_all_the_time_do_not_hold_up_the_exchange() -> Result<()> {
    let server = Server::new(Duration::ZERO).await?;
    let (_, sync) = client()?;
    sync.sync(&server.remote(), &server, TIME).await?;
    // Another process, which begins with a touch.
    let sync = SyncManager::new(sync.reactor().clone());
    server.busy.store(true, SeqCst);
    server.polls.store(0, SeqCst);
    let result = sync.sync(&server.remote(), &server, TIME).await?;
    assert!(result.received > 0);
    let polls = server.polls.load(SeqCst);
    assert!(polls < 20, "{polls} polls");
    Ok(())
}

#[tokio::test]
async fn own_edits_all_the_time_do_not_hold_up_the_exchange() -> Result<()> {
    let server = Server::new(Duration::ZERO).await?;
    let (client, sync) = client()?;
    sync.sync(&server.remote(), &server, TIME).await?;
    let sync = SyncManager::new(sync.reactor().clone());
    *server.user.lock().unwrap() = Some(client);
    server.polls.store(0, SeqCst);
    let remote = server.remote();
    let exchange = sync.sync(&remote, &server, TIME);
    let result = tokio::time::timeout(TIME, exchange).await??;
    assert!((1..40).contains(&result.pushed), "{}", result.pushed);
    Ok(())
}
