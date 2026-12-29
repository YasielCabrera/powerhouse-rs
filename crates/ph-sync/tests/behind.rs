//! A follower that is far behind its server and has edits of its own.
use anyhow::{Result, ensure};
use async_trait::async_trait;
use ph_rt::duty::Budget;
use ph_sdk::{Action, Client, DocumentKey, GLOBAL, Reactor, Subject};
use ph_sync::{
    Envelope, LocalPeer, Page, Poll, Remote, Role, SyncManager, Touch, Touched, Transport,
};
use serde_json::{Value, json};
use std::{
    sync::{
        Mutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::SeqCst},
    },
    time::Duration,
};

use crate::watched::Watched;
use tokio::time::timeout;

const TIME: Duration = Duration::from_secs(20);

struct Side {
    client: Client,
    sync: SyncManager,
}
impl Side {
    fn new(page: usize) -> Result<Self> {
        let reactor = Reactor::memory(ph_examples::registry()?)?;
        Ok(Self {
            client: reactor.clone().into(),
            sync: SyncManager::new(reactor).with_page_size(page),
        })
    }
    /// Add tasks with these times, in one job.
    async fn add(&self, key: &DocumentKey, name: &str, times: &[i64]) -> Result<()> {
        let task = |(n, time): (usize, &i64)| {
            let id = format!("{name}-{n}");
            let mut action = Action::new("ADD_TASK", json!({"id":id,"title":id}));
            action.timestamp_utc_ms = ph_wire::millis_iso(*time).unwrap();
            action
        };
        let tasks = times.iter().enumerate().map(task).collect();
        self.client.execute(key, tasks).await?.written().await?;
        Ok(())
    }
    async fn state(&self, key: &DocumentKey) -> Result<Value> {
        Ok(self.client.read().require(key).await?.state[GLOBAL].clone())
    }
}
fn now() -> i64 {
    ph_wire::parse_millis(&ph_wire::timestamp()).unwrap()
}

/// A server with some documents in a drive, and a follower that has them.
struct Pair {
    server: Side,
    follower: Side,
    remote: Remote,
    documents: Vec<DocumentKey>,
}
async fn pair(documents: usize, page: usize) -> Result<Pair> {
    let (server, follower) = (Side::new(page)?, Side::new(page)?);
    let hub = server
        .client
        .create_named(ph_examples::DRIVE, "Hub")
        .await?;
    let drive = server.client.drive(&hub.key());
    let mut keys = vec![];
    for n in 0..documents {
        let name = format!("S{n}");
        let sprint = drive.create(ph_examples::SPRINT, &name, None).await?;
        keys.push(sprint.key());
    }
    let pair = Pair {
        server,
        follower,
        remote: Remote::drive("laptop", &hub.header.id),
        documents: keys,
    };
    pair.exchange().await?;
    Ok(pair)
}
impl Pair {
    fn peer(&self) -> Line {
        Line {
            peer: self.server.sync.peer(Subject::default()),
            calls: Mutex::default(),
            late: AtomicU64::new(0),
            busy: AtomicUsize::new(0),
            behind: AtomicBool::new(false),
            confirmed: AtomicU64::new(0),
        }
    }
    async fn exchange(&self) -> Result<()> {
        self.follower
            .sync
            .sync(&self.remote, &self.peer(), TIME)
            .await?;
        Ok(())
    }
    async fn assert_same(&self, what: &str) -> Result<()> {
        for key in &self.documents {
            let expected = self.server.state(key).await?;
            assert_eq!(self.follower.state(key).await?, expected, "{what}");
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Call {
    /// Received operations, and whether more of them wait.
    Page(usize, bool),
    Push(usize),
}
/// The line to the server.
struct Line {
    peer: LocalPeer,
    calls: Mutex<Vec<Call>>,
    /// How many milliseconds each answer takes.
    late: AtomicU64,
    /// The server takes no operations for so many pushes.
    busy: AtomicUsize,
    /// It confirms with the next answer what it did before this one.
    behind: AtomicBool,
    confirmed: AtomicU64,
}
impl Line {
    fn note(&self, call: Call) {
        self.calls.lock().unwrap().push(call);
    }
    fn calls(&self) -> Vec<Call> {
        self.calls.lock().unwrap().clone()
    }
}
#[async_trait]
impl Transport for Line {
    fn source(&self) -> Option<String> {
        self.peer.source()
    }
    async fn touch(&self, input: Touch) -> Result<Touched> {
        self.peer.touch(input).await
    }
    async fn poll(&self, input: Poll) -> Result<Page> {
        tokio::time::sleep(Duration::from_millis(self.late.load(SeqCst))).await;
        let mut page = self.peer.poll(input).await?;
        let last = self.confirmed.swap(page.ack_ordinal, SeqCst);
        if self.behind.load(SeqCst) {
            page.ack_ordinal = last;
        }
        let count = page.envelopes.iter().map(|e| e.rows().len()).sum();
        self.note(Call::Page(count, page.has_more));
        Ok(page)
    }
    async fn push(&self, envelopes: &[Envelope], revision: Option<String>) -> Result<bool> {
        let left = |left: usize| left.checked_sub(1);
        let busy = self.busy.try_update(SeqCst, SeqCst, left).is_ok();
        ensure!(!busy, "GraphQL HTTP 503");
        let pushed = self.peer.push(envelopes, revision).await?;
        self.note(Call::Push(envelopes.iter().map(|e| e.rows().len()).sum()));
        Ok(pushed)
    }
}

#[tokio::test]
async fn own_edits_leave_between_two_received_pages() -> Result<()> {
    let pair = pair(4, 10).await?;
    let at = now();
    for key in &pair.documents {
        let times: Vec<_> = (0..20).map(|n| at + n).collect();
        pair.server.add(key, "server", &times).await?;
    }
    // More than one page.
    let times: Vec<_> = (0..25).map(|n| at + n).collect();
    let (key, own) = (&pair.documents[0], "follower");
    pair.follower.add(key, own, &times).await?;
    let line = pair.peer();
    pair.follower.sync.sync(&pair.remote, &line, TIME).await?;
    let calls = line.calls();
    let last = calls
        .iter()
        .position(|call| matches!(call, Call::Page(_, false)));
    let before = &calls[..last.unwrap()];
    let pushes: Vec<_> = before
        .iter()
        .filter(|c| matches!(c, Call::Push(_)))
        .collect();
    assert_eq!(
        pushes,
        [&Call::Push(10), &Call::Push(10), &Call::Push(5)],
        "{calls:?}"
    );
    assert_eq!(&calls[..2], [Call::Page(10, true), Call::Push(10)]);
    pair.assert_same("all").await
}

#[tokio::test]
async fn a_server_that_takes_nothing_still_sends_all_pages() -> Result<()> {
    let pair = pair(4, 10).await?;
    for key in &pair.documents {
        pair.server.add(key, "server", &[now(); 20]).await?;
    }
    pair.follower
        .add(&pair.documents[0], "follower", &[now()])
        .await?;
    let line = pair.peer();
    line.busy.store(usize::MAX, SeqCst);
    let sync = &pair.follower.sync;
    let error = sync.sync(&pair.remote, &line, TIME).await.unwrap_err();
    assert_eq!(error.to_string(), "GraphQL HTTP 503");
    assert!(matches!(line.calls().last(), Some(Call::Page(_, false))));
    for key in &pair.documents[1..] {
        let expected = pair.server.state(key).await?;
        assert_eq!(pair.follower.state(key).await?, expected);
    }
    pair.exchange().await?;
    pair.assert_same("later").await
}

#[tokio::test(start_paused = true)]
async fn an_exchange_ends_only_without_progress() -> Result<()> {
    let pair = pair(4, 10).await?;
    for key in &pair.documents {
        pair.server.add(key, "server", &[now(); 20]).await?;
    }
    let line = pair.peer();
    line.late.store(3000, SeqCst);
    let limit = Duration::from_secs(5);
    let began = tokio::time::Instant::now();
    let sync = &pair.follower.sync;
    let report = sync.sync(&pair.remote, &line, limit).await?;
    assert_eq!(report.applied, 80);
    assert!(began.elapsed() > 4 * limit, "{:?}", began.elapsed());

    /// It always promises more.
    struct Empty<'a>(&'a Line);
    #[async_trait]
    impl Transport for Empty<'_> {
        fn source(&self) -> Option<String> {
            self.0.source()
        }
        async fn touch(&self, input: Touch) -> Result<Touched> {
            self.0.touch(input).await
        }
        async fn poll(&self, input: Poll) -> Result<Page> {
            let mut page = self.0.poll(input).await?;
            page.has_more = true;
            Ok(page)
        }
        async fn push(&self, envelopes: &[Envelope], revision: Option<String>) -> Result<bool> {
            self.0.push(envelopes, revision).await
        }
    }
    let error = sync.sync(&pair.remote, &Empty(&line), limit).await;
    assert_eq!(error.unwrap_err().to_string(), "SyncTimeoutError");
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn one_failed_push_does_not_hold_up_own_edits() -> Result<()> {
    let pair = pair(4, 10).await?;
    for key in &pair.documents {
        pair.server.add(key, "server", &[now(); 20]).await?;
    }
    pair.follower
        .add(&pair.documents[0], "follower", &[now()])
        .await?;
    let line = pair.peer();
    line.late.store(1000, SeqCst);
    line.busy.store(1, SeqCst);
    pair.follower.sync.sync(&pair.remote, &line, TIME).await?;
    let calls = line.calls();
    let own = calls.iter().position(|call| *call == Call::Push(1));
    let last = calls
        .iter()
        .position(|call| matches!(call, Call::Page(_, false)));
    assert!(own < last, "{calls:?}");
    pair.assert_same("all").await
}

#[tokio::test]
async fn a_limit_for_pages_also_counts_with_own_edits() -> Result<()> {
    let pair = pair(4, 10).await?;
    for key in &pair.documents {
        pair.server.add(key, "server", &[now(); 20]).await?;
        pair.follower.add(key, "follower", &[now(); 15]).await?;
    }
    let sync = &pair.follower.sync;
    let mut passes = 0;
    loop {
        let line = pair.peer();
        let budget = Budget::new(3, u64::MAX);
        let report = sync.sync_within(&pair.remote, &line, TIME, &budget).await?;
        passes += 1;
        if !report.paused {
            break;
        }
        let more = |call: &Call| matches!(call, Call::Page(_, true));
        if line
            .calls()
            .iter()
            .all(|c| more(c) || matches!(c, Call::Push(_)))
        {
            assert_eq!(report.polls, 3);
        }
        assert!(passes < 100);
    }
    assert!(passes > 2, "{passes}");
    pair.assert_same("all").await
}

#[tokio::test(start_paused = true)]
async fn slow_work_with_a_page_is_no_failure_of_the_server() -> Result<()> {
    let mut pair = pair(1, 10).await?;
    let key = pair.documents[0].clone();
    let store = Watched::new(pair.follower.client.reactor().store().clone());
    let reactor = Reactor::builder(ph_examples::registry()?).store(store.clone());
    let reactor = reactor.build()?;
    pair.follower = Side {
        client: reactor.clone().into(),
        sync: SyncManager::new(reactor).with_page_size(10),
    };
    pair.server.add(&key, "server", &[now(); 15]).await?;
    pair.follower.add(&key, "follower", &[now()]).await?;
    // Each read needs longer than the server has for a confirmation.
    store.slow.store(true, SeqCst);
    /// Looks before each request whether the follower blames the server.
    struct Fair<'a>(&'a SyncManager, Line, &'a Watched);
    #[async_trait]
    impl Transport for Fair<'_> {
        fn source(&self) -> Option<String> {
            self.1.source()
        }
        async fn touch(&self, input: Touch) -> Result<Touched> {
            self.1.touch(input).await
        }
        async fn poll(&self, input: Poll) -> Result<Page> {
            // This is no time of the server.
            self.2.slow.store(false, SeqCst);
            let channel = self.0.load(Role::Request, "laptop").await?;
            assert_eq!(channel.dead_letters, []);
            self.2.slow.store(true, SeqCst);
            self.1.poll(input).await
        }
        async fn push(&self, envelopes: &[Envelope], revision: Option<String>) -> Result<bool> {
            self.1.push(envelopes, revision).await
        }
    }
    let sync = &pair.follower.sync;
    let line = Fair(sync, pair.peer(), &store);
    line.1.behind.store(true, SeqCst);
    let limit = Duration::from_millis(60);
    sync.sync(&pair.remote, &line, limit).await?;
    store.slow.store(false, SeqCst);
    let calls = line.1.calls();
    assert_eq!(calls[1], Call::Push(1), "{calls:?}");
    pair.assert_same("all").await
}

#[tokio::test]
async fn an_exchange_ends_while_somebody_edits_here() -> Result<()> {
    /// Each answer comes together with a new edit of the user.
    struct Busy<'a>(&'a Pair, Line);
    #[async_trait]
    impl Transport for Busy<'_> {
        fn source(&self) -> Option<String> {
            self.1.source()
        }
        async fn touch(&self, input: Touch) -> Result<Touched> {
            self.1.touch(input).await
        }
        async fn poll(&self, input: Poll) -> Result<Page> {
            let name = format!("edit-{}", self.1.calls().len());
            let Self(Pair { follower, .. }, _) = self;
            follower.add(&self.0.documents[0], &name, &[now()]).await?;
            self.1.poll(input).await
        }
        async fn push(&self, envelopes: &[Envelope], revision: Option<String>) -> Result<bool> {
            self.1.push(envelopes, revision).await
        }
    }
    let pair = pair(1, 10).await?;
    let sync = &pair.follower.sync;
    let line = Busy(&pair, pair.peer());
    let report = timeout(TIME, sync.sync(&pair.remote, &line, TIME)).await??;
    assert!((5..30).contains(&report.pushed), "{}", report.pushed);
    pair.exchange().await?;
    pair.assert_same("later").await
}

/// What a slow computer sends has the same limits as what it receives.
#[tokio::test]
async fn an_upload_after_the_last_page_ends_at_the_limit() -> Result<()> {
    let pair = pair(1, 10).await?;
    let key = &pair.documents[0];
    pair.follower.add(key, "follower", &[now(); 95]).await?;
    let sync = &pair.follower.sync;
    let (mut parts, mut pushed) = (0, 0);
    loop {
        let line = pair.peer();
        let budget = Budget::new(3, u64::MAX);
        let report = sync.sync_within(&pair.remote, &line, TIME, &budget).await?;
        assert!(report.polls <= 3, "{report:?}");
        parts += 1;
        pushed += report.pushed;
        if !report.paused {
            break;
        }
        assert!(report.pushed > 0);
    }
    assert!(parts > 3, "{parts}");
    assert_eq!(pushed, 95);
    pair.assert_same("all").await
}

/// It confirms late, so a part ends while a push waits for its confirmation.
#[tokio::test]
async fn the_next_part_sends_no_operation_again() -> Result<()> {
    let pair = pair(4, 10).await?;
    for key in &pair.documents {
        pair.server.add(key, "server", &[now(); 20]).await?;
        pair.follower.add(key, "follower", &[now(); 8]).await?;
    }
    let sync = &pair.follower.sync;
    let line = pair.peer();
    line.behind.store(true, SeqCst);
    loop {
        let budget = Budget::new(1, u64::MAX);
        let report = sync.sync_within(&pair.remote, &line, TIME, &budget).await?;
        if !report.paused {
            break;
        }
    }
    let pushes = line.calls().into_iter().map(|call| match call {
        Call::Push(count) => count,
        Call::Page(..) => 0,
    });
    assert_eq!(pushes.sum::<usize>(), 32, "{:?}", line.calls());
    pair.assert_same("all").await
}

/// Between two parts, the server removes the channel. It confirms nothing of
/// what it got in it.
#[tokio::test(start_paused = true)]
async fn the_next_part_does_not_wait_for_a_channel_that_is_gone() -> Result<()> {
    let pair = pair(1, 10).await?;
    let key = &pair.documents[0];
    pair.server.add(key, "server", &[now(); 20]).await?;
    pair.follower.add(key, "follower", &[now(); 5]).await?;
    let sync = &pair.follower.sync;
    let line = pair.peer();
    line.behind.store(true, SeqCst);
    let budget = Budget::new(1, u64::MAX);
    let part = sync.sync_within(&pair.remote, &line, TIME, &budget).await?;
    assert_eq!((part.paused, part.pushed), (true, 5));
    pair.server.sync.remove(Role::Serve, "laptop").await?;
    let began = tokio::time::Instant::now();
    sync.sync(&pair.remote, &pair.peer(), TIME).await?;
    assert!(began.elapsed() < Duration::from_secs(1));
    pair.assert_same("all").await
}

/// The last page comes over a slow line, and only the answer after it confirms
/// what this side sent before it.
#[tokio::test(start_paused = true)]
async fn a_slow_last_page_blames_no_document() -> Result<()> {
    struct Slow<'a>(Line, &'a SyncManager);
    #[async_trait]
    impl Transport for Slow<'_> {
        fn source(&self) -> Option<String> {
            self.0.source()
        }
        async fn touch(&self, input: Touch) -> Result<Touched> {
            self.0.touch(input).await
        }
        async fn poll(&self, input: Poll) -> Result<Page> {
            let channel = self.1.load(Role::Request, "laptop").await?;
            assert_eq!(channel.dead_letters, []);
            let page = self.0.poll(input).await?;
            if !page.has_more && !page.envelopes.is_empty() {
                tokio::time::sleep(Duration::from_secs(12)).await;
            }
            Ok(page)
        }
        async fn push(&self, envelopes: &[Envelope], revision: Option<String>) -> Result<bool> {
            self.0.push(envelopes, revision).await
        }
    }
    let pair = pair(1, 10).await?;
    let key = &pair.documents[0];
    pair.server.add(key, "server", &[now(); 15]).await?;
    pair.follower.add(key, "follower", &[now()]).await?;
    let sync = &pair.follower.sync;
    let line = Slow(pair.peer(), sync);
    line.0.behind.store(true, SeqCst);
    let limit = Duration::from_secs(60);
    sync.sync(&pair.remote, &line, limit).await?;
    let calls = line.0.calls();
    let pages = [Call::Page(10, true), Call::Push(1), Call::Page(5, false)];
    assert_eq!(calls[..3], pages, "{calls:?}");
    assert_eq!(
        calls.iter().filter(|c| matches!(c, Call::Push(_))).count(),
        1
    );
    pair.assert_same("all").await
}

/// The server always promises more and takes no page, with an error for each of
/// its documents.
#[tokio::test(start_paused = true)]
async fn a_server_that_moves_nothing_fails_also_in_parts() -> Result<()> {
    struct Refuses(Line);
    #[async_trait]
    impl Transport for Refuses {
        fn source(&self) -> Option<String> {
            self.0.source()
        }
        async fn touch(&self, input: Touch) -> Result<Touched> {
            self.0.touch(input).await
        }
        async fn poll(&self, input: Poll) -> Result<Page> {
            let mut page = self.0.poll(input).await?;
            page.has_more = true;
            Ok(page)
        }
        async fn push(&self, envelopes: &[Envelope], _: Option<String>) -> Result<bool> {
            ensure!(envelopes.len() == 1, "GraphQL HTTP 413");
            anyhow::bail!("GraphQL HTTP 503")
        }
    }
    let pair = pair(2, 10).await?;
    for key in &pair.documents {
        pair.follower.add(key, "follower", &[now()]).await?;
    }
    let line = Refuses(pair.peer());
    let sync = &pair.follower.sync;
    let began = tokio::time::Instant::now();
    let budget = Budget::unlimited();
    let error = loop {
        let part = budget.within(Duration::from_secs(5));
        let part = sync.sync_within(&pair.remote, &line, TIME, &part);
        match timeout(3 * TIME, part).await? {
            Ok(report) => assert!(report.paused && began.elapsed() < 2 * TIME),
            Err(error) => break error,
        }
    };
    assert_eq!(error.to_string(), "SyncTimeoutError");
    assert!(began.elapsed() >= TIME);
    Ok(())
}

/// The same numbers for the same seed.
struct Dice(u64);
impl Dice {
    fn below(&mut self, end: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % end
    }
}
#[tokio::test]
async fn both_sides_agree_after_edits_of_the_same_documents() -> Result<()> {
    // Set PH_ROUNDS to try more of them.
    let rounds = std::env::var("PH_ROUNDS").ok().map(|n| n.parse().unwrap());
    let mut pushed = 0;
    for seed in 1..=rounds.unwrap_or(12) {
        let mut dice = Dice(0x9e37_79b9_7f4a_7c15_u64.wrapping_mul(seed));
        let page = 1 + dice.below(8) as usize;
        let pair = pair(1 + dice.below(3) as usize, page).await?;
        let at = now();
        for part in 0..3 {
            let mut edits = vec![];
            for n in 0..2 + dice.below(8) {
                let side = [&pair.server, &pair.follower][dice.below(2) as usize];
                let key = &pair.documents[dice.below(pair.documents.len() as u64) as usize];
                let count = 1 + dice.below(6);
                let times: Vec<_> = (0..count).map(|_| at + dice.below(50) as i64).collect();
                edits.push((side, key, format!("{part}-{n}"), times));
            }
            let during = edits.split_off(edits.len() / 2);
            for (side, key, name, times) in edits {
                side.add(key, &name, &times).await?;
            }
            // The others arrive while the pages move.
            let line = pair.peer();
            let sync = pair.follower.sync.sync(&pair.remote, &line, TIME);
            let more = async {
                for (side, key, name, times) in during {
                    side.add(key, &name, &times).await?;
                }
                anyhow::Ok(())
            };
            let (synced, added) = futures::join!(sync, more);
            synced?;
            added?;
            let calls = line.calls();
            pushed += calls
                .windows(2)
                .filter(|c| matches!(c, [Call::Page(_, true), Call::Push(_)]))
                .count();
        }
        pair.exchange().await?;
        pair.exchange().await?;
        pair.assert_same(&format!("seed {seed}")).await?;
    }
    assert!(pushed > 0);
    Ok(())
}
