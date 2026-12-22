//! Reconnect many peers at once after each worked offline on one document.
//! Some replies are lost after the server has handled the request. Every
//! task must reach every peer exactly once, in the same order.
use anyhow::{Context, Result, bail, ensure};
use async_trait::async_trait;
use ph_sdk::{Action, Client, DocumentKey, GLOBAL, Reactor, Subject};
use ph_store_sqlite::SqliteStore;
use ph_sync::{Envelope, Page, Poll, Remote, SyncManager, Touch, Touched, Transport};
use serde_json::{Value, json};
use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};

#[derive(Default)]
struct Traffic {
    calls: AtomicUsize,
    lost: AtomicUsize,
    touch: Timing,
    poll: Timing,
    push: Timing,
    received: AtomicUsize,
    duplicates: AtomicUsize,
}
#[derive(Default)]
struct Timing(AtomicUsize, AtomicU64);
impl Timing {
    fn report(&self) -> Value {
        let (count, micros) = (self.0.load(Relaxed), self.1.load(Relaxed));
        json!({"count": count, "averageMs": micros as f64 / 1000.0 / count.max(1) as f64})
    }
}
/// Lose one reply in every `interval`. The request has already succeeded.
struct Unreliable<'a> {
    peer: &'a dyn Transport,
    traffic: &'a Traffic,
    interval: usize,
}
impl Unreliable<'_> {
    async fn call<T>(
        &self,
        timing: &Timing,
        request: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        let start = Instant::now();
        let value = request.await?;
        timing.0.fetch_add(1, Relaxed);
        timing
            .1
            .fetch_add(start.elapsed().as_micros() as u64, Relaxed);
        let call = self.traffic.calls.fetch_add(1, Relaxed) + 1;
        if self.interval > 0 && call.is_multiple_of(self.interval) {
            self.traffic.lost.fetch_add(1, Relaxed);
            bail!("lost reply");
        }
        Ok(value)
    }
}
#[async_trait]
impl Transport for Unreliable<'_> {
    fn source(&self) -> Option<String> {
        self.peer.source()
    }
    async fn touch(&self, input: Touch) -> Result<Touched> {
        self.call(&self.traffic.touch, self.peer.touch(input)).await
    }
    async fn poll(&self, input: Poll) -> Result<Page> {
        self.call(&self.traffic.poll, self.peer.poll(input)).await
    }
    async fn push(&self, envelopes: Vec<Envelope>, revision: Option<String>) -> Result<bool> {
        self.call(&self.traffic.push, self.peer.push(envelopes, revision))
            .await
    }
}

struct Peer {
    client: Client,
    sync: SyncManager,
    channel: Remote,
}
impl Peer {
    fn new(reactor: Reactor, channel: Remote) -> Self {
        Self {
            client: Client::new(reactor.clone()),
            sync: SyncManager::new(reactor),
            channel,
        }
    }
    async fn sync(&self, transport: &dyn Transport) -> Result<ph_sync::Exchange> {
        self.sync
            .sync(&self.channel, transport, Duration::from_secs(120))
            .await
    }
    async fn state(&self, key: &DocumentKey) -> Result<Value> {
        Ok(self.client.read().require(key).await?.state[GLOBAL].clone())
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let argument = |n: usize, default: usize| -> Result<usize> {
        std::env::args()
            .nth(n)
            .map_or(Ok(default), |v| v.parse().context("expected a number"))
    };
    let (peers, edits) = (argument(1, 12)?, argument(2, 16)?);
    let interval = argument(3, 7)?;
    let directory = tempfile::tempdir()?;
    let store = SqliteStore::open(directory.path().join("host.sqlite")).await?;
    let host = Reactor::builder(ph_examples::registry()?)
        .store(Arc::new(store))
        .build()?;
    let server = SyncManager::new(host.clone()).peer(Subject::default());
    let host = Client::new(host);
    let drive = host.create_named(ph_examples::DRIVE, "Field team").await?;
    let document = host
        .drive(&drive.key())
        .create(ph_examples::SPRINT, "Shared plan", None)
        .await?;
    let key = document.key();

    let mut clients = Vec::new();
    for i in 0..peers {
        let peer = Peer::new(
            Reactor::memory(ph_examples::registry()?)?,
            Remote::drive(&format!("device-{i}"), &drive.header.id),
        );
        peer.sync(&server).await?;
        clients.push(peer);
    }
    // Interleave the devices, so every history conflicts with every other.
    for edit in 0..edits {
        for (i, peer) in clients.iter().enumerate() {
            let task = json!({"id": format!("{i}-{edit}"), "title": "Offline"});
            peer.client
                .apply(&key, Action::new("ADD_TASK", task))
                .await?;
        }
    }

    let clients = Arc::new(clients);
    // The first round delivers all offline work. A device can finish before
    // others have pushed, so the second round fetches the remainder.
    for round in ["reconnect", "settle"] {
        let traffic = Arc::new(Traffic::default());
        let start = Instant::now();
        let mut running = tokio::task::JoinSet::new();
        for i in 0..peers {
            let (clients, server) = (clients.clone(), server.clone());
            let traffic = traffic.clone();
            running.spawn(async move {
                let transport = Unreliable {
                    peer: &server,
                    traffic: &traffic,
                    interval,
                };
                for _ in 0..200 {
                    match clients[i].sync(&transport).await {
                        Ok(report) => {
                            traffic.received.fetch_add(report.received, Relaxed);
                            traffic.duplicates.fetch_add(report.duplicates, Relaxed);
                            if report.pending == 0 {
                                return Ok(());
                            }
                        }
                        Err(error) if format!("{error:#}").contains("lost reply") => {}
                        Err(error) => return Err(error),
                    }
                }
                bail!("device {i} did not finish")
            });
        }
        while let Some(result) = running.join_next().await {
            result??;
        }
        println!(
            "{}",
            json!({"round": round, "peers": peers, "editsPerPeer": edits,
                "rowsReceived": traffic.received.load(Relaxed),
                "duplicateRows": traffic.duplicates.load(Relaxed), "lostReplies": traffic.lost.load(Relaxed), "touch": traffic.touch.report(),
                "poll": traffic.poll.report(), "push": traffic.push.report(), "ms": start.elapsed().as_millis() as u64})
        );
    }

    let expected = host.read().require(&key).await?.state[GLOBAL].clone();
    let tasks = expected["tasks"].as_array().context("missing tasks")?;
    let mut ids = tasks
        .iter()
        .filter_map(|task| task["id"].as_str())
        .collect::<Vec<_>>();
    ids.sort_unstable();
    ids.dedup();
    ensure!(
        tasks.len() == peers * edits && ids.len() == tasks.len(),
        "expected {} tasks once each, found {} with {} unique",
        peers * edits,
        tasks.len(),
        ids.len()
    );
    for (i, peer) in clients.iter().enumerate() {
        ensure!(peer.state(&key).await? == expected, "device {i} diverged");
        let idle = peer.sync(&server).await?;
        ensure!(
            idle.applied == 0 && idle.pushed == 0 && idle.held == 0 && idle.dead_letters == 0,
            "device {i} was not idle: {idle:?}"
        );
    }
    let replay = host.reactor().replay(&key).await?.document;
    ensure!(replay.state[GLOBAL] == expected, "replay differs");
    println!(
        "{}",
        json!({"converged": peers + 1, "tasks": tasks.len(), "lost": 0, "duplicated": 0})
    );
    Ok(())
}
