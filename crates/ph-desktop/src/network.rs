//! One task for each connected server. A server that does not answer delays
//! neither the others nor the task that applies edits.
use crate::Workspace;
use anyhow::Result;
use ph_attachments::Service;
use ph_runtime::{Peer, PeerSession, SyncReport};
use ph_sdk::CancellationToken;
use ph_sync::SyncManager;
use std::{
    collections::{BTreeMap, BTreeSet},
    net::{IpAddr, UdpSocket},
    sync::Arc,
    time::Duration,
};
use tokio::{
    sync::{Notify, mpsc},
    task::{JoinHandle, JoinSet},
};
use tokio_util::sync::DropGuard;

/// The time between two exchanges with a peer that names none.
const INTERVAL: Duration = Duration::from_secs(3);
/// The longest wait after errors.
const LONGEST: Duration = Duration::from_secs(60);
/// One exchange of operations. A large file can continue after it.
const EXCHANGE: Duration = Duration::from_secs(60);
/// Small files arrive in this time, and the window shows them at once.
const FILES: Duration = Duration::from_secs(1);

/// `Peer::new` and an old profile have the default of a server. The window
/// uses its own one for it.
fn interval(peer: &Peer) -> Duration {
    if peer.interval_ms == Peer::new("", "", "").interval_ms {
        INTERVAL
    } else {
        Duration::from_millis(peer.interval_ms)
    }
}
/// How long to wait after this number of errors in a row.
fn pause(interval: Duration, failures: u32) -> Duration {
    let longer = interval.saturating_mul(1 << failures.min(16));
    longer.min(LONGEST.max(interval))
}
/// The addresses from which this computer reaches others. They change with its
/// network.
type Network = [Option<IpAddr>; 2];
/// This sends nothing: these targets are reserved for documentation.
fn route() -> Network {
    [("0.0.0.0:0", "192.0.2.1:9"), ("[::]:0", "[2001:db8::1]:9")].map(|(own, target)| {
        let socket = UdpSocket::bind(own).ok()?;
        socket.connect(target).ok()?;
        Some(socket.local_addr().ok()?.ip())
    })
}

struct Exchange {
    server: String,
    /// Tells the results of a task that ended from those of its successor.
    generation: u64,
    result: Result<SyncReport>,
}
struct Server {
    /// The settings that the task started with.
    peer: serde_json::Value,
    generation: u64,
    /// Ends the wait.
    wake: Arc<Notify>,
    task: Option<(JoinHandle<()>, PeerSession)>,
}
impl Server {
    async fn stop(mut self) {
        if let Some((task, session)) = self.task.take() {
            task.abort();
            let _ = task.await;
            session.stop().await;
        }
    }
}
/// What the window knows about each server. A window without input draws no
/// frame, so an exchange that brings nothing new must not reach it.
#[derive(Default)]
struct Known {
    servers: BTreeMap<String, Result<[usize; 5], String>>,
    /// The window shows that an exchange with these runs.
    announced: BTreeSet<String>,
}
impl Known {
    fn held(&self, server: &str) -> usize {
        let last = self.servers.get(server);
        last.and_then(|result| result.as_ref().ok())
            .map_or(0, |shown| shown[0])
    }
    /// Whether the window has to know this result.
    fn learn(&mut self, server: &str, result: Result<&SyncReport, String>) -> bool {
        // The status of a document can change with each operation, also when
        // the last exchange had the same number of them.
        let moved = result
            .as_ref()
            .is_ok_and(|report| report.received > 0 || report.pushed > 0);
        let paused = result.as_ref().is_ok_and(|report| report.paused);
        let shown = result.map(|report| {
            let files = &report.attachments;
            [
                report.held,
                report.received,
                report.pushed,
                files.pending,
                files.failed,
            ]
        });
        // The window still waits for the end of an exchange with more parts.
        let announced = match paused {
            true => self.announced.contains(server),
            false => self.announced.remove(server),
        };
        let old = self.servers.insert(server.into(), shown.clone());
        announced || moved || old != Some(shown)
    }
}
/// The end of an exchange.
pub(crate) struct Finished {
    pub server: String,
    pub result: Result<SyncReport>,
    /// The window has to know the result.
    pub news: bool,
    /// The documents can have changed.
    pub changed: bool,
}
/// Goes on with what servers sent before: a page that arrived, and the
/// documents that wait for a model or an access. Many can wait, so the window
/// does not wait for them.
#[derive(Default)]
pub(crate) struct Resumed(Option<(DropGuard, JoinHandle<()>)>);
impl Resumed {
    pub async fn start(&mut self, sync: &SyncManager) {
        self.stop().await;
        let (sync, stop) = (sync.clone(), CancellationToken::new());
        let stopped = stop.clone();
        let task = tokio::spawn(async move {
            if let Err(error) = sync.resume_channels(&stopped).await {
                tracing::error!("received operations wait for the next start: {error:#}");
            }
        });
        self.0 = Some((stop.drop_guard(), task));
    }
    /// The document that it applies at the moment ends first.
    pub async fn stop(&mut self) {
        if let Some((stop, task)) = self.0.take() {
            drop(stop);
            let _ = task.await;
        }
    }
}
pub(crate) struct Servers {
    running: BTreeMap<String, Server>,
    generation: u64,
    known: Known,
    results: mpsc::UnboundedReceiver<Exchange>,
    sender: mpsc::UnboundedSender<Exchange>,
}
impl Default for Servers {
    fn default() -> Self {
        let (sender, results) = mpsc::unbounded_channel();
        Self {
            running: BTreeMap::new(),
            generation: 0,
            known: Known::default(),
            results,
            sender,
        }
    }
}
impl Servers {
    /// Give each peer of the workspace its task, and end the other tasks. True
    /// if an exchange starts.
    pub async fn follow(&mut self, ws: &Workspace) -> bool {
        let wanted: BTreeMap<_, _> = if ws.prefs.offline {
            BTreeMap::new()
        } else {
            let peers = ws.prefs.peers.iter();
            peers.map(|p| (&p.id, (p, serde_json::json!(p)))).collect()
        };
        let old = self.running.iter().filter(|(id, server)| {
            let same = wanted.get(id).is_some_and(|(_, peer)| *peer == server.peer);
            !same
        });
        for id in old.map(|(id, _)| id.clone()).collect::<Vec<_>>() {
            self.stop(&id).await;
        }
        let mut started = false;
        for (id, (peer, settings)) in wanted {
            if self.running.contains_key(id) {
                continue;
            }
            started = true;
            self.generation += 1;
            let generation = self.generation;
            let wake = Arc::new(Notify::new());
            self.known.announced.insert(id.clone());
            let results = Results {
                server: id.clone(),
                generation,
                sender: self.sender.clone(),
            };
            let task = match peer.session(&ws.runtime, &ws.sync, Some(&ws.attachments)) {
                Ok(session) => {
                    let files = ws.attachments.clone();
                    let work = exchange(
                        session.clone(),
                        files,
                        interval(peer),
                        wake.clone(),
                        results,
                    );
                    Some((tokio::spawn(work), session))
                }
                Err(error) => {
                    results.send(Err(error));
                    None
                }
            };
            let server = Server {
                peer: settings,
                generation,
                wake,
                task,
            };
            self.running.insert(id.clone(), server);
        }
        started
    }
    /// Start an exchange with each server now, or tell the window about the
    /// one that runs. False without a server.
    pub fn wake(&mut self) -> bool {
        for (id, server) in &self.running {
            self.known.announced.insert(id.clone());
            server.wake.notify_one();
        }
        !self.running.is_empty()
    }
    /// End the exchange with this server at once.
    pub async fn stop(&mut self, id: &str) {
        if let Some(server) = self.running.remove(id) {
            server.stop().await;
        }
        self.known.servers.remove(id);
        self.known.announced.remove(id);
    }
    pub async fn stop_all(&mut self) {
        let servers = std::mem::take(&mut self.running).into_values();
        futures::future::join_all(servers.map(Server::stop)).await;
        self.known = Known::default();
    }
    /// The next result. It waits forever while there is no server.
    pub async fn next(&mut self) -> Finished {
        loop {
            // This has a sender itself.
            let Some(end) = self.results.recv().await else {
                std::future::pending().await
            };
            let server = self.running.get(&end.server);
            if server.is_none_or(|server| server.generation != end.generation) {
                continue;
            }
            let held = self.known.held(&end.server);
            let changed = end.result.as_ref().is_ok_and(|report| {
                report.applied > 0 || report.held != held || report.attachments.downloaded > 0
            });
            let shown = end.result.as_ref().map_err(|error| error.to_string());
            return Finished {
                news: self.known.learn(&end.server, shown),
                server: end.server,
                result: end.result,
                changed,
            };
        }
    }
}
/// Finds the servers of the drive links in the configuration, after the window
/// opened. It asks again until each of them answered.
#[derive(Default)]
pub(crate) struct Links {
    search: JoinSet<Result<Vec<Peer>>>,
    failures: u32,
}
impl Links {
    /// Start a search if one is necessary, or end the one that is not.
    pub fn follow(&mut self, ws: &Workspace) {
        if !ws.unlinked() {
            *self = Self::default();
        } else if self.search.is_empty() {
            let (found, failures) = (ws.runtime.declared_peers(), self.failures);
            self.search.spawn(async move {
                if failures > 0 {
                    tokio::select! {
                        () = tokio::time::sleep(pause(INTERVAL, failures)) => (),
                        () = moved(route()) => (),
                    }
                }
                found.await
            });
        }
    }
    /// The servers, or an error, and whether the window has to know it. It
    /// waits forever without a search.
    pub async fn next(&mut self) -> (Result<Vec<Peer>>, bool) {
        let Some(end) = self.search.join_next().await else {
            std::future::pending().await
        };
        let end = end.unwrap_or_else(|error| Err(error.into()));
        self.failures += 1;
        (end, self.failures == 1)
    }
}
struct Results {
    server: String,
    generation: u64,
    sender: mpsc::UnboundedSender<Exchange>,
}
impl Results {
    fn send(&self, result: Result<SyncReport>) {
        let _ = self.sender.send(Exchange {
            server: self.server.clone(),
            generation: self.generation,
            result,
        });
    }
}
async fn exchange(
    session: PeerSession,
    files: Service,
    interval: Duration,
    wake: Arc<Notify>,
    results: Results,
) {
    let mut failures = 0;
    loop {
        // The network can change while a request still waits in the old one.
        let network = route();
        let result = session.sync_beside_files(EXCHANGE, FILES).await;
        failures = if result.is_ok() { 0 } else { failures + 1 };
        let paused = result.as_ref().is_ok_and(|report| report.paused);
        results.send(result);
        if paused {
            continue;
        }
        // Only the files of erased documents.
        if let Err(error) = files.remove_unused().await {
            tracing::warn!("the files of an erased document stay until later: {error:#}");
        }
        let wait = pause(interval, failures);
        tokio::select! {
            () = tokio::time::sleep(wait) => (),
            () = wake.notified() => failures = 0,
            () = moved(network), if failures > 0 => failures = 0,
        }
    }
}
/// Ends when this computer has another network, for example after a sleep.
async fn moved(before: Network) {
    while route() == before {
        tokio::time::sleep(INTERVAL).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn report(pushed: usize, polls: usize) -> SyncReport {
        let operations = serde_json::json!({
            "polls": polls, "renegotiations": 0, "received": 0, "applied": 0,
            "rejected": 0, "duplicates": 0, "pushed": pushed, "processed": 0,
            "acknowledged": 0, "pending": 0, "held": 0, "deadLetters": 0,
        });
        SyncReport {
            operations: serde_json::from_value(operations).unwrap(),
            transferring: false,
            attachments: Default::default(),
        }
    }

    /// Each update makes the window draw a frame.
    #[test]
    fn an_exchange_that_brings_nothing_new_is_no_news() {
        let mut known = Known::default();
        let failed = || Err("no connection".to_owned());
        assert!(known.learn("a", Ok(&report(0, 1))));
        assert!(!known.learn("a", Ok(&report(0, 2))));
        assert!(known.learn("b", Ok(&report(0, 1))));
        // Each edit sends one operation, and its document is in sync then.
        assert!(known.learn("a", Ok(&report(1, 1))));
        assert!(known.learn("a", Ok(&report(1, 1))));
        assert!(known.learn("a", failed()));
        assert!(!known.learn("a", failed()));
        // The window already shows that an exchange runs, so it needs its end.
        known.announced.insert("a".into());
        assert!(!known.learn("b", Ok(&report(0, 1))));
        assert!(known.learn("a", failed()));
        // The first part of a long exchange is not its end.
        known.announced.insert("b".into());
        let mut part = report(0, 1);
        part.operations.paused = true;
        assert!(known.learn("b", Ok(&part)));
        assert!(known.learn("b", Ok(&report(0, 1))));
        assert!(!known.learn("b", Ok(&report(0, 1))));
    }

    #[test]
    fn a_server_with_errors_waits_longer_but_not_more_than_a_minute() {
        let seconds = |n| Duration::from_secs(n);
        let waits = [0, 1, 2, 3, 4, 5, 40].map(|failures| pause(INTERVAL, failures));
        assert_eq!(waits, [3, 6, 12, 24, 48, 60, 60].map(seconds));
        // Somebody wants to ask this server only once in an hour.
        assert_eq!(pause(seconds(3600), 3), seconds(3600));
        let mut peer = Peer::new("a", "http://127.0.0.1:1/graphql/r", "drive");
        assert_eq!(interval(&peer), INTERVAL);
        peer.interval_ms = 500;
        assert_eq!(interval(&peer), Duration::from_millis(500));
    }
}
