//! Sessions with a peer that also exchange files.
use super::Peer;
use crate::Runtime;
use anyhow::{Context, Result, ensure};
use ph_attachments::{Replica, Service, TransferMode, TransferReport};
use ph_rt::{
    JoinHandle,
    duty::{Budget, CancellationToken},
    time::{Instant, timeout as ended_within},
};
use ph_sync::{Exchange, Remote, SyncManager};
use ph_sync_graphql::Graphql;
use serde::Serialize;
use serde_json::{Value, json};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering::Relaxed},
    },
    time::Duration,
};
use tokio::sync::Mutex;

/// The name in the log, which filters of operators use.
const LOG: &str = "ph_runtime::network";
/// A follower does not hold its channel longer than about this. Between two
/// parts of an exchange, an erasure, a repair or a retry of the same channel
/// gets its turn.
const PART: Duration = Duration::from_secs(30);

impl Peer {
    pub fn session(
        &self,
        runtime: &Runtime,
        manager: &SyncManager,
        service: Option<&Service>,
    ) -> Result<PeerSession> {
        let token = || runtime.token_provider(60, self.audience.clone());
        let token = self.authenticated.then(token);
        self.connect(self.transport(runtime)?, token, manager, service)
    }
    /// A session with a peer that needs no token, and so no identity.
    pub fn anonymous_session(
        &self,
        manager: &SyncManager,
        service: Option<&Service>,
    ) -> Result<PeerSession> {
        ensure!(!self.authenticated, "this peer needs a token");
        let token = None::<fn() -> Result<String>>;
        self.connect(self.channel()?, token, manager, service)
    }
    fn connect(
        &self,
        transport: Graphql,
        token: Option<impl Fn() -> Result<String> + Send + Sync + 'static>,
        manager: &SyncManager,
        service: Option<&Service>,
    ) -> Result<PeerSession> {
        if transport.is_insecure() {
            tracing::warn!(target: LOG,
                peer = self.id,
                "this peer uses plain HTTP, so everybody on the network can read its documents and tokens"
            );
        }
        let mut attachments = None;
        if let Some(service) = service
            && self.attachments != TransferMode::Off
        {
            let remote = ph_attachments::Remote::from_graphql(&self.url);
            match remote {
                Ok(mut remote) => {
                    if let Some(token) = token {
                        remote = remote.authorization(token);
                    }
                    attachments = Some(Replica::new(service.clone(), remote, self.attachments));
                }
                Err(e) if self.attachments != TransferMode::Auto => return Err(e),
                Err(_) => (),
            }
        }
        Ok(PeerSession {
            remote: self.remote(),
            transport,
            manager: manager.clone(),
            attachments,
            transfers: Default::default(),
            met: Default::default(),
        })
    }
}

#[derive(Clone)]
pub struct PeerSession {
    pub remote: Remote,
    pub transport: Graphql,
    manager: SyncManager,
    attachments: Option<Replica>,
    transfers: Arc<Mutex<Option<Transfers>>>,
    /// Whether an exchange succeeded. Before that, the store can be an older
    /// copy than the peer knows.
    met: Arc<AtomicBool>,
}
/// A large file can take longer than one exchange of operations.
struct Transfers {
    /// None after a stop.
    ended: JoinHandle<Option<Result<TransferReport>>>,
    stop: CancellationToken,
}
impl Drop for Transfers {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct SyncReport {
    #[serde(flatten)]
    pub operations: Exchange,
    pub attachments: TransferReport,
    /// Files are still on their way. The next exchange tells how they ended.
    #[serde(skip)]
    pub transferring: bool,
}
impl std::ops::Deref for SyncReport {
    type Target = Exchange;
    fn deref(&self) -> &Exchange {
        &self.operations
    }
}

impl PeerSession {
    /// The documents that the server does not send, because this version does not
    /// support their protocol. `None` if the server does not tell this caller.
    pub async fn held_by_server(&self) -> Option<Vec<Value>> {
        const QUERY: &str = "query Holds($name:String){syncHolds(remoteName:$name){documentId branch reason{protocol version peerSupports}}}";
        let variables = json!({"name":self.remote.name});
        let holds = self
            .transport
            .request::<Vec<Value>>(QUERY, variables, "syncHolds")
            .await
            .inspect_err(|e| {
                tracing::debug!(target: LOG, "the server does not list its holds: {}", ph_wire::reason(e))
            })
            .ok()?;
        let describe = |mut hold: Value| {
            let reason = hold["reason"].take();
            let protocol = reason["protocol"].as_str().unwrap_or_default();
            hold["reason"] = json!(format!(
                "the document has {protocol} {}, and this version supports {}. {}",
                reason["version"],
                reason["peerSupports"],
                ph_wire::PROTOCOL_GUIDE
            ));
            hold
        };
        Some(holds.into_iter().map(describe).collect())
    }
    /// Exchange operations, then files. `timeout` is for the operations. The
    /// files can take any time, because the end of this session would end them.
    /// One that stands still fails after the limit of its transfer.
    pub async fn sync(&self, timeout: Duration) -> Result<SyncReport> {
        self.exchange(timeout, None, &Budget::unlimited()).await
    }
    /// As [`PeerSession::sync_beside_files`], with one time for both and a
    /// limit for the operations. The files follow when all operations are here.
    /// An exchange that takes long is [`Exchange::paused`] after a while, so
    /// call this again at once.
    /// If the host stops, this ends soon, and [`PeerSession::stop`] ends the
    /// transfers.
    pub async fn sync_within(&self, timeout: Duration, budget: &Budget) -> Result<SyncReport> {
        let part = budget.within(PART);
        self.exchange(timeout, Some(timeout), &part).await
    }
    /// As [`PeerSession::sync`], but wait only this long for the files, so that
    /// the next operations do not wait for a large one. Transfers that take
    /// longer continue between the calls, as long as this session exists. A
    /// long exchange is paused as in [`PeerSession::sync_within`].
    pub async fn sync_beside_files(
        &self,
        timeout: Duration,
        files: Duration,
    ) -> Result<SyncReport> {
        let part = Budget::unlimited().within(PART);
        self.exchange(timeout, Some(files), &part).await
    }
    async fn exchange(
        &self,
        timeout: Duration,
        files: Option<Duration>,
        budget: &Budget,
    ) -> Result<SyncReport> {
        let started = Instant::now();
        let (remote, transport) = (&self.remote, &self.transport);
        let operations = if self.met.load(Relaxed) {
            let work = self.manager.sync_within(remote, transport, timeout, budget);
            work.await?
        } else {
            let first = self
                .manager
                .sync_after_restore(remote, transport, timeout, budget);
            first.await?
        };
        self.met.store(true, Relaxed);
        let service = self.attachments.as_ref();
        let mut transferring = false;
        let attachments = if let Some(service) = service.filter(|_| !operations.paused) {
            let channel = self
                .manager
                .load(ph_sync::Role::Request, &self.remote.id)
                .await?;
            let mut transfers = self.transfers.lock().await;
            // The operations do not wait for transfers of an earlier call.
            let wait = match &*transfers {
                None => files.map(|files| timeout.saturating_sub(started.elapsed()).min(files)),
                Some(_) => Some(Duration::ZERO),
            };
            let running = transfers.get_or_insert_with(|| {
                let service = service.clone();
                let stop = CancellationToken::new();
                let stopped = stop.clone();
                let work = async move {
                    let work = service.reconcile(&channel);
                    stopped.run_until_cancelled(work).await
                };
                Transfers {
                    ended: ph_rt::spawn(work),
                    stop,
                }
            });
            let ended = async {
                match wait {
                    Some(wait) => ended_within(wait, &mut running.ended).await.ok(),
                    None => Some((&mut running.ended).await),
                }
            };
            match budget.stop().run_until_cancelled(ended).await {
                Some(Some(report)) => {
                    *transfers = None;
                    report?.context("the transfers were stopped")??
                }
                _ => {
                    transferring = true;
                    TransferReport {
                        pending: 1,
                        ..Default::default()
                    }
                }
            }
        } else {
            TransferReport::default()
        };
        Ok(SyncReport {
            operations,
            attachments,
            transferring,
        })
    }
}

impl PeerSession {
    /// End the transfers that still run.
    pub async fn stop(&self) {
        if let Some(mut running) = self.transfers.lock().await.take() {
            running.stop.cancel();
            let _ = (&mut running.ended).await;
        }
    }
}
