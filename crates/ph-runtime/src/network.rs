use crate::Runtime;
use anyhow::{Context, Result, ensure};
use ph_attachments::{Replica, Service, TransferMode, TransferReport};
use ph_sync::{Exchange, Remote, SyncManager};
use ph_sync_graphql::Graphql;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{future::Future, sync::Arc, time::Duration};
use tokio::{sync::Mutex, task::JoinHandle};

/// Channel IDs survive restarts. A change of endpoint must allocate a fresh
/// ID. Authentication secrets never enter the channel or config file.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Peer {
    /// A name for this connection. Use a new one when the address changes.
    pub id: String,
    /// The GraphQL address of the peer, or the `/d/` link of its drive.
    pub url: String,
    /// The ID of the drive.
    pub drive: String,
    /// The branch to synchronize.
    #[serde(default = "main")]
    pub branch: String,
    /// Only these documents. An empty list is the whole drive.
    #[serde(default)]
    pub documents: Vec<String>,
    /// Empty selects all authorized operation scopes, as on the TS wire.
    #[serde(default)]
    pub scopes: Vec<String>,
    /// Send a token of this server.
    #[serde(default)]
    pub authenticated: bool,
    /// The audience of that token.
    #[serde(default)]
    pub audience: Option<String>,
    /// Which files to exchange.
    #[serde(default)]
    pub attachments: TransferMode,
    /// The time between two exchanges.
    #[serde(default = "interval")]
    pub interval_ms: u64,
    /// Permit an `http://` address outside this computer. Everybody on the
    /// network can read the documents and the tokens of this connection.
    #[serde(default)]
    pub allow_insecure_http: bool,
}
fn main() -> String {
    "main".into()
}
fn interval() -> u64 {
    2000
}
impl Peer {
    pub fn is_drive_link(url: &str) -> bool {
        Graphql::is_drive_link(url)
    }
    /// Resolve a shared /d/ link before persisting a channel. The API URL
    /// and canonical drive ID, rather than the mutable slug, pin the peer.
    /// The work does not borrow the runtime, so it can run in its own task.
    pub fn resolve_link(
        mut self,
        runtime: &Runtime,
    ) -> impl Future<Output = Result<Self>> + Send + use<> {
        let token = self
            .authenticated
            .then(|| runtime.token_provider(60, self.audience.clone()));
        async move {
            if Self::is_drive_link(&self.url) {
                let mut graph = self.graphql()?;
                if let Some(token) = token {
                    graph = graph.authenticated(token);
                }
                let (_, info) = graph.discover_drive().await?;
                ensure!(
                    self.drive.is_empty() || self.drive == info.id,
                    "drive link does not match the requested ID"
                );
                self.drive = info.id;
                self.url = info.graphql_endpoint;
            }
            ph_wire::validate_name(&self.drive).map_err(|_| {
                anyhow::anyhow!("supply a drive ID after the GraphQL URL, or use a /d/ link")
            })?;
            Ok(self)
        }
    }
    pub fn new(id: &str, url: &str, drive: &str) -> Self {
        Self {
            id: id.into(),
            url: url.into(),
            drive: drive.into(),
            branch: main(),
            documents: vec![],
            scopes: vec![],
            authenticated: false,
            audience: None,
            attachments: TransferMode::Auto,
            interval_ms: interval(),
            allow_insecure_http: false,
        }
    }
    pub fn check_address(&self) -> Result<()> {
        Graphql::address(&self.url, self.allow_insecure_http)
            .with_context(|| format!("peer {:?}", self.id))
            .map(drop)
    }
    fn graphql(&self) -> Result<Graphql> {
        self.check_address()?;
        Graphql::for_peer(&self.url, self.allow_insecure_http)
    }
    pub fn remote(&self) -> Remote {
        Remote::branch(&self.id, &self.drive, &self.branch)
            .only(self.documents.clone())
            .scopes(self.scopes.clone())
    }
    /// The connection without a token.
    pub(crate) fn channel(&self) -> Result<Graphql> {
        ph_wire::validate_name(&self.id)?;
        ph_wire::validate_name(&self.drive)?;
        ph_wire::validate_name(&self.branch)?;
        ensure!(
            self.interval_ms >= 50 && self.interval_ms <= 86_400_000,
            "invalid poll interval"
        );
        self.graphql()
    }
    pub fn transport(&self, runtime: &Runtime) -> Result<Graphql> {
        let channel = self.channel()?;
        if !self.authenticated {
            return Ok(channel);
        }
        Ok(channel.authenticated(runtime.token_provider(60, self.audience.clone())))
    }
    pub async fn sync(
        &self,
        runtime: &Runtime,
        manager: &SyncManager,
        timeout: Duration,
    ) -> Result<Exchange> {
        manager
            .sync(&self.remote(), &self.transport(runtime)?, timeout)
            .await
    }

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
            tracing::warn!(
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
}
/// A large file can take longer than one exchange of operations.
struct Transfers(JoinHandle<Result<TransferReport>>);
impl Drop for Transfers {
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct SyncReport {
    #[serde(flatten)]
    pub operations: Exchange,
    pub attachments: TransferReport,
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
                tracing::debug!("the server does not list its holds: {}", ph_wire::reason(e))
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
    /// Exchange operations, then files. Transfers that take longer continue
    /// between the calls, as long as this session exists.
    pub async fn sync(&self, timeout: Duration) -> Result<SyncReport> {
        self.sync_beside_files(timeout, timeout).await
    }
    /// As [`PeerSession::sync`], but wait only this long for the files, so that
    /// the next operations do not wait for a large one.
    pub async fn sync_beside_files(
        &self,
        timeout: Duration,
        files: Duration,
    ) -> Result<SyncReport> {
        let started = tokio::time::Instant::now();
        let operations = self
            .manager
            .sync(&self.remote, &self.transport, timeout)
            .await?;
        let attachments = if let Some(service) = &self.attachments {
            let channel = self
                .manager
                .load(ph_sync::Role::Request, &self.remote.id)
                .await?;
            let mut transfers = self.transfers.lock().await;
            // The operations do not wait for transfers of an earlier call.
            let wait = match &*transfers {
                None => timeout.saturating_sub(started.elapsed()).min(files),
                Some(_) => Duration::ZERO,
            };
            let running = transfers.get_or_insert_with(|| {
                let service = service.clone();
                Transfers(tokio::spawn(
                    async move { service.reconcile(&channel).await },
                ))
            });
            match tokio::time::timeout(wait, &mut running.0).await {
                Ok(report) => {
                    *transfers = None;
                    report??
                }
                Err(_) => TransferReport {
                    pending: 1,
                    ..Default::default()
                },
            }
        } else {
            TransferReport::default()
        };
        Ok(SyncReport {
            operations,
            attachments,
        })
    }
}

impl PeerSession {
    /// End the transfers that still run.
    pub async fn stop(&self) {
        if let Some(mut running) = self.transfers.lock().await.take() {
            running.0.abort();
            let _ = (&mut running.0).await;
        }
    }
}

impl Runtime {
    /// The native desktop and CLI share this per-profile content cache.
    pub fn attachment_cache(&self) -> Result<Service> {
        if self.config.memory {
            Ok(Service::memory(self.reactor().clone()))
        } else {
            Service::filesystem(
                self.reactor().clone(),
                self.config.data_dir.join("attachments"),
            )
        }
    }
}
