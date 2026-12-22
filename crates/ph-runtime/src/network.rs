use crate::Runtime;
use anyhow::{Result, ensure};
use ph_attachments::{Replica, Service, TransferMode, TransferReport};
use ph_sync::{Exchange, Remote, SyncManager};
use ph_sync_graphql::Graphql;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::time::Duration;

/// Channel IDs survive restarts. A change of endpoint must allocate a fresh
/// ID. Authentication secrets never enter the channel or config file.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Peer {
    pub id: String,
    pub url: String,
    pub drive: String,
    #[serde(default = "main")]
    pub branch: String,
    #[serde(default)]
    pub documents: Vec<String>,
    /// Empty selects all authorized operation scopes, as on the TS wire.
    #[serde(default)]
    pub scopes: Vec<String>,
    #[serde(default)]
    pub authenticated: bool,
    #[serde(default)]
    pub audience: Option<String>,
    #[serde(default)]
    pub attachments: TransferMode,
    #[serde(default = "interval")]
    pub interval_ms: u64,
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
    pub async fn resolve_link(mut self, runtime: &Runtime) -> Result<Self> {
        if Self::is_drive_link(&self.url) {
            let mut graph = Graphql::new(&self.url)?;
            if self.authenticated {
                let token = runtime.bearer(60, self.audience.as_deref())?;
                graph = graph.authenticated(move || Ok(token.clone()));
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
        }
    }
    pub fn remote(&self) -> Remote {
        Remote::branch(&self.id, &self.drive, &self.branch)
            .only(self.documents.clone())
            .scopes(self.scopes.clone())
    }
    pub fn transport(&self, runtime: &Runtime) -> Result<Graphql> {
        ph_wire::validate_name(&self.id)?;
        ph_wire::validate_name(&self.drive)?;
        ph_wire::validate_name(&self.branch)?;
        ensure!(
            self.interval_ms >= 50 && self.interval_ms <= 86_400_000,
            "invalid poll interval"
        );
        let channel = Graphql::new(&self.url)?;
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
        let transport = self.transport(runtime)?;
        let mut attachments = None;
        if let Some(service) = service
            && self.attachments != TransferMode::Off
        {
            let remote = ph_attachments::Remote::from_graphql(&self.url);
            match remote {
                Ok(mut remote) => {
                    if self.authenticated {
                        remote =
                            remote.authorization(runtime.token_provider(60, self.audience.clone()));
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
        })
    }
}

#[derive(Clone)]
pub struct PeerSession {
    pub remote: Remote,
    pub transport: Graphql,
    manager: SyncManager,
    attachments: Option<Replica>,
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
            .inspect_err(|e| tracing::debug!("the server does not list its holds: {e:#}"))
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
    pub async fn sync(&self, timeout: Duration) -> Result<SyncReport> {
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
            let remaining = timeout.saturating_sub(started.elapsed());
            match tokio::time::timeout(remaining, service.reconcile(&channel)).await {
                Ok(report) => report?,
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
