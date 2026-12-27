use crate::Runtime;
use anyhow::{Context, Result, ensure};
use ph_attachment_sync::TransferMode;
use ph_sync::{Exchange, Remote, SyncManager};
use ph_sync_graphql::Graphql;
use serde::{Deserialize, Serialize};
use std::{future::Future, time::Duration};

mod session;
pub use session::{PeerSession, SyncReport};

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
    /// The longest time between two exchanges while nothing changes. The time
    /// doubles from `intervalMs` up to this. By default a Worker has 60000, or
    /// `intervalMs` if that is more, and a native server always waits for
    /// `intervalMs`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle_ms: Option<u64>,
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
        self,
        runtime: &Runtime,
    ) -> impl Future<Output = Result<Self>> + Send + use<> {
        let token = self
            .authenticated
            .then(|| runtime.token_provider(60, self.audience.clone()));
        self.resolve(token)
    }
    pub(crate) async fn resolve(
        mut self,
        token: Option<impl Fn() -> Result<String> + Send + Sync + 'static>,
    ) -> Result<Self> {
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
            idle_ms: None,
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
        if let Some(idle) = self.idle_ms {
            ensure!(
                (self.interval_ms..=86_400_000).contains(&idle),
                "idleMs of the peer {:?} must be between intervalMs and 86400000",
                self.id
            );
        }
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
}
