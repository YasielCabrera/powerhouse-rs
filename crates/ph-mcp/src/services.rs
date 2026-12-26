//! What a server gives to the tools.
use anyhow::Result;
use ph_api::{RequestContext, async_trait};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{collections::BTreeSet, sync::Arc};

#[derive(Clone, Default, Debug, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct Options {
    /// Offer the tools that change documents. A server that leaves this out
    /// offers them only on a loopback address.
    ///
    /// `router` alone never does.
    pub allow_writes: Option<bool>,
    /// `false` leaves out the tools that delete. Otherwise they follow
    /// `allow_writes`.
    pub allow_delete: Option<bool>,
    /// Only these action types, if set.
    pub allowed_action_types: Option<BTreeSet<String>>,
    /// More host names for `/mcp` alone.
    pub allowed_hosts: Vec<String>,
}
impl Options {
    pub fn writes(&self) -> bool {
        self.allow_writes == Some(true)
    }
    pub fn deletes(&self) -> bool {
        self.writes() && self.allow_delete != Some(false)
    }
}

/// How a server connects to a drive on another server.
#[async_trait]
pub trait RemoteDrives: Send + Sync {
    /// Follow the drive behind this link, also after a restart, and return its
    /// ID. A failure is a [`ToolError`]. The caller was already checked.
    async fn connect(&self, url: &str) -> Result<String>;
}
#[derive(Clone)]
pub struct Remotes {
    pub drives: Arc<dyn RemoteDrives>,
    /// Whether the server listens on loopback. Otherwise an `OPEN` server
    /// connects nothing, because everybody is an administrator there and it
    /// would fetch addresses of its own network for them.
    pub local: bool,
}

/// The workflow runtime of a server.
#[async_trait]
pub trait Workflows: Send + Sync {
    /// Answer one of the tools with the access of the caller. The arguments
    /// have the form that the tool declares.
    async fn call(&self, ctx: &RequestContext, tool: &str, arguments: &Value) -> Result<Value>;
}
