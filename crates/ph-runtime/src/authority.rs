//! Host configuration for live and historical Renown checks.
use anyhow::Result;
use ph_identity::{Authority, IssuedCredentials, RenownClient};
use ph_sdk::{Action, reactor::SignerTrust};
use serde::{Deserialize, Serialize};
use std::time::Duration;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Renown {
    /// The kind of service: its REST interface, or the graph of a Switchboard.
    pub source: Source,
    /// The address of the service.
    pub url: String,
    /// How long an answer counts before the server asks again.
    #[serde(default = "default_ttl")]
    pub cache_ttl_ms: u64,
    /// The most answers to keep. The oldest one that nobody uses goes first.
    /// Must be above the number of accounts that are connected at once, each
    /// counted once per app, because the server refuses further ones.
    #[serde(default = "default_entries")]
    pub cache_entries: usize,
}
fn default_ttl() -> u64 {
    60_000
}
fn default_entries() -> usize {
    Authority::DEFAULT_ENTRIES
}
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Source {
    Rest,
    Switchboard,
}
impl Renown {
    pub fn new(source: Source, url: impl Into<String>) -> Self {
        Self {
            source,
            url: url.into(),
            cache_ttl_ms: default_ttl(),
            cache_entries: default_entries(),
        }
    }
    pub fn authority(&self) -> Result<Authority> {
        let client = match self.source {
            Source::Rest => RenownClient::rest(&self.url)?,
            Source::Switchboard => RenownClient::switchboard(&self.url)?,
        };
        let ttl = Duration::from_millis(self.cache_ttl_ms);
        Ok(Authority::bounded(client, ttl, self.cache_entries))
    }
}
pub(super) struct Trust {
    pub local: Option<ph_identity::Credentials>,
    pub historical: IssuedCredentials,
    pub remote: Option<Authority>,
    pub strict: bool,
}
#[async_trait::async_trait]
impl SignerTrust for Trust {
    async fn authorize(&self, action: &Action) -> Result<Option<String>> {
        let action = serde_json::to_value(action)?;
        let claims = match self.historical.authorize_action(&action) {
            Ok(c) => Ok(c),
            Err(_) if let Some(directory) = &self.local => directory.issued_action(&action),
            Err(e) => match &self.remote {
                Some(remote) => remote.issued(&action).await,
                None => Err(e),
            },
        };
        match claims {
            Ok(c) => Ok(Some(c.address)),
            Err(error) if self.strict => Err(error.into()),
            Err(_) => Ok(None),
        }
    }
}
