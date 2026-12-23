use anyhow::{Result, bail};
use async_trait::async_trait;
#[cfg(not(target_arch = "wasm32"))]
use ph_sync_graphql::Changes;
use ph_sync_graphql::Graphql;
use serde::de::DeserializeOwned;
use serde_json::Value;
use std::sync::Arc;

/// Carries the requests of a [`Client`](crate::Client) to a server that the
/// implementation chooses. `ph-router` uses it for one attempt on one backend.
#[cfg_attr(target_arch="wasm32",async_trait(?Send))]
#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
pub trait Link: Send + Sync {
    /// The value of `field` in the answer.
    async fn request(&self, query: &str, variables: Value, field: &str) -> Result<Value>;
    /// The changes of a subscription. A link without subscriptions gives an
    /// error.
    #[cfg(not(target_arch = "wasm32"))]
    async fn subscribe(&self, _query: &str, _variables: Value, _field: &str) -> Result<Changes> {
        bail!("this link has no subscriptions")
    }
}

#[derive(Clone)]
pub(crate) enum Wire {
    Http(Graphql),
    Link(Arc<dyn Link>),
}
impl Wire {
    pub async fn request<T: DeserializeOwned>(
        &self,
        query: &str,
        variables: Value,
        field: &str,
    ) -> Result<T> {
        match self {
            Self::Http(http) => http.request(query, variables, field).await,
            Self::Link(link) => {
                let value = link.request(query, variables, field).await?;
                serde_json::from_value(value)
                    .map_err(|e| anyhow::Error::new(e).context(format!("invalid {field} response")))
            }
        }
    }
    #[cfg(not(target_arch = "wasm32"))]
    pub async fn subscribe(&self, query: &str, variables: Value, field: &str) -> Result<Changes> {
        match self {
            Self::Http(http) => http.subscribe(query, variables, field).await,
            Self::Link(link) => link.subscribe(query, variables, field).await,
        }
    }
    pub fn for_drive(&self, drive: &str) -> Result<Self> {
        match self {
            Self::Http(http) => Ok(Self::Http(http.for_drive(drive)?)),
            Self::Link(_) => bail!("this link selects the drive itself"),
        }
    }
}
