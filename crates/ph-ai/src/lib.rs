//! Optional Switchboard gateway. The administrator selects the model and
//! spending limit. The connected client never needs a provider credential.
mod routes;
mod upstream;
use anyhow::{Result, ensure};
use ph_http::{Client, Egress, HeaderValue, Url};
use ph_secrets::{Value as Secret, Vault};
pub use routes::router;
use serde::{Deserialize, Serialize};
use std::{path::PathBuf, sync::Arc, time::Duration};

const KEY: &str = "ai-gateway/openrouter/api-key";
const MODEL: &str = "ai-gateway/openrouter/model";
pub const PACKAGE: &str = "@powerhousedao/switchboard";
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
pub struct Options {
    /// The model for a request that names none. The gateway needs it.
    pub default_model: String,
    /// The address of a service with the interface of OpenRouter.
    pub upstream_url: String,
    /// The name of this application for that service.
    pub app_title: String,
    /// The site of this application for that service.
    pub app_url: String,
    /// The most tokens in one answer.
    pub max_output_tokens: u32,
    /// Offer the gateway on an `OPEN` server too. Everybody who reaches it can
    /// then use and change the key, so it needs a loopback address.
    pub allow_without_auth: bool,
    /// A file with a key that an operator can take over.
    pub demo_key_file: Option<PathBuf>,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            default_model: String::new(),
            upstream_url: "https://openrouter.ai/api/v1".into(),
            app_title: "Powerhouse".into(),
            app_url: "https://powerhouse.inc".into(),
            max_output_tokens: 4096,
            allow_without_auth: false,
            demo_key_file: None,
        }
    }
}
impl Options {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            !self.default_model.trim().is_empty() && self.max_output_tokens > 0,
            "AI gateway requires a model and a positive token limit"
        );
        let url = Url::parse(&self.upstream_url)?;
        let local = url.host_str().is_some_and(|s| {
            s == "localhost"
                || s.trim_matches(['[', ']'])
                    .parse::<std::net::IpAddr>()
                    .is_ok_and(|a| a.is_loopback())
        });
        ensure!(
            (url.scheme() == "https" || url.scheme() == "http" && local)
                && url.username().is_empty()
                && url.password().is_none()
                && url.query().is_none()
                && url.fragment().is_none(),
            "AI upstream must be HTTPS or local HTTP without credentials, query or fragment"
        );
        ensure!(
            !self.app_title.trim().is_empty(),
            "AI gateway requires a title"
        );
        let app = Url::parse(&self.app_url)?;
        ensure!(
            matches!(app.scheme(), "http" | "https")
                && app.username().is_empty()
                && app.password().is_none(),
            "invalid AI application URL"
        );
        HeaderValue::from_str(&self.app_title)?;
        HeaderValue::from_str(&self.app_url)?;
        Ok(())
    }
}
#[derive(Clone)]
struct Gateway {
    options: Options,
    keys: Vault,
    http: Arc<dyn Client>,
}
impl Gateway {
    fn new(mut options: Options, keys: Vault) -> Result<Self> {
        options.validate()?;
        options.upstream_url = options.upstream_url.trim_end_matches('/').to_owned();
        // A long answer can take any time while it moves.
        let http = ph_http::open(ph_http::Options {
            timeout: None,
            connect_timeout: Some(Duration::from_secs(15)),
            idle_timeout: Some(Duration::from_secs(120)),
            egress: Egress::operator(),
            direct: false,
        })?;
        Ok(Self {
            options,
            keys,
            http,
        })
    }
    async fn model(&self) -> Result<String> {
        Ok(self
            .keys
            .setting(MODEL)
            .await?
            .map(|(_, v)| v.expose().to_owned())
            .unwrap_or_else(|| self.options.default_model.clone()))
    }
    #[cfg(not(feature = "native"))]
    async fn demo(&self) -> Option<Secret> {
        None
    }
    #[cfg(feature = "native")]
    async fn demo(&self) -> Option<Secret> {
        use tokio::io::AsyncReadExt;
        use zeroize::Zeroizing;
        let path = self.options.demo_key_file.as_ref()?;
        let file = tokio::fs::File::open(path).await.ok()?;
        if !file.metadata().await.ok()?.is_file() {
            return None;
        }
        let mut raw = Zeroizing::new(String::new());
        file.take(4097).read_to_string(&mut raw).await.ok()?;
        let text = raw.trim();
        (raw.len() <= 4096 && !text.is_empty()).then(|| Secret::new(text.to_owned()))
    }
}
