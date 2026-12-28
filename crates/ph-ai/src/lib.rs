//! Optional Switchboard gateway. The administrator selects the model and
//! spending limit. The connected client never needs a provider credential.
mod routes;
mod turns;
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
    /// The longest time in which the service sends nothing, in seconds. An
    /// answer that is not streamed comes only when the model has finished, so
    /// a slow model needs more. From 1 to 3,600.
    pub provider_seconds: u64,
    /// Offer the gateway on an `OPEN` server too. Everybody who reaches it can
    /// then use and change the key, so it needs a loopback address.
    pub allow_without_auth: bool,
    /// A file with a key that an operator can take over.
    pub demo_key_file: Option<PathBuf>,
    /// The name of the variable with such a key. It is for a server without
    /// files, and wins over `demoKeyFile`.
    pub demo_key_env: Option<String>,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            default_model: String::new(),
            upstream_url: "https://openrouter.ai/api/v1".into(),
            app_title: "Powerhouse".into(),
            app_url: "https://powerhouse.inc".into(),
            max_output_tokens: 4096,
            provider_seconds: 300,
            allow_without_auth: false,
            demo_key_file: None,
            demo_key_env: None,
        }
    }
}
impl Options {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            !self.default_model.trim().is_empty() && self.max_output_tokens > 0,
            "AI gateway requires a model and a positive token limit"
        );
        ensure!(
            (1..=3600).contains(&self.provider_seconds),
            "ai.providerSeconds must be from 1 to 3600"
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
    /// The value of `demo_key_env`.
    demo: Option<Arc<Secret>>,
    keys: Vault,
    http: Arc<dyn Client>,
    turns: turns::Turns,
}
impl Gateway {
    fn new(mut options: Options, demo: Option<Secret>, keys: Vault) -> Result<Self> {
        options.validate()?;
        options.upstream_url = options.upstream_url.trim_end_matches('/').to_owned();
        // A long answer can take any time while it moves. This is the only limit
        // for the provider, so the one of the server does not count meanwhile.
        let http = ph_http::open(ph_http::Options {
            timeout: None,
            connect_timeout: Some(Duration::from_secs(15)),
            idle_timeout: Some(Duration::from_secs(options.provider_seconds)),
            egress: Egress::operator(),
            direct: false,
        })?;
        Ok(Self {
            options,
            demo: demo.map(Arc::new),
            keys,
            http,
            turns: Default::default(),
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
    async fn demo(&self) -> Option<Secret> {
        #[cfg(feature = "native")]
        if self.demo.is_none() {
            return self.demo_file().await;
        }
        let key = self.demo.as_ref()?.expose().trim();
        Some(Secret::new(key.to_owned()))
    }
    #[cfg(feature = "native")]
    async fn demo_file(&self) -> Option<Secret> {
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
