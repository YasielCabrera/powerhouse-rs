//! The ordinary GraphQL sync API, used by both desktop and browser clients.
use anyhow::{Context, Result, bail, ensure};
use async_trait::async_trait;
use futures::StreamExt;
use ph_sync::{Envelope, Page, Poll, Touch, Touched, Transport};
#[cfg(not(target_arch = "wasm32"))]
use reqwest::Client;
use url::Url;
#[cfg(target_arch = "wasm32")]
mod browser;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};

pub const POLL: &str = include_str!("operations.graphql");
pub const TOUCH: &str = "mutation Touch($input: TouchChannelInput!) {touchChannel(input:$input){success ackOrdinal manifest}}";
pub const PUSH: &str = "mutation Push($envelopes:[SyncEnvelopeInput!]!, $peerManifestRevision:String){pushSyncEnvelopes(envelopes:$envelopes,peerManifestRevision:$peerManifestRevision)}";
/// Room for one operation of the largest job, with its envelope and escapes.
const MAX_BODY: usize = 128 * 1024 * 1024;
type Credentials = Arc<dyn Fn() -> Result<String> + Send + Sync>;
mod depth;
mod discovery;
pub use discovery::{DriveInfo, DriveLinkError};
#[cfg(not(target_arch = "wasm32"))]
mod subscription;
#[cfg(not(target_arch = "wasm32"))]
pub use subscription::Changes;

/// Only a structured pre-execution refusal allows routing a mutation again.
#[derive(thiserror::Error, Debug)]
#[error("GraphQL HTTP 421 wrong-shard for {drive_id}")]
pub struct WrongBackend {
    pub drive_id: String,
}

/// The server answered with an error. Without an answer there is no such error.
#[derive(thiserror::Error, Debug, Clone)]
#[error("{text}")]
pub struct Refused {
    /// The HTTP status. It is 200 for a subscription that was open.
    pub status: u16,
    /// The `extensions.code` of the first GraphQL error, if it has one. When
    /// the server closed the connection of a subscription, it is the reason,
    /// such as `credential-revoked`.
    pub code: Option<String>,
    text: String,
}
impl Refused {
    /// The first error of a GraphQL answer.
    fn first(status: http::StatusCode, errors: &Value) -> Option<Self> {
        let error = errors.as_array()?.first()?;
        let code = error["extensions"]["code"].as_str();
        let name = code.unwrap_or("GraphqlError");
        let text = error["message"].as_str().unwrap_or("request failed");
        Some(Self {
            status: status.as_u16(),
            code: code.map(str::to_owned),
            text: format!("{name}: {text}"),
        })
    }
}

/// Whether the server gave no usable answer: the network failed, the time ran
/// out, or the status is 500 or more. A write can still have happened.
pub fn is_outage(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| {
        #[cfg(not(target_arch = "wasm32"))]
        if cause.is::<reqwest::Error>() {
            return true;
        }
        cause
            .downcast_ref::<Refused>()
            .is_some_and(|refused| refused.status >= 500)
    })
}

/// Whether the body of an answer tells more than its status. A server refuses
/// an invalid request with 400 and a wrong backend with 421.
fn explained(status: http::StatusCode) -> bool {
    status.is_success() || matches!(status.as_u16(), 400 | 421)
}

/// Whether the address names this computer.
pub fn is_loopback(url: &Url) -> bool {
    let host = url.host_str().unwrap_or_default();
    let address = host.trim_matches(['[', ']']).parse::<std::net::IpAddr>();
    host == "localhost" || address.is_ok_and(|ip| ip.is_loopback())
}
fn is_insecure(url: &Url) -> bool {
    url.scheme() == "http" && !is_loopback(url)
}

#[derive(Clone)]
pub struct Graphql {
    #[cfg(not(target_arch = "wasm32"))]
    client: Client,
    #[cfg(target_arch = "wasm32")]
    timeout: Duration,
    url: Url,
    authorization: Option<Credentials>,
    drive_id: Option<String>,
}

impl Graphql {
    /// A transport address without bearer material, userinfo or query strings.
    pub fn endpoint(&self) -> &str {
        self.url.as_str()
    }
    pub fn new(url: &str) -> Result<Self> {
        Self::for_peer(url, false)
    }
    /// A peer that the operator can allow to use plain HTTP.
    pub fn for_peer(url: &str, allow_insecure_http: bool) -> Result<Self> {
        Self::open(
            Self::address(url, allow_insecure_http)?,
            Duration::from_secs(15),
        )
    }
    pub fn with_timeout(url: &str, timeout: Duration) -> Result<Self> {
        Self::open(Self::address(url, false)?, timeout)
    }
    /// Check the address of a peer. Plain HTTP shows the documents and the
    /// tokens to the network, so it needs a permission outside this computer.
    pub fn address(url: &str, allow_insecure_http: bool) -> Result<Url> {
        let url = Url::parse(url)?;
        url.host_str().context("expected a host")?;
        ensure!(
            matches!(url.scheme(), "http" | "https"),
            "expected an http or https address of a peer"
        );
        #[cfg(not(target_arch = "wasm32"))]
        let (allowed, refusal) = (
            allow_insecure_http,
            "use HTTPS for remote peers. In a network where nobody else can listen, `allowInsecureHttp` of the peer or `--allow-insecure-http` permits plain HTTP",
        );
        // The user and the browser accepted plain HTTP when they opened the
        // page. From a page over HTTPS, the browser refuses such a request.
        #[cfg(target_arch = "wasm32")]
        let (allowed, refusal) = (
            allow_insecure_http || browser::page_uses_http(),
            "a page over HTTPS cannot use a peer over plain HTTP",
        );
        ensure!(allowed || !is_insecure(&url), refusal);
        ensure!(
            url.username().is_empty()
                && url.password().is_none()
                && url.fragment().is_none()
                && url.query().is_none(),
            "supply credentials through a bearer provider"
        );
        Ok(url)
    }
    /// Whether others on the network can read what this connection carries.
    pub fn is_insecure(&self) -> bool {
        is_insecure(&self.url)
    }
    fn open(url: Url, timeout: Duration) -> Result<Self> {
        #[cfg(not(target_arch = "wasm32"))]
        let mut builder = Client::builder()
            .timeout(timeout)
            .redirect(reqwest::redirect::Policy::none());
        // A proxy from the environment would get the token in plain text.
        #[cfg(not(target_arch = "wasm32"))]
        if is_loopback(&url) {
            builder = builder.no_proxy();
        }
        Ok(Self {
            #[cfg(not(target_arch = "wasm32"))]
            client: builder.build()?,
            #[cfg(target_arch = "wasm32")]
            timeout,
            url,
            authorization: None,
            drive_id: None,
        })
    }
    /// The provider is invoked per request so short-lived bearer tokens can
    /// rotate without replacing the channel's cursor or persisting the token.
    pub fn authenticated(
        mut self,
        provider: impl Fn() -> Result<String> + Send + Sync + 'static,
    ) -> Self {
        self.authorization = Some(Arc::new(provider));
        self
    }
    #[cfg(not(target_arch = "wasm32"))]
    async fn fetch(
        &self,
        body: Option<Value>,
        limit: usize,
    ) -> Result<(http::StatusCode, Vec<u8>)> {
        let mut request = match body {
            Some(body) => self.client.post(self.url.clone()).json(&body),
            None => self.client.get(self.url.clone()),
        };
        if let Some(auth) = &self.authorization {
            request = request.header("authorization", auth()?);
        }
        if let Some(id) = &self.drive_id {
            request = request.header("drive-id", id);
        }
        let response = request.send().await?;
        let status = response.status();
        if !explained(status) {
            return Ok((status, vec![]));
        }
        ensure!(
            response.content_length().is_none_or(|n| n <= limit as u64),
            "oversized GraphQL response"
        );
        let mut bytes = Vec::new();
        let mut stream = response.bytes_stream();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk?;
            ensure!(
                bytes.len() + chunk.len() <= limit,
                "oversized GraphQL response"
            );
            bytes.extend_from_slice(&chunk);
        }
        Ok((status, bytes))
    }

    pub async fn request<T: DeserializeOwned>(
        &self,
        document: &str,
        variables: Value,
        field: &str,
    ) -> Result<T> {
        let parse = |bytes: &[u8]| serde_json::from_slice(bytes);
        self.ask(document, variables, field, parse).await
    }
    async fn ask<T: DeserializeOwned>(
        &self,
        document: &str,
        variables: Value,
        field: &str,
        parse: impl FnOnce(&[u8]) -> serde_json::Result<Value>,
    ) -> Result<T> {
        let (status, bytes) = self
            .fetch(
                Some(json!({"query":document,"variables":variables})),
                MAX_BODY,
            )
            .await?;
        let failure = |text| Refused {
            status: status.as_u16(),
            code: None,
            text,
        };
        let plain = || failure(format!("GraphQL HTTP {status}"));
        ensure!(explained(status), plain());
        let refused = status.as_u16() == 400;
        let mut body: Value = match parse(&bytes) {
            // A proxy can answer this status with a page of its own.
            Err(_) if refused => bail!(plain()),
            body => body?,
        };
        if status.as_u16() == 421 {
            if let Some(drive_id) = body["driveId"].as_str()
                && !drive_id.is_empty()
                && body["error"] == "wrong-shard"
                && self.drive_id.as_deref() == Some(drive_id)
            {
                return Err(WrongBackend {
                    drive_id: drive_id.to_owned(),
                }
                .into());
            }
            bail!(failure("unrecognized GraphQL HTTP 421 refusal".into()))
        }
        if let Some(mut error) = Refused::first(status, &body["errors"]) {
            if refused {
                error.text = format!("GraphQL HTTP {status}: {}", error.text);
            }
            bail!(error)
        }
        ensure!(!refused, plain());
        serde_json::from_value(body["data"][field].take())
            .with_context(|| format!("invalid {field} response"))
    }
    pub fn for_drive(&self, id: &str) -> Result<Self> {
        ph_wire::validate_name(id)?;
        ensure!(!id.contains('.') && id.is_ascii(), "invalid drive id");
        Ok(Self {
            drive_id: Some(id.to_string()),
            ..self.clone()
        })
    }
}

#[cfg_attr(target_arch="wasm32",async_trait(?Send))]
#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
impl Transport for Graphql {
    fn source(&self) -> Option<String> {
        Some(self.url.to_string())
    }
    async fn touch(&self, input: Touch) -> Result<Touched> {
        self.request(TOUCH, json!({"input":input}), "touchChannel")
            .await
    }
    async fn poll(&self, input: Poll) -> Result<Page> {
        // One operation with too many levels must not hold up the others.
        self.ask(POLL, json!(input), "pollSyncEnvelopes", depth::parse_page)
            .await
    }
    async fn push(&self, envelopes: Vec<Envelope>, revision: Option<String>) -> Result<bool> {
        let envelopes: Vec<_> = envelopes.iter().map(Envelope::transport_value).collect();
        let variables = json!({"envelopes":envelopes,"peerManifestRevision":revision});
        self.request(PUSH, variables, "pushSyncEnvelopes").await
    }
}

#[cfg(not(target_arch = "wasm32"))]
pub async fn follow(
    manager: ph_sync::SyncManager,
    remote: ph_sync::Remote,
    transport: Graphql,
    interval: Duration,
    cancel: tokio_util::sync::CancellationToken,
    status: tokio::sync::watch::Sender<Result<ph_sync::Exchange, String>>,
) {
    let mut failures = 0u32;
    loop {
        let result = tokio::select! {
            _=cancel.cancelled()=>return,
            outcome=manager.sync(&remote,&transport,Duration::from_secs(60))=>outcome,
        };
        failures = if result.is_ok() {
            0
        } else {
            failures.saturating_add(1)
        };
        status
            .send_replace(result.map_err(|err| format!("{err:#}")))
            .ok();
        let delay = interval
            .max(Duration::from_millis(20))
            .saturating_mul(1 << failures.min(8))
            .min(Duration::from_secs(60));
        tokio::select! {_=cancel.cancelled()=>return,_=tokio::time::sleep(delay)=>()}
    }
}
