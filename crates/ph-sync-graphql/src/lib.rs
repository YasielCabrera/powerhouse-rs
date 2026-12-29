//! The ordinary GraphQL sync API, used by both desktop and browser clients.
use anyhow::{Context, Result, bail, ensure};
use ph_http::{Client, Options, Request, header};
use ph_rt::async_trait;
use ph_sync::{Envelope, Page, Poll, Touch, Touched, Transport};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use url::Url;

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
pub use subscription::{Changes, Followed};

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
    /// The number of the end of a connection, if the server closed one.
    close: Option<u16>,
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
            close: None,
            code: code.map(str::to_owned),
            text: format!("{name}: {text}"),
        })
    }
}

/// Whether the time for the answer ended.
pub fn is_late(error: &anyhow::Error) -> bool {
    let late = |error: &ph_http::Error| matches!(error, ph_http::Error::Timeout(_));
    error
        .chain()
        .any(|cause| cause.downcast_ref().is_some_and(late))
}
/// Whether the server gave no usable answer: the network failed, the time ran
/// out, the status is 500 or more, or the server itself does not know the end of
/// a write. A write can still have happened.
pub fn is_outage(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| {
        let lost = cause.downcast_ref().is_some_and(ph_http::Error::is_outage);
        lost || cause.downcast_ref::<Refused>().is_some_and(|refused| {
            refused.status >= 500 || refused.code.as_deref() == Some("WRITE_UNCONFIRMED")
        })
    })
}

/// The longest time until there is a connection.
const CONNECT: Duration = Duration::from_secs(10);

/// Cloudflare answers so in place of a Worker that another Worker asked.
const ZONE_ERROR: &[u8] = b"error code: 1042";
const SAME_ZONE: &str = "Cloudflare refused the request with the error 1042. Either no Worker runs at this address, or this server is a Worker in the same zone and its configuration does not have the compatibility flag `global_fetch_strictly_public`";

/// Whether the address names this computer.
pub fn is_loopback(url: &Url) -> bool {
    let host = url.host_str().unwrap_or_default();
    let address = host.trim_matches(['[', ']']).parse::<std::net::IpAddr>();
    host == "localhost" || address.is_ok_and(|ip| ip.is_loopback())
}
/// Whether the page that started this worker was loaded over plain HTTP.
#[cfg(target_arch = "wasm32")]
fn page_uses_http() -> bool {
    let read =
        |object: &wasm_bindgen::JsValue, name: &str| js_sys::Reflect::get(object, &name.into());
    let location = read(&js_sys::global(), "location");
    location
        .and_then(|location| read(&location, "protocol"))
        .is_ok_and(|protocol| protocol == "http:")
}
fn is_insecure(url: &Url) -> bool {
    url.scheme() == "http" && !is_loopback(url)
}

#[derive(Clone)]
pub struct Graphql {
    client: Arc<dyn Client>,
    url: Url,
    authorization: Option<Credentials>,
    drive_id: Option<String>,
    timeout: Option<Duration>,
    reasons: bool,
}

impl Graphql {
    /// Whether the body of an answer tells more than its status. A server
    /// refuses an invalid request with 400 and a wrong backend with 421.
    fn explained(&self, status: http::StatusCode) -> bool {
        status.is_success()
            || matches!(status.as_u16(), 400 | 421)
            || self.reasons && status == http::StatusCode::SERVICE_UNAVAILABLE
    }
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
            allow_insecure_http || page_uses_http(),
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
        let options = Options {
            // A proxy from the environment would get the token in plain text.
            direct: is_loopback(&url),
            // A server that is away is not one that needs long for an answer.
            // `fetch` cannot tell them apart.
            connect_timeout: cfg!(not(target_family = "wasm")).then_some(CONNECT),
            ..Options::within(timeout)
        };
        Ok(Self {
            client: ph_http::open(options)?,
            url,
            authorization: None,
            drive_id: None,
            timeout: None,
            reasons: false,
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
    /// Wait this long for each answer, in place of the time of this client.
    pub fn within(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }
    /// Also read why the server cannot answer now, for a person who asked. A
    /// peer only tries again.
    pub fn with_reasons(mut self) -> Self {
        self.reasons = true;
        self
    }
    async fn fetch(
        &self,
        mut request: Request,
        limit: usize,
    ) -> Result<(http::StatusCode, Vec<u8>)> {
        request.timeout = self.timeout;
        if let Some(auth) = &self.authorization {
            request = request.header(header::AUTHORIZATION, &auth()?)?;
        }
        if let Some(id) = &self.drive_id {
            request = request.header(http::HeaderName::from_static("drive-id"), id)?;
        }
        let response = self.client.send(request).await?;
        let status = response.status;
        if !self.explained(status) {
            let body = response.read(256).await.unwrap_or_default();
            ensure!(body.trim_ascii() != ZONE_ERROR, SAME_ZONE);
            return Ok((status, vec![]));
        }
        match response.read(limit).await {
            Err(ph_http::Error::TooLarge(_)) => bail!("oversized GraphQL response"),
            body => Ok((status, body?)),
        }
    }

    pub async fn request<T: DeserializeOwned>(
        &self,
        document: &str,
        variables: impl Serialize,
        field: &str,
    ) -> Result<T> {
        let parse = |bytes: &[u8]| serde_json::from_slice(bytes);
        self.ask(document, variables, field, parse).await
    }
    async fn ask<T: DeserializeOwned>(
        &self,
        document: &str,
        variables: impl Serialize,
        field: &str,
        parse: impl FnOnce(&[u8]) -> serde_json::Result<Value>,
    ) -> Result<T> {
        #[derive(Serialize)]
        struct Question<'a, T> {
            query: &'a str,
            variables: T,
        }
        // A push can be large. Only its text stays during the request.
        let request = Request::post(self.url.clone()).json(&Question {
            query: document,
            variables,
        })?;
        let (status, bytes) = self.fetch(request, MAX_BODY).await?;
        let failure = |text| Refused {
            status: status.as_u16(),
            code: None,
            close: None,
            text,
        };
        let plain = || failure(format!("GraphQL HTTP {status}"));
        ensure!(self.explained(status), plain());
        let refused = matches!(status.as_u16(), 400 | 503);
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

#[async_trait]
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
    async fn push(&self, envelopes: &[Envelope], revision: Option<String>) -> Result<bool> {
        #[derive(Serialize)]
        #[serde(rename_all = "camelCase")]
        struct Push<T> {
            envelopes: Vec<T>,
            peer_manifest_revision: Option<String>,
        }
        let variables = Push {
            envelopes: envelopes.iter().map(Envelope::transport).collect(),
            peer_manifest_revision: revision,
        };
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
        tokio::select! {_=cancel.cancelled()=>return,_=ph_rt::time::sleep(delay)=>()}
    }
}
