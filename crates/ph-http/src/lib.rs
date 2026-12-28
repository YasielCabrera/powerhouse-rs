//! A server sends its own requests through [`Client`]. Only the libraries for
//! S3 and for telemetry have clients of their own. [`Client`] never follows a redirect, because a redirect could take a token or a request to
//! another address. It limits the time, and [`Egress`] limits the addresses.
//! Each reader of an answer names the most bytes that it accepts.
//!
//! [`open`] gives the form of this platform: `reqwest` on a native host, and
//! `fetch` in WebAssembly.
mod egress;
#[cfg(target_arch = "wasm32")]
mod fetch;
#[cfg(not(target_arch = "wasm32"))]
mod native;
use async_trait::async_trait;
pub use bytes::Bytes;
pub use egress::Egress;
use futures::{Stream, StreamExt};
pub use http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, header};
#[cfg(not(target_arch = "wasm32"))]
pub use native::{IDLE, use_ring};
use serde::{Serialize, de::DeserializeOwned};
use std::{net::IpAddr, pin::Pin, sync::Arc, time::Duration};
pub use url::Url;

pub type Cause = Box<dyn std::error::Error + Send + Sync>;
/// The blocks of a body.
pub type Blocks<E> = Pin<Box<dyn Stream<Item = Result<Bytes, E>> + Send>>;

/// Why there is no usable answer. A text names the server at most, because the
/// path and the query of an address can hold a secret.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("the host \"{0}\" is not reachable from here")]
    Refused(String),
    #[error("{0} gave no answer in time")]
    Timeout(String),
    /// The request never left. `fetch` does not show this and gives
    /// [`Error::Network`].
    #[error("no connection to {0}")]
    Unreachable(String, #[source] Cause),
    #[error("the exchange with {0} failed")]
    Network(String, #[source] Cause),
    /// Only a browser hides the answer. The other forms return it.
    #[error("{0} sent a redirect, which is not followed")]
    Redirect(String),
    #[error("the answer has more than {0} bytes")]
    TooLarge(usize),
    #[error("the answer is not valid JSON")]
    Json(#[source] serde_json::Error),
    #[error("the request is not valid")]
    Request(#[source] Cause),
    #[error("\"{0}\" is not http(s)")]
    Scheme(Url),
    #[error("Invalid address {0} in allowAddresses")]
    Range(String),
}
impl Error {
    /// Whether the server gave no answer. It can still have done the work.
    pub fn is_outage(&self) -> bool {
        matches!(
            self,
            Self::Timeout(_) | Self::Unreachable(..) | Self::Network(..)
        )
    }
}
/// The server of an address, for an error.
fn server(url: &Url) -> String {
    url.origin().ascii_serialization()
}

/// The rules for all requests of a client.
#[derive(Clone)]
pub struct Options {
    /// The time for a complete exchange, with the body of the answer.
    pub timeout: Option<Duration>,
    /// The time until there is a connection. `fetch` does not show it, so there
    /// it counts until the head of the answer, if there is no `idle_timeout`.
    pub connect_timeout: Option<Duration>,
    /// The longest time in which nothing arrives.
    pub idle_timeout: Option<Duration>,
    /// The addresses that a request may reach.
    pub egress: Egress,
    /// Never use the proxy of the environment.
    pub direct: bool,
}
impl Options {
    /// Requests to an address that an operator chose.
    pub fn within(timeout: Duration) -> Self {
        Self {
            timeout: Some(timeout),
            connect_timeout: None,
            idle_timeout: None,
            egress: Egress::operator(),
            direct: false,
        }
    }
}

pub enum Body {
    Empty,
    Bytes(Bytes),
    /// Blocks with this length together. A native host and a Worker of
    /// Cloudflare announce it, and any other `fetch` does not.
    Stream(Blocks<Cause>, u64),
}

pub struct Request {
    pub method: Method,
    pub url: Url,
    pub headers: HeaderMap,
    pub body: Body,
    /// In place of the time of the client.
    pub timeout: Option<Duration>,
}
impl Request {
    pub fn new(method: Method, url: Url) -> Self {
        Self {
            method,
            url,
            headers: HeaderMap::new(),
            body: Body::Empty,
            timeout: None,
        }
    }
    pub fn get(url: Url) -> Self {
        Self::new(Method::GET, url)
    }
    pub fn post(url: Url) -> Self {
        Self::new(Method::POST, url)
    }
    /// Set a header. Its value stays out of every debug output.
    pub fn header(mut self, name: HeaderName, value: &str) -> Result<Self, Error> {
        let value = HeaderValue::from_str(value);
        let mut value = value.map_err(|error| Error::Request(error.into()))?;
        value.set_sensitive(true);
        self.headers.insert(name, value);
        Ok(self)
    }
    pub fn json(mut self, value: &impl Serialize) -> Result<Self, Error> {
        let body = serde_json::to_vec(value).map_err(|error| Error::Request(error.into()))?;
        self.body = Body::Bytes(body.into());
        self.header(header::CONTENT_TYPE, "application/json")
    }
}

/// An answer. Its body arrives while somebody reads it, and dropping it ends
/// the exchange.
pub struct Response {
    pub status: StatusCode,
    pub headers: HeaderMap,
    length: Option<u64>,
    peer: Option<IpAddr>,
    blocks: Blocks<Error>,
}
impl Response {
    /// The length that the server announced.
    pub fn content_length(&self) -> Option<u64> {
        self.length
    }
    /// The address of the server that gave the answer. A proxy hides it, and
    /// so does `fetch`.
    pub fn peer(&self) -> Option<IpAddr> {
        self.peer
    }
    /// The next block, or none at the end.
    pub async fn chunk(&mut self) -> Result<Option<Bytes>, Error> {
        self.blocks.next().await.transpose()
    }
    /// The complete body, if it has no more than `limit` bytes.
    pub async fn read(mut self, limit: usize) -> Result<Vec<u8>, Error> {
        if self.length.is_some_and(|length| length > limit as u64) {
            return Err(Error::TooLarge(limit));
        }
        let mut body = Vec::new();
        while let Some(block) = self.chunk().await? {
            if block.len() > limit - body.len() {
                return Err(Error::TooLarge(limit));
            }
            body.extend_from_slice(&block);
        }
        Ok(body)
    }
    pub async fn json<T: DeserializeOwned>(self, limit: usize) -> Result<T, Error> {
        serde_json::from_slice(&self.read(limit).await?).map_err(Error::Json)
    }
    pub fn into_blocks(self) -> Blocks<Error> {
        self.blocks
    }
}

/// Sends requests with the rules of its [`Options`].
#[async_trait]
pub trait Client: Send + Sync {
    /// A redirect is an answer like any other. An error status is no error.
    async fn send(&self, request: Request) -> Result<Response, Error>;
}

/// A client of this platform.
pub fn open(options: Options) -> Result<Arc<dyn Client>, Error> {
    #[cfg(not(target_arch = "wasm32"))]
    return Ok(Arc::new(native::Native::new(options)?));
    #[cfg(target_arch = "wasm32")]
    Ok(Arc::new(fetch::Fetch::new(options)))
}
