//! Which addresses, browsers and proxies a server trusts. HTTP, WebSocket,
//! event streams, MCP, package routes and attachment links all ask here.
use crate::http::{failure, rpc_failure};
use anyhow::{Context, Result, ensure};
use axum::{
    Router,
    extract::Request,
    http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, header, uri::Authority},
    middleware::{Next, from_fn},
    response::Response,
};
use ph_http::Url;
use std::{
    collections::BTreeSet,
    net::{IpAddr, Ipv4Addr},
    sync::{Arc, Once},
};
use tower_http::cors::{AllowHeaders, AllowOrigin, CorsLayer};

/// Accepts every host name or every browser origin.
pub const ANY: &str = "*";
/// Load balancers and containers call these under names that the server
/// cannot know. They serve no document.
const HEALTH: [&str; 2] = ["/health", "/ready"];

#[derive(Clone, Debug, Default)]
pub struct Trust {
    public_origin: Option<String>,
    origins: BTreeSet<String>,
    any_origin: bool,
    hosts: BTreeSet<String>,
    any_host: bool,
    /// Whether the operator listed host names, apart from the origins.
    listed_hosts: bool,
    forwarded_headers: bool,
    /// The header in which the proxy writes the address of the client.
    client_address: Option<HeaderName>,
    /// The path whose clients read JSON-RPC errors.
    rpc_path: Option<String>,
}

/// Where a client reached this server.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Address {
    pub scheme: String,
    pub authority: String,
    /// The path that a proxy removed, without the mount path of this server.
    pub prefix: String,
}
impl Address {
    pub fn origin(&self) -> String {
        format!("{}://{}", self.scheme, self.authority)
    }
}

impl Trust {
    /// The one address of this server for its clients. It wins over every
    /// request header.
    pub fn public_origin(mut self, origin: &str) -> Result<Self> {
        let url = web_origin(origin)?;
        self.hosts.extend(url.host_str().map(str::to_owned));
        self.public_origin = Some(url.origin().ascii_serialization());
        Ok(self)
    }
    /// Let pages of another origin use this server, or of every origin with
    /// [`ANY`]. A page never gets to send cookies.
    pub fn allow_origin(mut self, origin: &str) -> Result<Self> {
        if origin == ANY {
            self.any_origin = true;
        } else {
            let url = web_origin(origin)?;
            self.hosts.extend(url.host_str().map(str::to_owned));
            self.origins.insert(url.origin().ascii_serialization());
        }
        Ok(self)
    }
    /// Accept requests that name this host, or every host with [`ANY`]. A
    /// port is allowed and has no effect.
    pub fn allow_host(mut self, name: &str) -> Result<Self> {
        if name == ANY {
            self.any_host = true;
        } else if name.parse::<IpAddr>().is_err() {
            self.hosts
                .insert(host_name(name).context("expected a host name")?);
            self.listed_hosts = true;
        }
        Ok(self)
    }
    /// Only for a server behind a proxy that overwrites these headers.
    pub fn forwarded_headers(mut self, trusted: bool) -> Self {
        self.forwarded_headers = trusted;
        self
    }

    /// The header in which the proxy writes the address of the client, if it is
    /// not the last one in `X-Forwarded-For`.
    pub fn client_address_header(mut self, name: &str) -> Result<Self> {
        let name = name.parse();
        self.client_address = Some(name.context("this is not the name of a header")?);
        Ok(self)
    }

    /// Answer a refused request to this path with a JSON-RPC error. Leave out
    /// the prefix under which the protected router is nested.
    pub fn rpc_path(mut self, path: impl Into<String>) -> Self {
        self.rpc_path = Some(path.into());
        self
    }

    pub fn public(&self) -> Option<&str> {
        self.public_origin.as_deref()
    }
    pub fn trusts_forwarded_headers(&self) -> bool {
        self.forwarded_headers
    }
    /// The address of the client, as the trusted proxy says. Without a header
    /// of its own, the proxy appends the last address of `X-Forwarded-For`.
    pub(crate) fn client_address(&self, headers: &HeaderMap) -> Option<String> {
        if !self.forwarded_headers {
            return None;
        }
        let own = self.client_address.as_ref();
        let own = own.and_then(|name| headers.get(name)?.to_str().ok());
        let last = || {
            let all = headers.get_all("x-forwarded-for");
            all.iter().next_back()?.to_str().ok()?.rsplit(',').next()
        };
        Some(own.or_else(last)?.trim().to_owned())
    }
    /// Whether pages of another origin can use this server.
    pub fn is_shared(&self) -> bool {
        self.any_origin || !self.origins.is_empty()
    }

    /// Where this request reached the server. None for unusable headers.
    pub fn address(&self, headers: &HeaderMap) -> Option<Address> {
        if let Some(origin) = &self.public_origin {
            let (scheme, authority) = origin.split_once("://")?;
            return Some(Address {
                scheme: scheme.into(),
                authority: authority.into(),
                prefix: String::new(),
            });
        }
        let scheme = self
            .forwarded(headers, "x-forwarded-proto")
            .unwrap_or("http");
        let host = self
            .forwarded(headers, "x-forwarded-host")
            .or_else(|| headers.get(header::HOST)?.to_str().ok())?;
        let authority: Authority = host.parse().ok()?;
        let url = web_origin(&format!("{scheme}://{authority}")).ok()?;
        let origin = url.origin().ascii_serialization();
        let prefix = self
            .forwarded(headers, "x-forwarded-prefix")
            .unwrap_or("")
            .trim_end_matches('/');
        plain_path(prefix).then(|| Address {
            scheme: url.scheme().into(),
            authority: origin[url.scheme().len() + 3..].into(),
            prefix: prefix.into(),
        })
    }
    /// The first value, which names what the client itself asked for.
    fn forwarded<'a>(&self, headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
        let value = headers.get(name).filter(|_| self.forwarded_headers)?;
        let first = value.to_str().ok()?.split(',').next()?.trim();
        (!first.is_empty()).then_some(first)
    }

    /// Whether the page that sent this request may use the server. CORS does
    /// not cover WebSockets, so an upgrade needs this check. Requests from
    /// programs name no page.
    pub fn allows_page(&self, headers: &HeaderMap) -> bool {
        let Some(origin) = headers.get(header::ORIGIN).filter(|_| !self.any_origin) else {
            return true;
        };
        let Some(url) = origin.to_str().ok().and_then(|v| web_origin(v).ok()) else {
            return false;
        };
        let origin = url.origin().ascii_serialization();
        if self.origins.contains(&origin) || self.public_origin.as_ref() == Some(&origin) {
            return true;
        }
        // A page of this server. A proxy can end TLS without saying so, so
        // read the name of the server with the scheme of the page.
        let host = headers.get(header::HOST).and_then(|v| v.to_str().ok());
        [host, self.forwarded(headers, "x-forwarded-host")]
            .into_iter()
            .flatten()
            .filter_map(|own| web_origin(&format!("{}://{own}", url.scheme())).ok())
            .any(|own| own.origin().ascii_serialization() == origin)
    }

    /// A hostile page can point its own name at this server, and the browser
    /// then treats both as one site. The name in the request gives it away.
    /// Nobody can do that with an IP address, `localhost` or a name without a
    /// dot, such as a container name.
    fn accepts_host(&self, name: &str) -> bool {
        host_name(name).is_some_and(|host| {
            let ipv4 = host.parse::<Ipv4Addr>().is_ok();
            ipv4 || !host.contains('.')
                || host.ends_with(".localhost")
                || host.starts_with('[')
                || self.hosts.contains(&host)
        })
    }
    /// The first host name of a request that this server does not accept.
    fn foreign_host(&self, request: &Request) -> Option<String> {
        if self.any_host || HEALTH.contains(&request.uri().path()) {
            return None;
        }
        let target = request.uri().authority().map(|a| a.to_string());
        let named = request.headers().get_all(header::HOST).iter();
        // The proxy decides which names it serves, unless the operator listed
        // them here.
        let forwarded = self
            .forwarded(request.headers(), "x-forwarded-host")
            .filter(|_| self.listed_hosts);
        target
            .into_iter()
            .chain(named.map(|v| String::from_utf8_lossy(v.as_bytes()).into_owned()))
            .chain(forwarded.map(str::to_owned))
            .find(|name| !self.accepts_host(name))
    }

    /// Put the host check and the browser rules in front of every route.
    pub fn protect(&self, router: Router) -> Router {
        let trust = Arc::new(self.clone());
        let warned = Arc::new(Once::new());
        let check = move |request: Request, next: Next| {
            let refused = trust.foreign_host(&request);
            let rpc = trust.rpc_path.as_deref() == Some(request.uri().path());
            let warned = warned.clone();
            async move {
                match refused {
                    Some(name) => refuse(&name, &warned, rpc),
                    None => next.run(request).await,
                }
            }
        };
        let router = match self.cors() {
            Some(cors) => router.layer(cors),
            None => router,
        };
        router.layer(from_fn(check))
    }
    fn cors(&self) -> Option<CorsLayer> {
        let origins = if self.any_origin {
            AllowOrigin::any()
        } else {
            let origins = self.origins.iter();
            AllowOrigin::list(origins.filter_map(|v| v.parse::<HeaderValue>().ok()))
        };
        self.is_shared().then(|| {
            CorsLayer::new()
                .allow_origin(origins)
                .allow_methods([
                    Method::GET,
                    Method::HEAD,
                    Method::POST,
                    Method::DELETE,
                    Method::PUT,
                    Method::PATCH,
                ])
                // Clients add headers such as `drive-id`, and packages define
                // their own.
                .allow_headers(AllowHeaders::mirror_request())
                .expose_headers([
                    header::CONTENT_DISPOSITION,
                    header::RETRY_AFTER,
                    header::HeaderName::from_static("attachment-metadata"),
                    header::HeaderName::from_static("attachment-pending"),
                ])
        })
    }
}

fn refuse(name: &str, warned: &Once, rpc: bool) -> Response {
    let message = format!(
        "This server does not accept the host name {name:?}. Add a name that you trust to server.allowedHosts or PH_SWITCHBOARD_ALLOWED_HOSTS."
    );
    // Any page can cause this, so do not let it fill the log.
    warned.call_once(|| tracing::warn!("refused a request. {message}"));
    let answer = if rpc { rpc_failure } else { failure };
    answer(StatusCode::FORBIDDEN, "HOST_NOT_ALLOWED", &message)
}

/// The host in `name` or `name:port`, the way a browser writes it.
fn host_name(name: &str) -> Option<String> {
    let url = Url::parse(&format!("http://{name}")).ok()?;
    let plain = !name.contains(['/', '\\', '@', '?', '#', '*']);
    plain.then(|| url.host_str().map(str::to_owned))?
}
/// Read an HTTP origin: a scheme and an authority, without a path.
fn web_origin(origin: &str) -> Result<Url> {
    let url = Url::parse(origin).context("expected an HTTP origin")?;
    ensure!(
        matches!(url.scheme(), "http" | "https")
            && url.host().is_some()
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none()
            && url.path() == "/"
            && !origin.contains('*'),
        "expected an HTTP origin without a path or a pattern"
    );
    Ok(url)
}
fn plain_path(path: &str) -> bool {
    path.is_empty()
        || path.starts_with('/')
            && path.split('/').skip(1).all(|part| {
                !matches!(part, "" | "." | "..")
                    && part
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"_-.~".contains(&b))
            })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn headers(pairs: &[(&'static str, &str)]) -> HeaderMap {
        let pair = |(name, value): &(&'static str, &str)| {
            (
                header::HeaderName::from_static(name),
                value.parse().unwrap(),
            )
        };
        pairs.iter().map(pair).collect()
    }

    #[test]
    fn a_public_name_with_a_dot_needs_a_setting() -> Result<()> {
        let trust = Trust::default()
            .public_origin("https://Docs.example.org")?
            .allow_origin("http://app.example.org:3000")?
            .allow_host("sb.example.org")?
            .allow_host("internal.example.org:4001")?
            .allow_host("::1")?;
        for name in [
            "localhost:4001",
            "LOCALHOST",
            "team.localhost",
            "127.0.0.1:4001",
            "192.168.1.5",
            "[::1]:4001",
            "switchboard:4001",
            "docs.example.org",
            "app.example.org",
            "SB.example.org:8443",
            "internal.example.org",
        ] {
            assert!(trust.accepts_host(name), "{name}");
        }
        for name in [
            "evil.example",
            "localhost.evil.example",
            "127.0.0.1.evil.example",
            "evil.sb.example.org",
            "127.0.0.1@evil.example",
            "evil.example@localhost",
            "[::1].evil.example",
            "[evil.example]",
            "",
            "a b",
        ] {
            assert!(!trust.accepts_host(name), "{name}");
        }
        for name in [
            "https://a.example",
            "*.a.example",
            "a.example/x",
            "u@a.example",
            "",
            "a b",
        ] {
            assert!(Trust::default().allow_host(name).is_err(), "{name}");
        }
        Ok(())
    }

    #[test]
    fn a_page_needs_the_same_server_or_an_allowed_origin() -> Result<()> {
        let own = |origin| headers(&[("host", "127.0.0.1:4001"), ("origin", origin)]);
        let trust = Trust::default().allow_origin("HTTPS://App.example.org:443/")?;
        assert!(trust.allows_page(&headers(&[("host", "127.0.0.1:4001")])));
        assert!(trust.allows_page(&own("http://127.0.0.1:4001")));
        assert!(trust.allows_page(&own("https://app.example.org")));
        for origin in ["http://127.0.0.1:3000", "http://app.example.org", "null"] {
            assert!(!trust.allows_page(&own(origin)), "{origin}");
        }
        assert!(trust.allow_origin(ANY)?.allows_page(&own("null")));

        // A proxy replaced the host, so only the public name can match.
        let proxied = headers(&[
            ("host", "127.0.0.1:4001"),
            ("x-forwarded-host", "sb.example.org"),
            ("origin", "https://sb.example.org"),
        ]);
        assert!(!Trust::default().allows_page(&proxied));
        let behind = Trust::default().forwarded_headers(true);
        assert!(behind.allows_page(&proxied));
        let mut port = proxied.clone();
        port.insert("x-forwarded-host", "sb.example.org:443".parse()?);
        assert!(behind.allows_page(&port));
        let public = Trust::default().public_origin("https://sb.example.org")?;
        assert!(public.allows_page(&proxied));
        Ok(())
    }
}
