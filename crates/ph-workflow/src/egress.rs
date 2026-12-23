//! Requests of the server to an address that a user or a document chose. The
//! rules are those of the pieces: no private, loopback or link-local address
//! unless the settings allow it, checked for the address that is used.
use crate::Result;
use anyhow::{Context, bail, ensure};
use oauth2::url::{Host, Url};
use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use std::{
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::Arc,
    time::Duration,
};

const ANSWER_TIME: Duration = Duration::from_secs(15);
const ANSWER_BYTES: usize = 1024 * 1024;

/// What `guardNetwork` of the pieces refuses.
const INTERNAL_V4: &[(Ipv4Addr, u8)] = &[
    (Ipv4Addr::new(0, 0, 0, 0), 8),
    (Ipv4Addr::new(10, 0, 0, 0), 8),
    (Ipv4Addr::new(100, 64, 0, 0), 10),
    (Ipv4Addr::new(127, 0, 0, 0), 8),
    (Ipv4Addr::new(169, 254, 0, 0), 16),
    (Ipv4Addr::new(172, 16, 0, 0), 12),
    (Ipv4Addr::new(192, 0, 0, 0), 24),
    (Ipv4Addr::new(192, 0, 2, 0), 24),
    (Ipv4Addr::new(192, 88, 99, 0), 24),
    (Ipv4Addr::new(192, 168, 0, 0), 16),
    (Ipv4Addr::new(198, 18, 0, 0), 15),
    (Ipv4Addr::new(198, 51, 100, 0), 24),
    (Ipv4Addr::new(203, 0, 113, 0), 24),
    (Ipv4Addr::new(224, 0, 0, 0), 3),
];
const UNICAST_V6: (Ipv6Addr, u8) = (Ipv6Addr::new(0x2000, 0, 0, 0, 0, 0, 0, 0), 3);
/// Special ranges, and those that contain an IPv4 address.
const INTERNAL_V6: &[(Ipv6Addr, u8)] = &[
    (Ipv6Addr::new(0x2001, 0, 0, 0, 0, 0, 0, 0), 23),
    (Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 0), 32),
    (Ipv6Addr::new(0x2002, 0, 0, 0, 0, 0, 0, 0), 16),
    (Ipv6Addr::new(0x3fff, 0, 0, 0, 0, 0, 0, 0), 20),
];
fn within_v4(ip: Ipv4Addr, (range, bits): (Ipv4Addr, u8)) -> bool {
    (ip.to_bits() ^ range.to_bits())
        .checked_shr(32 - u32::from(bits))
        .unwrap_or(0)
        == 0
}
fn within_v6(ip: Ipv6Addr, (range, bits): (Ipv6Addr, u8)) -> bool {
    (ip.to_bits() ^ range.to_bits())
        .checked_shr(128 - u32::from(bits))
        .unwrap_or(0)
        == 0
}
fn is_public(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => !INTERNAL_V4.iter().any(|range| within_v4(ip, *range)),
        IpAddr::V6(ip) => {
            within_v6(ip, UNICAST_V6) && !INTERNAL_V6.iter().any(|range| within_v6(ip, *range))
        }
    }
}

/// The addresses that a request may reach.
#[derive(Clone)]
pub(crate) struct Egress {
    allowed: Arc<Vec<(IpAddr, u8)>>,
    /// Also the addresses that are not named.
    others: Others,
    /// Whether the proxy of the environment may look up the name instead.
    proxy: bool,
}
#[derive(Clone, Copy, PartialEq)]
enum Others {
    None,
    Public,
    All,
}
impl Egress {
    /// The rule for `url`. An operator chose the URL if it is `trusted`. Plain
    /// HTTP only reaches the addresses that the settings name.
    pub fn new(allowed: &[String], url: &Url, trusted: bool) -> Result<Self> {
        let others = match url.scheme() {
            "https" if trusted => Others::All,
            "https" => Others::Public,
            "http" => Others::None,
            _ => bail!("Token URL \"{url}\" is not http(s)"),
        };
        let range = |entry: &String| -> Result<(IpAddr, u8)> {
            let invalid = || format!("Invalid address {entry} in allowAddresses");
            let (address, bits) = match entry.split_once('/') {
                Some((address, bits)) => (address, Some(bits)),
                None => (entry.as_str(), None),
            };
            let address: IpAddr = address.parse().ok().with_context(invalid)?;
            let most = if address.is_ipv4() { 32 } else { 128 };
            let bits = bits.map_or(Ok(most), str::parse).ok();
            let bits = bits.filter(|bits| *bits <= most).with_context(invalid)?;
            Ok((address, bits))
        };
        Ok(Self {
            allowed: Arc::new(allowed.iter().map(range).collect::<Result<_>>()?),
            others,
            proxy: false,
        })
    }
    /// For a URL that an operator wrote in the settings.
    pub fn operator() -> Self {
        Self {
            allowed: Default::default(),
            others: Others::All,
            proxy: true,
        }
    }
    fn permits(&self, ip: IpAddr) -> bool {
        let ip = ip.to_canonical();
        let named = self.allowed.iter().any(|range| match (ip, range) {
            (IpAddr::V4(ip), (IpAddr::V4(range), bits)) => within_v4(ip, (*range, *bits)),
            (IpAddr::V6(ip), (IpAddr::V6(range), bits)) => within_v6(ip, (*range, *bits)),
            _ => false,
        });
        named
            || match self.others {
                Others::None => false,
                Others::Public => is_public(ip),
                Others::All => true,
            }
    }
}
/// The name has no address that the server may use.
#[derive(Debug)]
struct Refused(String);
impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Token URL host \"{}\" is not reachable from here",
            self.0
        )
    }
}
impl std::error::Error for Refused {}
/// The client connects only to the addresses that this returns, so a name
/// cannot have another address after the check.
impl Resolve for Egress {
    fn resolve(&self, name: Name) -> Resolving {
        let egress = self.clone();
        Box::pin(async move {
            let host = name.as_str().to_owned();
            let found = tokio::net::lookup_host((host.as_str(), 0)).await?;
            let usable: Vec<SocketAddr> = found.filter(|a| egress.permits(a.ip())).collect();
            if usable.is_empty() {
                return Err(Refused(host).into());
            }
            Ok(Box::new(usable.into_iter()) as Addrs)
        })
    }
}

pub(crate) struct Answer {
    pub status: u16,
    pub content_type: String,
    pub body: zeroize::Zeroizing<Vec<u8>>,
}
/// Send a form. The answer has limits for its time and size, and a redirect is
/// an answer like any other. An error does not name what was sent.
pub(crate) async fn post_form(
    url: Url,
    egress: Egress,
    form: &[(&str, &str)],
    basic: Option<(&str, &str)>,
) -> Result<Answer> {
    // A literal address never reaches the resolver.
    let literal = match url.host() {
        Some(Host::Ipv4(ip)) => Some(IpAddr::V4(ip)),
        Some(Host::Ipv6(ip)) => Some(IpAddr::V6(ip)),
        Some(Host::Domain(_)) => None,
        None => bail!("Token URL \"{url}\" has no host"),
    };
    if let Some(ip) = literal {
        ensure!(egress.permits(ip), "{}", Refused(ip.to_string()));
    }
    let mut client = reqwest::Client::builder();
    if !egress.proxy {
        // A proxy would look up the name itself, without the rules.
        client = client.no_proxy();
    }
    let client = client
        .redirect(reqwest::redirect::Policy::none())
        .timeout(ANSWER_TIME)
        .dns_resolver(egress)
        .build()?;
    let body = oauth2::url::form_urlencoded::Serializer::new(String::new())
        .extend_pairs(form)
        .finish();
    let mut request = client
        .post(url)
        .header("accept", "application/json")
        .header("content-type", "application/x-www-form-urlencoded")
        .body(body);
    if let Some((user, password)) = basic {
        request = request.basic_auth(user, Some(password));
    }
    let failed = |error: reqwest::Error| {
        let mut cause: Option<&(dyn std::error::Error + 'static)> = Some(&error);
        while let Some(error) = cause {
            if let Some(refused) = error.downcast_ref::<Refused>() {
                return anyhow::anyhow!("{refused}");
            }
            cause = error.source();
        }
        match error.is_timeout() {
            true => anyhow::anyhow!("Token endpoint timed out"),
            false => anyhow::anyhow!("Token endpoint could not be reached"),
        }
    };
    let mut reply = request.send().await.map_err(failed)?;
    let content_type = reply.headers().get("content-type");
    let content_type = content_type.and_then(|value| value.to_str().ok());
    let mut answer = Answer {
        status: reply.status().as_u16(),
        content_type: content_type.unwrap_or_default().to_owned(),
        body: Default::default(),
    };
    while let Some(part) = reply.chunk().await.map_err(failed)? {
        ensure!(
            answer.body.len() + part.len() <= ANSWER_BYTES,
            "Token response is too large"
        );
        answer.body.extend_from_slice(&part);
    }
    Ok(answer)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn egress(allowed: &[&str], url: &str, trusted: bool) -> Result<Egress> {
        let allowed: Vec<_> = allowed.iter().map(|a| a.to_string()).collect();
        Egress::new(&allowed, &Url::parse(url)?, trusted)
    }
    #[test]
    fn only_public_addresses_and_those_of_the_settings_can_be_used() -> Result<()> {
        let public = egress(&[], "https://x.test", false)?;
        let internal = [
            "0.0.0.0",
            "10.1.2.3",
            "100.64.0.1",
            "127.0.0.1",
            "169.254.169.254",
            "172.31.0.1",
            "192.168.1.1",
            "198.19.0.1",
            "224.0.0.1",
            "255.255.255.255",
            "::",
            "::1",
            "fe80::1",
            "fc00::1",
            "::ffff:127.0.0.1",
            "::ffff:10.0.0.1",
            "64:ff9b::a00:1",
            "2002:a00:1::",
            "2001:db8::1",
        ];
        for address in internal {
            assert!(!public.permits(address.parse()?), "{address}");
        }
        for address in ["1.1.1.1", "172.32.0.1", "2606:4700::1", "::ffff:1.1.1.1"] {
            assert!(public.permits(address.parse()?), "{address}");
            // Plain HTTP reaches only what the settings name.
            let plain = egress(&[], "http://x.test", true)?;
            assert!(!plain.permits(address.parse()?), "{address}");
        }
        for url in ["http://x.test", "https://x.test"] {
            let named = egress(&["10.0.0.0/8", "::1"], url, false)?;
            for address in ["10.9.9.9", "::1", "::ffff:10.0.0.1"] {
                assert!(named.permits(address.parse()?), "{address}");
            }
            assert!(!named.permits("11.0.0.1".parse()?) || url.starts_with("https"));
            assert!(!named.permits("127.0.0.1".parse()?));
        }
        assert!(egress(&["0.0.0.0/0"], "http://x.test", false)?.permits("127.0.0.1".parse()?));
        for invalid in ["10.0.0.0/33", "localhost", "10.0.0.0/x"] {
            assert!(egress(&[invalid], "https://x.test", false).is_err());
        }
        assert!(egress(&[], "file:///etc/passwd", false).is_err());
        Ok(())
    }
    #[tokio::test]
    async fn an_answer_has_a_size_and_no_redirect() -> Result<()> {
        use axum::{Router, http::StatusCode, response::IntoResponse, routing::post};
        let moved = || async { (StatusCode::TEMPORARY_REDIRECT, [("location", "/fits")]) };
        let long =
            |more: usize| move || async move { vec![b'x'; ANSWER_BYTES + more].into_response() };
        let routes = Router::new()
            .route("/moved", post(moved))
            .route("/fits", post(long(0)))
            .route("/long", post(long(1)));
        let tcp = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let port = tcp.local_addr()?.port();
        tokio::spawn(async move { axum::serve(tcp, routes).await });
        let ask = async |path: &str| {
            let url = format!("http://127.0.0.1:{port}/{path}");
            let rule = egress(&["127.0.0.1"], &url, false)?;
            post_form(Url::parse(&url)?, rule, &[("code", "hidden")], None).await
        };
        assert_eq!(ask("fits").await?.body.len(), ANSWER_BYTES);
        let moved = ask("moved").await?;
        assert_eq!((moved.status, moved.body.len()), (307, 0));
        let error = ask("long").await.err().context("accepted")?;
        assert_eq!(error.to_string(), "Token response is too large");
        Ok(())
    }
    #[tokio::test]
    async fn a_request_is_refused_before_it_is_sent() -> Result<()> {
        // `localhost` has only addresses of this computer.
        for url in [
            "https://127.0.0.1:1/",
            "https://[::1]:1/",
            "https://2130706433:1/",
            "http://localhost:1/",
            "https://localhost:1/",
        ] {
            let url = Url::parse(url)?;
            let rule = Egress::new(&[], &url, false)?;
            let error = post_form(url, rule, &[("code", "hidden")], None).await;
            let error = error.err().context("sent")?.to_string();
            assert!(error.ends_with("is not reachable from here"), "{error}");
        }
        Ok(())
    }
}
