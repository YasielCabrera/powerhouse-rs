//! Requests of the server to an address that a user or a document chose. The
//! rules are those of the pieces: no private, loopback or link-local address
//! unless the settings allow it, checked for the address that is used.
use crate::Result;
#[cfg(test)]
use anyhow::Context;
use anyhow::anyhow;
use base64::Engine;
use oauth2::url::Url;
use ph_http::{Body, Error, Options, Request, header};
use std::time::Duration;

const ANSWER_TIME: Duration = Duration::from_secs(15);
const ANSWER_BYTES: usize = 1024 * 1024;

/// The addresses that a request may reach, with errors about a token URL.
#[derive(Clone)]
pub(crate) struct Egress(ph_http::Egress);
impl Egress {
    /// See [`ph_http::Egress::new`].
    pub fn new(allowed: &[String], url: &Url, trusted: bool) -> Result<Self> {
        match ph_http::Egress::new(allowed, url, trusted) {
            Err(error @ Error::Scheme(_)) => Err(anyhow!("Token URL {error}")),
            rule => Ok(Self(rule?)),
        }
    }
    /// For a URL that an operator wrote in the settings.
    pub fn operator() -> Self {
        Self(ph_http::Egress::operator())
    }
    #[cfg(test)]
    fn permits(&self, ip: std::net::IpAddr) -> bool {
        self.0.permits(ip)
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
    let failed = |error: Error| match error {
        Error::Refused(host) => {
            anyhow!("Token URL host \"{host}\" is not reachable from here")
        }
        Error::Timeout(_) => anyhow!("Token endpoint timed out"),
        Error::TooLarge(_) => anyhow!("Token response is too large"),
        _ => anyhow!("Token endpoint could not be reached"),
    };
    let client = ph_http::open(Options {
        egress: egress.0,
        ..Options::within(ANSWER_TIME)
    })?;
    let body = oauth2::url::form_urlencoded::Serializer::new(String::new())
        .extend_pairs(form)
        .finish();
    let mut request = Request::post(url)
        .header(header::ACCEPT, "application/json")?
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")?;
    request.body = Body::Bytes(body.into());
    if let Some((user, password)) = basic {
        let pair = zeroize::Zeroizing::new(format!("{user}:{password}"));
        let pair = base64::engine::general_purpose::STANDARD.encode(pair.as_bytes());
        request = request.header(header::AUTHORIZATION, &format!("Basic {pair}"))?;
    }
    let reply = client.send(request).await.map_err(failed)?;
    let content_type = reply.headers.get(header::CONTENT_TYPE);
    let content_type = content_type.and_then(|value| value.to_str().ok());
    Ok(Answer {
        status: reply.status.as_u16(),
        content_type: content_type.unwrap_or_default().to_owned(),
        body: reply.read(ANSWER_BYTES).await.map_err(failed)?.into(),
    })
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
