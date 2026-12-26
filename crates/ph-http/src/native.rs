use crate::*;
use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use std::net::SocketAddr;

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
                return Err(Error::Refused(host).into());
            }
            Ok(Box::new(usable.into_iter()) as Addrs)
        })
    }
}

/// Makes `ring` the crypto library of all TLS connections of this process, unless
/// the program has already chosen another one. Call it before you build a client
/// of `reqwest` or of a library that uses it. Without a choice, such a client
/// panics. [`open`] calls it.
///
/// `ring` has no post-quantum key exchange. A program that needs it for its
/// outgoing connections installs another `rustls` provider first.
#[expect(
    deprecated,
    reason = "the other provider would add a second crypto library to each program"
)]
pub fn use_ring() {
    let _ = rustls::crypto::ring::default_provider().install_default();
}

pub(crate) struct Native {
    client: reqwest::Client,
    egress: Egress,
}
impl Native {
    pub fn new(options: Options) -> Result<Self, Error> {
        use_ring();
        let mut client = reqwest::Client::builder().redirect(reqwest::redirect::Policy::none());
        if options.direct || !options.egress.allows_proxy() {
            client = client.no_proxy();
        }
        if let Some(limit) = options.timeout {
            client = client.timeout(limit);
        }
        if let Some(limit) = options.connect_timeout {
            client = client.connect_timeout(limit);
        }
        if let Some(limit) = options.idle_timeout {
            client = client.read_timeout(limit);
        }
        let client = client.dns_resolver(options.egress.clone()).build();
        Ok(Self {
            client: client.map_err(|error| Error::Request(error.into()))?,
            egress: options.egress,
        })
    }
}

fn failed(server: &str, error: reqwest::Error) -> Error {
    let mut cause: Option<&(dyn std::error::Error + 'static)> = Some(&error);
    while let Some(error) = cause {
        if let Some(Error::Refused(host)) = error.downcast_ref() {
            return Error::Refused(host.clone());
        }
        cause = error.source();
    }
    let server = server.to_owned();
    if error.is_connect() {
        Error::Unreachable(server, error.without_url().into())
    } else if error.is_timeout() {
        Error::Timeout(server)
    } else if error.is_builder() {
        Error::Request(error.without_url().into())
    } else {
        Error::Network(server, error.without_url().into())
    }
}

#[async_trait]
impl Client for Native {
    async fn send(&self, request: Request) -> Result<Response, Error> {
        // A literal address never reaches the resolver.
        self.egress.check_literal(&request.url)?;
        let server = server(&request.url);
        let mut call = self.client.request(request.method, request.url);
        call = call.headers(request.headers);
        if let Some(limit) = request.timeout {
            call = call.timeout(limit);
        }
        call = match request.body {
            Body::Empty => call,
            Body::Bytes(body) => call.body(body),
            Body::Stream(blocks, length) => call
                .header(header::CONTENT_LENGTH, length)
                .body(reqwest::Body::wrap_stream(blocks)),
        };
        let answer = call.send().await.map_err(|error| failed(&server, error))?;
        Ok(Response {
            status: answer.status(),
            headers: answer.headers().clone(),
            length: answer.content_length(),
            blocks: answer
                .bytes_stream()
                .map(move |block| block.map_err(|error| failed(&server, error)))
                .boxed(),
        })
    }
}
