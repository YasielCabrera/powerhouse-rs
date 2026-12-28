use crate::*;
use hyper_util::client::proxy::matcher::Matcher;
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

/// How long a client keeps a connection without a request, as `fetch` of Node
/// does. A server closes it after a time of its own, and a request that is on
/// its way at that moment is lost. This server waits for 60 seconds, and one in
/// Node for 5. Nobody knows whether the lost request did its work, so it is
/// better not to send it there.
pub const IDLE: Duration = Duration::from_secs(4);

pub(crate) struct Native {
    client: reqwest::Client,
    egress: Egress,
    /// The proxies that `client` uses.
    proxies: Option<Matcher>,
}
impl Native {
    pub fn new(options: Options) -> Result<Self, Error> {
        use_ring();
        let mut client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .pool_idle_timeout(IDLE);
        let proxies = (!options.direct && options.egress.allows_proxy()).then(Matcher::from_system);
        if proxies.is_none() {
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
            proxies,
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
        let proxied = self.proxies.as_ref().is_some_and(|proxies| {
            let url = request.url.as_str().parse();
            url.map_or(true, |url| proxies.intercept(&url).is_some())
        });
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
            peer: answer.remote_addr().filter(|_| !proxied).map(|a| a.ip()),
            blocks: answer
                .bytes_stream()
                .map(move |block| block.map_err(|error| failed(&server, error)))
                .boxed(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// The server never closes the connection here, so only the client can.
    #[tokio::test]
    async fn a_client_closes_an_idle_connection_before_a_server_does() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let place = listener.local_addr().unwrap();
        let client = Native::new(Options {
            direct: true,
            ..Options::within(Duration::from_secs(60))
        })
        .unwrap();
        let served = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut block = [0; 1024];
            let mut head = Vec::new();
            while !head.ends_with(b"\r\n\r\n") {
                let length = stream.read(&mut block).await.unwrap();
                assert_ne!(length, 0);
                head.extend_from_slice(&block[..length]);
            }
            let answer = b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n";
            stream.write_all(answer).await.unwrap();
            // A server would close it after this time.
            let end = tokio::time::timeout(Duration::from_secs(60), stream.read(&mut block));
            end.await.map(|end| end.unwrap_or(0))
        });
        let url = Url::parse(&format!("http://{place}/")).unwrap();
        client.send(Request::get(url)).await.unwrap();
        assert_eq!(served.await.unwrap().ok(), Some(0));
    }

    #[tokio::test]
    async fn an_answer_that_a_proxy_can_have_brought_has_no_peer() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let place = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let _ = stream.read(&mut [0; 1024]).await;
                let answer = b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n";
                let _ = stream.write_all(answer).await;
            }
        });
        let mut client = Native::new(Options {
            direct: true,
            ..Options::within(Duration::from_secs(60))
        })
        .unwrap();
        let get = || Request::get(Url::parse(&format!("http://{place}/")).unwrap());
        let answer = client.send(get()).await.unwrap();
        assert_eq!(answer.peer(), Some(place.ip()));
        client.proxies = Some(Matcher::builder().http(format!("http://{place}")).build());
        assert_eq!(client.send(get()).await.unwrap().peer(), None);
    }
}
