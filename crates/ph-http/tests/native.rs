//! The rules that every outgoing request of a native server has.
#![cfg(not(target_arch = "wasm32"))]
use axum::{
    Router,
    body::Body as Reply,
    http::{HeaderMap, StatusCode},
    routing::{any, get, post},
};
use futures::StreamExt;
use ph_http::{Body, Bytes, Client, Egress, Error, Options, Request, Url, header, open};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
    time::{Duration, Instant},
};
use tokio::time::sleep;

const SECOND: Duration = Duration::from_secs(1);

struct Server {
    base: String,
    /// How many requests reached the target of the redirect.
    followed: Arc<AtomicUsize>,
}
impl Server {
    async fn start() -> Self {
        let followed = Arc::new(AtomicUsize::new(0));
        let count = followed.clone();
        let blocks = |pause: Duration| {
            Reply::from_stream(async_stream::stream! {
                for block in ["one ", "two ", "three"] {
                    yield Ok::<_, std::io::Error>(block);
                    sleep(pause).await;
                }
            })
        };
        let echo = async |headers: HeaderMap, body: String| {
            let value = headers.get("x-name").and_then(|v| v.to_str().ok());
            let length = headers.get("content-length").and_then(|v| v.to_str().ok());
            format!("{} {} {body}", value.unwrap_or("-"), length.unwrap_or("-"))
        };
        let moved = async || (StatusCode::TEMPORARY_REDIRECT, [("location", "/target")]);
        let target = async move || {
            count.fetch_add(1, SeqCst);
        };
        let routes = Router::new()
            .route("/moved", any(moved))
            .route("/target", any(target))
            .route("/echo", post(echo))
            .route("/large", get(async || vec![b'x'; 1001]))
            .route("/blocks", get(async move || blocks(Duration::ZERO)))
            .route("/slow", get(async move || blocks(SECOND * 60)))
            .route("/silent", get(async || sleep(SECOND * 60).await))
            .route("/missing", get(async || StatusCode::NOT_FOUND));
        let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", socket.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(socket, routes).await });
        Self { base, followed }
    }
    fn url(&self, path: &str) -> Url {
        Url::parse(&format!("{}/{path}", self.base)).unwrap()
    }
}
fn client() -> Arc<dyn Client> {
    let mut options = Options::within(SECOND * 20);
    options.direct = true;
    open(options).unwrap()
}

#[tokio::test]
async fn a_redirect_is_an_answer_and_gets_no_second_request() -> Result<(), Error> {
    let server = Server::start().await;
    for request in [
        Request::get(server.url("moved")),
        Request::post(server.url("moved")).json(&"secret")?,
    ] {
        let request = request.header(header::AUTHORIZATION, "Bearer token")?;
        let answer = client().send(request).await?;
        assert_eq!(answer.status, StatusCode::TEMPORARY_REDIRECT);
        assert_eq!(answer.headers["location"], "/target");
    }
    assert_eq!(server.followed.load(SeqCst), 0);
    Ok(())
}

#[tokio::test]
async fn the_time_limits_end_the_head_and_the_body_of_an_answer() -> Result<(), Error> {
    let server = Server::start().await;
    let short = Duration::from_millis(200);
    let whole = Options::within(short);
    let idle = Options {
        timeout: None,
        idle_timeout: Some(short),
        ..Options::within(short)
    };
    let own = Options::within(SECOND * 60);
    for (options, limit) in [(whole, None), (idle, None), (own, Some(short))] {
        let client = open(options)?;
        for path in ["silent", "slow"] {
            let start = Instant::now();
            let mut request = Request::get(server.url(path));
            request.timeout = limit;
            let read = async { client.send(request).await?.read(1000).await };
            let error = read.await.unwrap_err();
            assert!(matches!(error, Error::Timeout(_)), "{error:?}");
            assert!(error.is_outage());
            assert!(start.elapsed() < SECOND * 20);
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_reader_names_the_most_bytes() -> Result<(), Error> {
    let server = Server::start().await;
    let get = async |path: &str| client().send(Request::get(server.url(path))).await;
    assert_eq!(get("large").await?.read(1001).await?.len(), 1001);
    let error = get("large").await?.read(1000).await.unwrap_err();
    assert!(matches!(error, Error::TooLarge(1000)) && !error.is_outage());
    // This answer does not announce its length.
    assert_eq!(get("blocks").await?.content_length(), None);
    assert_eq!(get("blocks").await?.read(13).await?, b"one two three");
    let error = get("blocks").await?.read(12).await.unwrap_err();
    assert!(matches!(error, Error::TooLarge(12)));
    let error = get("missing").await?;
    assert_eq!(error.status, StatusCode::NOT_FOUND);
    Ok(())
}

#[tokio::test]
async fn a_block_arrives_before_the_answer_ends() -> Result<(), Error> {
    let server = Server::start().await;
    let mut answer = client().send(Request::get(server.url("slow"))).await?;
    let first = tokio::time::timeout(SECOND * 10, answer.chunk()).await;
    assert_eq!(first.expect("it waits for the end")?.unwrap(), "one ");
    Ok(())
}

#[tokio::test]
async fn a_request_carries_its_headers_and_its_blocks() -> Result<(), Error> {
    let server = Server::start().await;
    let blocks = ["a", "bc"].map(|block| Ok(Bytes::from(block)));
    let name = "x-name".parse().unwrap();
    let mut request = Request::post(server.url("echo")).header(name, "mine")?;
    assert!(!format!("{:?}", request.headers).contains("mine"));
    request.body = Body::Stream(futures::stream::iter(blocks).boxed(), 3);
    let answer = client().send(request).await?;
    assert_eq!(answer.read(100).await?, b"mine 3 abc");
    let request = Request::post(server.url("echo")).header(header::ACCEPT, "a\nb");
    assert!(matches!(request, Err(Error::Request(_))));
    Ok(())
}

#[tokio::test]
async fn an_address_outside_the_rules_gets_no_request() -> Result<(), Error> {
    let server = Server::start().await;
    let port = server.url("").port().unwrap();
    let ask = async |allowed: &[&str], url: &str, trusted: bool| {
        let url = Url::parse(url).unwrap();
        let allowed: Vec<_> = allowed.iter().map(|a| a.to_string()).collect();
        let egress = Egress::new(&allowed, &url, trusted)?;
        let options = Options {
            egress,
            ..Options::within(SECOND * 20)
        };
        open(options)?.send(Request::get(url)).await
    };
    let own = format!("http://127.0.0.1:{port}/missing");
    let named = format!("http://localhost:{port}/missing");
    let loopback = ["127.0.0.1", "::1"];
    assert_eq!(ask(&loopback, &own, false).await?.status, 404);
    assert_eq!(ask(&loopback, &named, false).await?.status, 404);
    for (allowed, url) in [
        (&["10.0.0.0/8"][..], &own),
        (&["10.0.0.0/8"][..], &named),
        (&[][..], &format!("https://localhost:{port}/")),
        (&[][..], &format!("https://[::ffff:127.0.0.1]:{port}/")),
        (&[][..], &format!("https://2130706433:{port}/")),
    ] {
        let error = ask(allowed, url, false).await.err().expect("sent");
        assert!(matches!(error, Error::Refused(_)), "{url} {error:?}");
        assert!(!error.is_outage());
    }
    assert!(matches!(
        ask(&[], "file:///etc/passwd", true).await,
        Err(Error::Scheme(_))
    ));
    for range in ["10.0.0.0/33", "localhost"] {
        let answer = ask(&[range], &own, false).await;
        assert!(matches!(answer, Err(Error::Range(_))));
    }
    Ok(())
}

/// The path and the query of an address can hold a secret.
#[tokio::test]
async fn an_error_names_only_the_server() -> Result<(), Error> {
    // It keeps its port, but it does not listen.
    let closed = tokio::net::TcpSocket::new_v4().unwrap();
    closed.bind(([127, 0, 0, 1], 0).into()).unwrap();
    let port = closed.local_addr().unwrap().port();
    let url = format!("http://127.0.0.1:{port}/hidden-path?signature=hidden-value");
    let request = Request::get(Url::parse(&url).unwrap());
    let error = client().send(request).await.err().expect("answered");
    assert!(matches!(error, Error::Unreachable(..)) && error.is_outage());
    let text = format!("{error} {error:?}");
    assert!(
        text.contains(&port.to_string()) && !text.contains("hidden"),
        "{text}"
    );
    Ok(())
}
