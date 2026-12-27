//! Which addresses of a bucket a server can name. Nothing here leaves this
//! computer: a server with a public address is a local one under that address.
use super::*;
use axum::{
    Json, Router,
    body::{Body as Answer, Bytes},
    extract::State,
    http::StatusCode as Code,
    response::{IntoResponse, Redirect},
    routing::{any, get, post, put},
};
use ph_api::serve_router;
use ph_sdk::{Reactor, Registry};
use serde_json::json;
use std::sync::atomic::{AtomicUsize, Ordering};

/// An address that nobody has.
const PUBLIC: &str = "203.0.113.5";
/// Carries the requests for another address to a server on this computer.
struct Carrier(Arc<dyn Client>, u16, &'static str);
#[ph_rt::async_trait]
impl Client for Carrier {
    async fn send(&self, mut request: Request) -> Result<Response, ph_http::Error> {
        assert_eq!(request.url.host_str(), Some(self.2));
        request.url.set_host(Some("127.0.0.1")).unwrap();
        request.url.set_port(Some(self.1)).unwrap();
        self.0.send(request).await
    }
}

#[derive(Clone)]
struct Site {
    /// What the server names as the bucket.
    target: String,
    file: Bytes,
    through: Arc<AtomicUsize>,
}
fn service() -> Result<Service> {
    Ok(Service::memory(Reactor::memory(Registry::new())?))
}
async fn download(State(site): State<Site>) -> impl IntoResponse {
    site.through.fetch_add(1, Ordering::SeqCst);
    let metadata = json!({"fileName":"a","mimeType":"text/plain","sizeBytes":site.file.len(),
        "createdAtUtc":"2026-01-01T00:00:00.000Z"});
    let head = [("attachment-metadata", metadata.to_string())];
    (head, Answer::from(site.file))
}
async fn upload(State(site): State<Site>, file: Bytes) -> impl IntoResponse {
    assert_eq!(file, site.file);
    site.through.fetch_add(1, Ordering::SeqCst);
    let hash = crate::hash(&file);
    Json(json!({"hash":hash,"ref":reference(&hash).unwrap()}))
}
/// A server that names `target`, and the peer that talks to it, maybe at another
/// `host`.
async fn site(target: &str, host: Option<&'static str>) -> Result<(ph_api::Server, Site, Remote)> {
    let site = Site {
        target: target.to_owned(),
        file: vec![7; LARGE as usize + 1].into(),
        through: Default::default(),
    };
    let named = async |State(site): State<Site>| {
        Json(json!({"kind":"presigned-get","method":"GET","url":site.target}))
    };
    let reserve = async |State(site): State<Site>| {
        let reference = reference(&crate::hash(&site.file)).unwrap();
        let target = json!({"kind":"presigned-put","method":"PUT","url":site.target,"headers":{}});
        let answer = json!({"reservationId":"one","ref":reference,"uploadTarget":target});
        (Code::CREATED, Json(answer))
    };
    let routes = Router::new()
        .route("/attachments/{hash}", get(download))
        .route("/attachments/{hash}/download-target", get(named))
        .route("/attachments/reservations", post(reserve))
        .route("/attachments/reservations/{id}", put(upload))
        .layer(axum::extract::DefaultBodyLimit::disable())
        .with_state(site.clone());
    let server = serve_router(routes, "127.0.0.1:0".parse()?).await?;
    let mut remote = Remote::new(&format!("http://{}", server.address))?;
    if let Some(host) = host {
        let client = Carrier(remote.client, server.address.port(), host);
        remote = Remote::new(&format!("http://{host}"))?;
        remote.client = Arc::new(client);
    }
    Ok((server, site, remote))
}
/// Get the file and send it. Returns how often it came through the server.
async fn exchange(site: &Site, remote: &Remote) -> Result<(usize, usize)> {
    let (cache, user) = (service()?, Subject::default());
    let hash = crate::hash(&site.file);
    let begun = || site.through.swap(0, Ordering::SeqCst);
    begun();
    let got = remote.pull(&cache, &user, "document", &hash).await?;
    assert!(matches!(got, Fetch::Stored(_)), "{got:?}");
    let down = begun();
    assert_eq!(remote.push(&cache, &hash).await?, reference(&hash)?);
    Ok((down, begun()))
}
/// A listener that nobody may reach.
struct Closed(std::net::TcpListener);
impl Closed {
    fn open() -> Result<Self> {
        let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
        listener.set_nonblocking(true)?;
        Ok(Self(listener))
    }
    fn port(&self) -> u16 {
        self.0.local_addr().unwrap().port()
    }
    fn assert_untouched(&self) {
        let error = self.0.accept().unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::WouldBlock);
    }
}

#[tokio::test]
async fn a_public_server_can_only_name_public_addresses() -> Result<()> {
    let closed = Closed::open()?;
    let port = closed.port();
    for target in [
        "https://10.0.0.1/file".to_owned(),
        "https://169.254.1.1/file".to_owned(),
        format!("https://127.0.0.1:{port}/file"),
        format!("https://[::ffff:127.0.0.1]:{port}/file"),
        // A name gets its address only at the connection.
        format!("https://localhost:{port}/file"),
        format!("http://127.0.0.1:{port}/file"),
    ] {
        let (_server, site, remote) = site(&target, Some(PUBLIC)).await?;
        assert_eq!(exchange(&site, &remote).await?, (1, 1), "{target}");
    }
    // One in a private network cannot name this computer either.
    let target = format!("https://127.0.0.1:{port}/file");
    let (_server, site, remote) = site(&target, Some("10.1.2.3")).await?;
    assert_eq!(exchange(&site, &remote).await?, (1, 1));
    closed.assert_untouched();
    Ok(())
}

#[tokio::test]
async fn a_file_that_the_bucket_refuses_goes_through_the_server() -> Result<()> {
    let closed = Closed::open()?;
    let place = format!("http://127.0.0.1:{}/file", closed.port());
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let moved = async move |_: Bytes| {
        count.fetch_add(1, Ordering::SeqCst);
        Redirect::temporary(&place)
    };
    let routes = Router::new()
        .route("/moved", any(moved))
        .route("/closed", any(async |_: Bytes| Code::FORBIDDEN))
        .layer(axum::extract::DefaultBodyLimit::disable());
    let bucket = serve_router(routes, "127.0.0.1:0".parse()?).await?;
    for file in ["moved", "closed"] {
        let target = format!("http://{}/{file}", bucket.address);
        let (_server, site, remote) = site(&target, None).await?;
        assert_eq!(exchange(&site, &remote).await?, (1, 1), "{file}");
    }
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    closed.assert_untouched();
    Ok(())
}

#[tokio::test]
async fn a_local_server_can_name_a_local_bucket() -> Result<()> {
    let file = Bytes::from(vec![7; LARGE as usize + 1]);
    let routes = Router::new()
        .route(
            "/file",
            get(async move || file).put(async |_: Bytes| Code::OK),
        )
        .layer(axum::extract::DefaultBodyLimit::disable());
    let bucket = serve_router(routes, "127.0.0.1:0".parse()?).await?;
    let target = format!("http://{}/file", bucket.address);
    let (_server, site, remote) = site(&target, None).await?;
    // The first answer of the server is not read.
    assert_eq!(exchange(&site, &remote).await?, (1, 0));
    Ok(())
}
