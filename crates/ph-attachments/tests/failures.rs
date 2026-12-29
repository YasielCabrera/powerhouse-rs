//! What a client and the operator learn when the storage fails.
use crate::{
    answers::{Site, answer},
    log::Log,
};
use anyhow::{Context, Result};
use axum::{body::Body, extract::Request, middleware::map_request};
use ph_api::serve_router;
use ph_attachments::*;
use ph_identity::AuthorizationPolicy;
use reqwest::Method;
use std::{fs, io, ops::Range, path::PathBuf, sync::Arc};

/// A disk that takes no byte.
struct Full;
#[async_trait::async_trait]
impl Blobs for Full {
    async fn begin(&self, _: Option<u64>) -> Result<Box<dyn Writer>> {
        Ok(Box::new(Full))
    }
    async fn open(&self, _: &str, _: Option<Range<u64>>) -> Result<Option<Opened>> {
        Ok(None)
    }
    async fn size(&self, _: &str) -> Result<Option<u64>> {
        Ok(None)
    }
    async fn delete(&self, _: &str) -> Result<()> {
        Ok(())
    }
}
#[async_trait::async_trait]
impl Writer for Full {
    async fn append(&mut self, _: bytes::Bytes) -> Result<()> {
        let error = io::Error::from(io::ErrorKind::StorageFull);
        Err(error).context("could not write the file")
    }
    async fn finish(self: Box<Self>, _: &str) -> Result<String> {
        unreachable!("no byte arrived")
    }
    async fn abort(self: Box<Self>) {}
}

async fn put(site: &Site) -> Result<reqwest::Response> {
    let reserved = answer(site.reserve().send().await?, 201).await?;
    let id = reserved["reservationId"].as_str().context("id")?;
    let upload = site.ask(Method::PUT, &format!("/reservations/{id}"));
    Ok(upload.body("note").send().await?)
}

#[tokio::test]
async fn each_failure_of_the_storage_is_in_the_log_with_its_cause() -> Result<()> {
    let root = tempfile::tempdir()?;
    let folder = root.path().to_owned();
    let site = Site::with(AuthorizationPolicy::Open, |routes| {
        let reactor = routes.host.reactor.clone();
        routes.service = Service::filesystem(reactor, folder).unwrap();
    })
    .await?;
    let (lost, of_lost) = site.store("lost").await?;
    let (cut, of_cut) = site.store("shorter").await?;
    let file = async |hash: &str| -> Result<PathBuf> {
        let header = site.service.stat(hash).await?;
        let path = site.service.path_of(&header).await?.context("no path")?;
        Ok(root.path().join(path))
    };
    fs::remove_file(file(&lost).await?)?;
    fs::write(file(&cut).await?, "short")?;

    let get = async |hash: &str, document: &str| {
        let path = format!("/{hash}?documentId={document}");
        let file = site.ask(Method::GET, &path).send().await?;
        answer(file, 500).await
    };
    let log = Log::of(tracing::Level::ERROR);
    let _guard = tracing::subscriber::set_default(log.clone());
    let refused = get(&lost, &of_lost).await?;
    assert_eq!(refused["error"], "Internal error");
    let text = log.take();
    assert!(
        text.contains(&lost) && text.contains("not in the storage"),
        "{text}"
    );
    // A client that tries again and again does not fill the log, and it does not
    // hide another failure.
    for _ in 0..30 {
        get(&lost, &of_lost).await?;
    }
    let lines = log.take().matches("not in the storage").count();
    assert!((1..30).contains(&lines), "{lines} lines");
    get(&cut, &of_cut).await?;
    let text = log.take();
    assert!(text.contains(&cut) && text.contains("5 bytes"), "{text}");

    // No upload can write there, whoever runs the test.
    fs::remove_dir_all(root.path().join("staging"))?;
    fs::write(root.path().join("staging"), "a file")?;
    answer(put(&site).await?, 500).await?;
    let text = log.take();
    assert!(text.contains("staging") && text.contains("PUT"), "{text}");

    Ok(())
}

#[tokio::test]
async fn a_full_disk_has_a_status_of_its_own() -> Result<()> {
    let site = Site::with(AuthorizationPolicy::Open, |routes| {
        routes.service = Service::over(routes.host.reactor.clone(), Arc::new(Full));
    })
    .await?;
    let log = Log::of(tracing::Level::ERROR);
    let _guard = tracing::subscriber::set_default(log.clone());
    let refused = answer(put(&site).await?, 507).await?;
    assert_eq!(refused["error"], "The server has no space left for files");
    let text = log.take();
    assert!(text.contains("could not write the file"), "{text}");
    Ok(())
}

/// A disk that reads only the first half of a file.
struct Half;
#[async_trait::async_trait]
impl Blobs for Half {
    async fn begin(&self, _: Option<u64>) -> Result<Box<dyn Writer>> {
        Ok(Box::new(Half))
    }
    async fn open(&self, _: &str, _: Option<Range<u64>>) -> Result<Option<Opened>> {
        let blocks = [Ok("no".into()), Err(anyhow::anyhow!("a bad sector"))];
        Ok(Some(Opened::new(4, futures::stream::iter(blocks))))
    }
    async fn size(&self, _: &str) -> Result<Option<u64>> {
        Ok(Some(4))
    }
    async fn delete(&self, _: &str) -> Result<()> {
        Ok(())
    }
}
#[async_trait::async_trait]
impl Writer for Half {
    async fn append(&mut self, _: bytes::Bytes) -> Result<()> {
        Ok(())
    }
    async fn finish(self: Box<Self>, hash: &str) -> Result<String> {
        Ok(hash.to_owned())
    }
    async fn abort(self: Box<Self>) {}
}

#[tokio::test]
async fn a_download_that_breaks_off_is_in_the_log() -> Result<()> {
    let site = Site::with(AuthorizationPolicy::Open, |routes| {
        routes.service = Service::over(routes.host.reactor.clone(), Arc::new(Half));
    })
    .await?;
    let (hash, document) = site.store("note").await?;
    let log = Log::of(tracing::Level::ERROR);
    let _guard = tracing::subscriber::set_default(log.clone());
    let path = format!("/{hash}?documentId={document}");
    let file = site.ask(Method::GET, &path).send().await;
    // The client can see the end before it sees the status.
    if let Ok(file) = file {
        assert_eq!(file.status(), 200);
        assert!(file.bytes().await.is_err());
    }
    let text = log.take();
    assert!(text.contains("a bad sector"), "{text}");
    Ok(())
}

/// The client goes away after two bytes, which no client can wait for.
async fn stop(request: Request) -> Request {
    let (head, _) = request.into_parts();
    let gone = io::Error::from(io::ErrorKind::ConnectionReset);
    let bytes = [Ok(bytes::Bytes::from("no")), Err(gone)];
    Request::from_parts(head, Body::from_stream(futures::stream::iter(bytes)))
}
#[tokio::test]
async fn an_upload_that_its_client_stops_is_no_failure_of_the_storage() -> Result<()> {
    let site = Site::with(AuthorizationPolicy::Open, |_| {}).await?;
    let reserved = answer(site.reserve().send().await?, 201).await?;
    let id = reserved["reservationId"].as_str().context("id")?;
    let stopped = router(site.routes().clone()).layer(map_request(stop));
    let server = serve_router(stopped, "127.0.0.1:0".parse()?).await?;
    let log = Log::of(tracing::Level::ERROR);
    let _guard = tracing::subscriber::set_default(log.clone());
    let url = format!("http://{}/attachments/reservations/{id}", server.address);
    let upload = reqwest::Client::new().put(url).body("note").send().await?;
    let refused = answer(upload, 400).await?;
    assert_eq!(refused["error"], "The file did not arrive completely");
    let text = log.take();
    assert!(text.is_empty(), "{text}");
    Ok(())
}
