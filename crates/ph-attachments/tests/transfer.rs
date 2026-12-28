use crate::store::TestStore;
use anyhow::Result;
use axum::{
    Json, Router,
    body::Body,
    extract::Path,
    http::StatusCode,
    routing::{get, post, put},
};
use bytes::Bytes;
use futures::{StreamExt, stream};
use ph_api::{Host, serve_router};
use ph_attachments::*;
use ph_examples::files;
use ph_identity::{AppKey, Claims};
use ph_sdk::{Action, Client, Propagation, Reactor, Registry, Subject};
use serde_json::json;
use std::{
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::sync::Notify;

fn app() -> Result<Client> {
    let mut models = Registry::new();
    models.register(files::model()?)?;
    Ok(Client::new(Reactor::memory(models)?))
}

#[tokio::test]
async fn reservation_ownership_limits_and_integrity() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let reactor = app()?.reactor().clone();
    let mut service = Service::filesystem(reactor.clone(), dir.path())?;
    service.max_bytes = 5;
    let user = Subject {
        address: None,
        key: Some("a".into()),
    };
    let other = Subject::default();
    let first = Options::new("note.txt", "text/plain").hash_first(&hash(b"hello"), 5);
    let id = service.reserve(&user, first.clone()).await?.reservation_id;
    assert!(service.cancel(&other, &id).await.is_err());
    assert!(
        service
            .put(&other, &id, Bytes::from_static(b"hello"))
            .await
            .is_err()
    );
    for (data, error) in [
        ("longer", "too large"),
        ("a", "size mismatch"),
        ("other", "hash mismatch"),
    ] {
        let e = service
            .put(&user, &id, Bytes::from_static(data.as_bytes()))
            .await
            .unwrap_err();
        assert!(e.to_string().contains(error), "{e}");
    }
    let finished = service
        .put(&user, &id, Bytes::from_static(b"hello"))
        .await?;
    assert!(service.reserve(&user, first).await.is_err());
    drop(service);
    let mut restored = Service::filesystem(reactor, dir.path())?;
    assert_eq!(
        restored
            .get(&finished.hash)
            .await?
            .1
            .bytes()
            .await?
            .as_ref(),
        b"hello"
    );
    restored.ttl_seconds = 0;
    let other = restored
        .reserve(&user, Options::new("note", "text/plain"))
        .await?;
    assert!(
        restored
            .reservation(&user, &other.reservation_id)
            .await
            .is_err()
    );
    assert_eq!(restored.sweep().await?, 1);
    assert_eq!(restored.sweep().await?, 0);
    Ok(())
}
#[tokio::test]
async fn streamed_replication_eviction_and_revocation() -> Result<()> {
    let source = app()?;
    let doc = source.create_named(files::ID, "Assets").await?;
    let id = &doc.header.id;
    let host = Host::open(source.reactor().clone());
    let key = AppKey::generate();
    let claims = Claims {
        address: "0x0000000000000000000000000000000000000001".into(),
        app_key: key.did().into(),
        chain_id: 1,
        network_id: "eip155".into(),
        expires_at: None,
    };
    host.credentials.grant(&claims, None)?;
    let user = claims.subject();
    let token = key.bearer(
        &claims.address,
        "eip155",
        1,
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64,
        60,
        None,
    )?;
    let store = Service::memory(source.reactor().clone());
    let server = serve_router(
        router(Routes::new(host.clone(), store.clone()).signed(DownloadSigner::ephemeral(), None)?),
        "127.0.0.1:0".parse()?,
    )
    .await?;
    let origin = format!("http://{}", server.address);
    let remote = Remote::new(&origin)?.authorization(move || Ok(token.clone()));
    let dir = tempfile::tempdir()?;
    let local = Service::filesystem(app()?.reactor().clone(), dir.path())?;
    let data = Bytes::from(vec![88u8; 10_000_000]);
    let hash = hash(&data);
    let opts =
        Options::new("🦀.bin", "application/octet-stream").hash_first(&hash, data.len() as u64);
    let reservation = local.reserve(&user, opts.clone()).await?;
    let _ = local
        .put(&user, &reservation.reservation_id, data.clone())
        .await?;
    let reservation = store.reserve(&user, opts).await?;
    let reference = reference(&hash)?;
    source
        .apply(
            &doc.key(),
            Action::new("ADD_FILE", json!({"name":"Data","attachment":reference})),
        )
        .await?;
    let cache = Service::memory(app()?.reactor().clone());
    assert!(matches!(
        remote.pull(&cache, &user, id, &hash).await?,
        Fetch::Pending { .. }
    ));
    store.cancel(&user, &reservation.reservation_id).await?;
    assert_eq!(remote.push(&local, &hash).await?, reference);
    assert_eq!(remote.push(&local, &hash).await?, reference);
    for _ in 0..2 {
        let Fetch::Stored(header) = remote.pull(&cache, &user, id, &hash).await? else {
            panic!("missing object")
        };
        assert_eq!(header.source, "sync");
        assert_eq!(
            header.created_at_utc,
            store.stat(&hash).await?.created_at_utc
        );
        assert!(matches!(
            remote.pull(&cache, &user, id, &hash).await?,
            Fetch::Cached(_)
        ));
        assert_eq!(cache.get(&hash).await?.1.bytes().await?, data);
        cache.evict(&hash).await?;
    }
    let target: serde_json::Value = reqwest::get(format!(
        "{origin}/attachments/{hash}/download-target?documentId={id}"
    ))
    .await?
    .error_for_status()?
    .json()
    .await?;
    let signed = target["url"].as_str().unwrap();
    assert_eq!(reqwest::get(signed).await?.status(), 200);
    // Behind a trusted proxy the link names the address of the client.
    for (trusted, expected) in [
        (true, "https://docs.example.org/team/hub"),
        (false, "http://127.0.0.1"),
    ] {
        let mut host = host.clone();
        host.prefix = "/hub".into();
        host.trust = ph_api::Trust::default().forwarded_headers(trusted);
        let routes = Routes::new(host, store.clone()).signed(DownloadSigner::ephemeral(), None)?;
        let server = serve_router(router(routes), "127.0.0.1:0".parse()?).await?;
        let target: serde_json::Value = reqwest::Client::new()
            .get(format!(
                "http://{}/attachments/{hash}/download-target?documentId={id}",
                server.address
            ))
            .header("x-forwarded-proto", "https")
            .header("x-forwarded-host", "docs.example.org")
            .header("x-forwarded-prefix", "/team")
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        let link = target["url"].as_str().unwrap();
        assert!(link.starts_with(expected), "{link}");
        assert!(
            link.contains(&format!("/hub/attachments/{hash}?")),
            "{link}"
        );
        server.stop().await?;
    }
    // The operation stays in the history, which everybody here can read.
    source.undo(&doc.key(), "global").await?;
    assert_eq!(reqwest::get(signed).await?.status(), 200);
    let again = remote.pull(&cache, &user, id, &hash).await?;
    assert!(matches!(again, Fetch::Stored(_)));
    host.credentials.revoke(&claims)?;
    assert!(remote.push(&local, &hash).await.is_err());
    assert_eq!(
        reqwest::get(format!(
            "{origin}/attachments/{hash}?documentId={id}&documentId={id}"
        ))
        .await?
        .status(),
        404
    );
    server.stop().await
}

/// The store and the server have their own clocks, which go on together here.
#[tokio::test(start_paused = true)]
async fn an_upload_that_moves_keeps_its_reservation() -> Result<()> {
    let store = Arc::new(TestStore::default());
    let reactor = Reactor::builder(Registry::new())
        .store(store.clone())
        .build()?;
    let mut service = Service::memory(reactor);
    service.ttl_seconds = 5;
    let user = Subject::default();
    let options = Options::new("slow.txt", "text/plain");
    let id = service.reserve(&user, options).await?.reservation_id;
    let blocks = stream::iter(0..14).then(|_| async {
        tokio::time::sleep(Duration::from_secs(1)).await;
        store.pass_seconds(1);
        service.sweep().await?;
        anyhow::Ok(Bytes::from_static(b"block"))
    });
    let upload = service.upload(&user, &id, blocks).await?;
    assert_eq!(upload.header.size_bytes, 70);
    assert!(service.reservation(&user, &id).await.is_err());
    Ok(())
}

#[tokio::test]
async fn a_peer_transfer_ends_when_it_stalls_and_not_when_it_is_slow() -> Result<()> {
    const BLOCK: &[u8] = b"block";
    let blocks = |count: usize| {
        stream::iter(0..count).then(|_| async {
            tokio::time::sleep(Duration::from_millis(300)).await;
            Ok::<_, std::io::Error>(BLOCK)
        })
    };
    let slow = hash(&BLOCK.repeat(8));
    let stuck = hash(b"stuck");
    let answer = {
        let slow = slow.clone();
        move |Path(hash): Path<String>| async move {
            let metadata = json!({"fileName":"a","mimeType":"text/plain","sizeBytes":40,
                "createdAtUtc":"2026-01-01T00:00:00.000Z"});
            let body = match hash == slow {
                true => Body::from_stream(blocks(8)),
                false => Body::from_stream(blocks(1).chain(stream::pending())),
            };
            ([("attachment-metadata", metadata.to_string())], body)
        }
    };
    let cancelled = Arc::new(Notify::new());
    let cancel = cancelled.clone();
    let reserve = |Json(options): Json<Options>| async move {
        let reference = reference(&options.client_hash.unwrap()).unwrap();
        let answer = json!({"reservationId":"one","ref":reference});
        (StatusCode::CREATED, Json(answer))
    };
    let routes = Router::new()
        .route("/attachments/{hash}", get(answer))
        .route("/attachments/reservations", post(reserve))
        .route(
            "/attachments/reservations/{id}",
            put(std::future::pending::<()>).delete(async move || cancel.notify_one()),
        );
    let server = serve_router(routes, "127.0.0.1:0".parse()?).await?;
    let limit = Duration::from_secs(2);
    let remote = Remote::new(&format!("http://{}", server.address))?.stall_limit(limit);
    let cache = Service::memory(app()?.reactor().clone());
    let source = Service::memory(app()?.reactor().clone());
    let user = Subject::default();
    let options = Options::new("a", "text/plain");
    let id = source.reserve(&user, options).await?.reservation_id;
    let held = source.put(&user, &id, BLOCK.repeat(8).into()).await?.hash;
    let started = Instant::now();
    let slow = async {
        let stored = remote.pull(&cache, &user, "document", &slow).await;
        (stored, started.elapsed())
    };
    let stuck = remote.pull(&cache, &user, "document", &stuck);
    // The peer never answers this upload. It gets its reservation back.
    let unanswered = remote.push(&source, &held);
    let ((stored, time), stuck, unanswered) = tokio::join!(slow, stuck, unanswered);
    assert!(matches!(stored?, Fetch::Stored(_)));
    assert!(time > limit);
    assert!(stuck.unwrap_err().to_string().contains("stalled"));
    let error = unanswered.unwrap_err();
    assert!(error.to_string().contains("stalled"), "{error:#}");
    tokio::time::timeout(limit, cancelled.notified()).await?;
    Ok(())
}

/// The document goes while its file is on the way.
#[tokio::test]
async fn a_download_for_a_document_that_is_erased_meanwhile_leaves_no_file() -> Result<()> {
    for follows in [true, false] {
        let client = app()?;
        let key = client.create_named(files::ID, "Gone").await?.key();
        let cache = Service::memory(client.reactor().clone());
        if follows {
            cache.follow_erasures();
        }
        let digest = hash(b"content");
        let input = json!({"name":"Note","attachment":reference(&digest)?});
        client.apply(&key, Action::new("ADD_FILE", input)).await?;
        let (asked, erased) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        let signals = (asked.clone(), erased.clone());
        let answer = move || {
            let (asked, erased) = signals.clone();
            async move {
                let metadata = json!({"fileName":"a","mimeType":"text/plain","sizeBytes":7,
                    "createdAtUtc":"2026-01-01T00:00:00.000Z"});
                let body = stream::once(async move {
                    asked.notify_one();
                    erased.notified().await;
                    Ok::<_, std::io::Error>("content")
                });
                let headers = [("attachment-metadata", metadata.to_string())];
                (headers, Body::from_stream(body))
            }
        };
        let routes = Router::new().route("/attachments/{hash}", get(answer));
        let server = serve_router(routes, "127.0.0.1:0".parse()?).await?;
        let remote = Remote::new(&format!("http://{}", server.address))?;
        let user = Subject::default();
        let pull = remote.pull(&cache, &user, &key.document_id, &digest);
        let erase = async {
            asked.notified().await;
            client.delete(&key, Propagation::Orphan).await?;
            client.reactor().purge(&key.document_id).await?;
            // Nothing is here to remove yet.
            assert_eq!(cache.remove_unused().await?, Some(0));
            erased.notify_one();
            anyhow::Ok(())
        };
        let (stored, ended) = tokio::join!(pull, erase);
        ended?;
        assert!(matches!(stored?, Fetch::Stored(_)));
        assert_eq!(cache.remove_unused().await?, Some(usize::from(follows)));
        assert_eq!(cache.stat(&digest).await.is_ok(), !follows);
    }
    Ok(())
}

#[tokio::test]
async fn a_large_file_comes_from_the_bucket_or_else_through_the_server() -> Result<()> {
    let good = Bytes::from(vec![1; 5_000_000]);
    let lost = Bytes::from(vec![2; 5_000_000]);
    let (from_bucket, broken) = (hash(&good), hash(&lost));
    // The bucket has other bytes for the second file.
    let file = good.clone();
    let bucket = Router::new().route("/{hash}", get(async move || file));
    let bucket = serve_router(bucket, "127.0.0.1:0".parse()?).await?;
    let place = format!("http://{}", bucket.address);
    let target = async move |Path(hash): Path<String>| {
        Json(json!({"method":"GET","url":format!("{place}/{hash}")}))
    };
    // The first file never comes through the server.
    let through = broken.clone();
    let answer = async move |Path(hash): Path<String>| {
        let metadata = json!({"fileName":"a","mimeType":"text/plain","sizeBytes":5_000_000,
            "createdAtUtc":"2026-01-01T00:00:00.000Z"});
        let body = match hash == through {
            true => Body::from(lost),
            false => Body::from_stream(stream::pending::<std::io::Result<Bytes>>()),
        };
        ([("attachment-metadata", metadata.to_string())], body)
    };
    let routes = Router::new()
        .route("/attachments/{hash}", get(answer))
        .route("/attachments/{hash}/download-target", get(target));
    let server = serve_router(routes, "127.0.0.1:0".parse()?).await?;
    let remote = Remote::new(&format!("http://{}", server.address))?;
    let cache = Service::memory(app()?.reactor().clone());
    for hash in [from_bucket, broken] {
        let user = Subject::default();
        let stored = remote.pull(&cache, &user, "document", &hash).await?;
        assert!(matches!(stored, Fetch::Stored(_)), "{stored:?}");
        assert_eq!(cache.stat(&hash).await?.size_bytes, 5_000_000);
    }
    Ok(())
}
