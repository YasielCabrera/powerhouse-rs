use anyhow::Result;
use bytes::Bytes;
use ph_api::{Host, serve_router};
use ph_attachments::*;
use ph_examples::files;
use ph_identity::{AppKey, Claims};
use ph_sdk::{Action, Client, Reactor, Registry, Subject};
use serde_json::json;
use std::time::{SystemTime, UNIX_EPOCH};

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
    source.undo(&doc.key(), "global").await?;
    assert_eq!(reqwest::get(signed).await?.status(), 404);
    assert!(remote.pull(&cache, &user, id, &hash).await.is_err());
    source.redo(&doc.key(), "global").await?;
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
