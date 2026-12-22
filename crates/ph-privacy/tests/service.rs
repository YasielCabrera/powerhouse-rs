use anyhow::Result;
use ph_api::{ApiBuilder, Host, Identity};
use ph_identity::{AppKey, Authorization, AuthorizationPolicy, Claims, Credentials};
use ph_privacy::{ItemStatus, Options, Privacy, RequestStatus, Secret};
use ph_sdk::{Client, Propagation, Reactor};
use std::{
    path::Path,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};
const ADMIN: &str = "0x000000000000000000000000000000000000aaaa";
fn key() -> Secret {
    Secret::new([b's'; 32]).unwrap()
}
fn host(r: Reactor) -> Host {
    Host::new(
        r,
        Authorization::new(
            AuthorizationPolicy::DocumentPermissions,
            [ADMIN.to_owned()],
            true,
        ),
        Credentials::default(),
    )
}
async fn open(path: &Path) -> Result<Host> {
    let store = ph_store_sqlite::SqliteStore::open(path).await?;
    let host = host(
        Reactor::builder(ph_examples::registry()?)
            .store(Arc::new(store))
            .build()?,
    );
    host.recover().await?;
    Ok(host)
}
fn user(host: &Host, address: &str) -> Result<Identity> {
    let app = AppKey::generate();
    let claims = Claims {
        address: address.into(),
        app_key: app.did().into(),
        chain_id: 1,
        network_id: "eip155".into(),
        expires_at: None,
    };
    host.credentials.grant(&claims, None)?;
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
    let token = app.bearer(address, "eip155", 1, now, 120, None)?;
    host.authenticate(Some(&token))
}
#[test]
fn keyed_lookup_matches_the_node_vector() -> Result<()> {
    assert!(Secret::new([1; 31]).is_err());
    assert_eq!(
        key().subject_hash("0xABC"),
        "46b876f72b5af7e3102cafab473e20d81b1dbe01541376602b0e399894ecb22e"
    );
    let app = AppKey::generate();
    assert_eq!(
        ph_privacy::header_did(&app.public_jwk()).as_deref(),
        Some(app.did())
    );
    Ok(())
}
#[tokio::test]
async fn open_policy_refused_and_disclosure_rechecks_admin_status() -> Result<()> {
    let r = Reactor::memory(ph_examples::registry()?)?;
    assert!(Privacy::new(Host::open(r.clone()), key(), Options::default()).is_err());
    let host = host(r.clone());
    let doc = Client::new(r.clone())
        .create_named(ph_examples::SPRINT, "real")
        .await?;
    let id = doc.header.id;
    host.edit_permissions(|p| p.set_owner(&id, ADMIN)).await?;
    let privacy = Privacy::new(host.clone(), key(), Options::default())?;
    let api = ApiBuilder::new(host.clone())
        .graph(privacy.clone())?
        .build()?;
    let query = format!(
        r#"{{disclose(identifier:"{ADMIN}"){{permissions{{column documentId}} subjectHash notCovered}}}}"#
    );
    for identity in [
        Identity::default(),
        user(&host, "0x000000000000000000000000000000000000bbbb")?,
    ] {
        let res = api.execute("privacy", identity, query.clone()).await?;
        assert_eq!(res.errors.len(), 1);
        let fields = res.errors[0].extensions.as_ref().unwrap();
        assert_eq!(fields.get("code"), Some(&"FORBIDDEN".into()));
    }
    let response = api.execute("", user(&host, ADMIN)?, query).await?;
    assert!(response.errors.is_empty(), "{:?}", response.errors);
    let data = response.data.into_json()?;
    assert_eq!(data["disclose"]["permissions"][0]["documentId"], id);
    assert_eq!(data["disclose"]["subjectHash"], key().subject_hash(ADMIN));
    let app = privacy.disclose(r.identity().did()).await?;
    let docs = app["documents"].as_array().unwrap();
    assert!(
        docs.iter()
            .any(|d| d["documentId"] == id && d["role"] == "app-key" && d["lastOrdinal"] == 2)
    );
    assert!(
        docs.iter()
            .any(|d| d["documentId"] == id && d["role"] == "header-key")
    );
    let rotated = Privacy::new(host, Secret::new([2; 32])?, Options::default())?;
    assert!(rotated.disclose(ADMIN).await.is_err());
    rotated.rebuild_index().await?;
    assert_eq!(
        rotated.disclose(r.identity().did()).await?["documents"],
        app["documents"]
    );
    Ok(())
}
#[tokio::test]
async fn recover_after_every_stage_erase_members_first_and_redact_audit() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("store.db");
    let (parent, child, request, signer) = {
        let host = open(&path).await?;
        let c = Client::new(host.reactor.clone());
        let drive = c.create_named(ph_examples::DRIVE, "A").await?;
        let file = c
            .drive(&drive.key())
            .create(ph_examples::SPRINT, "B", None)
            .await?;
        let service = Privacy::new(host.clone(), key(), Options::default())?;
        let id = drive.header.id.clone();
        host.edit_permissions(|p| p.set_owner(&id, ADMIN)).await?;
        assert!(
            service
                .request(vec![id.clone()], ADMIN, None, vec![])
                .await
                .is_err()
        );
        let signer = host.reactor.identity().did().to_owned();
        assert!(
            !service.disclose(&signer).await?["documents"]
                .as_array()
                .unwrap()
                .is_empty()
        );
        c.delete(&drive.key(), Propagation::CascadeFiles).await?;
        let plan = service.plan(vec![id.clone()]).await?;
        assert_eq!(plan.items.len(), 2);
        assert_eq!(plan.items[0].document_id, file.header.id);
        assert_eq!(plan.items[0].expanded_from.as_deref(), Some(id.as_str()));
        let r = service
            .request(vec![id.clone()], ADMIN, None, vec![])
            .await?;
        assert!(r.requested_by.starts_with("hmac:"));
        service.tick().await?;
        let status = service.status(&r.request_id).await?;
        assert_eq!(status.items[0].status, ItemStatus::Purging);
        (id, file.header.id, r.request_id, signer)
    };
    for _ in 0..7 {
        let host = open(&path).await?;
        let service = Privacy::new(host.clone(), key(), Options::default())?;
        service.tick().await?;
        if host.reactor.store().is_purged(&parent).await? {
            assert!(host.reactor.store().is_purged(&child).await?);
        }
    }
    let host = open(&path).await?;
    let service = Privacy::new(host.clone(), key(), Options::default())?;
    let r = service.status(&request).await?;
    assert_eq!(r.status, RequestStatus::Complete, "{r:?}");
    assert!(r.items[0].marker_ordinal.unwrap() < r.items[1].marker_ordinal.unwrap());
    assert!(
        service.disclose(&signer).await?["documents"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    assert!(host.authorization()?.permissions(&parent).is_none());
    let events = service.audit(&request).await?;
    assert!(events.iter().any(|e| e["event"] == "complete"));
    assert!(!serde_json::to_string(&events)?.contains(ADMIN));
    assert_eq!(service.tick().await?, 0);
    assert_eq!(events, service.audit(&request).await?);
    Ok(())
}

#[tokio::test]
async fn detached_live_members_and_surviving_drive_remain_outside_the_plan() -> Result<()> {
    let h = host(Reactor::memory(ph_examples::registry()?)?);
    let service = Privacy::new(h.clone(), key(), Options::default())?;
    let c = Client::new(h.reactor.clone());
    let parent = c.create_named(ph_examples::DRIVE, "old").await?;
    let remaining = c.create_named(ph_examples::DRIVE, "survivor").await?;
    let shared = c
        .drive(&parent.key())
        .create(ph_examples::SPRINT, "shared", None)
        .await?;
    let detached = c
        .drive(&parent.key())
        .create(ph_examples::SPRINT, "detached", None)
        .await?;
    c.drive(&remaining.key()).add(&shared, None).await?;
    c.delete(&parent.key(), Propagation::Orphan).await?;
    let plan = service.plan(vec![parent.header.id.clone()]).await?;
    assert_eq!(plan.items.len(), 1);
    h.reactor.purge(&parent.header.id).await?;
    for key in [remaining.key(), shared.key(), detached.key()] {
        assert!(c.read().get(&key).await?.is_some());
    }
    Ok(())
}

#[tokio::test]
async fn retain_permissions_until_the_peer_has_seen_and_acknowledged_the_marker() -> Result<()> {
    let h = host(Reactor::memory(ph_examples::registry()?)?);
    let service = Privacy::new(h.clone(), key(), Options::default())?;
    let c = Client::new(h.reactor.clone());
    let doc = c.create_named(ph_examples::DRIVE, "shared").await?;
    let id = &doc.header.id;
    h.edit_permissions(|p| p.set_owner(id, ADMIN)).await?;
    let upstream = h.sync.peer(ph_sdk::Subject {
        address: Some(ADMIN.to_owned()),
        key: None,
    });
    let peer = ph_sync::SyncManager::new(Reactor::memory(ph_examples::registry()?)?)
        .with_purge_authorities([h.reactor.identity().did().into()])?;
    let remote = ph_sync::Remote::drive("privacy-watcher", id);
    let time = std::time::Duration::from_secs(5);
    peer.sync(&remote, &upstream, time).await?;
    c.delete(&doc.key(), Propagation::Orphan).await?;
    let request = service
        .request(vec![id.clone()], ADMIN, None, vec![])
        .await?;
    service.tick().await?;
    assert_eq!(
        service.status(&request.request_id).await?.items[0].status,
        ItemStatus::Waiting
    );
    peer.sync(&remote, &upstream, time).await?;
    for _ in 0..3 {
        service.tick().await?;
    }
    assert_eq!(
        service.status(&request.request_id).await?.items[0].status,
        ItemStatus::Purged
    );
    assert!(h.authorization()?.permissions(id).is_some());
    peer.sync(&remote, &upstream, time).await?;
    assert!(peer.reactor().store().is_purged(id).await?);
    service.tick().await?;
    assert_eq!(
        service.status(&request.request_id).await?.status,
        RequestStatus::Complete
    );
    assert!(h.authorization()?.permissions(id).is_none());
    assert!(h.sync.channels().await?.is_empty());
    Ok(())
}
