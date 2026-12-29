use anyhow::Result;
use ph_api::{ApiBuilder, Host, Identity};
use ph_identity::{
    AppKey, Authorization, AuthorizationPolicy, Claims, Credentials, PermissionLevel,
};
use ph_privacy::{ItemStatus, Options, Privacy, RequestStatus, Secret};
use ph_sdk::{Client, Propagation, Reactor, Relationship, Subject};
use ph_store::Store;
use ph_sync::{LocalChannel, Remote, SyncManager};
use serde_json::json;
use std::{
    path::Path,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
const ADMIN: &str = "0x000000000000000000000000000000000000aaaa";
const OWNER: &str = "0x000000000000000000000000000000000000bbbb";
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
/// Each table of the report as TypeScript fills it, for one person at a time.
#[tokio::test]
async fn a_disclosure_names_channels_and_permission_rows_as_typescript_does() -> Result<()> {
    const GIVER: &str = "0x000000000000000000000000000000000000bbbb";
    const TAKER: &str = "0x000000000000000000000000000000000000cccc";
    let host = host(Reactor::memory(ph_examples::registry()?)?);
    let service = Privacy::new(host.clone(), key(), Options::default())?;
    let drive = Client::new(host.reactor.clone())
        .create_named(ph_examples::DRIVE, "Hub")
        .await?
        .header
        .id;
    let at = "2026-01-01T00:00:00.000Z";
    host.edit_permissions(|p| {
        p.set_owner(&drive, ADMIN);
        p.grant_by(&drive, TAKER, PermissionLevel::Write, GIVER, at);
        p.grant_operation_by(&drive, "SET_GOAL", TAKER, GIVER, at);
    })
    .await?;

    let other = Reactor::memory(ph_examples::registry()?)?;
    let app = other.identity().did().to_owned();
    let peer = SyncManager::new(other);
    let remote = Remote::drive("polling-channel", &drive);
    let caller = Subject {
        address: Some(TAKER.into()),
        ..Default::default()
    };
    let before = chrono::Utc::now().timestamp_millis();
    host.edit_permissions(|p| p.grant_by(&drive, TAKER, PermissionLevel::Admin, GIVER, at))
        .await?;
    peer.sync(&remote, &host.sync.peer(caller), Duration::from_secs(10))
        .await?;

    let taker = service.disclose(TAKER).await?;
    assert_eq!(
        taker["boundSyncRemotes"],
        json!([{"name":remote.name,"collectionId":remote.collection_id,"channelType":"polling"}])
    );
    let row = |table: &str, column: &str, detail: &str| json!({"table":table,"column":column,"documentId":drive,"detail":detail});
    assert_eq!(
        taker["permissions"],
        json!([
            row(
                "DocumentPermission",
                "userAddress",
                r#"{"permission":"ADMIN"}"#
            ),
            row(
                "OperationUserPermission",
                "userAddress",
                r#"{"operationType":"SET_GOAL"}"#
            ),
        ])
    );
    assert!(!taker.to_string().contains(GIVER));
    let giver = service
        .disclose(&GIVER.to_uppercase().replace("0X", "0x"))
        .await?;
    assert_eq!(
        giver["permissions"],
        json!([
            row(
                "DocumentPermission",
                "grantedBy",
                r#"{"permission":"ADMIN"}"#
            ),
            row(
                "OperationUserPermission",
                "grantedBy",
                r#"{"operationType":"SET_GOAL"}"#
            ),
        ])
    );
    assert!(!giver.to_string().contains(TAKER));
    assert_eq!(giver["notCovered"].as_array().unwrap().len(), 8);
    assert_eq!(
        service.disclose(ADMIN).await?["permissions"],
        json!([{"table":"DocumentProtection","column":"ownerAddress","documentId":drive,"detail":null}])
    );

    let heard = service.disclose(&app).await?;
    assert_eq!(heard["peerManifests"][0]["remoteName"], remote.name);
    let at = heard["peerManifests"][0]["heardAtUtcMs"].as_i64().unwrap();
    assert!((before..=chrono::Utc::now().timestamp_millis()).contains(&at));
    Ok(())
}

#[tokio::test]
async fn a_disclosure_tells_local_and_remote_channels_apart() -> Result<()> {
    let reactor = Reactor::memory(ph_examples::registry()?)?;
    let person = reactor.identity().user().address.clone();
    let host = host(reactor);
    let service = Privacy::new(host.clone(), key(), Options::default())?;
    let far = Remote::drive("b-far", "drive");
    let near = Remote::drive("a-near", "drive");
    host.sync.register(&far, None).await?;
    LocalChannel::open(&host.sync, &near, "other-tab", "link").await?;
    let report = service.disclose(&person).await?;
    let mut expected = [(near.name, "local"), (far.name, "gql")];
    expected.sort();
    let found: Vec<_> = report["boundSyncRemotes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| {
            (
                r["name"].as_str().unwrap(),
                r["channelType"].as_str().unwrap(),
            )
        })
        .collect();
    assert_eq!(found, expected.each_ref().map(|(n, t)| (n.as_str(), *t)));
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

/// It takes no operation, so nobody can delete it first.
#[tokio::test]
async fn an_administrator_can_erase_a_closed_group() -> Result<()> {
    let mut registry = ph_examples::registry()?;
    registry.register(ph_sdk::system_models::group()?)?;
    let h = host(Reactor::memory(registry)?);
    let service = Privacy::new(h.clone(), key(), Options::default())?;
    let c = Client::new(h.reactor.clone());
    let group = c.create_named(ph_sdk::system_models::GROUP, "Team").await?;
    let id = &group.header.id;
    let ask = async || service.request(vec![id.clone()], ADMIN, None, vec![]).await;
    assert!(ask().await.is_err());
    // A record of an earlier version, whose replay did not succeed.
    let mut batch = ph_store::Commit::default();
    let members = json!({"generation":0,"changes":0,"latest":null});
    batch.put("reactor.group-members", id, members);
    h.reactor.store().commit(batch).await?;
    let request = ask().await?;
    for _ in 0..3 {
        service.tick().await?;
    }
    let state = service.status(&request.request_id).await?;
    assert_eq!(state.items[0].status, ItemStatus::Erased);
    assert!(h.reactor.store().is_purged(id).await?);
    Ok(())
}

/// The permissions have addresses of people. They go with the document, on
/// this server and on the one that follows it, and the marker still arrives.
#[tokio::test]
async fn an_erasure_removes_the_permissions_on_every_server() -> Result<()> {
    for of_a_drive in [true, false] {
        let h = host(Reactor::memory(ph_examples::registry()?)?);
        let service = Privacy::new(h.clone(), key(), Options::default())?;
        let c = Client::new(h.reactor.clone());
        let drive = c.create_named(ph_examples::DRIVE, "shared").await?;
        let doc = if of_a_drive {
            drive.clone()
        } else {
            let doc = c.create_named(ph_examples::SPRINT, "plan").await?;
            c.link(&Relationship::new(&drive.key(), &doc.header.id, "child"))
                .await?;
            doc
        };
        let id = &doc.header.id;
        for id in [&drive.header.id, id] {
            h.edit_permissions(|p| p.set_owner(id, OWNER)).await?;
        }
        let owner = Subject {
            address: Some(OWNER.to_owned()),
            key: None,
        };
        let upstream = h.sync.peer(owner);

        let mut follower = host(Reactor::memory(ph_examples::registry()?)?);
        follower.sync =
            follower
                .sync
                .with_purge_authorities([h.reactor.identity().did().into()])?;
        let remote = Remote::drive("privacy-watcher", &drive.header.id);
        let time = Duration::from_secs(5);
        follower.sync.sync(&remote, &upstream, time).await?;
        follower
            .edit_permissions(|p| p.set_owner(id, OWNER))
            .await?;

        c.delete(&doc.key(), Propagation::Orphan).await?;
        let request = service
            .request(vec![id.clone()], ADMIN, None, vec![])
            .await?;
        service.tick().await?;
        let state = async || anyhow::Ok(service.status(&request.request_id).await?);
        assert_eq!(state().await?.items[0].status, ItemStatus::Waiting);
        assert!(service.erasing().await?.contains(id));
        follower.sync.sync(&remote, &upstream, time).await?;
        for _ in 0..3 {
            service.tick().await?;
        }
        assert_eq!(state().await?.items[0].status, ItemStatus::Purged);
        assert_ne!(state().await?.status, RequestStatus::Complete);
        assert!(service.erasing().await?.contains(id));
        assert!(h.authorization()?.permissions(id).is_none());
        let stored = |h: &Host| {
            let store = h.reactor.store().clone();
            async move { anyhow::Ok(store.get("switchboard.permissions", id).await?.value) }
        };
        assert!(stored(&h).await?.is_none());
        assert!(stored(&follower).await?.is_some());

        follower.sync.sync(&remote, &upstream, time).await?;
        assert!(follower.reactor.store().is_purged(id).await?);
        assert!(follower.authorization()?.permissions(id).is_none());
        assert!(stored(&follower).await?.is_none());
        service.tick().await?;
        assert_eq!(state().await?.status, RequestStatus::Complete);
        assert!(service.erasing().await?.is_empty());
    }
    Ok(())
}

/// Without permissions, the document would look like one for everybody.
#[tokio::test]
async fn a_peer_that_could_not_read_the_document_learns_nothing_of_its_erasure() -> Result<()> {
    let policy = AuthorizationPolicy::DocumentPermissions;
    let auth = Authorization::new(policy, [ADMIN.to_owned()], false);
    let reactor = Reactor::memory(ph_examples::registry()?)?;
    let h = Host::new(reactor, auth, Credentials::default());
    let c = Client::new(h.reactor.clone());
    let drive = c.create_named(ph_examples::DRIVE, "public").await?.key();
    let mut files = vec![];
    for name in ["secret", "public"] {
        let doc = c.create_named(ph_examples::SPRINT, name).await?.key();
        c.link(&Relationship::new(&drive, &doc.document_id, "child"))
            .await?;
        files.push(doc);
    }
    let [secret, public] = [0, 1].map(|n| files[n].document_id.as_str());
    h.edit_permissions(|p| {
        p.set_owner(secret, OWNER);
        p.set_protected(secret, true);
    })
    .await?;
    let guest = SyncManager::new(Reactor::memory(ph_examples::registry()?)?)
        .with_purge_authorities([h.reactor.identity().did().into()])?;
    let remote = Remote::drive("guest", &drive.document_id);
    let hub = h.sync.peer(Subject::default());
    let time = Duration::from_secs(20);
    guest.sync(&remote, &hub, time).await?;
    for file in &files {
        c.delete(file, Propagation::Orphan).await?;
        h.reactor.purge(&file.document_id).await?;
    }
    assert!(h.sync.marker_pending(secret).await?.is_empty());
    assert_eq!(h.sync.marker_pending(public).await?.len(), 1);
    guest.sync(&remote, &hub, time).await?;
    let store = guest.reactor().store();
    assert!(!store.is_purged(secret).await?);
    assert!(store.is_purged(public).await?);
    Ok(())
}

/// An earlier version left them, and did not note who could read the document.
#[tokio::test]
async fn a_start_removes_the_permissions_of_erased_documents_once() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let path = folder.path().join("store.db");
    let store = Arc::new(ph_store_sqlite::SqliteStore::open(&path).await?);
    let open = async || {
        let policy = AuthorizationPolicy::DocumentPermissions;
        let auth = Authorization::new(policy, [ADMIN.to_owned()], false);
        let reactor = Reactor::builder(ph_examples::registry()?);
        let reactor = reactor.store(store.clone()).build()?;
        let host = Host::new(reactor, auth, Credentials::default());
        host.recover().await?;
        anyhow::Ok(host)
    };
    let h = open().await?;
    let c = Client::new(h.reactor.clone());
    let drive = c.create_named(ph_examples::DRIVE, "public").await?.key();
    let mut ids = vec![];
    for name in ["secret", "public", "kept"] {
        let doc = c.create_named(ph_examples::SPRINT, name).await?.key();
        c.link(&Relationship::new(&drive, &doc.document_id, "child"))
            .await?;
        if name != "kept" {
            c.delete(&doc, Propagation::Orphan).await?;
            h.reactor.purge(&doc.document_id).await?;
        }
        ids.push(doc.document_id);
    }
    let [secret, public, kept] = [0, 1, 2].map(|n| ids[n].as_str());
    h.edit_permissions(|p| {
        ids.iter().for_each(|id| p.set_owner(id, OWNER));
        p.set_protected(secret, true);
    })
    .await?;
    let remote = Remote::drive("guest", &drive.document_id);
    let guest = SyncManager::new(Reactor::memory(ph_examples::registry()?)?)
        .with_purge_authorities([h.reactor.identity().did().into()])?;
    let hub = h.sync.peer(Subject::default());
    guest.sync(&remote, &hub, Duration::from_secs(20)).await?;
    drop((c, h, hub));

    let h = open().await?;
    let auth = h.authorization()?;
    for (id, left) in [(secret, false), (public, false), (kept, true)] {
        let stored = store.get("switchboard.permissions", id).await?;
        assert_eq!(stored.value.is_some(), left);
        let owner = auth.permissions(id).and_then(|row| row.owner.as_ref());
        assert_eq!(owner.is_some(), left);
    }
    let marker = async |id| anyhow::Ok(h.reactor.marker(id).await?.expect("a marker"));
    assert!(marker(secret).await?.hidden && !marker(public).await?.hidden);
    let hub = h.sync.peer(Subject::default());
    guest.sync(&remote, &hub, Duration::from_secs(20)).await?;
    assert!(!guest.reactor().store().is_purged(secret).await?);

    let revision = store.get("reactor.purged", secret).await?.revision;
    let note = store.get("switchboard.authorization", "erased").await?;
    assert!(note.value.is_some());
    open().await?;
    let again = store.get("switchboard.authorization", "erased").await?;
    assert_eq!(again.revision, note.revision);
    assert_eq!(
        store.get("reactor.purged", secret).await?.revision,
        revision
    );
    Ok(())
}

fn admin() -> Subject {
    Subject {
        address: Some(ADMIN.to_owned()),
        key: None,
    }
}
async fn entries(service: &Privacy, request: &str, event: &str) -> Result<Vec<serde_json::Value>> {
    let events = service.audit(request).await?.into_iter();
    let events = events.filter(|entry| entry["event"] == event);
    Ok(events.map(|mut entry| entry["detail"].take()).collect())
}

/// Two peers that never come back, and what the record says about them.
#[tokio::test]
async fn the_record_names_the_peers_that_never_confirmed() -> Result<()> {
    for deadline in [None, Some(1)] {
        let h = host(Reactor::memory(ph_examples::registry()?)?);
        let service = |grace| {
            let options = Options {
                marker_grace_ms: grace,
                ..Options::default()
            };
            Privacy::new(h.clone(), key(), options)
        };
        let c = Client::new(h.reactor.clone());
        let doc = c.create_named(ph_examples::DRIVE, "shared").await?;
        let id = &doc.header.id;
        h.edit_permissions(|p| p.set_owner(id, ADMIN)).await?;
        let hub = h.sync.peer(admin());
        // A person chose the names, and one has an identity and a credential.
        let named = format!("of {ADMIN} at http://me:hunter2@home/");
        for (peer, name) in [("a", "laptop"), ("b", &named)] {
            let mut remote = Remote::drive(peer, id);
            remote.name = name.into();
            let peer = SyncManager::new(Reactor::memory(ph_examples::registry()?)?);
            peer.sync(&remote, &hub, Duration::from_secs(20)).await?;
        }
        c.delete(&doc.key(), Propagation::Orphan).await?;
        let hidden = format!("of hmac:{} at http://", key().subject_hash(ADMIN));

        let r = service(60_000)?;
        let request = r.request(vec![id.clone()], ADMIN, deadline, vec![]).await?;
        let request = &request.request_id;
        for _ in 0..4 {
            r.tick().await?;
        }
        let requested = &entries(&r, request, "requested").await?[0];
        assert_eq!(requested["ids"], json!([id]));
        let waiting = entries(&r, request, "waiting").await?;
        // Nothing changed after the first entry.
        assert_eq!(waiting.len(), 1);
        let peers = &waiting[0]["pending"];
        assert_eq!(peers.as_array().map(Vec::len), Some(2));
        assert_eq!(peers[0]["id"], "a");
        assert_eq!(peers[0]["remote"], "laptop");
        assert!(peers[0]["lastExchangeAt"].is_string());
        let name = peers[1]["remote"].as_str().unwrap_or_default();
        assert!(name.starts_with(&hidden), "{name}");
        if deadline.is_none() {
            assert_eq!(waiting[0]["stage"], "delete");
            assert_eq!(peers[0]["state"], "connected");
            continue;
        }
        assert_eq!(waiting[0]["stage"], "marker");
        let passed = &entries(&r, request, "deadline-passed").await?[0];
        assert_eq!(passed["pending"][0]["remote"], "laptop");
        let purged = &entries(&r, request, "purged").await?[0];
        assert!(purged["removedRows"]["operations"].as_u64() > Some(1));
        let undelivered = entries(&r, request, "marker-undelivered").await?;
        assert!(undelivered.is_empty());

        let r = service(0)?;
        r.tick().await?;
        let undelivered = json!({
            "kind": "outcome", "ordinal": purged["ordinal"], "markerGraceExpired": true,
            "pending": peers, "refused": []
        });
        let told = entries(&r, request, "marker-undelivered").await?;
        assert_eq!(told, [undelivered]);
        let removed = entries(&r, request, "remotes-removed").await?;
        assert_eq!(
            removed[0]["remotes"][0],
            json!({"id": "a", "remote": "laptop"})
        );
        assert_eq!(removed[0]["remotes"][1]["remote"], name);
        assert!(h.sync.channels().await?.is_empty());
        assert_eq!(r.status(request).await?.status, RequestStatus::Complete);
        for namespace in ["privacy.audit", "privacy.requests"] {
            let rows = h.reactor.store().scan(namespace, "", None, 100).await?;
            assert!(!rows.is_empty());
            let rows = serde_json::to_string(&rows)?;
            assert!(!rows.contains(ADMIN) && !rows.contains("hunter2"), "{rows}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_peer_that_refuses_the_marker_has_one_entry() -> Result<()> {
    let mut h = host(Reactor::memory(ph_examples::registry()?)?);
    let own = h.reactor.identity().did().to_owned();
    h.sync = h.sync.clone().with_purge_authorities([own])?;
    let c = Client::new(h.reactor.clone());
    let doc = c.create_named(ph_examples::DRIVE, "shared").await?;
    let id = &doc.header.id;
    h.edit_permissions(|p| p.set_owner(id, ADMIN)).await?;
    let hub = h.sync.peer(admin());
    // It trusts the erasures of somebody else.
    let other = AppKey::generate();
    let peer = SyncManager::new(Reactor::memory(ph_examples::registry()?)?)
        .with_purge_authorities([other.did().to_owned()])?;
    let (remote, time) = (Remote::drive("laptop", id), Duration::from_secs(20));
    peer.sync(&remote, &hub, time).await?;
    c.delete(&doc.key(), Propagation::Orphan).await?;
    peer.sync(&remote, &hub, time).await?;

    let service = |grace| {
        let options = Options {
            marker_grace_ms: grace,
            ..Options::default()
        };
        Privacy::new(h.clone(), key(), options)
    };
    let r = service(600_000)?;
    let request = r.request(vec![id.clone()], ADMIN, None, vec![]).await?;
    let request = &request.request_id;
    for _ in 0..3 {
        r.tick().await?;
    }
    peer.sync(&remote, &hub, time).await?;
    let channel = &h.sync.channels().await?[0];
    let refusal = json!({
        "kind": "refusal", "id": channel.id, "remote": "laptop", "branch": "main"
    });
    for _ in 0..2 {
        // A new start of the service.
        let r = service(600_000)?;
        for _ in 0..2 {
            r.tick().await?;
        }
        let told = entries(&r, request, "marker-undelivered").await?;
        assert_eq!(told, std::slice::from_ref(&refusal));
    }
    let r = service(0)?;
    r.tick().await?;
    let told = entries(&r, request, "marker-undelivered").await?;
    assert_eq!(told.len(), 2);
    assert_eq!(told[1]["refused"][0]["remote"], "laptop");
    assert_eq!(r.status(request).await?.status, RequestStatus::Complete);
    Ok(())
}

/// The store had the operation before this version read it.
#[tokio::test]
async fn the_index_goes_on_after_a_long_key_in_a_condition() -> Result<()> {
    let reactor = Reactor::memory(ph_examples::registry()?)?;
    let client = Client::new(reactor.clone());
    let doc = client.create_named(ph_examples::SPRINT, "real").await?;
    let long = format!("did:key:z{}", "z".repeat(4 << 20));
    let condition = json!({"in":[{"lit":OWNER},[{"lit":long}]]});
    let read = json!({"id":"all","effect":"allow","description":"",
        "principal":{"anyone":true},"capability":{"can":"read"}});
    let mut some = read.clone();
    (some["id"], some["where"]) = (json!("some"), condition);
    let grants = json!({"version":1,"grants":[read, some]});
    let grants = ph_sdk::Action::scoped(ph_sdk::AUTH, "INITIALIZE_AUTH", grants);
    client.apply(&doc.key(), grants).await?;

    let privacy = Privacy::new(host(reactor), key(), Options::default())?;
    let began = std::time::Instant::now();
    let found = privacy.disclose(OWNER).await?;
    assert!(began.elapsed() < Duration::from_secs(5));
    assert_eq!(found["documents"][0]["documentId"], doc.header.id);
    assert_eq!(found["documents"][0]["role"], "named");
    Ok(())
}
