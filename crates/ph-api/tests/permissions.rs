//! How the store keeps who may use each document.
use anyhow::Result;
use ph_api::{Host, Identity};
use ph_identity::{
    AppKey, Authorization, AuthorizationPolicy, Claims, Credentials, PermissionLevel,
};
use ph_sdk::{Creation, Reactor, Relationship};
use ph_store::{Commit, MemoryStore, Store};
use ph_wire::Fault;
use serde_json::{Value, json};
use std::{
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

#[path = "../../ph-store/tests/common/watched.rs"]
mod watched;
use watched::Watched;

const OWNER: &str = "0x000000000000000000000000000000000000aaaa";
const GUEST: &str = "0x000000000000000000000000000000000000bbbb";
const SETTINGS: &str = "switchboard.authorization";
const DOCUMENTS: &str = "switchboard.permissions";

fn open(store: &Arc<dyn Store>) -> Result<Host> {
    let reactor = Reactor::builder(ph_examples::registry()?).store(store.clone());
    let auth = Authorization::new(AuthorizationPolicy::DocumentPermissions, [], false);
    Ok(Host::new(reactor.build()?, auth, Credentials::default()))
}
fn login(host: &Host) -> Result<Identity> {
    login_with(host, &AppKey::generate())
}
fn login_with(host: &Host, app: &AppKey) -> Result<Identity> {
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
    let claims = Claims {
        address: OWNER.into(),
        app_key: app.did().into(),
        chain_id: 1,
        network_id: "eip155".into(),
        expires_at: None,
    };
    host.credentials.grant(&claims, None)?;
    host.authenticate(Some(&app.bearer(OWNER, "eip155", 1, now, 3600, None)?))
}

#[tokio::test]
async fn the_work_of_a_change_does_not_grow_with_the_documents() -> Result<()> {
    let mut work = vec![];
    for documents in [5, 60] {
        let watched = Watched::new(Arc::new(MemoryStore::default()));
        let store: Arc<dyn Store> = watched.clone();
        let host = open(&store)?;
        host.recover().await?;
        let ctx = host.request(login(&host)?);
        let create = || ctx.create(ph_examples::SPRINT, Creation::default());
        for _ in 0..documents {
            create().await?;
        }
        watched.take();
        let id = create().await?.header.id;
        let created = watched.take();
        ctx.grant(&id, GUEST, PermissionLevel::Read).await?;
        let granted = watched.take();
        ctx.revoke(&id, GUEST).await?;
        work.push([created, granted, watched.take()]);
    }
    for (small, large) in work[0].iter().zip(&work[1]) {
        assert_eq!((small.read, small.written), (large.read, large.written));
        // The length of a number or a time can differ by a few bytes.
        assert!(large.bytes < small.bytes + 100, "{small:?} {large:?}");
    }
    Ok(())
}

#[tokio::test]
async fn the_one_record_of_an_earlier_version_becomes_one_for_each_document() -> Result<()> {
    let store: Arc<dyn Store> = Arc::new(MemoryStore::default());
    let mut old = Authorization::new(AuthorizationPolicy::DocumentPermissions, [], false);
    old.initialize("private", OWNER, Some(true));
    old.grant("private", GUEST, PermissionLevel::Read);
    old.grant_operation("private", "SET_GOAL", GUEST);
    // An earlier version took any text as an ID. The store does not.
    for id in ["", "zero\0", &"long".repeat(1000)] {
        old.set_protected(id, true);
    }
    // Enough for several pages of a scan.
    for n in 0..1100 {
        old.set_owner(&format!("document-{n}"), OWNER);
    }
    let mut batch = Commit::default();
    batch.put(SETTINGS, "current", json!(old));
    store.commit(batch).await?;

    for start in ["the upgrade", "the next start"] {
        let host = open(&store)?;
        host.recover().await?;
        let now = host.authorization()?;
        assert_eq!(now.permissions("private"), old.permissions("private"));
        assert!(now.can_read("private", Some(GUEST)), "{start}");
        assert!(!now.can_read("private", None), "{start}");
        assert_eq!(now.permission_rows().count(), 1101, "{start}");
        assert_eq!(
            now.permissions("document-1099").unwrap().owner.as_deref(),
            Some(OWNER)
        );
    }
    // The earlier version reads the record like this. Without the documents it
    // would show each protected one to everyone, so it must not start.
    let settings = store.get(SETTINGS, "current").await?.value.unwrap();
    assert!(serde_json::from_value::<Authorization>(settings.clone()).is_err());
    assert!(!settings.to_string().contains("private"));

    // A later change writes one document, and a removal leaves nothing behind.
    let host = open(&store)?;
    host.recover().await?;
    host.edit_permissions(|auth| {
        auth.remove_document("private");
        auth.set_protected("document-7", true);
    })
    .await?;
    assert_eq!(store.get(DOCUMENTS, "private").await?.value, None::<Value>);
    let host = open(&store)?;
    host.recover().await?;
    assert_eq!(host.authorization()?.permissions("private"), None);
    assert!(!host.authorization()?.can_read("document-7", None));
    assert!(host.authorization()?.can_read("document-8", None));

    // The same ID can get permissions again.
    let owned = |auth: &mut Authorization| auth.set_owner("private", OWNER);
    host.edit_permissions(owned).await?;
    let host = open(&store)?;
    host.recover().await?;
    assert!(host.authorization()?.can_manage("private", Some(OWNER)));
    Ok(())
}

/// A host can start with permissions that no store has yet.
#[tokio::test]
async fn the_first_change_of_one_document_keeps_the_others() -> Result<()> {
    let store: Arc<dyn Store> = Arc::new(MemoryStore::default());
    let reactor = Reactor::builder(ph_examples::registry()?).store(store.clone());
    let mut auth = Authorization::new(AuthorizationPolicy::DocumentPermissions, [], false);
    auth.initialize("first", OWNER, Some(true));
    auth.initialize("second", OWNER, Some(true));
    let host = Host::new(reactor.build()?, auth, Credentials::default());
    let ctx = host.request(login(&host)?);
    ctx.grant("first", GUEST, PermissionLevel::Read).await?;
    let host = open(&store)?;
    host.recover().await?;
    let now = host.authorization()?;
    assert!(now.can_read("first", Some(GUEST)));
    assert!(!now.can_read("second", Some(GUEST)));
    Ok(())
}

/// Otherwise its creator would get the rights that the parent gives, or a
/// stranger could take the place of a child that did not arrive yet.
#[tokio::test]
async fn nobody_creates_a_document_that_another_one_already_links() -> Result<()> {
    let host = open(&(Arc::new(MemoryStore::default()) as Arc<dyn Store>))?;
    host.recover().await?;
    let app = AppKey::generate();
    let ctx = host.request(login_with(&host, &app)?);
    let parent = ctx
        .create(ph_examples::DRIVE, Creation::default())
        .await?
        .key();
    let signer = ph_signing::Identity::from_key(
        app.signing_key(),
        "browser",
        ph_signing::User {
            address: OWNER.into(),
            chain_id: 1,
            network_id: "eip155".into(),
        },
    );
    let draft = || Creation::default().prepare(&ph_examples::sprint()?, &signer);
    let expected = draft()?;
    let link = Relationship::new(&parent, &expected.key.document_id, "child");
    let link = link.action("ADD_RELATIONSHIP");
    host.reactor.execute(&parent, vec![link]).await?;
    let refused = ctx.submit(&expected.key, expected.actions).await;
    let error = refused.err().expect("the creation is refused");
    assert_eq!(
        error.downcast_ref::<Fault>(),
        Some(&Fault::DOCUMENT_ALREADY_EXISTS)
    );
    let other = draft()?;
    ctx.submit(&other.key, other.actions).await?;
    Ok(())
}
