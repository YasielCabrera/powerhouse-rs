//! How the store keeps who may use each document.
use crate::common;
use anyhow::Result;
use futures::StreamExt;
use ph_api::{Api, Host, Identity, Request};
use ph_identity::{
    AppKey, Authorization, AuthorizationPolicy, Claims, Credentials, PermissionLevel,
};
use ph_sdk::{Creation, Propagation, Relationship};
use ph_store::{Commit, MemoryStore, Store};
use ph_wire::Fault;
use serde_json::{Value, json};
use std::{
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use crate::watched;
use watched::Watched;

const OWNER: &str = "0x000000000000000000000000000000000000aaaa";
const GUEST: &str = "0x000000000000000000000000000000000000bbbb";
const ADMIN: &str = "0x000000000000000000000000000000000000cccc";
const SETTINGS: &str = "switchboard.authorization";
const DOCUMENTS: &str = "switchboard.permissions";

fn open(store: &Arc<dyn Store>) -> Result<Host> {
    let reactor = common::builder(ph_examples::registry()?).store(store.clone());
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

fn login_as(host: &Host, address: &str) -> Result<Identity> {
    let app = AppKey::generate();
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
    let claims = Claims {
        address: address.into(),
        app_key: app.did().into(),
        chain_id: 1,
        network_id: "eip155".into(),
        expires_at: None,
    };
    host.credentials.grant(&claims, None)?;
    host.authenticate(Some(&app.bearer(address, "eip155", 1, now, 3600, None)?))
}

/// The code of the error, or the answer.
async fn ask(api: &Api, who: &Identity, query: &str) -> Result<Value> {
    let answer = json!(api.execute("r", who.clone(), Request::new(query)).await?);
    Ok(match answer["errors"][0]["extensions"].get("code") {
        Some(code) => code.clone(),
        None => answer["data"].clone(),
    })
}

#[tokio::test]
async fn a_caller_lists_the_sync_holds_of_a_channel_of_its_own() -> Result<()> {
    let reactor = common::memory(ph_examples::registry()?)?;
    let policy = AuthorizationPolicy::DocumentPermissions;
    let auth = Authorization::new(policy, [ADMIN.into()], false);
    let host = Host::new(reactor, auth, Credentials::default());
    let [owner, guest, admin] = [OWNER, GUEST, ADMIN].map(|who| login_as(&host, who));
    let (owner, guest, admin) = (owner?, guest?, admin?);
    let drive = host.request(owner.clone());
    let drive = drive.create(ph_examples::DRIVE, Creation::default());
    let drive = drive.await?.header.id;
    let nobody = Identity::default();
    for (name, who) in [("own", &owner), ("other", &guest), ("open", &nobody)] {
        let touch = serde_json::from_value(json!({
            "id":name,"name":name,"collectionId":format!("drive.main.{drive}"),
            "filter":{"documentId":[],"scope":[],"branch":"main"},
            "sinceTimestampUtcMs":"0","manifest":null
        }))?;
        host.sync.touch(&who.subject(), touch).await?;
    }
    let api = Api::new(host)?;
    let all = "{syncHolds{documentId}}";
    let of = |name: &str| format!(r#"{{syncHolds(remoteName:"{name}"){{documentId}}}}"#);
    let none = json!({"syncHolds":[]});
    assert_eq!(ask(&api, &owner, &of("own")).await?, none);
    assert_eq!(ask(&api, &guest, &of("other")).await?, none);
    for query in [all.to_owned(), of("own"), of("open"), of("missing")] {
        assert_eq!(ask(&api, &admin, &query).await?, none, "{query}");
        assert_eq!(ask(&api, &guest, &query).await?, "FORBIDDEN", "{query}");
        assert_eq!(ask(&api, &nobody, &query).await?, "FORBIDDEN", "{query}");
    }
    Ok(())
}

#[tokio::test]
async fn the_defaults_for_a_new_document_need_a_parent_that_the_caller_can_read() -> Result<()> {
    let host = open(&(Arc::new(MemoryStore::default()) as Arc<dyn Store>))?;
    host.recover().await?;
    let owner = login(&host)?;
    let drive = host.request(owner.clone());
    let drive = drive.create(ph_examples::DRIVE, Creation::default());
    let drive = drive.await?.header.id;
    host.edit_permissions(|all| all.set_protected(&drive, true))
        .await?;
    let api = Api::new(host)?;
    let below =
        |id: &str| format!(r#"{{createDefaults(parentIdOrSlug:"{id}"){{signaturePolicy}}}}"#);
    let given = json!({"createDefaults":{"signaturePolicy":"v2-required"}});
    let nobody = Identity::default();
    let whole = "{createDefaults{signaturePolicy}}";
    assert_eq!(ask(&api, &nobody, whole).await?, given);
    assert_eq!(ask(&api, &owner, &below(&drive)).await?, given);
    for (who, id) in [
        (&nobody, &*drive),
        (&nobody, "missing"),
        (&owner, "missing"),
    ] {
        assert_eq!(ask(&api, who, &below(id)).await?, "FORBIDDEN", "{id}");
    }
    Ok(())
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
    let reactor = common::builder(ph_examples::registry()?).store(store.clone());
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

/// The right to read the child came from its parent, and ends with it.
#[tokio::test]
async fn a_person_learns_that_their_deletion_is_done() -> Result<()> {
    let store = Arc::new(MemoryStore::default()) as Arc<dyn Store>;
    let host = open(&store)?;
    host.recover().await?;
    let [owner, guest, other] = [OWNER, GUEST, ADMIN].map(|who| login_as(&host, who));
    let (owner, guest, other) = (owner?, guest?, other?);
    let create = async |model| {
        let ctx = host.request(owner.clone());
        anyhow::Ok(ctx.create(model, Creation::default()).await?.key())
    };
    let parent = create(ph_examples::DRIVE).await?;
    let child = create(ph_examples::SPRINT).await?;
    let link = Relationship::new(&parent, &child.document_id, "child");
    let link = link.action("ADD_RELATIONSHIP");
    host.reactor.execute(&parent, vec![link]).await?;
    host.edit_permissions(|all| {
        all.set_protected(&parent.document_id, true);
        all.set_protected(&child.document_id, true);
        all.grant(&parent.document_id, GUEST, PermissionLevel::Write);
    })
    .await?;

    let ctx = host.request(guest.clone());
    let roots = std::slice::from_ref(&child);
    let plans =
        ph_sdk::deletion_plan(&host.reactor.local(), roots, Propagation::Orphan, false).await?;
    let batch = ctx.submit_batch(plans).await?;
    batch.wait().await?;
    let deletion = batch.jobs.iter().find(|(_, job)| job.key == child);
    let job = deletion.expect("a job deletes the child").1.id.clone();
    assert!(!ctx.can_read(&child.document_id));

    let ask = async |host: &Host, who: &Identity| {
        let api = Api::new(host.clone())?;
        let query = format!(
            r#"{{jobStatus(jobId:"{job}"){{status error result consistencyToken{{coordinates{{scope}}}}}}}}"#
        );
        anyhow::Ok(ask(&api, who, &query).await?["jobStatus"].clone())
    };
    let own = ask(&host, &guest).await?;
    assert_eq!(own["status"], "READ_READY", "{own}");
    assert!(!own.to_string().contains("DELETE_DOCUMENT"), "{own}");
    assert_eq!(own["consistencyToken"]["coordinates"], json!([]));
    let seen = ctx.job(&job).await?;
    assert!(
        seen.result
            .is_none_or(|result| result.operations.is_empty())
    );

    let api = Api::new(host.clone())?;
    let query = format!(r#"subscription{{jobChanges(jobId:"{job}"){{status}}}}"#);
    let mut changes = api
        .subscribe("", guest.clone(), Request::new(query))
        .await?;
    let change = json!(changes.next().await.expect("a status"));
    assert_eq!(change["data"]["jobChanges"]["status"], "READ_READY");

    let missing = ask(&host, &other).await?;
    assert_eq!(missing["error"], "Job not found", "{missing}");
    assert!(host.request(other).job(&job).await.is_err());

    // An earlier version did not store who submitted the job.
    let record = store.get("reactor.job", &job).await?;
    let mut value = record.value.expect("the receipt");
    assert_eq!(value["submitter"], GUEST);
    value
        .as_object_mut()
        .expect("a receipt")
        .remove("submitter");
    let mut commit = Commit::default();
    commit.put("reactor.job", &job, value);
    store.commit(commit).await?;
    let host = open(&store)?;
    host.recover().await?;
    let missing = ask(&host, &login_as(&host, GUEST)?).await?;
    assert_eq!(missing["error"], "Job not found", "{missing}");
    Ok(())
}
