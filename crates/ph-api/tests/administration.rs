use crate::common;
use anyhow::{Context, Result, ensure};
use ph_api::{Api, Host, Identity, Value, json};
use ph_identity::{
    AppKey, Authorization, AuthorizationPolicy, Claims, Credentials, DocumentPermissions,
    PermissionLevel,
};
use ph_reactor::{Admission, DocumentKey, Guardian, MemoryStore};
use ph_sdk::{Creation, Reactor};
use ph_store::Commit;
use std::{
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

const ALICE: &str = "0x000000000000000000000000000000000000aaaa";
const BOB: &str = "0x000000000000000000000000000000000000bbbb";
const CAROL: &str = "0x000000000000000000000000000000000000cccc";
const DAVE: &str = "0x000000000000000000000000000000000000dddd";

fn login(host: &Host, address: &str) -> Result<Identity> {
    let app = AppKey::generate();
    login_with(host, address, &app)
}
fn login_with(host: &Host, address: &str, app: &AppKey) -> Result<Identity> {
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
    host.credentials.grant(
        &Claims {
            address: address.to_string(),
            app_key: app.did().to_string(),
            chain_id: 1,
            network_id: "eip155".into(),
            expires_at: None,
        },
        None,
    )?;
    host.authenticate(Some(&app.bearer(address, "eip155", 1, now, 120, None)?))
}

async fn run(api: &Api, identity: &Identity, query: &str) -> Result<Value> {
    let q = query.replace("BOB", BOB);
    let response = api.execute("auth", identity.clone(), q).await?;
    ensure!(response.errors.is_empty(), "{:?}", response.errors);
    Ok(response.data.into_json()?)
}

#[tokio::test]
async fn authoritative_grants_follow_the_canonical_document_across_restart_and_transfer()
-> Result<()> {
    let reactor = common::memory(ph_examples::registry()?)?;
    let credentials = Credentials::default();
    let open = || {
        Host::new(
            reactor.clone(),
            Authorization::new(AuthorizationPolicy::DocumentPermissions, [], true),
            credentials.clone(),
        )
    };
    let host = open();
    let a = login(&host, ALICE)?;
    let b = login(&host, BOB)?;
    let guest = Identity::default();
    let doc = host
        .request(a.clone())
        .create(
            ph_examples::SPRINT,
            Creation {
                slug: "plan".into(),
                ..Default::default()
            },
        )
        .await?;
    let api = Api::new(host)?;
    assert_eq!(
        run(&api, &guest, "{userDocumentPermissions{documentId}}").await?,
        json!({"userDocumentPermissions":[]})
    );
    let access = r#"{documentAccess(documentIdOrSlug:"plan"){documentId permissions{userAddress permission grantedBy createdAt updatedAt}}}"#;
    assert!(run(&api, &guest, access).await.is_err());
    assert!(run(&api, &b, access).await.is_err());
    let data=run(&api,&a,r#"mutation {
        g:grantDocumentPermission(documentIdOrSlug:"plan",userAddress:"BOB",permission:READ){documentId userAddress permission grantedBy createdAt}
        op:grantOperationPermission(documentId:"plan",operationType:"SET_GOAL",userAddress:"BOB"){userAddress grantedBy}
    }"#).await?;
    assert_eq!(data["g"]["grantedBy"], ALICE);
    assert_eq!(data["g"]["documentId"], doc.header.id);
    assert_eq!(data["op"]["userAddress"], BOB);
    assert!(ph_wire::parse_millis(data["g"]["createdAt"].as_str().unwrap())? > 0);
    let can = r#"{canExecuteOperation(documentIdOrSlug:"plan",operationType:"SET_GOAL")}"#;
    assert_eq!(run(&api, &b, can).await?["canExecuteOperation"], true);
    assert_eq!(run(&api, &guest, can).await?["canExecuteOperation"], false);
    let host = open();
    host.recover().await?;
    let api = Api::new(host)?;
    let saved = run(
        &api,
        &b,
        "{userDocumentPermissions{documentId userAddress permission grantedBy createdAt}}",
    )
    .await?;
    assert_eq!(saved["userDocumentPermissions"], json!([data["g"]]));
    let operations=run(&api,&a,r#"{operationPermissions(documentIdOrSlug:"plan",operationType:"SET_GOAL"){userPermissions{userAddress grantedBy}}}"#).await?;
    assert_eq!(
        operations["operationPermissions"]["userPermissions"],
        json!([data["op"]])
    );
    let revoke = r#"mutation{revokeOperationPermission(documentId:"plan",operationType:"SET_GOAL",userAddress:"BOB")}"#;
    assert!(run(&api, &b, revoke).await.is_err());
    run(&api, &a, revoke).await?;
    assert_eq!(run(&api, &b, can).await?["canExecuteOperation"], false);
    let transfer = r#"mutation{transferDocumentOwnership(documentIdOrSlug:"plan",newOwnerAddress:"BOB"){ownerAddress protected}}"#;
    assert_eq!(
        run(&api, &a, transfer).await?["transferDocumentOwnership"]["ownerAddress"],
        BOB
    );
    assert!(run(&api, &a, access).await.is_err());
    assert!(run(&api, &a, revoke).await.is_err());
    let perms = &run(&api, &b, access).await?["documentAccess"]["permissions"];
    assert_eq!(perms.as_array().unwrap().len(), 1);
    assert_eq!(perms[0]["permission"], "ADMIN");
    assert_eq!(perms[0]["createdAt"], data["g"]["createdAt"]);
    assert!(
        run(
            &api,
            &b,
            r#"{documentAccess(documentId:"x",documentIdOrSlug:"plan"){documentId}}"#
        )
        .await
        .is_err()
    );
    let system = api
        .execute("system", guest, "{system{version gitHash gitUrl}}")
        .await?;
    assert_eq!(
        system.data.into_json()?["system"]["version"],
        env!("CARGO_PKG_VERSION")
    );
    assert!(api.remove("auth").is_err());
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn dropped_permissions_response_cannot_preserve_a_revoked_grant() -> Result<()> {
    let reactor = common::memory(ph_examples::registry()?)?;
    let open = || {
        Host::new(
            reactor.clone(),
            Authorization::new(AuthorizationPolicy::DocumentPermissions, [], true),
            Credentials::default(),
        )
    };
    let host = open();
    host.edit_permissions(|p| {
        p.set_protected("review", true);
        p.grant("review", BOB, ph_identity::PermissionLevel::Read);
    })
    .await?;
    assert!(host.authorization()?.can_read("review", Some(BOB)));
    let mut admitted = false;
    tokio::select! {biased;
        result=host.edit_permissions(|p|{admitted=p.revoke("review",BOB);})=>panic!("commit must run in its own task {result:?}"),
        _=std::future::ready(())=>()
    }
    assert!(admitted);
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        while host.authorization()?.can_read("review", Some(BOB)) {
            tokio::task::yield_now().await;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await??;
    let reopened = open();
    reopened.recover().await?;
    assert!(!reopened.authorization()?.can_read("review", Some(BOB)));
    Ok(())
}

#[tokio::test]
async fn signed_batch_requires_each_parent_and_installs_child_rights_exactly_once() -> Result<()> {
    use ph_identity::PermissionLevel;
    use ph_sdk::{Action, DOCUMENT, Plan};
    let reactor = common::memory(ph_examples::registry()?)?;
    let host = Host::new(
        reactor.clone(),
        Authorization::new(AuthorizationPolicy::DocumentPermissions, [], true),
        Credentials::default(),
    );
    let owner = host.request(login(&host, ALICE)?);
    let key = AppKey::generate();
    let identity = login_with(&host, BOB, &key)?;
    let user = host.request(identity.clone());
    let signer = ph_signing::Identity::from_key(
        key.signing_key(),
        "browser",
        ph_signing::User {
            address: BOB.into(),
            network_id: "eip155".into(),
            chain_id: 1,
        },
    );
    let parent = owner
        .create(ph_examples::DRIVE, Creation::default())
        .await?;
    let id = &parent.header.id;
    owner.grant(id, BOB, PermissionLevel::Read).await?;
    let child = Creation::default().prepare(&ph_examples::sprint()?, &signer)?;
    let child_id = &child.key.document_id;
    let mut edge = Action::scoped(
        DOCUMENT,
        "ADD_RELATIONSHIP",
        json!({"sourceId":id,"targetId":child_id,"relationshipType":"child"}),
    );
    signer.sign_for(id, "main", &mut edge, "")?;
    let mut plan = Plan {
        key: "new".into(),
        document_id_or_slug: child_id.clone(),
        scope: DOCUMENT.into(),
        branch: None,
        actions: child.actions,
        depends_on: vec![],
    };
    plan.actions.push(edge);
    let api = Api::new(host.clone())?;
    let submit = |plans: Vec<Plan>| {
        api.execute("r",identity.clone(),
        ph_api::Request::new("mutation($jobs:[ExecutionJobInput!]!){executeBatch(jobs:$jobs){jobs{key job{status}}}}")
        .variables(async_graphql::Variables::from_json(json!({"jobs":plans}))))
    };
    let result = submit(vec![plan.clone()]).await?;
    assert!(
        result
            .errors
            .iter()
            .filter_map(|e| e.extensions.as_ref()?.get("code"))
            .any(|code| *code == async_graphql::Value::from("FORBIDDEN")),
        "{:?}",
        result.errors
    );
    assert!(!reactor.is_document_id_taken(child_id).await?);
    assert!(
        user.submit_batch(vec![plan.clone(), plan.clone()])
            .await
            .is_err()
    );
    let mut malformed = plan.clone();
    malformed.actions.swap(0, 1);
    assert!(user.submit_batch(vec![malformed]).await.is_err());
    let mut wrong = plan.clone();
    wrong.actions.push(Action::scoped(
        DOCUMENT,
        "DELETE_DOCUMENT",
        json!({"documentId":child_id}),
    ));
    assert!(user.submit_batch(vec![wrong]).await.is_err());
    owner.grant(id, BOB, PermissionLevel::Write).await?;
    let result = submit(vec![plan.clone()]).await?;
    ensure!(result.errors.is_empty(), "{:?}", result.errors);
    assert_eq!(
        result.data.into_json()?["executeBatch"]["jobs"][0]["job"]["status"],
        "READ_READY"
    );
    let auth = host.authorization()?;
    let row = auth.permissions(child_id).unwrap();
    assert!(row.parents.contains(id));
    assert_eq!(row.owner.as_deref(), Some(BOB));
    assert_eq!(user.require(&child.key).await?.header.id, *child_id);
    assert!(owner.get(&child.key).await?.is_some());
    assert!(
        host.request(Identity::default())
            .get(&child.key)
            .await?
            .is_none()
    );
    assert!(
        reactor
            .store()
            .get(ph_reactor::CREATED, child_id)
            .await?
            .value
            .is_none()
    );
    assert!(!submit(vec![plan]).await?.errors.is_empty());
    assert_eq!(host.authorization()?, auth);
    Ok(())
}

#[tokio::test]
async fn creation_receipts_survive_loss_before_and_after_the_write() -> Result<()> {
    use ph_reactor::CREATED;
    for committed in [false, true] {
        let reactor = common::memory(ph_examples::registry()?)?;
        let draft = Creation::default().prepare(&ph_examples::sprint()?, reactor.identity())?;
        let handle = reactor
            .accept_creation(
                &draft.key,
                draft.actions.clone(),
                Admission::Local,
                Some(json!({"creator":ALICE,"parents":[]})),
            )
            .await?;
        if committed {
            reactor.run(&draft.key).await?;
            handle.readable().await?.ensure_applied()?;
            assert!(
                reactor
                    .store()
                    .get(CREATED, &draft.key.document_id)
                    .await?
                    .value
                    .is_some()
            );
        }
        let restart = || {
            Host::new(
                reactor.clone(),
                Authorization::new(AuthorizationPolicy::DocumentPermissions, [], true),
                Credentials::default(),
            )
        };
        let host = restart();
        host.recover().await?;
        let id = &draft.key.document_id;
        assert_eq!(
            host.authorization()?
                .permissions(id)
                .unwrap()
                .owner
                .as_deref(),
            Some(ALICE)
        );
        assert!(reactor.store().get(CREATED, id).await?.value.is_none());
        let duplicate = reactor
            .accept_creation(
                &draft.key,
                draft.actions,
                Admission::Local,
                Some(json!({"creator":BOB,"parents":[]})),
            )
            .await?;
        reactor.run(&draft.key).await?;
        assert!(
            duplicate
                .wait_status(false)
                .await?
                .ensure_success()
                .is_err()
        );
        let fresh = restart();
        fresh.recover().await?;
        assert_eq!(fresh.authorization()?, host.authorization()?);
        assert!(reactor.store().get(CREATED, id).await?.value.is_none());
    }
    Ok(())
}

/// Asks the host for each document before the host hears about it.
#[derive(Default)]
struct Early {
    host: std::sync::OnceLock<(Host, Identity)>,
    asked: std::sync::Mutex<Vec<String>>,
}
#[async_trait::async_trait]
impl Guardian for Early {
    async fn follow(&self, _: u64) -> Result<()> {
        Ok(())
    }
    fn show(&self, _: u64) -> Result<()> {
        Ok(())
    }
    fn hide(&self, _: &str) -> Result<()> {
        Ok(())
    }
    async fn adopt(&self, document: &str) -> Result<()> {
        let (host, admin) = self.host.get().unwrap();
        let key = DocumentKey::main(document);
        assert!(host.reactor.local().get(&key).await?.is_some());
        let admin = host.request(admin.clone());
        assert!(admin.require(&key).await.is_err(), "it has no owner yet");
        self.asked.lock().unwrap().push(document.into());
        Ok(())
    }
}
#[tokio::test]
async fn documents_that_a_pass_creates_have_an_owner_before_anybody_sees_them() -> Result<()> {
    let store = Arc::new(MemoryStore::default());
    let open = || {
        let builder = common::builder(ph_examples::registry()?);
        builder.store(store.clone()).build()
    };
    let ended = open()?;
    let mut drafts = vec![];
    for _ in 0..40 {
        let draft = Creation::default().prepare(&ph_examples::sprint()?, ended.identity())?;
        let receipt = Some(json!({"creator":ALICE,"parents":[]}));
        let accepted = ended.accept_creation(&draft.key, draft.actions, Admission::Local, receipt);
        accepted.await?;
        drafts.push(draft.key);
    }
    drop(ended);

    let reactor = open()?;
    let early = Arc::new(Early::default());
    reactor.guard_with(early.clone());
    let host = Host::new(
        reactor.clone(),
        Authorization::new(
            AuthorizationPolicy::DocumentPermissions,
            [DAVE.into()],
            true,
        ),
        Credentials::default(),
    );
    let admin = login(&host, DAVE)?;
    let _ = early.host.set((host.clone(), admin.clone()));
    host.restore().await?;
    assert_eq!(early.asked.lock().unwrap().len(), 0, "a start leaves them");
    while !reactor.recover_rest(256, &|| false).await? {}
    assert_eq!(early.asked.lock().unwrap().len(), 40);
    for key in &drafts {
        host.request(admin.clone()).require(key).await?;
        let owner = host.request(login(&host, ALICE)?).require(key).await;
        assert!(owner.is_ok());
        assert!(host.request(login(&host, BOB)?).require(key).await.is_err());
    }
    Ok(())
}

/// The queue goes on after the request gave up.
#[tokio::test]
async fn a_creation_that_ends_after_its_request_is_news_too() -> Result<()> {
    use futures::StreamExt;
    let config = ph_reactor::Config {
        read_timeout: std::time::Duration::from_millis(50),
        ..common::config()
    };
    let reactor = common::builder(ph_examples::registry()?).config(config);
    let reactor = reactor.build()?;
    let host = Host::new(
        reactor.clone(),
        Authorization::new(AuthorizationPolicy::DocumentPermissions, [], true),
        Credentials::default(),
    );
    let owner = host.request(login(&host, ALICE)?);
    let mut changes = owner.changes(Default::default())?;
    reactor.pause_queue();
    let late = owner.create(ph_examples::SPRINT, Creation::default());
    ensure!(late.await.is_err(), "it did not wait");
    reactor.resume_queue().await?;
    let limit = std::time::Duration::from_secs(20);
    let change = tokio::time::timeout(limit, changes.next()).await?;
    let change = change.context("the subscription ended")??;
    assert_eq!(change.kind, ph_reactor::Change::Created);
    let key = change.documents[0].key();
    assert!(owner.require(&key).await.is_ok());
    assert!(
        host.request(login(&host, BOB)?)
            .require(&key)
            .await
            .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn the_store_names_an_administrator_also_with_few_documents_in_memory() -> Result<()> {
    let mut config = common::config();
    config.access_cache = Some(8);
    let reactor = Reactor::builder(ph_examples::registry()?).config(config);
    let host = Host::new(
        reactor.build()?,
        Authorization::new(AuthorizationPolicy::DocumentPermissions, [], true),
        Credentials::default(),
    );
    host.recover().await?;
    assert_eq!(host.stored_administrator(1000).await?, Some(false));
    let mut row = DocumentPermissions::default();
    let mut batch = Commit::default();
    for n in 0..40 {
        batch.put("switchboard.permissions", format!("a-{n}"), json!(row));
    }
    host.reactor.store().commit(batch).await?;
    assert_eq!(host.stored_administrator(1000).await?, Some(false));
    row.owner = Some(ALICE.into());
    let mut batch = Commit::default();
    batch.put("switchboard.permissions", "b", json!(row));
    host.reactor.store().commit(batch).await?;
    assert_eq!(host.stored_administrator(1000).await?, Some(true));
    assert_eq!(host.stored_administrator(10).await?, None);
    Ok(())
}

#[tokio::test]
async fn inheritance_tracks_committed_links_even_before_projection_or_after_restart() -> Result<()>
{
    use ph_identity::PermissionLevel;
    use ph_sdk::Relationship;
    let reactor = common::memory(ph_examples::registry()?)?;
    let open = |r, protected| {
        Host::new(
            r,
            Authorization::new(AuthorizationPolicy::DocumentPermissions, [], protected),
            Credentials::default(),
        )
    };
    let host = open(reactor.clone(), true);
    let alice = host.request(login(&host, ALICE)?);
    let bob = host.request(login(&host, BOB)?);
    let root = alice
        .create(ph_examples::DRIVE, Creation::default())
        .await?
        .key();
    let mid = alice
        .create(ph_examples::DRIVE, Creation::default())
        .await?
        .key();
    let child = alice
        .create(ph_examples::SPRINT, Creation::default())
        .await?
        .key();
    alice
        .grant(&root.document_id, BOB, PermissionLevel::Admin)
        .await?;
    let rel = |kind: &str| Relationship::new(&root, &mid.document_id, kind);
    let leaf = Relationship::new(&mid, &child.document_id, "child");
    alice
        .execute(&mid, vec![leaf.action("ADD_RELATIONSHIP")])
        .await?;
    // A reference, even a native file in a drive, does not delegate access.
    assert!(
        bob.submit(&root, vec![rel("drive/child").action("ADD_RELATIONSHIP")])
            .await
            .is_err()
    );
    alice
        .execute(&root, vec![rel("drive/child").action("ADD_RELATIONSHIP")])
        .await?;
    assert!(bob.get(&mid).await?.is_none());
    assert!(bob.get(&child).await?.is_none());
    // A reader can link a reference but cannot expose the target to others.
    alice
        .grant(&mid.document_id, BOB, PermissionLevel::Read)
        .await?;
    bob.execute(&root, vec![rel("related").action("ADD_RELATIONSHIP")])
        .await?;
    assert!(
        bob.submit(&root, vec![rel("child").action("ADD_RELATIONSHIP")])
            .await
            .is_err()
    );
    alice.revoke(&mid.document_id, BOB).await?;
    let edge = rel("child");
    alice
        .execute(&root, vec![edge.action("ADD_RELATIONSHIP")])
        .await?;
    assert!(bob.require(&child).await.is_ok());
    assert!(bob.can_change(&child.document_id, "ADD_TASK"));
    assert!(!bob.can_admin(&child.document_id)?);
    assert!(
        host.authorization()?
            .can_write(&child.document_id, Some(BOB))
    );
    // A committed removal must take effect before the read model catches up.
    reactor.pause_projections();
    let job = reactor
        .submit(&root, vec![edge.action("REMOVE_RELATIONSHIP")])
        .await?;
    job.written().await?.ensure_applied()?;
    assert_eq!(
        reactor
            .local()
            .edges(&root, false, Some("child"))
            .await?
            .len(),
        1
    );
    assert!(bob.get(&child).await?.is_none());
    assert!(!bob.can_change(&child.document_id, "ADD_TASK"));
    reactor.resume_projections().await?;
    job.readable().await?.ensure_applied()?;
    reactor.rebuild(&root).await?;
    assert!(
        !host
            .authorization()?
            .can_read(&child.document_id, Some(BOB))
    );
    // No per-relationship API hook participates in rebuilding the graph.
    alice
        .execute(&root, vec![edge.action("ADD_RELATIONSHIP")])
        .await?;
    let reopen = || {
        common::builder(ph_examples::registry()?)
            .store(reactor.store().clone())
            .build()
    };
    assert!(open(reopen()?, false).recover().await.is_err());
    let restarted = open(reopen()?, true);
    restarted.recover().await?;
    let viewer = restarted.request(login(&restarted, BOB)?);
    assert!(viewer.require(&child).await.is_ok());
    restarted
        .request(login(&restarted, ALICE)?)
        .relationship(&root, &mid, "child", "REMOVE_RELATIONSHIP", None)
        .await?;
    assert!(viewer.get(&child).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn synced_link_needs_target_access_and_retries_after_an_explicit_grant() -> Result<()> {
    use ph_identity::PermissionLevel;
    use ph_sdk::Relationship;
    use ph_sync::{Remote, Role, SyncManager};
    use std::time::Duration;
    let r = common::memory(ph_examples::registry()?)?;
    let host = Host::new(
        r.clone(),
        Authorization::new(AuthorizationPolicy::DocumentPermissions, [], true),
        Credentials::default(),
    );
    let alice = host.request(login(&host, ALICE)?);
    let bob = host.request(login(&host, BOB)?);
    let root = alice
        .create(ph_examples::DRIVE, Creation::default())
        .await?
        .key();
    let hidden = alice
        .create(ph_examples::SPRINT, Creation::default())
        .await?
        .key();
    alice
        .grant(&root.document_id, BOB, PermissionLevel::Write)
        .await?;
    alice
        .grant(&hidden.document_id, BOB, PermissionLevel::Read)
        .await?;
    let peer = host.sync.peer(bob.subject.clone());
    let node = common::memory(ph_examples::registry()?)?;
    let sync = SyncManager::new(node.clone());
    let remote = Remote::drive("network", &root.document_id);
    let limit = Duration::from_secs(4);
    sync.sync(&remote, &peer, limit).await?;
    let rel = Relationship::new(&root, &hidden.document_id, "child");
    node.execute(&root, vec![rel.action("ADD_RELATIONSHIP")])
        .await?
        .ensure_applied()?;
    let denied = sync.sync(&remote, &peer, limit).await?;
    assert_eq!((denied.pushed, denied.dead_letters), (0, 1));
    let letters = sync.load(Role::Request, "network").await?.dead_letters;
    assert!(letters[0].error.contains("Forbidden"), "{letters:?}");
    assert!(r.local().edges(&root, false, None).await?.is_empty());
    assert!(!bob.can_change(&hidden.document_id, "SET_NAME"));
    alice
        .grant(&hidden.document_id, BOB, PermissionLevel::Write)
        .await?;
    let granted = sync.sync(&remote, &peer, limit).await?;
    assert_eq!(granted.dead_letters, 0);
    alice.revoke(&hidden.document_id, BOB).await?;
    assert_eq!(r.local().edges(&root, false, Some("child")).await?.len(), 1);
    assert!(bob.can_change(&hidden.document_id, "SET_NAME"));
    alice.revoke(&root.document_id, BOB).await?;
    assert!(bob.get(&hidden).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn preflighting_new_drafts_checks_the_parent_and_every_existing_target() -> Result<()> {
    use ph_identity::PermissionLevel;
    use ph_sdk::{DriveLayout, Relationship};
    let r = common::memory(ph_examples::registry()?)?;
    let host = Host::new(
        r.clone(),
        Authorization::new(AuthorizationPolicy::DocumentPermissions, [], true),
        Credentials::default(),
    );
    let alice = host.request(login(&host, ALICE)?);
    let bob = host.request(login(&host, BOB)?);
    let drive = alice
        .create(ph_examples::DRIVE, Creation::default())
        .await?;
    let parent = drive.key();
    let hidden = alice
        .create(ph_examples::SPRINT, Creation::default())
        .await?;
    let draft = bob.draft(ph_examples::SPRINT, None, Creation::default())?;
    let drafts = std::slice::from_ref(&draft);
    let id = draft["header"]["id"].as_str().unwrap();
    let layout = DriveLayout::read(&drive)?;
    let actions = layout.attach(id, "New", ph_examples::SPRINT, None)?;
    alice
        .grant(&parent.document_id, BOB, PermissionLevel::Read)
        .await?;
    assert!(
        bob.link_drafts(&parent, actions.clone(), drafts)
            .await
            .is_err()
    );
    alice
        .grant(&parent.document_id, BOB, PermissionLevel::Write)
        .await?;
    let mut more = actions.clone();
    more.push(
        Relationship::new(&parent, &hidden.header.id, "drive/child").action("ADD_RELATIONSHIP"),
    );
    assert!(bob.link_drafts(&parent, more, drafts).await.is_err());
    let mut forged = draft.clone();
    forged["header"]["id"] = json!(hidden.header.id);
    assert!(
        bob.link_drafts(&parent, actions.clone(), &[forged])
            .await
            .is_err()
    );
    assert!(!r.is_document_id_taken(id).await?);
    let (_, handles) = bob.link_drafts(&parent, actions.clone(), drafts).await?;
    assert_eq!(handles.len(), 1);
    assert!(bob.can_admin(id)?);
    assert!(alice.get(&handles[0].key).await?.is_none());
    assert_eq!(bob.drive_listing(&parent).await?.get(id).unwrap().id, id);
    assert!(bob.link_drafts(&parent, actions, drafts).await.is_err());
    Ok(())
}

#[tokio::test]
async fn an_error_of_the_parent_knows_the_documents_that_exist_already() -> Result<()> {
    use ph_sdk::Relationship;
    let most = 64 * 1024;
    let r = common::builder(ph_examples::registry()?)
        .config(ph_reactor::Config {
            max_job_bytes: most,
            ..common::config()
        })
        .build()?;
    let ctx = Host::open(r.clone()).request(Identity::default());
    let parent = ctx
        .create(ph_examples::SPRINT, Creation::default())
        .await?
        .key();
    let draft = ctx.draft(ph_examples::SPRINT, None, Creation::default())?;
    let id = draft["header"]["id"].as_str().context("id")?.to_owned();
    let mut link = Relationship::new(&parent, &id, "child").action("ADD_RELATIONSHIP");
    link.input["metadata"] = json!({"note":"x".repeat(most)});
    let drafts = std::slice::from_ref(&draft);
    let error = ctx.submit_drafts(&parent, vec![link], drafts).await;
    let error = error.err().context("the link is too large")?;
    assert!(error.to_string().contains("maxJobBytes"), "{error}");
    let kept = error.downcast_ref::<ph_api::Kept>().context("kept")?;
    assert_eq!(kept.created, [id.as_str()]);
    assert_eq!(kept.job, None);
    assert!(r.is_document_id_taken(&id).await?);
    Ok(())
}

#[tokio::test]
async fn batch_id_lists_respect_selection_and_are_budgeted_before_writing() -> Result<()> {
    use ph_reactor::{Action, Plan};
    let r = common::builder(ph_examples::registry()?)
        .config(ph_reactor::Config {
            max_job_bytes: 8192,
            ..common::config()
        })
        .build()?;
    let doc = r
        .create(ph_examples::SPRINT, Creation::default())
        .await?
        .document()
        .await?;
    let api = Api::new(Host::open(r.clone()))?;
    let submit = |n, fields: &str| {
        let plans = (0..n)
            .map(|i| Plan {
                key: format!("job-{i}"),
                document_id_or_slug: doc.header.id.clone(),
                scope: "global".into(),
                branch: None,
                actions: vec![Action::new("SET_GOAL", json!({"goal":i.to_string()}))],
                depends_on: vec![],
            })
            .collect::<Vec<_>>();
        let query = format!(
            "mutation($jobs:[ExecutionJobInput!]!){{executeBatch(jobs:$jobs){{jobs{{key job{{id status {fields}}}}}}}}}"
        );
        api.execute(
            "r",
            Identity::default(),
            ph_api::Request::new(query)
                .variables(async_graphql::Variables::from_json(json!({"jobs":plans}))),
        )
    };
    let selection = "meta { batchId ... on JobBatchMeta { ids: batchJobIds } }";
    let before = r.store().head().await?;
    let result = submit(16, selection).await?;
    assert!(
        result
            .errors
            .iter()
            .any(|e| e.message.contains("batchJobIds")),
        "{:?}",
        result.errors
    );
    assert_eq!(r.store().head().await?, before);
    let result = submit(16, "meta { batchId }").await?;
    assert!(result.errors.is_empty(), "{:?}", result.errors);
    assert_eq!(r.local().require(&doc.key()).await?.revision("global"), 16);
    let result = submit(3, selection).await?;
    assert!(result.errors.is_empty(), "{:?}", result.errors);
    let data = result.data.into_json()?;
    let jobs = data["executeBatch"]["jobs"].as_array().unwrap();
    assert_eq!(jobs.len(), 3);
    let ids = jobs.iter().map(|v| &v["job"]["id"]).collect::<Vec<_>>();
    for j in jobs {
        assert_eq!(j["job"]["meta"]["ids"], json!(ids));
    }
    Ok(())
}

/// A store with a document that Alice owns and Bob reads, one that Alice
/// opened, and one without permissions of its own.
struct Stored {
    reactor: Reactor,
    owned: ph_sdk::DocumentKey,
    opened: ph_sdk::DocumentKey,
    unmarked: ph_sdk::DocumentKey,
}
impl Stored {
    async fn new() -> Result<Self> {
        let reactor = common::memory(ph_examples::registry()?)?;
        let first = Host::new(
            reactor.clone(),
            Authorization::new(
                AuthorizationPolicy::DocumentPermissions,
                [CAROL.into()],
                true,
            ),
            Credentials::default(),
        );
        first.recover().await?;
        let alice = first.request(login(&first, ALICE)?);
        let create = || alice.create(ph_examples::SPRINT, Creation::default());
        let (owned, opened) = (create().await?.key(), create().await?.key());
        alice
            .grant(&owned.document_id, BOB, ph_identity::PermissionLevel::Read)
            .await?;
        first
            .edit_permissions(|auth| {
                auth.set_protected(&opened.document_id, false);
                auth.grant_operation(&owned.document_id, "SET_GOAL", BOB);
            })
            .await?;
        let client = ph_sdk::Client::new(reactor.clone());
        let unmarked = client.create_named(ph_examples::SPRINT, "Unmarked").await?;
        Ok(Self {
            reactor,
            owned,
            opened,
            unmarked: unmarked.key(),
        })
    }
    fn host(&self, policy: AuthorizationPolicy, admins: &[&str], protected: bool) -> Host {
        let admins = admins.iter().map(|a| a.to_string());
        Host::new(
            self.reactor.clone(),
            Authorization::new(policy, admins, protected),
            Credentials::default(),
        )
    }
    fn rows(&self, host: &Host) -> Result<Value> {
        let auth = host.authorization()?;
        Ok(json!(auth.permission_rows().collect::<Vec<_>>()))
    }
}
async fn readable(host: &Host, user: Option<&str>, key: &ph_sdk::DocumentKey) -> Result<bool> {
    let identity = match user {
        Some(address) => login(host, address)?,
        None => Identity::default(),
    };
    Ok(host.request(identity).get(key).await?.is_some())
}

#[tokio::test]
async fn administrators_come_from_the_settings_of_each_start() -> Result<()> {
    use AuthorizationPolicy::DocumentPermissions;
    let stored = Stored::new().await?;
    let before = stored.host(DocumentPermissions, &[CAROL], true);
    before.recover().await?;
    assert!(readable(&before, Some(CAROL), &stored.owned).await?);
    assert!(!readable(&before, Some(DAVE), &stored.owned).await?);

    let after = stored.host(DocumentPermissions, &[DAVE], true);
    after.recover().await?;
    assert!(!readable(&after, Some(CAROL), &stored.owned).await?);
    assert!(readable(&after, Some(DAVE), &stored.owned).await?);
    assert!(after.request(login(&after, DAVE)?).is_admin()?);
    assert!(!after.request(login(&after, CAROL)?).is_admin()?);
    assert_eq!(stored.rows(&after)?, stored.rows(&before)?);
    assert!(readable(&after, Some(BOB), &stored.owned).await?);

    // A later permission change does not bring the old list back.
    let alice = after.request(login(&after, ALICE)?);
    alice.revoke(&stored.owned.document_id, BOB).await?;
    let again = stored.host(DocumentPermissions, &[DAVE], true);
    again.recover().await?;
    assert_eq!(
        again.authorization()?.admins().iter().collect::<Vec<_>>(),
        [DAVE]
    );
    Ok(())
}

#[tokio::test]
async fn unmarked_documents_follow_the_default_protection_of_each_start() -> Result<()> {
    use AuthorizationPolicy::DocumentPermissions;
    let stored = Stored::new().await?;
    let before = stored.host(DocumentPermissions, &[CAROL], true);
    before.recover().await?;
    assert!(!readable(&before, None, &stored.unmarked).await?);

    let mut open = stored.host(DocumentPermissions, &[CAROL], false);
    let error = open.recover().await.unwrap_err().to_string();
    assert!(error.contains("--confirm-open"), "{error}");
    open.confirm_open = true;
    open.recover().await?;
    assert!(readable(&open, None, &stored.unmarked).await?);
    assert!(!readable(&open, None, &stored.owned).await?);
    assert_eq!(stored.rows(&open)?, stored.rows(&before)?);
    // The choice is stored, so the next start does not ask again.
    stored
        .host(DocumentPermissions, &[CAROL], false)
        .recover()
        .await?;

    let closed = stored.host(DocumentPermissions, &[CAROL], true);
    closed.recover().await?;
    assert!(!readable(&closed, None, &stored.unmarked).await?);
    assert!(readable(&closed, None, &stored.opened).await?);
    assert_eq!(stored.rows(&closed)?, stored.rows(&before)?);
    Ok(())
}

#[tokio::test]
async fn a_policy_change_keeps_grants_and_opens_only_when_confirmed() -> Result<()> {
    use AuthorizationPolicy::{AdminOnly, DocumentPermissions, Open};
    let stored = Stored::new().await?;
    let start = async |policy, confirm| {
        let admins: &[&str] = if policy == Open { &[] } else { &[CAROL] };
        let mut host = stored.host(policy, admins, true);
        host.confirm_open = confirm;
        host.recover().await.map(|()| host)
    };
    let first = start(DocumentPermissions, false).await?;
    let rows = stored.rows(&first)?;

    let admin = start(AdminOnly, false).await?;
    assert!(!readable(&admin, Some(BOB), &stored.owned).await?);
    assert!(readable(&admin, Some(CAROL), &stored.owned).await?);
    assert_eq!(stored.rows(&admin)?, rows);
    // A refused start changes nothing.
    let refused = start(Open, false).await.err().expect("refusal").to_string();
    assert!(refused.contains("--confirm-open"), "{refused}");
    // One document was opened by its owner, and this change publishes it again.
    assert!(start(DocumentPermissions, false).await.is_err());
    let back = start(DocumentPermissions, true).await?;
    assert!(readable(&back, None, &stored.opened).await?);
    assert!(readable(&back, Some(BOB), &stored.owned).await?);
    assert!(!readable(&back, None, &stored.owned).await?);
    assert_eq!(stored.rows(&back)?, rows);

    let open = start(Open, true).await?;
    assert!(readable(&open, None, &stored.owned).await?);
    start(Open, false).await?;
    let closed = start(DocumentPermissions, false).await?;
    assert!(!readable(&closed, None, &stored.owned).await?);
    assert!(readable(&closed, Some(BOB), &stored.owned).await?);
    assert_eq!(stored.rows(&closed)?, rows);
    assert!(start(Open, false).await.is_err());
    Ok(())
}

#[tokio::test]
async fn a_protected_store_without_permissions_is_not_opened_by_missing_settings() -> Result<()> {
    let reactor = common::memory(ph_examples::registry()?)?;
    let protected = Host::new(
        reactor.clone(),
        Authorization::new(AuthorizationPolicy::AdminOnly, [CAROL.into()], true),
        Credentials::default(),
    );
    protected.recover().await?;
    let mut open = Host::open(reactor);
    let error = open.recover().await.unwrap_err().to_string();
    assert!(error.contains("ADMIN_ONLY"), "{error}");
    open.confirm_open = true;
    open.recover().await
}

#[tokio::test]
async fn an_interrupted_creation_keeps_its_owner_under_an_open_policy() -> Result<()> {
    let reactor = common::memory(ph_examples::registry()?)?;
    let draft = Creation::default().prepare(&ph_examples::sprint()?, reactor.identity())?;
    reactor
        .accept_creation(
            &draft.key,
            draft.actions.clone(),
            ph_reactor::Admission::Local,
            Some(json!({"creator":ALICE,"parents":[]})),
        )
        .await?;
    let open = Host::open(reactor.clone());
    open.recover().await?;
    assert!(readable(&open, None, &draft.key).await?);
    let closed = Host::new(
        reactor,
        Authorization::new(AuthorizationPolicy::DocumentPermissions, [], true),
        Credentials::default(),
    );
    closed.recover().await?;
    assert!(readable(&closed, Some(ALICE), &draft.key).await?);
    assert!(!readable(&closed, Some(BOB), &draft.key).await?);
    Ok(())
}

#[tokio::test]
async fn a_lost_caller_requirement_does_not_open_the_server() -> Result<()> {
    struct Licence;
    #[async_trait::async_trait]
    impl ph_api::gate::AccessGate for Licence {
        async fn check(&self, _: &str) -> ph_api::gate::Verdict {
            unreachable!("only the setting is tested")
        }
    }
    type Setup = fn(&mut Host);
    let required: Setup = |host| host.require_authenticated = true;
    let licensed: Setup = |host| host.access_gate = Some(std::sync::Arc::new(Licence));
    for setup in [required, licensed] {
        let reactor = common::memory(ph_examples::registry()?)?;
        let mut closed = Host::open(reactor.clone());
        setup(&mut closed);
        closed.recover().await?;
        let mut open = Host::open(reactor.clone());
        let error = open.recover().await.unwrap_err().to_string();
        assert!(error.contains("--confirm-open"), "{error}");
        // The refused start stored nothing, so the first settings still work.
        closed.recover().await?;
        open.confirm_open = true;
        open.recover().await?;
        Host::open(reactor).recover().await?;
    }
    Ok(())
}

#[tokio::test]
async fn the_processor_context_reads_everything_and_changes_nothing_more() -> Result<()> {
    let mut registry = ph_examples::registry()?;
    ph_sdk::system_models::register(&mut registry)?;
    let reactor = common::memory(registry)?;
    for policy in [
        AuthorizationPolicy::DocumentPermissions,
        AuthorizationPolicy::AdminOnly,
    ] {
        let access = Authorization::new(policy, [ALICE.into()], true);
        let host = Host::new(reactor.clone(), access, Credentials::default());
        let client = ph_sdk::Client::new(reactor.clone());
        let hidden = Creation {
            slug: format!("private-{policy:?}").to_lowercase(),
            ..Default::default()
        };
        let handle = client.create(ph_examples::SPRINT, hidden).await?;
        handle.readable().await?.ensure_applied()?;
        let doc = client.read().require(&handle.key).await?;
        let key = doc.key();
        let visitor = host.request(Identity::default());
        let server = host.processor_context();
        assert!(visitor.get(&key).await?.is_none());
        assert_eq!(server.require(&key).await?.header.id, doc.header.id);
        let filter = ph_sdk::Filter::default();
        assert!(visitor.find(&filter).await?.is_empty());
        assert!(!server.find(&filter).await?.is_empty());

        // Reading as the server gives no other right, and it does not spread.
        assert!(!server.is_admin()? && !server.is_operator()?);
        let edit = ph_sdk::Action::new("SET_GOAL", json!({"goal":"changed"}));
        for context in [&server, &visitor] {
            assert!(context.submit(&key, vec![edit.clone()]).await.is_err());
        }
        assert_eq!(server.require(&key).await?.state["global"]["goal"], "");
        let next = host.request(Identity::default());
        assert!(next.get(&key).await?.is_none());
        let signed_in = host.request(login(&host, BOB)?);
        assert!(signed_in.get(&key).await?.is_none());
        // A refusal has the name that the caller used, and not the ID.
        let slug = ph_sdk::DocumentKey::main(&doc.header.slug);
        ensure!(slug != key, "the document needs a slug");
        for refusal in [
            signed_in.require(&slug).await.err(),
            signed_in.describe(&slug).await.err(),
            signed_in.submit(&slug, vec![edit.clone()]).await.err(),
        ] {
            let refusal = format!("{:#}", refusal.expect("the document is hidden"));
            ensure!(!refusal.contains(&key.document_id), "{refusal}");
        }
        // Not even through a subgraph that the processor may query.
        let api = Api::new(host.clone())?;
        let server = server.with_indexes(api.downgrade(), ["r".into()].into());
        let query = format!(
            r#"{{document(identifier:"{}"){{document{{id}}}}}}"#,
            doc.header.id
        );
        let answer = server.query_index("r", &query, &Value::Null).await?;
        assert!(answer["data"]["document"].is_null(), "{answer}");
        let missing = json!({
            "message": format!("Document not found: {}", doc.header.id),
            "code": "NOT_FOUND",
        });
        let error = &answer["errors"][0];
        let error = json!({"message": error["message"], "code": error["extensions"]["code"]});
        assert_eq!(error, missing);
        let deep = format!("{{a(b:{}1{})}}", "[".repeat(200), "]".repeat(200));
        let refused = server.query_index("r", &deep, &Value::Null).await;
        assert!(refused.unwrap_err().to_string().contains("nested levels"));
    }
    Ok(())
}

/// All grants of a document are in the memory of the server.
#[tokio::test]
async fn a_document_has_a_number_of_grants() -> Result<()> {
    let reactor = common::memory(ph_examples::registry()?)?;
    let rules = Authorization::new(AuthorizationPolicy::DocumentPermissions, [], true);
    let host = Host::new(reactor, rules, Credentials::default());
    let alice = login(&host, ALICE)?;
    let options = Creation {
        slug: "plan".into(),
        ..Default::default()
    };
    let request = host.request(alice.clone());
    let doc = request.create(ph_examples::SPRINT, options).await?;
    let id = doc.header.id;
    let users: Vec<_> = (0..1000).map(|n| format!("0x{n:040x}")).collect();
    host.edit_permissions(|rules: &mut Authorization| {
        // The owner has a grant too.
        for user in &users[1..] {
            rules.grant(&id, user, PermissionLevel::Read);
        }
        for user in &users {
            rules.grant_operation_by(&id, "SET_GOAL", user, ALICE, "");
        }
    })
    .await?;
    let api = Api::new(host)?;
    let document = |user: &str, level: &str| {
        format!(
            r#"mutation{{grantDocumentPermission(documentIdOrSlug:"plan",userAddress:"{user}",permission:{level}){{permission}}}}"#
        )
    };
    let operation = |kind: &str, user: &str| {
        format!(
            r#"mutation{{grantOperationPermission(documentId:"plan",operationType:"{kind}",userAddress:"{user}"){{userAddress}}}}"#
        )
    };
    for query in [document(BOB, "READ"), operation("SET_GOAL", BOB)] {
        let error = run(&api, &alice, &query).await.unwrap_err().to_string();
        assert!(error.contains("The limit is 1000"), "{error}");
    }
    // Another level for one of them is no new grant.
    run(&api, &alice, &document(&users[1], "WRITE")).await?;
    run(&api, &alice, &operation("SET_GOAL", &users[1])).await?;
    run(&api, &alice, &operation("ADD_TASK", BOB)).await?;
    let revoke = format!(
        r#"mutation{{revokeDocumentPermission(documentIdOrSlug:"plan",userAddress:"{}")}}"#,
        users[2]
    );
    run(&api, &alice, &revoke).await?;
    run(&api, &alice, &document(BOB, "READ")).await?;
    Ok(())
}
