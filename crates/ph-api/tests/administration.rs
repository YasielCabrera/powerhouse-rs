use anyhow::{Result, ensure};
use ph_api::{Api, Host, Identity, Value, json};
use ph_identity::{AppKey, Authorization, AuthorizationPolicy, Claims, Credentials};
use ph_sdk::{Creation, Reactor};
use std::time::{SystemTime, UNIX_EPOCH};

const ALICE: &str = "0x000000000000000000000000000000000000aaaa";
const BOB: &str = "0x000000000000000000000000000000000000bbbb";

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
    let reactor = Reactor::memory(ph_examples::registry()?)?;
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
    let reactor = Reactor::memory(ph_examples::registry()?)?;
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
    let reactor = Reactor::memory(ph_examples::registry()?)?;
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
            .any(|e| e.message.contains("FORBIDDEN")),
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
    use ph_reactor::{Admission, CREATED};
    for committed in [false, true] {
        let reactor = Reactor::memory(ph_examples::registry()?)?;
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

#[tokio::test]
async fn inheritance_tracks_committed_links_even_before_projection_or_after_restart() -> Result<()>
{
    use ph_identity::PermissionLevel;
    use ph_sdk::Relationship;
    let reactor = Reactor::memory(ph_examples::registry()?)?;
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
        Reactor::builder(ph_examples::registry()?)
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
    use ph_sync::{Remote, SyncManager};
    use std::time::Duration;
    let r = Reactor::memory(ph_examples::registry()?)?;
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
    let node = Reactor::memory(ph_examples::registry()?)?;
    let sync = SyncManager::new(node.clone());
    let remote = Remote::drive("network", &root.document_id);
    let limit = Duration::from_secs(4);
    sync.sync(&remote, &peer, limit).await?;
    let rel = Relationship::new(&root, &hidden.document_id, "child");
    node.execute(&root, vec![rel.action("ADD_RELATIONSHIP")])
        .await?
        .ensure_applied()?;
    let denied = sync.sync(&remote, &peer, limit).await.unwrap_err();
    assert!(format!("{denied:#}").contains("Forbidden"), "{denied:#}");
    assert!(r.local().edges(&root, false, None).await?.is_empty());
    assert!(!bob.can_change(&hidden.document_id, "SET_NAME"));
    alice
        .grant(&hidden.document_id, BOB, PermissionLevel::Write)
        .await?;
    sync.sync(&remote, &peer, limit).await?;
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
    let r = Reactor::memory(ph_examples::registry()?)?;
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
async fn batch_id_lists_respect_selection_and_are_budgeted_before_writing() -> Result<()> {
    use ph_reactor::{Action, Plan};
    let r = Reactor::builder(ph_examples::registry()?)
        .config(ph_reactor::Config {
            max_job_bytes: 8192,
            ..Default::default()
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
