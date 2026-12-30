use crate::watched::Watched;
use anyhow::Result;
use ph_reactor::{
    Action, Admission, Creation, DocumentKey, Event, JobStatus, OperationFilter, Outcome, Plan,
    Reactor, Row, SignerTrust, Store, Subject,
};
use ph_signing::{Identity, User};
use ph_store_sqlite::SqliteStore;
use ph_wire::{AUTH, DOCUMENT, Fault, GLOBAL, Page};
use serde_json::{Value, json};
use std::path::Path;
use std::sync::{Arc, Mutex, OnceLock};

fn reactor() -> Result<Reactor> {
    Reactor::memory(ph_examples::registry()?)
}
async fn durable(path: &Path) -> Result<Reactor> {
    Reactor::builder(ph_examples::registry()?)
        .store(Arc::new(SqliteStore::open(path).await?))
        .build()
}
fn fixture() -> Vec<Row> {
    let page: Page =
        serde_json::from_str(include_str!("../../../tests/fixtures/typescript.json")).unwrap();
    page.envelopes
        .into_iter()
        .flat_map(|e| e.operations.unwrap())
        .collect()
}
fn goal(value: &str) -> Action {
    Action::new("SET_GOAL", json!({"goal":value}))
}
async fn sprint(r: &Reactor) -> Result<DocumentKey> {
    Ok(r.create(ph_examples::SPRINT, Creation::default())
        .await?
        .document()
        .await?
        .key())
}

#[tokio::test]
async fn durable_queue_reopens_before_write_and_before_publication() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("main.sqlite");
    let (id, key) = {
        let r = durable(&path).await?;
        let created = Creation {
            slug: "hello".into(),
            ..Default::default()
        }
        .prepare(&ph_examples::sprint()?, r.identity())?;
        let handle = r
            .accept(&created.key, created.actions, Admission::Local)
            .await?;
        assert_eq!(handle.info().await?.status, JobStatus::Pending);
        (handle.id, created.key)
    };
    let token = {
        let r = durable(&path).await?;
        r.pause_projections();
        assert_eq!(r.recover().await?, 1);
        let job = r.handle(&id).await?.written().await?;
        assert_eq!(job.status, JobStatus::WriteReady);
        assert!(!r.consistent(&job.consistency_token).await?);
        assert!(r.local().get(&key).await?.is_none());
        job.consistency_token
    };
    let r = durable(&path).await?;
    r.recover().await?;
    assert_eq!(
        r.handle(&id).await?.readable().await?.status,
        JobStatus::ReadReady
    );
    assert_eq!(
        r.local()
            .at(&DocumentKey::main("hello"), &token)
            .await?
            .unwrap()
            .key(),
        key
    );
    assert_eq!(r.store().head().await?, 2);
    r.recover().await?;
    assert_eq!(r.rebuild(&key).await?, r.local().require(&key).await?);
    Ok(())
}

/// Work from before the pause can still look for writes, and finds new ones.
#[tokio::test]
async fn a_pause_also_holds_for_work_that_goes_on() -> Result<()> {
    let r = reactor()?;
    r.pause_projections();
    let write = r.create(ph_examples::SPRINT, Creation::default()).await?;
    write.written().await?;
    r.project_pending().await?;
    r.recover().await?;
    let head = r.store().head().await?;
    assert_eq!(r.settled_through(head).await?, 0);
    r.resume_projections().await?;
    assert_eq!(r.settled_through(head).await?, head);
    write.readable().await?.ensure_applied()
}

#[tokio::test]
async fn delayed_publications_keep_the_order_of_their_writes() -> Result<()> {
    let r = reactor()?;
    r.pause_projections();
    let mut events = r.subscribe();
    let mut written = vec![];
    for _ in 0..12 {
        let created = Creation::default().prepare(&ph_examples::sprint()?, r.identity())?;
        r.accept(&created.key, created.actions, Admission::Local)
            .await?;
        r.recover().await?;
        written.push(created.key.document_id);
    }
    r.resume_projections().await?;
    let mut seen = vec![];
    while seen.len() < written.len() {
        if let Event::Document { key, .. } = events.recv().await? {
            seen.push(key.document_id);
        }
    }
    assert_eq!(seen, written);
    Ok(())
}

#[tokio::test]
async fn split_bootstrap_lost_response_and_forged_edit() -> Result<()> {
    let r = reactor()?;
    let rows = fixture();
    let key = rows[0].context.key();
    r.ingest("ts", &rows[..1]).await?;
    assert!(r.local().get(&key).await?.is_none());
    r.ingest("ts", &rows[1..]).await?;
    let duplicate = r.ingest("ts", &rows).await?;
    let result = duplicate.result.unwrap();
    assert_eq!((result.appended, result.duplicates), (0, 3));
    assert_eq!(r.store().head().await?, 3);
    r.wait_for(&duplicate.consistency_token).await?;
    assert_eq!(
        r.local().require(&key).await?.hash(GLOBAL),
        "0PmBwcnnumzfx6NTM2y1Qvnd3Us="
    );
    let mut bad = rows[2].clone();
    bad.operation.action.input["points"] = json!(3);
    assert!(
        r.ingest("ts", &[bad])
            .await
            .unwrap_err()
            .to_string()
            .contains("InvalidSignatureError")
    );
    assert_eq!(r.store().head().await?, 3);
    let mut branch = rows[2].clone();
    branch.context.branch = "other".into();
    branch.operation.id = branch.operation.action.operation_id(&branch.context.key());
    assert!(r.ingest("ts", &[branch]).await.is_err());
    Ok(())
}

#[tokio::test]
async fn batch_failure_releases_a_successor_and_cycles_are_rejected() -> Result<()> {
    let r = reactor()?;
    let k = sprint(&r).await?;
    let mut first = Plan {
        key: "a".into(),
        document_id_or_slug: "missing".into(),
        scope: GLOBAL.into(),
        branch: None,
        actions: vec![goal("missing")],
        depends_on: vec![],
    };
    let second = Plan {
        key: "b".into(),
        document_id_or_slug: k.document_id.clone(),
        depends_on: vec!["a".into()],
        actions: vec![goal("success")],
        ..first.clone()
    };
    let outcomes = r
        .submit_batch(vec![second.clone(), first.clone()], Admission::Local)
        .await?
        .wait()
        .await?;
    assert_eq!(outcomes["a"].status, JobStatus::Failed);
    assert_eq!(
        outcomes["a"].error_name.as_deref(),
        Some("DocumentNotFoundError")
    );
    assert_eq!(outcomes["b"].status, JobStatus::ReadReady);
    assert_eq!(outcomes["a"].meta.batch_id, outcomes["b"].meta.batch_id);
    assert_eq!(
        r.local().require(&k).await?.state[GLOBAL]["goal"],
        "success"
    );
    first.depends_on.push("b".into());
    assert!(
        r.submit_batch(vec![first, second], Admission::Local)
            .await
            .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn reordering_undo_and_domain_errors_preserve_stream_indexes() -> Result<()> {
    let r = reactor()?;
    let k = sprint(&r).await?;
    let mut late = goal("later");
    let mut early = goal("earlier");
    early.timestamp_utc_ms = "2020-01-01T12:00:00.000Z".into();
    late.timestamp_utc_ms = "2020-01-01T12:00:01.000Z".into();
    r.execute(&k, vec![late.clone()]).await?;
    let job = r.execute(&k, vec![early]).await?;
    assert_eq!(job.result.unwrap().appended, 2);
    let doc = r.local().require(&k).await?;
    assert_eq!(doc.revision(GLOBAL), 3);
    assert_eq!(doc.state[GLOBAL]["goal"], "later");
    let undo = r.local().undo_group(&k, GLOBAL, false).await?;
    assert_eq!(undo, vec![late.id]);
    let op = Action::new("RETRACT", json!({"target":undo[0]}));
    r.execute(&k, vec![op]).await?;
    assert_eq!(
        r.local().require(&k).await?.state[GLOBAL]["goal"],
        "earlier"
    );
    let bad = Action::new("COMPLETE_TASK", json!({"id":"unknown"}));
    let job = r.execute(&k, vec![bad]).await?;
    assert!(job.ensure_applied().is_err());
    let result = job.result.unwrap();
    assert!(
        matches!(result.outcomes.values().next().unwrap(),Outcome::ReducerError{code:Some(code),..} if code=="MISSING_TASK")
    );
    let filter = OperationFilter {
        scopes: Some(vec![GLOBAL.into()]),
        effective: true,
        ..Default::default()
    };
    assert_eq!(r.local().operations(&k, &filter).await?.len(), 4);
    assert_eq!(r.rebuild(&k).await?, r.local().require(&k).await?);
    Ok(())
}

#[tokio::test]
async fn revocation_takes_effect_while_projections_are_paused() -> Result<()> {
    let r = reactor()?;
    let k = sprint(&r).await?;
    let external = r.view(Subject::default());
    let read = json!({"id":"read","effect":"allow","description":"","capability":{"can":"read"},"principal":{"anyone":true}});
    let grant = Action::scoped(
        AUTH,
        "INITIALIZE_AUTH",
        json!({"version":1,"grants":[read]}),
    );
    let job = r.execute(&k, vec![grant]).await?;
    job.ensure_applied()?;
    assert!(external.get(&k).await?.is_some());
    let outsider = Identity::ephemeral();
    let mut unsigned = goal("unauthorized");
    outsider.sign(&k.document_id, &mut unsigned, "")?;
    let revisions = r.local().require(&k).await?.revisions;
    let job = r
        .submit_as(&k, vec![unsigned], Admission::Client(Subject::default()))
        .await?;
    let refused = job.readable().await.unwrap_err();
    assert!(Fault::ACTION_DENIED.caused(&refused), "{refused:#}");
    assert_eq!(job.info().await?.status, JobStatus::Failed);
    assert_eq!(r.local().require(&k).await?.revisions, revisions);
    assert_eq!(external.require(&k).await?.state[GLOBAL]["goal"], "");
    r.pause_projections();
    let revoke = Action::scoped(AUTH, "REMOVE_GRANT", json!({"id":"read"}));
    let write = r.submit(&k, vec![revoke]).await?;
    write.written().await?.ensure_applied()?;
    assert!(external.get(&k).await?.is_none());
    assert!(
        external
            .operations(&k, &OperationFilter::default())
            .await?
            .is_empty()
    );
    assert!(external.job(&write.id).await?.is_none());
    r.resume_projections().await?;
    // The creator retains authority over the policy, not a read bypass.
    assert!(r.local().get(&k).await?.is_none());
    let grant = Action::scoped(
        AUTH,
        "SET_GRANT",
        json!({"grant":{
            "id":"owner","effect":"allow","description":"Read as owner",
            "capability":{"can":"read"},"principal":{"address":r.identity().user().address}
        }}),
    );
    r.execute(&k, vec![grant]).await?.ensure_applied()?;
    assert!(external.get(&k).await?.is_none());
    assert!(r.local().get(&k).await?.is_some());
    Ok(())
}

/// The small record of the permissions decides, and a rule that looks at the
/// state gets the state of the last commit.
#[tokio::test]
async fn a_reader_loses_a_document_with_the_commit_that_says_so() -> Result<()> {
    let store = Watched::new(Arc::new(ph_reactor::MemoryStore::default()));
    let r = Reactor::builder(ph_examples::registry()?)
        .store(store.clone())
        .build()?;
    let guest = Subject {
        address: Some("0xabc".into()),
        key: None,
    };
    let grant = |id: &str, can: &str, principal: Value, when: Value| {
        let mut grant = json!({"id":id,"effect":"allow","description":"",
            "capability":{"can":can,"scope":"*"},"principal":principal});
        if !when.is_null() {
            grant["where"] = when;
        }
        grant
    };
    let open = json!({"eq":[{"attr":"doc.global.goal"},{"lit":"open"}]});
    for (when, end) in [
        (
            Value::Null,
            Action::scoped(AUTH, "REMOVE_GRANT", json!({"id":"guest"})),
        ),
        (open, goal("closed")),
    ] {
        let by_state = !when.is_null();
        let key = sprint(&r).await?;
        let owner = json!({"address":r.identity().user().address});
        let guests = json!({"address":guest.address});
        let grants = [
            grant("owner", "execute", owner, Value::Null),
            grant("guest", "read", guests, when),
        ];
        let rules = json!({"version":1,"grants":grants});
        let init = Action::scoped(AUTH, "INITIALIZE_AUTH", rules);
        for action in [goal("open"), init] {
            r.execute(&key, vec![action]).await?.ensure_applied()?;
        }
        let reader = r.view(guest.clone());
        store.take_documents();
        store.take_heads();
        assert_eq!(reader.require(&key).await?.state[GLOBAL]["goal"], "open");
        assert_eq!(store.take_documents().len(), 1);
        assert_eq!(store.take_heads().len(), usize::from(by_state));

        // The view stays the one before the commit.
        r.pause_projections();
        let end = r.submit(&key, vec![end]).await?;
        end.written().await?.ensure_applied()?;
        assert!(r.local().get(&key).await?.is_some());
        assert_eq!(reader.get(&key).await?, None);
        assert_eq!(reader.get_bare(&key).await?, None);
        assert_eq!(reader.outline(&key, true).await?, None);
        assert_eq!(reader.processor_document(&key, None).await?, None);
        assert_eq!(reader.access(&key).await?, Default::default());
        assert!(reader.job(&end.id).await?.is_none());
        assert!(
            reader
                .operations(&key, &Default::default())
                .await?
                .is_empty()
        );
        r.resume_projections().await?;
        end.readable().await?;
        assert_eq!(reader.get(&key).await?, None);

        // A store of an earlier version has no such record.
        let mut batch = ph_store::Commit::default();
        batch.delete("reactor.access", key.storage_key());
        store.commit(batch).await?;
        assert_eq!(reader.get(&key).await?, None);
        assert!(r.local().get(&key).await?.is_some());
    }
    Ok(())
}

/// The host asks a service about the signer of an edit, and an earlier job of
/// the document ends before the answer comes.
#[tokio::test]
async fn an_edit_sees_a_permission_that_came_during_its_admission() -> Result<()> {
    #[derive(Default)]
    struct Service(OnceLock<(Reactor, DocumentKey, Mutex<Option<Action>>)>);
    #[async_trait::async_trait]
    impl SignerTrust for Service {
        async fn authorize(&self, action: &Action) -> Result<Option<String>> {
            if action.kind == "SET_GOAL"
                && let Some((r, key, earlier)) = self.0.get()
            {
                let earlier = earlier.lock().unwrap().take();
                if let Some(earlier) = earlier {
                    r.execute(key, vec![earlier]).await?.ensure_applied()?;
                    crate::idle::idle(r).await;
                }
            }
            let user = &json!(action)["context"]["signer"]["user"];
            Ok(user["address"].as_str().map(str::to_owned))
        }
    }
    let service = Arc::new(Service::default());
    let r = Reactor::builder(ph_examples::registry()?)
        .trust(service.clone())
        .build()?;
    let key = sprint(&r).await?;
    let grant = |id: &str, address: &str| {
        json!({"id":id,"effect":"allow","description":"",
            "capability":{"can":"execute","scope":"*"},"principal":{"address":address}})
    };
    let guest = User {
        address: "0xabc".into(),
        network_id: "eip155".into(),
        chain_id: 1,
    };
    let signing = ph_identity::AppKey::generate().signing_key();
    let guest = Identity::from_key(signing, "test", guest);
    let rules = json!({"version":1,"grants":[grant("owner", &r.identity().user().address)]});
    let init = Action::scoped(AUTH, "INITIALIZE_AUTH", rules);
    r.execute(&key, vec![init]).await?.ensure_applied()?;

    let mut edit = goal("allowed");
    guest.sign_for(&key.document_id, &key.branch, &mut edit, "")?;
    let error = r.execute(&key, vec![edit]).await.unwrap_err();
    assert!(Fault::ACTION_DENIED.caused(&error), "{error:#}");

    let allow = json!({"grant":grant("guest", "0xabc")});
    let allow = Action::scoped(AUTH, "SET_GRANT", allow);
    let place = (r.clone(), key.clone(), Mutex::new(Some(allow)));
    assert!(service.0.set(place).is_ok());
    let mut edit = goal("allowed");
    // Its author wrote it after the permission.
    let time = ph_wire::parse_millis(&ph_wire::timestamp())? + 10_000;
    edit.timestamp_utc_ms = ph_wire::millis_iso(time)?;
    guest.sign_for(&key.document_id, &key.branch, &mut edit, "")?;
    r.execute(&key, vec![edit]).await?.ensure_applied()?;
    let document = r.local().require(&key).await?;
    assert_eq!(document.state[GLOBAL]["goal"], "allowed");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_authors_are_serialized_across_sqlite_handles() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("shared.db");
    let a = durable(&path).await?;
    let b = durable(&path).await?;
    let key = sprint(&a).await?;
    let mut tasks = vec![];
    for i in 0..12 {
        let r = if i % 2 == 0 { a.clone() } else { b.clone() };
        let k = key.clone();
        tasks.push(tokio::spawn(async move {
            let action = Action::new("ADD_TASK", json!({"id":i.to_string(),"title":"test"}));
            r.execute(&k, vec![action]).await?.ensure_applied()
        }));
    }
    for task in tasks {
        task.await??;
    }
    let doc = a.local().require(&key).await?;
    assert_eq!(doc.state[GLOBAL]["tasks"].as_array().unwrap().len(), 12);
    assert_eq!(b.rebuild(&key).await?, doc);
    let delete = Action::scoped(
        DOCUMENT,
        "DELETE_DOCUMENT",
        json!({"documentId":key.document_id}),
    );
    let before = a
        .local()
        .operations(&key, &OperationFilter::default())
        .await?;
    a.execute(&key, vec![delete]).await?.ensure_applied()?;
    a.purge(&key.document_id).await?;
    assert!(b.ingest("delayed", &before).await.is_err());
    assert!(b.store().feed(0, 512).await?.is_empty());
    Ok(())
}

#[test]
fn renown_delegation_checks_both_signatures_the_enclosing_document_and_target_environment()
-> Result<()> {
    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("../../ph-identity/tests/fixtures/renown.json"))?;
    let a = ph_wire::action_from_json(fixture["action"].clone())?;
    let key = DocumentKey::main("sample");
    let env = fixture["environment"].as_str().unwrap();
    let verified = ph_reactor::check_signature(&key, &a, Some(env))?.unwrap();
    assert_eq!(
        verified,
        fixture["action"]["context"]["signer"]["user"]["address"]
    );
    assert!(ph_reactor::check_signature(&key, &a, Some("unrelated")).is_err());
    assert!(ph_reactor::check_signature(&DocumentKey::main("foreign"), &a, None).is_err());
    Ok(())
}

#[tokio::test]
async fn counted_undo_is_atomic_and_peer_delivery_can_reverse_the_target_order() -> Result<()> {
    let r = reactor()?;
    let k = sprint(&r).await?;
    let first = goal("one");
    let second = goal("two");
    let old = second.id.clone();
    let expanded = r
        .local()
        .expand_retractions(
            &k,
            vec![first, second, Action::new("UNDO", json!({"count":2}))],
        )
        .await?;
    assert_eq!(expanded[2].len(), 2);
    let job = r
        .execute(&k, expanded.into_iter().flatten().collect())
        .await?;
    job.ensure_applied()?;
    let doc = r.local().require(&k).await?;
    assert_eq!(doc.state[GLOBAL]["goal"], "");
    let stale = vec![
        goal("must not land"),
        Action::new("RETRACT", json!({"target":old})),
    ];
    let error = r.execute(&k, stale).await.unwrap_err();
    assert!(format!("{error:#}").contains("target-retracted"));
    assert_eq!(doc.revisions, r.local().require(&k).await?.revisions);
    assert!(
        r.execute(
            &k,
            vec![Action::new("RETRACT", json!({"target":"missing"}))]
        )
        .await
        .is_err()
    );
    let peer = reactor()?;
    let rows = r
        .local()
        .operations(&k, &OperationFilter::default())
        .await?;
    for predicate in [0, 1, 2] {
        let subset = rows
            .iter()
            .filter(|r| {
                let group = if r.context.scope == DOCUMENT {
                    0
                } else if r.operation.action.kind == "RETRACT" {
                    1
                } else {
                    2
                };
                predicate == group
            })
            .cloned()
            .collect::<Vec<_>>();
        peer.ingest("late", &subset).await?.ensure_applied()?;
    }
    assert_eq!(peer.local().require(&k).await?.state, doc.state);
    let redo = r
        .local()
        .expand_retractions(&k, vec![Action::new("REDO", json!({"count":2}))])
        .await?;
    r.execute(&k, redo.into_iter().flatten().collect())
        .await?
        .ensure_applied()?;
    assert_eq!(r.local().require(&k).await?.state[GLOBAL]["goal"], "two");
    Ok(())
}

#[tokio::test]
async fn operations_use_scope_cursors_and_physical_indexes_for_sparse_matches() -> Result<()> {
    let r = reactor()?;
    let k = sprint(&r).await?;
    let view = r.local();
    r.execute(
        &k,
        vec![
            goal("first"),
            Action::new("ADD_TASK", json!({"id":"item","title":"A"})),
            goal("third"),
        ],
    )
    .await?
    .ensure_applied()?;
    let all = OperationFilter::default();
    let first = view.operation_page(&k, &all, "", Some(1)).await?;
    assert_eq!(first.items.len(), 2);
    assert_eq!(
        first.next_cursor.as_deref(),
        Some(r#"c:{"document":"1","global":"1"}"#)
    );
    let second = view
        .operation_page(&k, &all, first.next_cursor.as_deref().unwrap(), Some(1))
        .await?;
    assert_eq!(second.items.len(), 2);
    assert_eq!(second.next_cursor.as_deref(), Some(r#"c:{"global":"2"}"#));
    let last = view
        .operation_page(&k, &all, second.next_cursor.as_deref().unwrap(), Some(1))
        .await?;
    assert_eq!(last.items.len(), 1);
    assert!(last.next_cursor.is_none());
    assert!(last.has_previous);
    let goals = OperationFilter {
        scopes: Some(vec![GLOBAL.into()]),
        action_types: Some(vec!["SET_GOAL".into()]),
        ..Default::default()
    };
    let first = view.operation_page(&k, &goals, "0", Some(1)).await?;
    assert_eq!(first.next_cursor.as_deref(), Some("1"));
    let last = view.operation_page(&k, &goals, "1", Some(1)).await?;
    assert_eq!(last.items[0].index, 2);
    assert_eq!(last.items[0].action.input["goal"], "third");
    assert!(
        view.operation_page(&k, &goals, r#"c:{"document":"0"}"#, Some(1))
            .await?
            .items
            .is_empty()
    );
    assert!(view.operation_page(&k, &all, "c:{", Some(1)).await.is_err());
    assert!(view.operation_page(&k, &all, "", Some(0)).await.is_err());
    Ok(())
}

#[tokio::test]
async fn inspector_observes_fifo_and_detects_a_stale_read_projection_without_writes() -> Result<()>
{
    let r = reactor()?;
    let key = sprint(&r).await?;
    assert!(r.validate_document(&key).await?.is_consistent);
    r.pause_queue();
    let w = r.submit(&key, vec![goal("confidential payload")]).await?;
    let pending = r.queue_state().await?;
    assert!(pending.is_paused);
    assert_eq!(pending.total_pending, 1);
    assert_eq!(pending.pending_jobs[0].action_count, 1);
    assert!(!serde_json::to_string(&pending)?.contains("confidential"));
    r.pause_projections();
    assert_eq!(r.resume_queue().await?, 1);
    w.written().await?;
    assert_eq!(r.queue_state().await?.total_pending, 0);
    let history = r.history(&key).await?;
    let head = r.store().head().await?;
    let stale = r.validate_document(&key).await?;
    assert!(!stale.is_consistent);
    assert_eq!(stale.snapshot_issues.len(), 1);
    assert!(stale.keyframe_issues.is_empty());
    r.rebuild(&key).await?;
    r.resume_projections().await?;
    w.readable().await?;
    assert!(r.validate_document(&key).await?.is_consistent);
    assert_eq!(r.store().head().await?, head);
    assert_eq!(
        json!(r.history(&key).await?.streams),
        json!(history.streams)
    );
    Ok(())
}

#[tokio::test]
async fn append_checkpoints_match_replay_recover_from_damage_and_handle_late_writes() -> Result<()>
{
    use std::sync::atomic::{AtomicUsize, Ordering};
    let evaluations = Arc::new(AtomicUsize::new(0));
    let count = evaluations.clone();
    let executable = ph_examples::sprint()?;
    let mut registry = ph_model::Registry::new();
    registry.register(ph_model::Model::new(
        executable.definition().clone(),
        1,
        move |state, action, context| {
            count.fetch_add(1, Ordering::Relaxed);
            executable.reduce(state, action, context)
        },
    )?)?;
    let r = Reactor::memory(registry)?;
    let key = sprint(&r).await?;
    let start = ph_wire::parse_millis(&ph_wire::timestamp())? + 1000;
    let timed = |i: i64, value: &str| -> Result<Action> {
        let mut a = goal(value);
        a.timestamp_utc_ms = ph_wire::millis_iso(start + i * 10)?;
        Ok(a)
    };
    for i in 0..32 {
        r.submit(&key, vec![timed(i, &i.to_string())?])
            .await?
            .readable()
            .await?;
    }
    assert_eq!(
        evaluations.load(Ordering::Relaxed),
        32,
        "old edits were reduced on append"
    );
    assert!(r.validate_document(&key).await?.is_consistent);
    let mut broken = r.store().get("reactor.head", &key.storage_key()).await?;
    let head = broken.value.as_mut().unwrap();
    assert!(head["checkpoint"]["checksum"].is_string());
    head["checkpoint"]["checksum"] = "damaged".into();
    head["document"]["state"][GLOBAL]["goal"] = "ignore this".into();
    let mut corrupt = ph_store::Commit::default();
    corrupt
        .guard("reactor.head", key.storage_key(), broken.revision)
        .put("reactor.head", key.storage_key(), head.clone());
    r.store().commit(corrupt).await?;
    let issues = r.validate_document(&key).await?;
    assert_eq!(issues.keyframe_issues.len(), 2);
    evaluations.store(0, Ordering::Relaxed);
    let mut header = Action::new("SET_NAME", json!({"name":"Signed"}));
    header.timestamp_utc_ms = ph_wire::millis_iso(start + 400)?;
    let fixed = r.submit(&key, vec![header]).await?.document().await?;
    assert_eq!(fixed.state[GLOBAL]["goal"], "31");
    assert_eq!(evaluations.load(Ordering::Relaxed), 32);
    assert!(r.validate_document(&key).await?.is_consistent);
    for i in [50, 51, 47, 49, 50, 90, 91] {
        let mut first = timed(i, "a")?;
        let mut second = timed(i, "b")?;
        first.id = format!("{}~ug:g{i}", first.id);
        second.id = format!("{}~ug:g{i}", second.id);
        let live = r
            .submit(&key, vec![second, first])
            .await?
            .document()
            .await?;
        let full = r.replay(&key).await?;
        assert_eq!(live, full.document);
        assert_eq!(r.local().targets(&key, GLOBAL).await?, full.targets[GLOBAL]);
        assert!(r.validate_document(&key).await?.is_consistent);
    }
    let target = r.local().targets(&key, GLOBAL).await?.undo_target.unwrap();
    let mut retract = Action::new("RETRACT", json!({"target":target}));
    retract.timestamp_utc_ms = ph_wire::millis_iso(start + 1100)?;
    r.submit(&key, vec![retract]).await?.readable().await?;
    assert!(r.local().targets(&key, GLOBAL).await?.redo_target.is_some());
    let mut invalid = Action::new("COMPLETE_TASK", json!({"id":"unknown"}));
    invalid.timestamp_utc_ms = ph_wire::millis_iso(start + 1200)?;
    r.submit(&key, vec![invalid]).await?.readable().await?;
    assert!(r.validate_document(&key).await?.is_consistent);
    assert!(r.local().targets(&key, GLOBAL).await?.redo_target.is_some());
    r.submit(&key, vec![timed(130, "resume")?])
        .await?
        .readable()
        .await?;
    assert!(r.local().targets(&key, GLOBAL).await?.redo_target.is_none());
    assert!(r.validate_document(&key).await?.is_consistent);
    Ok(())
}

#[tokio::test]
async fn direct_deletion_reads_follow_document_decisions_and_never_survive_purge() -> Result<()> {
    for decisions in [true, false] {
        let mut config = ph_reactor::Config::default();
        config.replay.document_decisions = decisions;
        config.replay.auth_enforcement = decisions;
        config.replay.auth_groups = decisions;
        config.replay.auth_conditions = decisions;
        let r = Reactor::builder(ph_examples::registry()?)
            .config(config)
            .build()?;
        let k = sprint(&r).await?;
        let view = r.local();
        assert!(view.is_served(&k, None).await?);
        r.execute(
            &k,
            vec![Action::scoped(
                DOCUMENT,
                "DELETE_DOCUMENT",
                json!({"documentId": k.document_id}),
            )],
        )
        .await?
        .ensure_applied()?;
        assert_eq!(view.is_served(&k, None).await?, decisions);
        let doc = view.get_by_id_or_slug(&k, None).await?;
        assert_eq!(doc.is_some_and(|d| d.deleted()), decisions);
        assert_eq!(view.resolve_id_or_slug(&k).await.is_ok(), decisions);
        assert!(view.get(&k).await?.is_none());
        assert!(view.find(&Default::default()).await?.is_empty());
        assert!(
            view.get_many(std::slice::from_ref(&k), None, None)
                .await
                .is_err()
        );
        let hidden = view.clone().with_permissions(|_, _| false);
        assert!(!hidden.is_served(&k, None).await?);
        assert!(hidden.get_by_id_or_slug(&k, None).await?.is_none());
        r.purge(&k.document_id).await?;
        assert!(!view.is_served(&k, None).await?);
        assert!(view.get_by_id_or_slug(&k, None).await?.is_none());
    }
    Ok(())
}

/// Nobody reads the messages of a model by default, so they do not stay.
#[tokio::test]
async fn messages_of_a_model_stay_only_when_the_host_asks_for_them() -> Result<()> {
    use ph_store::Store as _;
    #[derive(Default, serde::Serialize, serde::Deserialize, ph_model::ModelType)]
    struct Bell {
        rings: u32,
    }
    for kept in [false, true] {
        let bell = ph_model::ModelBuilder::new("lab/bell", "Bell", 1, Bell::default())
            .global::<ph_model::Empty>("bell", "ring", |bell, _, ctx| {
                bell.rings += 1;
                for to in ["door", "phone"] {
                    ctx.dispatch(json!({"to": to, "ring": bell.rings}));
                }
                Ok(())
            })
            .build()?;
        let mut registry = ph_model::Registry::default();
        registry.register(bell)?;
        let store = Arc::new(ph_store::MemoryStore::default());
        let config = ph_reactor::Config {
            store_dispatches: kept,
            ..ph_reactor::Config::default()
        };
        let r = Reactor::builder(registry)
            .store(store.clone())
            .config(config)
            .build()?;
        let bell = r.create("lab/bell", Default::default()).await?;
        let key = bell.document().await?.key();
        r.execute(&key, vec![Action::new("RING", json!({}))])
            .await?;
        let rows = store.scan("reactor.dispatch", "", None, 10).await?;
        let found = r.dispatches(10).await?;
        assert_eq!(
            (rows.len(), found.len()),
            if kept { (2, 2) } else { (0, 0) }
        );
        for (n, (id, message)) in found.iter().enumerate() {
            let to = ["door", "phone"][n];
            assert_eq!(message.body, json!({"to": to, "ring": 1}));
            assert_eq!((&message.key, message.index), (&key, n));
            r.ack_dispatch(id).await?;
            assert_eq!(r.dispatches(10).await?.len(), 1 - n);
        }
    }
    Ok(())
}

/// A job with one denied action stores nothing. The operation of a peer stays
/// in the history with the reason.
#[tokio::test]
async fn only_a_peer_can_bring_a_denied_operation() -> Result<()> {
    let r = reactor()?;
    let k = sprint(&r).await?;
    let anyone = json!({"id":"read","effect":"allow","description":"","capability":{"can":"read"},
        "principal":{"anyone":true}});
    let auth = json!({"id":"auth","effect":"allow","description":"",
        "capability":{"can":"execute","scope":AUTH},"principal":{"anyone":true}});
    let init = json!({"version":1,"grants":[anyone,auth]});
    let init = Action::scoped(AUTH, "INITIALIZE_AUTH", init);
    r.execute(&k, vec![init]).await?.ensure_applied()?;
    let before = json!(r.local().require(&k).await?);
    let allowed = || Action::scoped(AUTH, "REMOVE_GRANT", json!({"id":"read"}));
    for actions in [vec![allowed(), goal("no")], vec![goal("no"), allowed()]] {
        let refused = r.execute(&k, actions).await.unwrap_err();
        assert!(Fault::ACTION_DENIED.caused(&refused), "{refused:#}");
        assert!(refused.to_string().contains("SET_GOAL"), "{refused}");
        assert_eq!(json!(r.local().require(&k).await?), before);
    }

    let mut action = goal("no");
    r.identity().sign(&k.document_id, &mut action, "")?;
    let id = action.operation_id(&k);
    let peer = Admission::Peer {
        channel: "peer".into(),
        document_type: ph_examples::SPRINT.into(),
    };
    let job = r.submit_as(&k, vec![action.clone()], peer).await?;
    let result = job.readable().await?.result.unwrap();
    assert!(matches!(result.outcomes[&id], Outcome::Denied { .. }));
    let rows = r.replay(&k).await?.rows;
    let row = rows.iter().find(|row| row.id == id).unwrap();
    assert!(row.denied_reason.is_some());
    // It is no new write for the client that sends it again.
    let again = r.execute(&k, vec![action]).await?;
    assert_eq!(again.result.unwrap().duplicates, 1);
    r.check().await?.passed()
}
