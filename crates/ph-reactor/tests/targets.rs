//! A RemoteReactorClient creates a file with one job on the child which
//! includes an ADD_RELATIONSHIP signed against the parent.
use crate::idle;
use anyhow::Result;
use ph_reactor::{Action, Admission, Creation, DocumentKey, JobStatus, Reactor};
use ph_store_sqlite::SqliteStore;
use ph_wire::DOCUMENT;
use serde_json::json;
use std::{path::Path, sync::Arc};

async fn open(path: &Path) -> Result<Reactor> {
    Reactor::builder(ph_examples::registry()?)
        .store(Arc::new(SqliteStore::open(path).await?))
        .build()
}

fn create(r: &Reactor, parent: &DocumentKey) -> Result<(DocumentKey, Vec<Action>)> {
    let doc = Creation::default().prepare(&ph_examples::sprint()?, r.identity())?;
    let mut actions = doc.actions;
    let mut add = Action::scoped(
        DOCUMENT,
        "ADD_RELATIONSHIP",
        json!({"sourceId":parent.document_id,"targetId":doc.key.document_id,"relationshipType":"child"}),
    );
    r.identity()
        .sign_for(&parent.document_id, &parent.branch, &mut add, "")?;
    actions.push(add);
    Ok((doc.key, actions))
}

#[tokio::test]
async fn crash_before_execution_then_before_publishing_keeps_both_streams_consistent() -> Result<()>
{
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("reactor.sqlite");
    let (parent, child, id, ids) = {
        let r = open(&path).await?;
        let parent = r
            .create(ph_examples::DRIVE, Creation::default())
            .await?
            .document()
            .await?
            .key();
        idle::idle(&r).await;
        let (child, actions) = create(&r, &parent)?;
        let ids: Vec<_> = actions.iter().map(|action| action.id.clone()).collect();
        let h = r
            .accept(&child, actions, Admission::Client(r.subject()))
            .await?;
        assert_eq!(r.queue_state().await?.total_pending, 1);
        (parent, child, h.id, ids)
    };
    let token = {
        let r = open(&path).await?;
        r.pause_projections();
        assert_eq!(r.run(&parent).await?, 1);
        let job = r.job(&id).await?.unwrap();
        assert_eq!(job.status, JobStatus::WriteReady);
        assert_eq!(
            job.consistency_token
                .coordinates
                .iter()
                .map(|c| (c.document_id.as_str(), c.operation_index))
                .collect::<Vec<_>>(),
            [
                (child.document_id.as_str(), 0),
                (child.document_id.as_str(), 1),
                (parent.document_id.as_str(), 2)
            ]
        );
        assert_eq!(job.result.unwrap().operations.len(), 3);
        assert!(r.local().get(&child).await?.is_none());
        assert!(r.local().require(&parent).await?.relationships.is_empty());
        assert!(!r.consistent(&job.consistency_token).await?);
        job.consistency_token
    };
    let r = open(&path).await?;
    r.recover().await?;
    assert!(r.consistent(&token).await?);
    let doc = r.local().require(&child).await?;
    let drive = r.local().require(&parent).await?;
    assert_eq!(drive.relationships[0].target_id, doc.header.id);
    assert!(doc.relationships.is_empty());
    assert_eq!(r.history(&child).await?.streams[DOCUMENT].len(), 2);
    assert_eq!(r.history(&parent).await?.streams[DOCUMENT].len(), 3);
    let job = r.job(&id).await?.unwrap();
    assert_eq!(job.status, JobStatus::ReadReady);
    let operations = job.result.unwrap().operations;
    let order: Vec<_> = operations.iter().map(|op| op.action.id.clone()).collect();
    assert_eq!(order, ids);
    for op in operations {
        let target = op.action.write_key(&child);
        ph_signing::verify_for(&target.document_id, &target.branch, &op.action)?;
        assert_eq!(op.action.operation_id(&target), op.id);
    }
    let hidden = parent.document_id.clone();
    let view = r.local().with_permissions(move |_, id| id != hidden);
    let filtered = view.job(&id).await?.unwrap();
    assert_eq!(filtered.consistency_token.coordinates.len(), 2);
    assert!(
        filtered
            .consistency_token
            .coordinates
            .iter()
            .all(|c| c.document_id == child.document_id)
    );
    assert_eq!(filtered.consistency_token.coordinates[1].operation_index, 1);
    let result = filtered.result.unwrap();
    assert_eq!(result.operations.len(), 2);
    assert_eq!(result.outcomes.len(), 2);
    r.verify_projections().await?;
    Ok(())
}

#[tokio::test]
async fn invalid_signature_missing_parent_and_cross_stream_load_cannot_leave_a_child() -> Result<()>
{
    let r = Reactor::memory(ph_examples::registry()?)?;
    let parent = DocumentKey::main("absent");
    let (key, actions) = create(&r, &parent)?;
    let mut altered = actions.clone();
    altered[2].input["sourceId"] = json!(key.document_id);
    let error = r
        .accept(&key, altered, Admission::Client(r.subject()))
        .await
        .err()
        .unwrap();
    assert!(format!("{error:#}").contains("InvalidSignatureError"));
    let peer = Admission::Peer {
        channel: "not-the-parent".into(),
        document_type: ph_examples::SPRINT.into(),
    };
    assert!(r.accept(&key, actions.clone(), peer).await.is_err());
    assert_eq!(r.queue_state().await?.total_pending, 0);
    let handle = r
        .submit_as(&key, actions, Admission::Client(r.subject()))
        .await?;
    let failed = handle.wait_status(true).await?;
    assert_eq!(failed.status, JobStatus::Failed);
    assert!(failed.consistency_token.coordinates.is_empty());
    assert!(r.local().get(&key).await?.is_none());
    assert_eq!(r.store().head().await?, 0);
    assert_eq!(r.queue_state().await?.total_pending, 0);
    Ok(())
}

#[tokio::test]
async fn a_page_of_the_queue_has_its_size_and_the_totals_of_all_jobs() -> Result<()> {
    let r = Reactor::memory(ph_examples::registry()?)?;
    let parent = r.create(ph_examples::DRIVE, Creation::default()).await?;
    let parent = parent.document().await?.key();
    r.pause_queue();
    for _ in 0..3 {
        let (key, actions) = create(&r, &parent)?;
        let client = Admission::Client(r.subject());
        r.accept(&key, actions, client).await?;
    }
    let page = r.queue_page(2).await?;
    assert!(page.is_paused);
    assert_eq!((page.total_pending, page.pending_jobs.len()), (3, 2));
    for job in &page.pending_jobs {
        assert_eq!(job.kind, "execute");
        assert!(job.action_count > 0 && !job.scope.is_empty());
        assert!(!job.created_at.is_empty());
    }
    let all = r.queue_state().await?;
    assert_eq!((all.total_pending, all.pending_jobs.len()), (3, 3));
    r.resume_queue().await?;
    assert!(!r.queue_page(0).await?.is_paused);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn simultaneous_creations_do_not_skip_a_queue_position() -> Result<()> {
    let r = Reactor::memory(ph_examples::registry()?)?;
    let parent = r
        .create(ph_examples::DRIVE, Creation::default())
        .await?
        .document()
        .await?
        .key();
    let mut set = tokio::task::JoinSet::new();
    for _ in 0..12 {
        let r = r.clone();
        let (key, actions) = create(&r, &parent)?;
        set.spawn(async move {
            let h = r
                .submit_as(&key, actions, Admission::Client(r.subject()))
                .await?;
            h.readable().await?.ensure_applied()
        });
    }
    while let Some(task) = set.join_next().await {
        task??;
    }
    assert_eq!(r.local().require(&parent).await?.relationships.len(), 12);
    assert_eq!(r.queue_state().await?.total_pending, 0);
    Ok(())
}
