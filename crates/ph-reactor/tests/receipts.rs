//! Receipts of finished jobs are deleted after their retention time. The log
//! still recognizes a repeated action, and nothing that waits loses a receipt.
use anyhow::Result;
use ph_reactor::{
    Action, Admission, Config, Creation, DocumentKey, JobStatus, MemoryStore, Outcome, Plan,
    Reactor, Store, Sweep,
};
use ph_store::Commit;
use serde_json::json;
use std::{sync::Arc, time::Duration};

fn open(store: &Arc<MemoryStore>, retention: Option<Duration>) -> Result<Reactor> {
    let config = Config {
        job_retention: retention,
        ..Config::default()
    };
    Reactor::builder(ph_examples::registry()?)
        .config(config)
        .store(store.clone())
        .build()
}
/// Every finished receipt is already expired.
const NOW: Option<Duration> = Some(Duration::ZERO);

async fn sprint(r: &Reactor) -> Result<DocumentKey> {
    let job = r.create(ph_examples::SPRINT, Creation::default()).await?;
    Ok(job.document().await?.key())
}
fn goal(text: &str) -> Action {
    Action::new("SET_GOAL", json!({"goal":text}))
}
fn plan(name: &str, key: &DocumentKey, parents: &[&str]) -> Plan {
    serde_json::from_value(json!({
        "key":name,"documentIdOrSlug":key.document_id,"actions":[goal(name)],"scope":"global","dependsOn":parents
    }))
    .unwrap()
}
async fn left(store: &MemoryStore, namespace: &str) -> Result<usize> {
    Ok(store.scan(namespace, "", None, 1024).await?.len())
}

/// The keys of a namespace, also of deleted records.
async fn stored(store: &MemoryStore, namespace: &str) -> Result<Vec<String>> {
    let rows = store.export().await?.records.into_iter();
    let rows = rows.filter(|row| row.namespace == namespace);
    Ok(rows.map(|row| row.key).collect())
}

#[tokio::test]
async fn a_finished_job_leaves_no_key_behind() -> Result<()> {
    // The second one publishes in a commit of its own.
    for worker in [false, true] {
        let store = Arc::new(MemoryStore::default());
        let config = Config {
            job_retention: NOW,
            projection_worker: worker,
            ..Config::default()
        };
        let r = Reactor::builder(ph_examples::registry()?)
            .config(config)
            .store(store.clone())
            .build()?;
        let key = sprint(&r).await?;
        for n in 0..50 {
            r.execute(&key, vec![goal(&format!("Goal {n}"))]).await?;
        }
        r.project_pending().await?;
        for namespace in ["reactor.input", "reactor.project"] {
            assert_eq!(stored(&store, namespace).await?, [""; 0], "{namespace}");
        }
        assert_eq!(stored(&store, "reactor.recent").await?.len(), 1);
        assert_eq!(r.prune_receipts(|| false).await?, 51);
        assert_eq!(stored(&store, "reactor.job").await?, [""; 0]);
        // The queue keeps its key, because each new job guards the revision.
        assert_eq!(stored(&store, "reactor.queue").await?.len(), 1);
        r.execute(&key, vec![goal("Last goal")]).await?;
    }
    Ok(())
}

#[tokio::test]
async fn the_keys_of_an_earlier_version_go_away_once() -> Result<()> {
    let store = Arc::new(MemoryStore::default());
    let r = open(&store, None)?;
    let key = sprint(&r).await?;
    let before = store.export().await?.records;
    let own = [
        "reactor.input",
        "reactor.project",
        "reactor.job",
        "reactor.recent",
    ];
    let leave = async |names: &[&str]| -> Result<()> {
        for namespace in names {
            let mut batch = Commit::default();
            for n in 0..30 {
                batch.delete(*namespace, format!("{n:02}"));
            }
            store.commit(batch).await?;
        }
        Ok(())
    };
    leave(&own).await?;
    leave(&["reactor.head", "reactor.queue"]).await?;

    let (mut place, mut removed, mut pages) = (Sweep::default(), 0, 0);
    while !place.is_done() {
        let count = r.sweep_page(&mut place, 7).await?;
        assert!(count <= 7);
        removed += count;
        pages += 1;
        // The place is lost, for example with the process.
        if pages == 6 {
            place = Sweep::default();
        }
    }
    assert_eq!(removed, 120);
    for namespace in own {
        let live = before.iter().filter(|row| row.namespace == namespace);
        let live: Vec<_> = live.filter(|row| row.value.is_some()).collect();
        let names: Vec<_> = live.iter().map(|row| row.key.clone()).collect();
        assert_eq!(stored(&store, namespace).await?, names, "{namespace}");
    }
    // A guard can still ask for the revisions of these.
    for namespace in ["reactor.head", "reactor.queue"] {
        assert_eq!(stored(&store, namespace).await?.len(), 31);
    }
    r.execute(&key, vec![goal("Still works")]).await?;

    // The store knows that this is done, so later starts do not look again.
    leave(&own).await?;
    let mut place = Sweep::default();
    assert_eq!(r.sweep_page(&mut place, 7).await?, 0);
    assert!(place.is_done());
    // The command looks again, because the earlier version can have run.
    assert_eq!(r.compact(|| false).await?.markers, 120);

    // The version before this one did not know the list of a batch.
    let mut batch = Commit::default();
    batch.put("reactor.settings", "swept", json!(true));
    store.commit(batch).await?;
    leave(&["reactor.batch", "reactor.input"]).await?;
    for left in [30, 0] {
        let (mut place, mut removed) = (Sweep::default(), 0);
        while !place.is_done() {
            removed += r.sweep_page(&mut place, 7).await?;
        }
        assert_eq!(removed, left);
    }
    assert_eq!(stored(&store, "reactor.batch").await?, [""; 0]);
    Ok(())
}

/// The list of its jobs belongs to the batch, and goes with the last receipt.
#[tokio::test]
async fn a_batch_of_several_jobs_leaves_no_key_behind() -> Result<()> {
    let store = Arc::new(MemoryStore::default());
    let r = open(&store, NOW)?;
    let key = sprint(&r).await?;
    let plans = vec![plan("a", &key, &[]), plan("b", &key, &["a"])];
    r.submit_batch(plans, Admission::Local)
        .await?
        .wait()
        .await?;
    assert_eq!(stored(&store, "reactor.batch").await?.len(), 1);
    assert_eq!(r.prune_receipts(|| false).await?, 3);
    assert_eq!(stored(&store, "reactor.batch").await?, [""; 0]);
    // An earlier version left this one.
    let mut batch = Commit::default();
    batch.delete("reactor.batch", "old");
    store.commit(batch).await?;
    assert_eq!(r.compact(|| false).await?.markers, 1);
    assert_eq!(stored(&store, "reactor.batch").await?, [""; 0]);
    Ok(())
}

/// The log has the operations, so a receipt with copies of them would double
/// what a replica keeps.
#[tokio::test]
async fn a_stored_receipt_does_not_repeat_the_operations_of_the_log() -> Result<()> {
    let store = Arc::new(MemoryStore::default());
    let r = open(&store, None)?;
    let key = sprint(&r).await?;
    let mut first = goal("First goal");
    r.identity().sign(&key.document_id, &mut first, "")?;
    r.execute(&key, vec![first.clone()]).await?;
    // The second action is already in the log, and the last one fails.
    let actions = vec![
        goal("Second goal"),
        first,
        goal("Third goal"),
        Action::new("NO_SUCH_ACTION", json!({"text":"Fourth goal"})),
    ];
    let ids: Vec<_> = actions.iter().map(|action| action.id.clone()).collect();
    let job = r.submit(&key, actions).await?;
    let check = async |r: &Reactor| {
        let done = r.job(&job.id).await?.unwrap();
        let result = done.result.unwrap();
        assert_eq!((result.appended, result.duplicates), (3, 1));
        let own: Vec<_> = result.operations.iter().map(|op| &op.action.id).collect();
        assert_eq!(own, ids.iter().collect::<Vec<_>>());
        for op in &result.operations {
            let log = r.history(&key).await?;
            assert!(log.streams["global"].contains(op), "{op:?}");
        }
        assert_eq!(result.outcomes.len(), 4);
        let failed = &result.outcomes[&result.operations[3].id];
        assert!(matches!(failed, Outcome::ReducerError { .. }), "{failed:?}");
        anyhow::Ok(())
    };
    job.readable().await?;
    check(&r).await?;
    // Another process reads the same answer.
    check(&open(&store, None)?).await?;

    let stored = store.get("reactor.job", &job.id).await?;
    let text = stored.value.unwrap().to_string();
    for goal in ["Second goal", "Third goal", "Fourth goal"] {
        assert!(!text.contains(goal), "{text}");
    }
    assert!(text.contains("First goal"), "{text}");
    Ok(())
}

#[tokio::test]
async fn a_repeated_action_is_a_duplicate_after_its_receipt_expired() -> Result<()> {
    let store = Arc::new(MemoryStore::default());
    let r = open(&store, NOW)?;
    let key = sprint(&r).await?;
    let mut signed = goal("Ship it");
    r.identity().sign(&key.document_id, &mut signed, "")?;
    let job = r.submit(&key, vec![signed.clone()]).await?;
    job.readable().await?;
    let failed = r
        .submit(&DocumentKey::main("absent"), vec![goal("Nowhere")])
        .await?;
    assert_eq!(failed.wait_status(true).await?.status, JobStatus::Failed);

    for kept in [None, Some(Duration::from_secs(3600))] {
        assert_eq!(open(&store, kept)?.prune_receipts(|| false).await?, 0);
    }
    assert_eq!(r.prune_receipts(|| true).await?, 0);
    assert_eq!(r.prune_receipts(|| false).await?, 3);
    assert_eq!(left(&store, "reactor.job").await?, 0);
    assert_eq!(r.prune_receipts(|| false).await?, 0);

    let unknown = |e: anyhow::Error| assert!(e.to_string().starts_with("JobNotFoundError"), "{e}");
    let view = r.local();
    let wait = tokio::time::timeout(Duration::from_secs(5), view.wait_for_job(&job.id));
    unknown(wait.await?.unwrap_err());
    unknown(job.readable().await.unwrap_err());
    unknown(r.handle(&job.id).await.err().unwrap());

    let before = r.history(&key).await?;
    let again = r.execute(&key, vec![signed]).await?.result.unwrap();
    assert_eq!((again.appended, again.duplicates), (0, 1));
    assert_eq!(r.history(&key).await?.streams, before.streams);
    Ok(())
}

#[tokio::test]
async fn unfinished_jobs_and_what_they_depend_on_keep_their_receipts() -> Result<()> {
    let store = Arc::new(MemoryStore::default());
    let r = open(&store, NOW)?;
    let (a, b) = (sprint(&r).await?, sprint(&r).await?);
    r.prune_receipts(|| false).await?;

    // Written, but not yet visible to readers.
    r.pause_projections();
    let written = r.submit(&a, vec![goal("Written")]).await?;
    written.written().await?;
    assert_eq!(r.prune_receipts(|| false).await?, 0);
    r.resume_projections().await?;
    assert_eq!(written.readable().await?.status, JobStatus::ReadReady);
    assert_eq!(r.prune_receipts(|| false).await?, 1);

    r.pause_queue();
    let waiting = r
        .accept_batch(
            vec![plan("first", &a, &[]), plan("next", &b, &["first"])],
            Admission::Local,
        )
        .await?;
    assert_eq!(r.prune_receipts(|| false).await?, 0);
    // The first job finished and the process ended before the second ran.
    let (first, next) = (waiting.jobs[0].1.id.clone(), waiting.jobs[1].1.id.clone());
    let mut done = store.get("reactor.job", &first).await?;
    let job = done.value.as_mut().unwrap();
    job["status"] = json!("READ_READY");
    job["completedAt"] = job["createdAt"].clone();
    let mut batch = ph_store::Commit::default();
    batch
        .put("reactor.job", &first, done.value.unwrap())
        .delete("reactor.input", &first)
        .delete("reactor.queue", a.storage_key());
    store.commit(batch).await?;
    assert_eq!(r.prune_receipts(|| false).await?, 0);

    drop(waiting);
    let r = open(&store, NOW)?;
    r.recover().await?;
    assert_eq!(
        r.local().wait_for_job(&next).await?.status,
        JobStatus::ReadReady
    );
    assert_eq!(r.local().require(&b).await?.state["global"]["goal"], "next");
    assert_eq!(left(&store, "reactor.batch").await?, 1);
    assert_eq!(r.prune_receipts(|| false).await?, 2);
    assert_eq!(left(&store, "reactor.batch").await?, 0);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cleanup_and_a_purge_can_release_the_same_batches() -> Result<()> {
    let store = Arc::new(MemoryStore::default());
    let r = open(&store, NOW)?;
    let (a, b) = (sprint(&r).await?, sprint(&r).await?);
    let id = &a.document_id;
    for round in 0..4 {
        for _ in 0..40 {
            let plans = vec![plan("one", &b, &[]), plan("two", &b, &["one"])];
            r.submit_batch(plans, Admission::Local)
                .await?
                .wait()
                .await?;
        }
        let cleanup = |r: Reactor| tokio::spawn(async move { r.prune_receipts(|| false).await });
        let (first, second) = (cleanup(r.clone()), cleanup(r.clone()));
        if round == 3 {
            let delete = Action::scoped("document", "DELETE_DOCUMENT", json!({"documentId":id}));
            r.execute(&a, vec![delete]).await?.ensure_applied()?;
            r.purge(id).await?;
        }
        first.await??;
        second.await??;
        r.prune_receipts(|| false).await?;
        assert_eq!(left(&store, "reactor.job").await?, 0);
        assert_eq!(left(&store, "reactor.batch").await?, 0);
    }
    Ok(())
}
