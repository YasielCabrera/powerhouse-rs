//! What a writer does after the connection to its store breaks.
use crate::outage;
use crate::records;
use anyhow::Result;
use outage::{Outage, WRITER};
use ph_runtime::{Builder, Config, Runtime, Writer};
use ph_sdk::{
    Action, Admission, Reactor,
    reactor::{Event, JobStatus},
};
use ph_store::{Commit, Store, StoreError};
use serde_json::json;
use std::{
    sync::{Arc, atomic::Ordering::SeqCst},
    time::Duration,
};
use tokio::time::{sleep, timeout};

const LIMIT: Duration = Duration::from_secs(20);

async fn open(store: &Arc<Outage>) -> Result<Runtime> {
    open_for(store, 1000).await
}
async fn open_for(store: &Arc<Outage>, lease_ms: u64) -> Result<Runtime> {
    let mut config = Config::in_memory();
    config.lease_ms = lease_ms;
    Builder::new(config).store(store.clone()).open().await
}
async fn put(node: &Runtime, value: &str) -> ph_store::Result<()> {
    let mut batch = Commit::default();
    batch.put("test", "value", json!(value));
    node.store().commit(batch).await.map(|_| ())
}
async fn until(what: &str, mut done: impl FnMut() -> bool) {
    let wait = async {
        while !done() {
            sleep(Duration::from_millis(5)).await;
        }
    };
    timeout(LIMIT, wait).await.expect(what);
}
async fn stored(store: &Outage) -> serde_json::Value {
    let record = store.inner.get("test", "value").await.unwrap();
    record.value.unwrap_or_default()
}

#[tokio::test]
async fn a_writer_continues_after_an_outage_that_is_longer_than_its_lease() -> Result<()> {
    let store = Outage::new();
    let node = open(&store).await?;
    let regained = node.regained();
    put(&node, "before").await?;
    let before = store.stored().await;

    store.down.store(true, SeqCst);
    until("the lease ends", || !node.store().writable()).await;
    // A write is refused here, and does not wait for the database.
    let refused = timeout(Duration::from_millis(500), put(&node, "during")).await?;
    assert!(matches!(refused, Err(StoreError::LeaseLost(_))));
    assert!(!node.lost().is_cancelled());
    let writer = node.writer();
    until("the outage is known", || {
        *writer.borrow() == Writer::Waiting
    })
    .await;

    store.down.store(false, SeqCst);
    until("the lease comes back", || node.store().writable()).await;
    until("the end is known", || *writer.borrow() == Writer::Ready).await;
    assert!(regained.has_changed()?);
    put(&node, "after").await?;
    assert_eq!(stored(&store).await, "after");
    let after = store.stored().await;
    assert_eq!(after.owner, before.owner);
    assert!(after.fence > before.fence);
    let sprint = node.client.create_named(ph_examples::SPRINT, "Team").await;
    assert_eq!(sprint?.header.name, "Team");
    node.close().await?;
    Ok(())
}

#[tokio::test]
async fn a_renewal_waits_for_a_commit_on_its_way() -> Result<()> {
    let store = Outage::new();
    // The first renewal is due after one second.
    let node = open_for(&store, 3000).await?;
    let first = store.stored().await.fence;
    store.delay.store(1500, SeqCst);
    let mut batch = Commit::default();
    batch.put("slow", "value", json!(1));
    node.store().commit(batch).await?;
    let mut fence = first;
    while fence == first {
        sleep(Duration::from_millis(20)).await;
        fence = timeout(LIMIT, store.stored()).await?.fence;
    }
    assert!(node.store().writable());
    node.close().await?;
    Ok(())
}

/// The lease from before is still good for the commits meanwhile.
#[tokio::test]
async fn a_commit_does_not_wait_for_a_renewal_that_the_database_refuses() -> Result<()> {
    let store = Outage::new();
    // The first renewal is due after three seconds, and the lease must not end
    // because the computer is busy.
    let node = open_for(&store, 9000).await?;
    let refusals = 1_000;
    *store.refused.lock().unwrap() = ("$ph/lease", refusals);
    // The third attempt comes after a pause.
    let left = || store.refused.lock().unwrap().1;
    until("the renewal fails", || left() < refusals).await;
    let before = left();
    put(&node, "during").await?;
    assert!(node.store().writable());
    until("the next attempt", || left() < before).await;
    *store.refused.lock().unwrap() = ("$ph/lease", 0);
    put(&node, "after").await?;
    assert_eq!(stored(&store).await, "after");
    node.close().await?;
    Ok(())
}

/// The store can have such a commit, so it is no refusal.
#[tokio::test]
async fn a_commit_that_waits_when_the_lease_ends_stays_unknown() -> Result<()> {
    let store = Outage::new();
    let node = open(&store).await?;
    store.delay.store(60_000, SeqCst);
    let mut batch = Commit::default();
    batch.put("slow", "value", json!(1));
    let guarded = node.store();
    let outage = async { store.down.store(true, SeqCst) };
    let both = async { tokio::join!(guarded.commit(batch), outage) };
    let (ended, ()) = timeout(LIMIT, both).await?;
    let Err(StoreError::Backend(reason)) = &ended else {
        panic!("{ended:?}");
    };
    assert!(reason.contains("the lease ended"), "{reason}");

    store.down.store(false, SeqCst);
    until("the lease comes back", || node.store().writable()).await;
    node.close().await?;
    Ok(())
}

/// Lose the store, let another process write, and return.
async fn replaced(release: bool) -> Result<()> {
    let store = Outage::new();
    let node = open(&store).await?;
    store.down.store(true, SeqCst);
    let other = timeout(LIMIT, store.take("another process", 60_000)).await?;
    let mut batch = Commit::default();
    batch.fence(&other).put("test", "value", json!("other"));
    store.inner.commit(batch).await?;
    if release {
        store.inner.release_lease(&other).await?;
    }
    store.down.store(false, SeqCst);
    until("the writer stops", || node.lost().is_cancelled()).await;
    assert_eq!(*node.writer().borrow(), Writer::Taken);
    assert!(!node.store().writable());
    let sent = store.commits.load(SeqCst);
    assert!(matches!(
        put(&node, "late").await,
        Err(StoreError::LeaseLost(_))
    ));
    assert!(node.close().await.is_err());
    assert_eq!(
        store.commits.load(SeqCst),
        sent,
        "nothing reached the store"
    );
    assert_eq!(stored(&store).await, "other");
    let now = store.inner.lease(WRITER).await?;
    // The first writer leaves the lease of the second one alone.
    assert_eq!(
        now.map(|lease| lease.fence),
        (!release).then_some(other.fence)
    );
    Ok(())
}

#[tokio::test]
async fn a_writer_never_writes_again_after_another_process_took_the_lease() -> Result<()> {
    replaced(false).await
}

#[tokio::test]
async fn a_writer_never_writes_again_after_another_process_wrote_and_left() -> Result<()> {
    replaced(true).await
}

#[tokio::test]
async fn a_store_that_needs_a_new_start_ends_the_writer() -> Result<()> {
    let store = Outage::new();
    let node = open(&store).await?;
    assert_eq!(*node.writer().borrow(), Writer::Ready);
    store.broken.store(true, SeqCst);
    store.down.store(true, SeqCst);
    until("the writer stops", || node.lost().is_cancelled()).await;
    assert_eq!(*node.writer().borrow(), Writer::Broken);
    Ok(())
}

#[tokio::test]
async fn a_renewal_without_an_answer_keeps_the_lease() -> Result<()> {
    let store = Outage::new();
    let node = open(&store).await?;
    let first = store.stored().await.fence;
    // The database gets the renewal, and its fence replaces the known one.
    store.lose("$ph/lease");
    until("the renewal", || store.is_silent(None)).await;
    assert!(store.stored().await.fence > first);
    let mut regained = node.regained();
    timeout(LIMIT, regained.changed()).await??;
    assert!(!node.lost().is_cancelled());
    until("the lease", || node.store().writable()).await;
    put(&node, "after").await?;
    assert_eq!(stored(&store).await, "after");
    node.close().await?;
    Ok(())
}

#[tokio::test]
async fn an_accepted_write_runs_after_an_outage_between_two_renewals() -> Result<()> {
    let store = Outage::new();
    let node = open(&store).await?;
    let sprint = node
        .client
        .create_named(ph_examples::SPRINT, "Team")
        .await?;
    let action = Action::new("SET_GOAL", json!({"goal": "later"}));
    let reactor = node.reactor();
    let key = sprint.key();
    let job = reactor.accept(&key, vec![action], Admission::Local).await?;
    // Only this write notices the outage, and it stays without an answer.
    store.lose("test");
    let error = put(&node, "uncertain").await.unwrap_err();
    assert!(matches!(error, StoreError::Backend(_)), "{error}");
    // Nobody asks for the accepted job, and the server does not restart.
    let done = async {
        loop {
            let document = node.client.read().require(&key).await.unwrap();
            if document.state["global"]["goal"] == "later" {
                return;
            }
            sleep(Duration::from_millis(20)).await;
        }
    };
    timeout(LIMIT, done).await?;
    assert_eq!(node.reactor().handle(&job.id).await?.key, key);
    assert!(!node.lost().is_cancelled());
    node.close().await?;
    Ok(())
}

/// The lease stays, and nothing else notices these failures.
#[tokio::test]
async fn an_accepted_write_ends_after_one_failed_read() -> Result<()> {
    let store = Outage::new();
    let mut config = Config::in_memory();
    config.lease_ms = 60_000;
    config.record_cache_mb = Some(0);
    let node = Builder::new(config).store(store.clone()).open().await?;
    let sprint = node.client.create_named(ph_examples::SPRINT, "Team");
    let key = sprint.await?.key();
    // Only the worker reads this record.
    *store.unread.lock().unwrap() = ("reactor.input", 1);
    let goal = Action::new("SET_GOAL", json!({"goal": "later"}));
    let job = node.reactor().submit(&key, vec![goal]).await?;
    let document = timeout(LIMIT, job.document()).await??;
    assert_eq!(document.state["global"]["goal"], "later");
    assert_eq!(store.unread.lock().unwrap().1, 0);
    assert!(!node.regained().has_changed()?);
    node.close().await
}

/// A group is published in a commit of its own.
#[tokio::test]
async fn a_write_becomes_readable_after_its_publication_failed() -> Result<()> {
    for lost in [false, true] {
        let store = Outage::new();
        let node = open_for(&store, 60_000).await?;
        let reactor = node.reactor();
        let kind = ph_policy::GROUP_DOCUMENT_TYPE;
        let group = reactor.create(kind, Default::default()).await?;
        let key = group.document().await?.key();
        let mut events = reactor.subscribe();
        match lost {
            true => store.lose("reactor.view"),
            false => *store.unwritten.lock().unwrap() = ("reactor.view", 1),
        }
        let member = Action::new("ADD_MEMBER", json!({"address": "0x1"}));
        let job = reactor.submit(&key, vec![member]).await?;
        timeout(LIMIT, job.readable()).await??.ensure_applied()?;
        assert!(store.is_silent(None));
        assert_eq!(store.unwritten.lock().unwrap().1, 0);
        let told = async {
            let (mut change, mut ready) = (false, false);
            while !(change && ready) {
                match events.recv().await? {
                    // Nobody knows what the commit without an answer changed.
                    Event::Missed => change |= lost,
                    Event::Document { key: other, .. } => change |= !lost && other == key,
                    Event::Job { id, status, .. } => {
                        ready |= id == job.id && status == JobStatus::ReadReady
                    }
                    _ => {}
                }
            }
            anyhow::Ok(())
        };
        timeout(LIMIT, told).await??;
        node.close().await?;
    }
    Ok(())
}

/// `Missed` ends every subscription of a client.
#[tokio::test]
async fn a_conflict_is_no_missed_change() -> Result<()> {
    let store = Outage::new();
    let node = open_for(&store, 60_000).await?;
    let sprint = node.client.create_named(ph_examples::SPRINT, "Team");
    let key = sprint.await?.key();
    let mut events = node.reactor().subscribe();
    *store.raced.lock().unwrap() = ("reactor.head", 1);
    let mut jobs = vec![];
    for goal in ["first", "second"] {
        let goal = Action::new("SET_GOAL", json!({"goal": goal}));
        let job = node.reactor().submit(&key, vec![goal]).await?;
        timeout(LIMIT, job.readable()).await??.ensure_applied()?;
        jobs.push(job.id.clone());
    }
    assert_eq!(store.raced.lock().unwrap().1, 0);
    let mut ready = vec![];
    while ready.last() != jobs.last() {
        match timeout(LIMIT, events.recv()).await?? {
            Event::Missed => anyhow::bail!("a subscriber missed nothing"),
            Event::Job {
                id,
                status: JobStatus::ReadReady,
                ..
            } => ready.push(id),
            _ => {}
        }
    }
    assert_eq!(ready, jobs);
    node.close().await
}

#[tokio::test]
async fn a_job_goes_on_after_the_answer_for_the_one_before_was_lost() -> Result<()> {
    let store = Outage::new();
    let reactor = Reactor::builder(ph_examples::registry()?)
        .store(store.clone())
        .build()?;
    let mut keys = vec![];
    for _ in 0..2 {
        let sprint = reactor.create(ph_examples::SPRINT, Default::default());
        keys.push(sprint.await?.document().await?.key());
    }
    let plan = |name: &str, key: &ph_sdk::DocumentKey, after: &[&str]| {
        serde_json::from_value(json!({
            "key": name, "documentIdOrSlug": key.document_id, "scope": "global",
            "actions": [Action::new("SET_GOAL", json!({"goal": name}))], "dependsOn": after,
        }))
    };
    let plans = vec![plan("a", &keys[0], &[])?, plan("b", &keys[1], &["a"])?];
    store.lose("reactor.head");
    let batch = reactor.submit_batch(plans, Admission::Local).await?;
    for (_, job) in &batch.jobs {
        timeout(LIMIT, job.readable()).await??.ensure_applied()?;
    }
    assert!(store.is_silent(None));
    Ok(())
}

/// The clock of this test runs ahead when nothing else is left to do.
#[tokio::test(start_paused = true)]
async fn a_worker_asks_a_store_that_stays_away_less_and_less() -> Result<()> {
    let store = Outage::new();
    let reactor = Reactor::builder(ph_examples::registry()?)
        .store(store.clone())
        .build()?;
    let sprint = reactor.create(ph_examples::SPRINT, Default::default());
    let key = sprint.await?.document().await?.key();
    *store.unread.lock().unwrap() = ("reactor.input", usize::MAX);
    let goal = Action::new("SET_GOAL", json!({"goal": "later"}));
    let job = reactor.submit(&key, vec![goal]).await?;
    let asked = || usize::MAX - store.unread.lock().unwrap().1;
    sleep(Duration::from_secs(60)).await;
    assert!((10..=20).contains(&asked()), "{}", asked());
    assert!(reactor.is_busy());
    // Without the right to write, the recovery goes on with the job.
    store.fenced.store(true, SeqCst);
    sleep(Duration::from_secs(10)).await;
    assert!(!reactor.is_busy());
    let before = asked();
    sleep(Duration::from_secs(60)).await;
    assert_eq!(asked(), before);
    store.fenced.store(false, SeqCst);
    store.unread.lock().unwrap().1 = 0;
    reactor.recover().await?;
    job.readable().await?.ensure_applied()?;

    // Nobody needs this Reactor any more.
    store.unread.lock().unwrap().1 = usize::MAX;
    let goal = Action::new("SET_GOAL", json!({"goal": "never"}));
    drop((reactor.submit(&key, vec![goal]).await?, job));
    sleep(Duration::from_secs(1)).await;
    let closed = reactor.downgrade();
    drop(reactor);
    sleep(Duration::from_secs(10)).await;
    assert!(closed.upgrade().is_none());
    Ok(())
}

#[tokio::test]
async fn records_in_memory_end_with_the_lease() -> Result<()> {
    let store = Outage::new();
    let node = open_for(&store, 3000).await?;
    records::never_older_than(&store, &node).await?;
    assert!(node.close().await.is_err());
    Ok(())
}

#[tokio::test]
async fn a_commit_without_an_answer_leaves_no_record_in_memory() -> Result<()> {
    let store = Outage::new();
    let node = open(&store).await?;
    let read = async || -> Result<serde_json::Value> {
        let record = node.store().get("test", "value").await?;
        Ok(record.value.unwrap_or_default())
    };
    put(&node, "before").await?;
    for _ in 0..3 {
        assert_eq!(read().await?, "before");
    }
    // This one reached the store, and nobody told the writer.
    store.lose("test");
    assert!(put(&node, "unknown").await.is_err());
    assert_eq!(read().await?, "unknown");
    // A caller can also give up while its commit is on the way.
    store.delay.store(200, SeqCst);
    let mut late = Commit::default();
    late.put("slow", "value", json!(1))
        .put("test", "value", json!("late"));
    let sent = store.commits.load(SeqCst);
    let commit = node.store().commit(late.clone());
    assert!(timeout(Duration::from_millis(20), commit).await.is_err());
    assert_eq!(store.commits.load(SeqCst), sent + 1);
    assert_eq!(read().await?, "unknown");
    store.inner.commit(late).await?;
    assert_eq!(read().await?, "late");
    node.close().await?;
    Ok(())
}

#[tokio::test]
async fn a_refused_commit_changes_no_record_in_memory() -> Result<()> {
    let store = Outage::new();
    let node = open(&store).await?;
    put(&node, "first").await?;
    let first = node.store().get("test", "value").await?;
    let mut stale = Commit::default();
    stale
        .guard("test", "value", first.revision + 1)
        .put("test", "value", json!("second"));
    let refused = node.store().commit(stale).await;
    assert!(matches!(refused, Err(StoreError::Conflict(_))));
    assert_eq!(node.store().get("test", "value").await?, first);
    node.close().await?;
    Ok(())
}

#[tokio::test]
async fn repeated_reads_of_a_writer_do_not_ask_the_store() -> Result<()> {
    let store = Outage::new();
    let node = open_for(&store, 60_000).await?;
    put(&node, "value").await?;
    node.store().get("test", "value").await?;
    let reads = store.reads.load(SeqCst);
    for n in 0..20 {
        put(&node, &n.to_string()).await?;
        let record = node.store().get("test", "value").await?;
        assert_eq!(record.value, Some(json!(n.to_string())));
        assert_eq!(record.revision, stored_revision(&store).await);
        node.store().lookup("test", &["value", "other"]).await?;
    }
    // Only the key that does not exist is asked again.
    assert!(store.reads.load(SeqCst) - reads <= 20);
    node.close().await?;
    Ok(())
}
async fn stored_revision(store: &Outage) -> u64 {
    store.inner.get("test", "value").await.unwrap().revision
}

/// One commit has the job and its result.
#[tokio::test]
async fn an_edit_needs_one_commit_and_few_reads() -> Result<()> {
    let store = Outage::new();
    let node = open_for(&store, 60_000).await?;
    let made = node
        .client
        .create_named(ph_examples::SPRINT, "Team")
        .await?;
    let key = made.key();
    let edit = async |name: &str| {
        let action = Action::new("SET_NAME", json!({"name":name}));
        node.reactor()
            .execute(&key, vec![action])
            .await?
            .ensure_success()
    };
    edit("Warm").await?;
    // Work that the start left behind can still commit.
    sleep(Duration::from_millis(500)).await;
    let count = || (store.commits.load(SeqCst), store.reads.load(SeqCst));
    let before = count();
    for n in 0..10 {
        edit(&format!("Name {n}")).await?;
    }
    let after = count();
    assert_eq!(after.0 - before.0, 10);
    assert!(after.1 - before.1 <= 40, "{}", after.1 - before.1);
    node.close().await
}
