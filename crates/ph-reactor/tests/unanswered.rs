//! A commit of a new job without an answer. The store can have it.
use crate::outage::Outage;
use anyhow::{Context, Result};
use ph_reactor::{
    Action, Admission, Config, Creation, Document, DocumentKey, Plan, Reactor, Unanswered,
    is_outage,
};
use serde_json::json;
use std::{
    sync::{Arc, atomic::Ordering::SeqCst},
    time::Duration,
};

const JOB: &str = "reactor.job";
const QUEUE: &str = "reactor.queue";

fn open(store: &Arc<Outage>) -> Result<Reactor> {
    let registry = ph_examples::registry()?;
    Reactor::builder(registry).store(store.clone()).build()
}
async fn create(reactor: &Reactor) -> Result<DocumentKey> {
    let handle = reactor.create(ph_examples::SPRINT, Creation::default());
    Ok(handle.await?.document().await?.key())
}
fn task(id: &str) -> Vec<Action> {
    vec![Action::new("ADD_TASK", json!({"id":id,"title":"Once"}))]
}
async fn require(reactor: &Reactor, key: &DocumentKey) -> Result<Document> {
    reactor.local().require(key).await
}

#[tokio::test]
async fn a_write_whose_acceptance_got_no_answer_is_applied_once() -> Result<()> {
    type Failure = fn(&Outage);
    let failures: [(&str, Failure); 3] = [
        ("the store has it", |store| store.lose(JOB)),
        ("it never arrived", |store| {
            *store.unwritten.lock().unwrap() = (JOB, 1);
        }),
        ("it arrives after the question", |store| {
            *store.late.lock().unwrap() = Some(JOB);
        }),
    ];
    for (name, fail) in failures {
        let store = Outage::new();
        let reactor = open(&store)?;
        let key = create(&reactor).await?;

        fail(&store);
        let job = reactor.execute(&key, task("1")).await.context(name)?;
        job.ensure_applied()?;
        let document = require(&reactor, &key).await?;
        assert_eq!(document.revision("global"), 1, "{name}");
        // The queue goes on.
        reactor.execute(&key, task("2")).await?.ensure_applied()?;
        let document = require(&reactor, &key).await?;
        let tasks = document.state["global"]["tasks"].as_array();
        assert_eq!(tasks.map(Vec::len), Some(2), "{name}");

        // The jobs of a batch are in one commit.
        fail(&store);
        let plan = |name: &str| -> Result<Plan> {
            Ok(serde_json::from_value(json!({
                "key":name,"documentIdOrSlug":key.document_id,
                "scope":"global","branch":"main","actions":task(name),"dependsOn":[],
            }))?)
        };
        let plans = vec![plan("3")?, plan("4")?];
        let batch = reactor.submit_batch(plans, Admission::Local).await;
        for job in batch.context(name)?.wait().await?.values() {
            job.ensure_applied()?;
        }
        let document = require(&reactor, &key).await?;
        assert_eq!(document.revision("global"), 4, "{name}");
    }
    Ok(())
}

#[tokio::test]
async fn a_store_that_stays_away_leaves_the_name_of_the_job() -> Result<()> {
    let store = Outage::new();
    let reactor = open(&store)?;
    let key = create(&reactor).await?;
    store.leaves.store(true, SeqCst);
    store.lose(JOB);
    let error = reactor.submit(&key, task("1")).await.err();
    let error = error.context("an answer without a store")?;
    assert!(is_outage(&error), "{error:#}");
    let unanswered = error.downcast_ref::<Unanswered>().context("no job")?;

    // The store had the write, so it runs without another request.
    store.down.store(false, SeqCst);
    let ended = async {
        loop {
            let job = reactor.job(&unanswered.job).await?.context("no job")?;
            if job.status.finished() {
                return Ok(job);
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    let ended: Result<_> = tokio::time::timeout(Duration::from_secs(20), ended).await?;
    ended?.ensure_applied()?;
    let document = require(&reactor, &key).await?;
    assert_eq!(document.revision("global"), 1);

    // Nothing was sent, so this is an ordinary failure.
    store.down.store(true, SeqCst);
    let error = reactor.submit(&key, task("2")).await.err();
    assert!(!error.context("no error")?.is::<Unanswered>());
    Ok(())
}

/// The first commit then fills the queue while the second one is prepared.
#[tokio::test]
async fn a_write_that_arrives_late_is_no_reason_for_a_full_queue() -> Result<()> {
    let store = Outage::new();
    let config = Config {
        queue_capacity: 1,
        ..Config::default()
    };
    let reactor = Reactor::builder(ph_examples::registry()?)
        .store(store.clone())
        .config(config)
        .build()?;
    let key = create(&reactor).await?;
    *store.late.lock().unwrap() = Some(JOB);
    *store.overtaken.lock().unwrap() = Some(QUEUE);
    let job = reactor.submit(&key, task("1")).await?;
    job.readable().await?.ensure_applied()?;
    let document = require(&reactor, &key).await?;
    assert_eq!(document.revision("global"), 1);
    Ok(())
}

#[tokio::test]
async fn a_write_that_the_store_refused_is_sent_once() -> Result<()> {
    let store = Outage::new();
    let reactor = open(&store)?;
    let key = create(&reactor).await?;
    *store.refused.lock().unwrap() = (JOB, 1);
    let error = reactor.submit(&key, task("1")).await.err();
    let error = error.context("the write was sent again")?;
    assert!(is_outage(&error) && !error.is::<Unanswered>(), "{error:#}");
    reactor.execute(&key, task("2")).await?.ensure_applied()?;
    let document = require(&reactor, &key).await?;
    assert_eq!(document.revision("global"), 1);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn the_search_for_a_write_ends_also_if_no_read_gets_an_answer() -> Result<()> {
    let store = Outage::new();
    let reactor = open(&store)?;
    let key = create(&reactor).await?;
    store.lose(JOB);
    *store.hangs.lock().unwrap() = Some(JOB);
    let began = tokio::time::Instant::now();
    let submitted = tokio::time::timeout(Duration::from_secs(60), reactor.submit(&key, task("1")));
    let error = submitted.await?.err().context("an answer")?;
    let unanswered = error.downcast_ref::<Unanswered>().context("no job")?;
    assert!(began.elapsed() < Duration::from_secs(20));

    *store.hangs.lock().unwrap() = None;
    let job = reactor.handle(&unanswered.job).await?;
    job.document().await?;
    let document = require(&reactor, &key).await?;
    assert_eq!(document.revision("global"), 1);
    Ok(())
}
