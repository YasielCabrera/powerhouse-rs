use anyhow::Result;
use ph_extensions::{Delivery, Processor, Runner, Supervisor, Value, async_trait, json};
use ph_sdk::{Action, Client, Propagation, Reactor};
use ph_store_sqlite::SqliteStore;
use std::{
    collections::BTreeSet,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

#[derive(Clone, Default)]
struct Sink {
    applied: Arc<Mutex<BTreeSet<String>>>,
    attempts: Arc<Mutex<Vec<String>>>,
    fail: Arc<AtomicBool>,
}
#[async_trait]
impl Processor for Sink {
    fn name(&self) -> &str {
        "feed"
    }
    fn accepts(&self, ty: &str, scope: &str) -> bool {
        ty == ph_examples::SPRINT && scope == "global"
    }
    async fn process(
        &self,
        d: &Delivery,
        state: &mut Value,
        _: &mut ph_store::Commit,
    ) -> Result<()> {
        self.applied
            .lock()
            .unwrap()
            .insert(d.idempotency_key.clone());
        self.attempts
            .lock()
            .unwrap()
            .push(d.idempotency_key.clone());
        if self.fail.swap(false, Ordering::SeqCst) {
            anyhow::bail!("lost acknowledgment after external effect")
        }
        if let Some(event) = &d.event {
            state[&d.key.document_id] = json!({"ordinal":event.ordinal,"corrected":d.correction});
        } else {
            state.as_object_mut().unwrap().remove(&d.key.document_id);
        }
        Ok(())
    }
}
async fn client(path: &std::path::Path) -> Result<Client> {
    let r = Reactor::builder(ph_examples::registry()?)
        .store(Arc::new(SqliteStore::open(path).await?))
        .build()?;
    r.recover().await?;
    Ok(Client::new(r))
}

#[tokio::test]
async fn redelivery_after_crash_keeps_effect_key_and_removes_erased_state() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("node.sqlite");
    let sink = Sink::default();
    let doc = {
        let c = client(&path).await?;
        let doc = c.create_named(ph_examples::SPRINT, "planning").await?;
        c.apply(
            &doc.key(),
            Action::new("SET_GOAL", json!({"goal":"release"})),
        )
        .await?;
        let r = Runner::new(c.reactor().clone(), sink.clone())?;
        sink.fail.store(true, Ordering::SeqCst);
        assert!(r.step().await.is_err());
        assert_eq!(r.checkpoint().await?.processed, 0);
        doc
    };
    let c = client(&path).await?;
    let mut r = Runner::new(c.reactor().clone(), sink.clone())?;
    r.page_size = 1;
    let cp = r.catch_up().await?;
    assert_eq!(cp.processed, 1);
    assert_eq!(sink.attempts.lock().unwrap().len(), 2);
    assert_eq!(sink.applied.lock().unwrap().len(), 1);
    assert_eq!(r.step().await?, 0);
    c.undo(&doc.key(), "global").await?;
    let updated = r.catch_up().await?;
    assert_eq!(updated.state[&doc.header.id]["corrected"], true);
    r.reset().await?;
    assert_eq!(r.catch_up().await?.state, updated.state);
    assert_eq!(sink.applied.lock().unwrap().len(), 2);
    c.delete(&doc.key(), Propagation::Orphan).await?;
    c.reactor().purge(&doc.header.id).await?;
    let empty = r.catch_up().await?;
    assert_eq!(empty.purged, 1);
    assert_eq!(empty.state, json!({}));
    assert_eq!(r.step().await?, 0);
    Ok(())
}

#[tokio::test]
async fn supervisor_restarts_failed_processor_and_drains() -> Result<()> {
    let r = Reactor::memory(ph_examples::registry()?)?;
    let c = Client::new(r.clone());
    let doc = c.create_named(ph_examples::SPRINT, "supervisor").await?;
    c.apply(
        &doc.key(),
        Action::new("SET_GOAL", json!({"goal":"release"})),
    )
    .await?;
    let sink = Sink::default();
    sink.fail.store(true, Ordering::SeqCst);
    let runner = Runner::new(r, sink)?;
    let mut workers = Supervisor::default();
    workers.start(runner.clone())?;
    assert!(workers.start(runner.clone()).is_err());
    tokio::time::timeout(Duration::from_secs(3), async {
        while runner.lag().await.unwrap() > 0 {
            tokio::time::sleep(Duration::from_millis(10)).await
        }
    })
    .await?;
    let status = workers.status();
    assert_eq!(status["feed"].attempts, 2);
    assert_eq!(status["feed"].failures, 1);
    workers.stop(Duration::from_secs(1)).await?;
    assert!(workers.status().is_empty());
    Ok(())
}

#[tokio::test]
async fn priority_zero_waits_without_holding_a_store_lease_or_stranding_shutdown() -> Result<()> {
    let reactor = Reactor::memory(ph_examples::registry()?)?;
    let client = Client::new(reactor.clone());
    let doc = client
        .create_named(ph_examples::SPRINT, "scheduler")
        .await?;
    client
        .apply(&doc.key(), Action::new("SET_GOAL", json!({"goal":"ship"})))
        .await?;
    let sink = Sink::default();
    let priority = ph_extensions::Priority::default();
    assert!(priority.set("fixed", Some(8)).is_err());
    assert!(priority.set("dynamic", Some(3)).is_err());
    priority.set("fixed", Some(0))?;
    let runner = Runner::new(reactor.clone(), sink.clone())?.controlled_by(priority.clone());
    let mut pool = Supervisor::default();
    pool.start(runner.clone())?;
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(runner.checkpoint().await?.ordinal, 0);
    assert!(runner.rewind(1).await.is_err());
    runner.reset().await?;
    priority.set("fixed", Some(4))?;
    let wait = || async {
        tokio::time::timeout(Duration::from_secs(3), async {
            while runner.lag().await.unwrap() > 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
    };
    wait().await?;
    let head = reactor.store().head().await?;
    let timing = runner.timing(head, head);
    assert!(timing["total"]["replay"]["opsDelivered"].as_u64().unwrap() > 0);
    let applied = sink.applied.lock().unwrap().clone();
    assert!(!applied.is_empty());
    runner.rewind(0).await?;
    wait().await?;
    assert_eq!(*sink.applied.lock().unwrap(), applied);
    assert_eq!(sink.attempts.lock().unwrap().len(), applied.len() * 2);
    priority.set("fixed", Some(0))?;
    runner.rewind(0).await?;
    // Race many live notifications with the wakeup from rewind. They must
    // not deliver the replay through a live page while priority is zero.
    for i in 0..8 {
        client
            .apply(
                &doc.key(),
                Action::new("SET_GOAL", json!({"goal":format!("edit {i}")})),
            )
            .await?;
    }
    tokio::time::sleep(Duration::from_millis(35)).await;
    pool.stop(Duration::from_secs(1)).await?;
    assert_eq!(runner.checkpoint().await?.ordinal, 0);
    Ok(())
}
