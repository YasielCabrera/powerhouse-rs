//! The scheduler in passes of one item, and what it costs without work.
use anyhow::{Context, Result};
use ph_extensions::Task;
use ph_rt::duty::{Budget, Duty, Next};
use ph_store::{Commit, MemoryStore, Store};
use ph_store_sqlite::SqliteStore;
use ph_workflow::*;
use std::{
    path::Path,
    sync::{Arc, atomic::Ordering::SeqCst},
    time::{Duration, SystemTime},
};
#[allow(dead_code)]
mod support;
use support::{flow, until};
#[path = "../../ph-store/tests/common/watched.rs"]
mod watched;
use watched::Watched;

fn step(id: &str, action: &str) -> Value {
    json!({"id":id,"key":id,"actionName":action,"pieceName":CORE,"pieceVersion":"1","config":{"title":"Go"}})
}
fn hourly() -> Value {
    json!({"id":"t","triggerName":"schedule","pieceName":CORE,"pieceVersion":"1",
        "config":{"mode":"interval","every":1,"unit":"hours"}})
}
/// Runs of each kind: some at the same time, some in a line, and some that wait.
fn engine(store: Arc<dyn Store>) -> Result<Engine> {
    let mut line = flow("line", Value::Null, vec![step("a", "stop")])?;
    line.policy = serde_json::from_value(json!({"concurrency":"QUEUE"}))?;
    Builder::new(store)
        .workflow(flow("many", Value::Null, vec![step("a", "stop")])?)?
        .workflow(line)?
        .workflow(flow("asks", Value::Null, vec![step("ask", "approval")])?)?
        .workflow(flow("timed", hourly(), vec![step("a", "stop")])?)?
        .build()
}
fn duty(engine: &Engine, name: &str) -> Arc<dyn Duty> {
    let mut duties = engine.duties().into_iter();
    duties.find(|duty| duty.name() == name).unwrap()
}
/// All runs without what is different in each store.
async fn runs(engine: &Engine) -> Result<Vec<String>> {
    let mut found = vec![];
    for run in engine.list(None, 100).await? {
        let run = engine.get(&run.id).await?;
        let steps: Vec<_> = run.steps.iter().map(|s| (&s.step_id, s.status)).collect();
        found.push(format!("{} {:?} {steps:?}", run.workflow_id, run.status));
    }
    found.sort();
    Ok(found)
}
async fn store(folder: &Path) -> Result<Arc<dyn Store>> {
    Ok(Arc::new(SqliteStore::open(folder.join("store.db")).await?))
}

#[tokio::test]
async fn passes_of_one_item_run_the_same_as_the_loop() -> Result<()> {
    let mut found = vec![];
    for small in [false, true] {
        let folder = tempfile::tempdir()?;
        let store = store(folder.path()).await?;
        let engine = engine(store.clone())?;
        engine.tick().await?;
        for n in 0..5 {
            engine.fire("many", &n.to_string(), json!({"n":n})).await?;
        }
        for n in 0..3 {
            engine.fire("line", &n.to_string(), json!({"n":n})).await?;
        }
        engine.fire("asks", "1", json!({})).await?;
        let no = engine.fire("asks", "2", json!({})).await?;
        engine.cancel(&no.id).await?;
        let slot = store.get("workflow.schedules", "timed").await?.value;
        let mut slot = slot.context("schedule")?;
        slot["next"] = json!(1);
        let mut batch = Commit::default();
        batch.put("workflow.schedules", "timed", slot);
        for n in 0..3 {
            let callback = json!({"run":"gone","waitpoint":"gone","payload":{}});
            batch.put("workflow.callbacks", n.to_string(), callback);
        }
        store.commit(batch).await?;

        if small {
            let duty = duty(&engine, "workflows");
            let mut passes = 0;
            let next = loop {
                passes += 1;
                assert!(passes < 500, "it does not end");
                let next = duty.pass(&Budget::new(1, 1)).await?;
                if next == Next::Now {
                    continue;
                }
                let open = engine.list(None, 100).await?.into_iter();
                let mut open =
                    open.filter(|run| !run.status.terminal() && run.status != Status::Waiting);
                if open.next().is_none() {
                    break next;
                }
                // The end of a run is news.
                tokio::time::timeout(Duration::from_secs(10), duty.woken()).await?;
            };
            assert!(passes > 12, "{passes} passes are no small steps");
            duty.close().await?;
            // Nothing is due before the next slot of the schedule, or the end of
            // a lease that is over by now.
            assert!(next.at().context("time")? > SystemTime::now());
        } else {
            for _ in 0..5 {
                engine.tick().await?;
            }
        }
        assert!(
            store
                .scan("workflow.callbacks", "", None, 9)
                .await?
                .is_empty()
        );
        found.push(runs(&engine).await?);
    }
    assert_eq!(found[0].len(), 11);
    assert_eq!(found[0], found[1]);
    Ok(())
}

/// A schedule and an open question have a time of their own.
#[tokio::test(start_paused = true)]
async fn a_scheduler_without_work_leaves_the_store_alone() -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let engine = engine(store.clone())?;
    let stop = ph_extensions::CancellationToken::new();
    let task = tokio::spawn({
        let (engine, stop) = (engine.clone(), stop.clone());
        async move { Task::run(&engine, stop).await }
    });
    let asks = engine.fire("asks", "1", json!({})).await?;
    until("the question", async || {
        let run = engine.get(&asks.id).await?;
        Ok((run.status == Status::Waiting).then_some(()))
    })
    .await?;
    tokio::time::sleep(Duration::from_secs(3)).await;
    store.take_reads();
    store.commits.store(0, SeqCst);
    tokio::time::sleep(Duration::from_secs(10)).await;
    assert_eq!(store.take_reads(), 0);
    store.commits.store(usize::MAX, SeqCst);
    // It still reacts at once.
    let before = tokio::time::Instant::now();
    let run = engine.fire("many", "1", json!({})).await?;
    until("the run", async || {
        Ok(engine.get(&run.id).await?.status.terminal().then_some(()))
    })
    .await?;
    assert!(before.elapsed() < Duration::from_millis(500));
    stop.cancel();
    task.await?
}

/// Holds each run until the test ends.
struct Never;
#[async_trait]
impl Action for Never {
    async fn execute(&self, _: Call<'_>) -> std::result::Result<Outcome, Failure> {
        std::future::pending().await
    }
}
#[tokio::test]
async fn a_run_in_the_line_ends_at_its_deadline() -> Result<()> {
    let store: Arc<dyn Store> = Arc::new(MemoryStore::default());
    let engine = |limit: Value| -> Result<Engine> {
        let hold = json!({"id":"a","key":"a","actionName":"hold","pieceName":"example",
            "pieceVersion":"1","config":{}});
        let mut line = flow("line", Value::Null, vec![hold])?;
        line.policy = serde_json::from_value(json!({
            "concurrency":"QUEUE","runTimeoutSeconds":limit}))?;
        Builder::new(store.clone())
            .action("example", "1", "hold", Never)?
            .limits(Limits {
                lease_ms: 600_000,
                step_timeout: Duration::from_secs(600),
                ..Default::default()
            })
            .workflow(line)?
            .build()
    };
    let start = |engine: &Engine| {
        let engine = engine.clone();
        tokio::spawn(async move { Task::run(&engine, Default::default()).await })
    };
    // Only the second run has a deadline, so the first one gives no place back.
    let first = engine(Value::Null)?;
    let run = first.fire("line", "1", json!({})).await?;
    let mut tasks = vec![start(&first)];
    until("the first run", async || {
        Ok((first.get(&run.id).await?.status == Status::Running).then_some(()))
    })
    .await?;
    let second = engine(json!(2))?;
    tasks.push(start(&second));
    let run = second.fire("line", "2", json!({})).await?;
    // Without its deadline it rests as long as a lease, or until the step of the
    // first run takes too long.
    let ended = tokio::time::timeout(Duration::from_secs(40), async {
        loop {
            let run = second.get(&run.id).await?;
            if run.status.terminal() {
                return Ok::<_, anyhow::Error>(run);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    });
    let ended = ended.await??;
    assert_eq!(ended.error_name.as_deref(), Some("RunDeadlineExceeded"));
    for task in tasks {
        task.abort();
    }
    Ok(())
}
