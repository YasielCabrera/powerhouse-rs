//! Count reducer executions needed for an ordered burst and a fan-out batch.
//! Compares actual user-visible commits with a fresh replay for every key.
use anyhow::{Result, ensure};
use ph_model::Model;
use ph_reactor::{Action, Admission, Creation, Plan, Reactor, Registry};
use ph_store::{MemoryStore, Store};
use ph_store_sqlite::SqliteStore;
use serde_json::json;
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
    time::{Duration, Instant},
};

#[derive(Default)]
struct Work {
    calls: AtomicUsize,
    live: AtomicUsize,
    parallel: AtomicUsize,
}

#[tokio::main(flavor = "multi_thread", worker_threads = 8)]
async fn main() -> Result<()> {
    let n: usize = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "96".into())
        .parse()?;
    ensure!((2..=1024).contains(&n), "choose 2..1024 jobs");
    let dir = tempfile::tempdir()?;
    for storage in ["memory", "sqlite"] {
        for docs in [1, 16] {
            let store: Arc<dyn Store> = if storage == "sqlite" {
                Arc::new(SqliteStore::open(dir.path().join(format!("test-{docs}.sqlite"))).await?)
            } else {
                Arc::new(MemoryStore::default())
            };
            let measured = Arc::new(Work::default());
            let count = measured.clone();
            let model = ph_examples::sprint()?;
            let mut catalog = Registry::new();
            catalog.register(Model::new(
                model.definition().clone(),
                model.version(),
                move |state, action, ctx| {
                    count.calls.fetch_add(1, SeqCst);
                    count
                        .parallel
                        .fetch_max(1 + count.live.fetch_add(1, SeqCst), SeqCst);
                    // Simulate a non-trivial synchronous package reducer.
                    std::thread::sleep(Duration::from_millis(1));
                    let result = model.reduce(state, action, ctx);
                    count.live.fetch_sub(1, SeqCst);
                    result
                },
            )?)?;
            let r = Reactor::builder(catalog).store(store).build()?;
            let mut keys = Vec::new();
            for _ in 0..docs {
                keys.push(
                    r.create(ph_examples::SPRINT, Creation::default())
                        .await?
                        .document()
                        .await?
                        .key(),
                );
            }
            let action = |i: usize| Action::new("SET_GOAL", json!({"goal":format!("Edit {i}")}));
            let started = Instant::now();
            if docs == 1 {
                let mut handles = Vec::new();
                for i in 0..n {
                    handles.push(r.submit(&keys[0], vec![action(i)]).await?);
                }
                for h in handles {
                    h.readable().await?.ensure_applied()?;
                }
            } else {
                let plans = (0..n)
                    .map(|i| Plan {
                        key: format!("edit-{i}"),
                        document_id_or_slug: keys[i % docs].document_id.clone(),
                        branch: None,
                        actions: vec![action(i)],
                        scope: "global".into(),
                        depends_on: vec![],
                    })
                    .collect();
                for j in r
                    .submit_batch(plans, Admission::Local)
                    .await?
                    .wait()
                    .await?
                    .values()
                {
                    j.ensure_applied()?;
                }
            }
            let elapsed = started.elapsed();
            let calls = measured.calls.load(SeqCst);
            let parallel = measured.parallel.load(SeqCst);
            for (d, key) in keys.iter().enumerate() {
                let doc = r.local().require(key).await?;
                ensure!(doc.revision("global") == ((n + docs - 1 - d) / docs) as u32);
                ensure!(doc == r.replay(key).await?.document);
            }
            println!(
                "{}",
                json!({"storage":storage,"jobs":n,"documents":docs,
                "elapsedMs":elapsed.as_millis(),"reducerCalls":calls,"peakReducers":parallel})
            );
        }
    }
    Ok(())
}
