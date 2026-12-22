//! Compare the same subscription before and after adding
//! unrelated documents. Count server-side SQLite pool acquisitions, including
//! channel writes, separately from machine-dependent elapsed time.
use anyhow::{Result, ensure};
use ph_sdk::{Action, Client, GLOBAL, Reactor, Subject};
use ph_store::{PoolObserver, Store};
use ph_store_sqlite::SqliteStore;
use ph_sync::{Remote, SyncManager};
use serde_json::json;
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};

#[derive(Debug, Default)]
struct Queries(AtomicUsize);
impl PoolObserver for Queries {
    fn acquired(&self, _: Duration) {
        self.0.fetch_add(1, Relaxed);
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let count = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "512".into())
        .parse::<usize>()?;
    let goal = |i| Action::new("SET_GOAL", json!({"goal":format!("Page {i}")}));
    let siblings = std::env::args()
        .nth(2)
        .unwrap_or_else(|| "0".into())
        .parse::<usize>()?;
    let source = Client::new(Reactor::memory(ph_examples::registry()?)?);
    let parent = source.create_named(ph_examples::DRIVE, "Shelf").await?;
    let file = source
        .drive(&parent.key())
        .create(ph_examples::SPRINT, "Notebook", None)
        .await?;
    for i in 0..96 {
        source.apply(&file.key(), goal(i)).await?;
    }
    for i in 0..siblings {
        source
            .drive(&parent.key())
            .create(ph_examples::SPRINT, &format!("Related {i}"), None)
            .await?;
    }
    for outside in [0, count] {
        for i in 0..outside {
            source
                .create_named(ph_examples::SPRINT, &format!("Other {i}"))
                .await?;
        }
        let tmp = tempfile::tempdir()?;
        let store = Arc::new(SqliteStore::open(tmp.path().join("host.sqlite")).await?);
        store
            .restore(source.reactor().store().export().await?)
            .await?;
        let host = Reactor::builder(ph_examples::registry()?)
            .store(store.clone())
            .build()?;
        let server = SyncManager::new(host.clone()).peer(Subject::default());
        let sink = Reactor::memory(ph_examples::registry()?)?;
        let client = SyncManager::new(sink.clone());
        let channel = Remote::drive("notebook", &parent.header.id);
        let counter = Arc::new(Queries::default());
        let observer: Arc<dyn PoolObserver> = counter.clone();
        store.observe_pool(Arc::downgrade(&observer));
        for (name, rows) in [
            ("bootstrap", 101 + siblings * 3),
            ("idle", 0),
            ("change", 1),
        ] {
            if rows == 1 {
                Client::new(host.clone())
                    .apply(&file.key(), goal(96))
                    .await?;
            }
            counter.0.store(0, Relaxed);
            let start = Instant::now();
            let result = client
                .sync(&channel, &server, Duration::from_secs(60))
                .await?;
            let elapsed = start.elapsed();
            let acquisitions = counter.0.load(Relaxed);
            ensure!(acquisitions > 0);
            ensure!(
                result.applied == rows && result.pending == 0 && result.pushed == 0,
                "{result:?}"
            );
            let documents = sink.local().find(&Default::default()).await?;
            ensure!(documents.len() == 2 + siblings);
            let expected = if rows == 1 { "Page 96" } else { "Page 95" };
            ensure!(sink.local().require(&file.key()).await?.state[GLOBAL]["goal"] == expected);
            println!(
                "{}",
                json!({"members":2 + siblings,"outside":outside,"case":name,"received":result.received,"hostPoolAcquisitions":acquisitions,"ms":elapsed.as_micros() as f64/1000.0})
            );
        }
    }
    Ok(())
}
