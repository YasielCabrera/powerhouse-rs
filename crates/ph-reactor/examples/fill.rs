//! Fill a SQLite store with real signed operations, to measure other programs
//! with it. Each document gets 1,000 of them.
//!
//!     cargo run --release -p ph-reactor --example fill -- 500000 data/reactor.sqlite3
use anyhow::{Context, Result};
use ph_reactor::{Action, Creation, Reactor};
use ph_store_sqlite::SqliteStore;
use serde_json::json;
use std::sync::Arc;

const EACH: usize = 1000;

#[tokio::main]
async fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let operations: usize = args.next().context("how many operations?")?.parse()?;
    let path = args.next().context("which database file?")?;
    let store = SqliteStore::open(path).await?;
    let r = Reactor::builder(ph_examples::registry()?)
        .store(Arc::new(store.clone()))
        .build()?;
    for n in 0..operations / EACH {
        let created = r.create(ph_examples::SPRINT, Creation::default()).await?;
        let key = created.document().await?.key();
        // The creation is two operations.
        let edits = (2..EACH).map(|i| {
            let goal = format!("Goal {i} of document {n}: {}", "a sentence. ".repeat(20));
            Action::new("SET_GOAL", json!({"goal": goal}))
        });
        r.execute(&key, edits.collect()).await?.ensure_applied()?;
        if n % 50 == 49 {
            eprintln!("{} operations", (n + 1) * EACH);
        }
    }
    store.close().await;
    Ok(())
}
