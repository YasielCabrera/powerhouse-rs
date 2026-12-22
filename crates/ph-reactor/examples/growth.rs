//! Measure how storage and write time grow with the history of one document.
//! The state stays `{"n":<edits>}`, so growth comes from the records alone.
//!
//!     cargo run -p ph-reactor --example growth -- 3000 [path] [upgrade-at]
use anyhow::{Context, Result};
use ph_model::{Model, ModelBuilder, ModelType, Registry};
use ph_reactor::{Action, Creation, Reactor, Store};
use ph_store_sqlite::SqliteStore;
use ph_wire::DOCUMENT;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{collections::BTreeMap, path::PathBuf, sync::Arc, time::Instant};

#[derive(Default, Serialize, Deserialize, ModelType)]
struct Counter {
    n: i64,
}
#[derive(Serialize, Deserialize, ModelType)]
struct Bump {
    by: i64,
}
const KIND: &str = "lab/perf";
const STEP: usize = 500;

fn model(version: u32) -> Result<Model> {
    let model = ModelBuilder::new(KIND, "Perf", version, Counter::default())
        .global::<Bump>("m", "bump", |s, i, _| {
            s.n += i.by;
            Ok(())
        })
        .build()?;
    Ok(match version {
        1 => model,
        _ => model.with_upgrade(version - 1, |doc, _| Ok(doc.clone())),
    })
}

#[tokio::main]
async fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let edits: usize = args.next().unwrap_or_else(|| "3000".into()).parse()?;
    let dir = tempfile::tempdir()?;
    let path = args
        .next()
        .map_or_else(|| dir.path().join("growth.db"), PathBuf::from);
    let upgrade_at: Option<usize> = args.next().map(|n| n.parse()).transpose()?;
    let mut registry = Registry::new();
    registry.register_all([model(1)?, model(2)?])?;
    let store = Arc::new(SqliteStore::open(&path).await?);
    let r = Reactor::builder(registry).store(store.clone()).build()?;
    let created = r.create_at(KIND, Some(1), Creation::default()).await?;
    let key = created.document().await?.key();
    let mut started = Instant::now();
    println!("   edits ms/write  head keyframes      jobs    events     other      file");
    for n in 1..=edits {
        if upgrade_at == Some(n) {
            let doc = r.local().require(&key).await?;
            let upgrade = Action::scoped(
                DOCUMENT,
                "UPGRADE_DOCUMENT",
                json!({"fromVersion":1,"toVersion":2,"revision":doc.revisions,
                    "documentId":key.document_id,"model":KIND}),
            );
            r.execute(&key, vec![upgrade]).await?.ensure_applied()?;
            println!("   upgraded before edit {n}");
        }
        let bump = Action::new("BUMP", json!({"by":1}));
        r.execute(&key, vec![bump]).await?.ensure_applied()?;
        if n % STEP == 0 || n == edits {
            let count = (n - 1) % STEP + 1;
            let ms = started.elapsed().as_secs_f64() * 1000.0 / count as f64;
            let image = store.export().await?;
            let mut sizes = BTreeMap::<&str, usize>::new();
            for record in &image.records {
                let kind = match record.namespace.as_str() {
                    "reactor.head" => "head",
                    "reactor.job" => "jobs",
                    name if name.starts_with("reactor.keyframe") => "keyframes",
                    _ => "other",
                };
                *sizes.entry(kind).or_default() +=
                    record.value.as_ref().map_or(0, |v| v.to_string().len());
            }
            let events: usize = image
                .events
                .iter()
                .map(|e| e.payload.to_string().len())
                .sum();
            let size = |kind| sizes.get(kind).copied().unwrap_or_default();
            let mut file = 0;
            for suffix in ["", "-wal"] {
                let mut name = path.clone().into_os_string();
                name.push(suffix);
                file += std::fs::metadata(name).map_or(0, |m| m.len());
            }
            println!(
                "{n:8} {ms:8.2} {:9} {:9} {:9} {events:9} {:9} {file:9}",
                size("head"),
                size("keyframes"),
                size("jobs"),
                size("other"),
            );
            started = Instant::now();
        }
    }
    let state = r.local().require(&key).await?.state["global"]["n"].clone();
    anyhow::ensure!(state == json!(edits), "wrong state {state}");
    let head = store.get("reactor.head", &key.storage_key()).await?;
    let head = head.value.context("missing head")?;
    for (name, value) in head.as_object().context("invalid head")? {
        println!("head.{name}: {}", value.to_string().len());
    }
    store.close().await;
    Ok(())
}
