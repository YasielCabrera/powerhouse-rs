//! Repeatable local performance and recovery check. Every sample waits for
//! read visibility. Reopen SQLite, replay the log and check a second node over
//! the actual GraphQL transport before reporting any measurements.
use anyhow::{Result, ensure};
use clap::Parser;
use ph_sdk::{Action, GLOBAL, system_models};
use ph_switchboard::{Config, Runtime, Switchboard, runtime::Peer};
use ph_sync::SyncManager;
use serde_json::json;
use std::{
    fs,
    path::Path,
    time::{Duration, Instant},
};

#[derive(Parser)]
struct Options {
    #[arg(long, default_value_t = 128)]
    edits: usize,
    /// Add distinct tasks, increasing the size of the JSON state every write.
    #[arg(long)]
    growing: bool,
}
fn bytes(dir: &Path) -> Result<u64> {
    let mut n = 0;
    for entry in fs::read_dir(dir)? {
        let e = entry?;
        let t = e.file_type()?;
        if t.is_dir() {
            n += bytes(&e.path())?;
        }
        if t.is_file() {
            n += e.metadata()?.len();
        }
    }
    Ok(n)
}
fn ms(d: Duration) -> f64 {
    d.as_micros() as f64 / 1e3
}
fn rss() -> Option<usize> {
    memory_stats::memory_stats().map(|s| s.physical_mem)
}
#[tokio::main(worker_threads = 4)]
async fn main() -> Result<()> {
    let args = Options::parse();
    ensure!((2..=100_000).contains(&args.edits), "invalid sample count");
    let dir = tempfile::tempdir()?;
    let mut cfg = Config::default();
    cfg.node.examples = true;
    cfg.node.data_dir = dir.path().join("source");
    cfg.server.port = 0;
    let src = Runtime::open(cfg.node.clone()).await?;
    let drive = src
        .client
        .create_named(system_models::DRIVE, "Benchmark")
        .await?;
    let doc = src
        .client
        .drive(&drive.key())
        .create("lab/sprint", "Release", None)
        .await?;
    let key = doc.key();
    let initial = bytes(&cfg.node.data_dir)?;
    let mut times = Vec::with_capacity(args.edits);
    let mut peak = rss();
    for i in 0..args.edits {
        let title = format!("entry-{i:06}");
        let action = if args.growing {
            Action::new("ADD_TASK", json!({"id":title,"title":title}))
        } else {
            Action::new("SET_GOAL", json!({"goal":title}))
        };
        let start = Instant::now();
        let done = src.client.apply(&key, action).await?;
        times.push(start.elapsed());
        if args.growing {
            ensure!(done.state[GLOBAL]["tasks"][i]["id"] == title, "lost task");
        } else {
            ensure!(done.state[GLOBAL]["goal"] == title, "lost goal");
        }
        peak = peak.max(rss());
    }
    let expected = src.client.read().require(&key).await?;
    let hot = bytes(&cfg.node.data_dir)?;
    src.close().await?;
    let cold = bytes(&cfg.node.data_dir)?;
    let now = Instant::now();
    let src = Runtime::open(cfg.node.clone()).await?;
    let open_ms = ms(now.elapsed());
    let now = Instant::now();
    let rebuilt = src.reactor().replay(&key).await?;
    let replay_ms = ms(now.elapsed());
    ensure!(expected == rebuilt.document, "replay diverged");
    src.close().await?;
    let host = Switchboard::start(cfg).await?;
    let dst = Runtime::open(ph_runtime::Config::at(dir.path().join("target"))).await?;
    let sync = SyncManager::new(dst.reactor().clone());
    let p = Peer::new(
        "bench",
        &format!("{}/graphql/r", host.url()),
        &drive.header.id,
    );
    let now = Instant::now();
    let report = p.sync(&dst, &sync, Duration::from_secs(300)).await?;
    let catchup_ms = ms(now.elapsed());
    let replica = dst.client.read().require(&key).await?;
    ensure!(
        replica.state[GLOBAL] == expected.state[GLOBAL]
            && replica.hash(GLOBAL) == expected.hash(GLOBAL)
            && report.pending == 0
            && report.dead_letters == 0,
        "replica diverged"
    );
    let first = ms(times[0]);
    let last = ms(*times.last().unwrap());
    times.sort();
    let percentile = |p| ms(times[(args.edits * p as usize).div_ceil(100) - 1]);
    println!(
        "{}",
        json!({
            "mode":if args.growing{"tasks"}else{"goal"},"profile":if cfg!(debug_assertions){"debug"}else{"release"},"edits":args.edits,
            "writeToReadMs":{"first":first,"last":last,"p50":percentile(50),"p95":percentile(95),"max":percentile(100)},
            "reopenMs":open_ms,"coldReplayMs":replay_ms,"catchUpMs":catchup_ms,"replicated":report.applied,
            "bytes":{"initial":initial,"beforeClose":hot,"closed":cold,"maxSampledWriteRss":peak},
            "hash":expected.hash(GLOBAL)
        })
    );
    dst.close().await?;
    host.stop().await
}
