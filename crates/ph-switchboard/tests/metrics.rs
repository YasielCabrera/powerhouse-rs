//! A scraper reads the metrics of a protected server, and nothing else.
use crate::{every, probe, watched};
use anyhow::{Context, Result, ensure};
use axum::{
    body::{Body, to_bytes},
    http::Request,
};
use ph_attachments::Service;
use ph_runtime::{AppKey, Parts, Runtime};
use ph_sdk::{Client, Reactor, Subject};
use ph_store::{Commit, MemoryStore, Store};
use ph_switchboard::{Builder, Config, Embedded};
use ph_sync::{Remote, SyncManager};
use probe::Probe;
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tower::ServiceExt;
use watched::Watched;

const ADMIN: &str = "0x000000000000000000000000000000000000afaa";
const TOKEN: &str = "a-token-that-only-the-scraper-has";

fn protected() -> Result<Probe> {
    let mut probe = Probe::new()?;
    probe.settings["authorization"] = json!({"policy": "ADMIN_ONLY", "admins": [ADMIN]});
    Ok(probe)
}
async fn get(url: &str, token: Option<&str>) -> Result<(u16, String)> {
    let mut request = reqwest::Client::new().get(url);
    if let Some(token) = token {
        request = request.bearer_auth(token);
    }
    let answer = request.send().await?;
    Ok((answer.status().as_u16(), answer.text().await?))
}

#[tokio::test]
async fn a_scrape_token_opens_only_the_metrics() -> Result<()> {
    let mut probe = protected()?;
    probe.env("PH_METRICS_TOKEN", &format!("{TOKEN}\n"));
    probe.env("PH_METRICS_ADDRESS", "127.0.0.1:0");
    let server = probe.start()?;
    let address = server.ready["metricsAddress"].as_str().context("address")?;
    let public = format!("{}/metrics", server.url());
    let own = format!("http://{address}/metrics");
    let wrong = TOKEN.replace("only", "just");
    for url in [&public, &own] {
        for token in [None, Some(wrong.as_str()), Some("")] {
            let (status, text) = get(url, token).await?;
            ensure!(status == 403 && text.is_empty(), "{url} {token:?}: {text}");
        }
        let (status, text) = get(url, Some(TOKEN)).await?;
        ensure!(status == 200, "{url}: {status}");
        let values: BTreeMap<&str, &str> = text
            .lines()
            .filter(|line| !line.starts_with('#'))
            .filter_map(|line| line.split_once(' '))
            .collect();
        for name in [
            "queue_depth",
            "queue_executing",
            "jobs_completed_total",
            "jobs_failed_total",
            "executors",
            "executors_active",
            "processor_lag",
            "db_pool_size",
            "db_pool_idle",
            "db_pool_waiting",
            "memory_used_bytes",
        ] {
            let name = format!("powerhouse_{name}");
            ensure!(values.contains_key(&*name), "{name} is missing: {text}");
        }
        ensure!(values["powerhouse_db_pool_size"] != "0", "{text}");
        let used: u64 = values["powerhouse_memory_used_bytes"].parse()?;
        ensure!((1 << 20..1 << 30).contains(&used), "{text}");
    }
    let console = format!("{}/operations", server.url());
    ensure!(get(&console, Some(TOKEN)).await?.0 == 403);
    let bearer = format!("Bearer {TOKEN}");
    let answer = server
        .post("{__typename}", &[("authorization", &bearer)])
        .await?;
    ensure!(answer["data"].is_null(), "{answer}");
    for path in ["/", "/health", "/operations", "/graphql"] {
        let (status, _) = get(&format!("http://{address}{path}"), Some(TOKEN)).await?;
        ensure!(status == 404, "{path}: {status}");
    }
    server.stop()
}

#[tokio::test]
async fn a_metrics_address_without_a_token_is_local() -> Result<()> {
    let mut probe = protected()?;
    probe.settings["server"]["metricsAddress"] = json!("127.0.0.1:0");
    let server = probe.start()?;
    let address = server.ready["metricsAddress"].as_str().context("address")?;
    ensure!(get(&format!("http://{address}/metrics"), None).await?.0 == 200);
    // The other listener still wants an administrator.
    let public = format!("{}/metrics", server.url());
    ensure!(get(&public, None).await?.0 == 403);
    server.stop()?;

    probe.settings["server"]["metricsAddress"] = json!("0.0.0.0:0");
    let message = probe.refused()?;
    ensure!(message.contains("PH_METRICS_TOKEN"), "{message}");
    probe.env("PH_METRICS_TOKEN", "too-short");
    let message = probe.refused()?;
    ensure!(message.contains("32 characters"), "{message}");
    ensure!(!message.contains("too-short"), "{message}");
    probe.settings["server"]["metricsTokenEnv"] = json!("OTHER_TOKEN");
    let message = probe.refused()?;
    ensure!(message.contains("OTHER_TOKEN is not set"), "{message}");
    Ok(())
}

const CHANNELS: &str = "sync.channel";

async fn page(server: &Embedded, path: &str) -> Result<String> {
    let request = Request::get(path).header("host", "localhost");
    let answer = server
        .router()
        .oneshot(request.body(Body::empty())?)
        .await?;
    let status = answer.status();
    let text = String::from_utf8(to_bytes(answer.into_body(), 1 << 24).await?.into())?;
    ensure!(status == 200, "{path}: {status} {text}");
    Ok(text)
}

/// A server keeps the channel of every client that it ever had, and a collector
/// asks every few seconds.
#[tokio::test(start_paused = true)]
async fn a_scrape_reads_the_same_with_one_and_with_many_channels() -> Result<()> {
    let mut work = vec![];
    for channels in [1, 200] {
        let store = Watched::new(Arc::new(MemoryStore::default()));
        let mut config = Config::default();
        config.node.memory = true;
        config.node.examples = true;
        let (key, node) = (AppKey::generate(), config.node.clone());
        let parts = Parts::in_store(store.clone(), key, None, Default::default(), node);
        let runtime = Runtime::assemble(parts.await?).await?;
        let files = Service::memory(runtime.reactor().clone());
        let server = Builder::new(config).mount(&runtime, &files).await?;
        let drive = runtime.client.create_named(ph_examples::DRIVE, "Hub");
        let drive = drive.await?.key();

        let client: Client = Reactor::memory(ph_examples::registry()?)?.into();
        let laptop = SyncManager::new(client.reactor().clone());
        let remote = Remote::drive("laptop", &drive.document_id);
        let peer = server.api.host.sync.peer(Subject::default());
        laptop.sync(&remote, &peer, Duration::from_secs(20)).await?;
        let stored = store.scan(CHANNELS, "", None, 2).await?.remove(0);
        let mut batch = Commit::default();
        for n in 1..channels {
            let id = format!("copy-{n:04}");
            let mut value = stored.value.clone();
            value["id"] = json!(id);
            if n == 150 {
                value["deadLetters"] = json!([{"documentId": "d", "error": "e", "errorType": "t",
                    "jobId": "j", "branch": "main", "scopes": [], "operationCount": 1}]);
            }
            if n == 170 {
                value["olderCopy"] = json!({"confirmed": 9});
            }
            batch.put(CHANNELS, format!("serve:{id}"), value);
        }
        if channels > 1 {
            store.commit(batch).await?;
        }

        // The work of the start ends.
        tokio::time::sleep(Duration::from_secs(5)).await;

        // The first scrape counts the channels.
        page(&server, "/metrics").await?;
        store.take_namespaces();
        let text = page(&server, "/metrics").await?;
        ensure!(text.contains("powerhouse_sync_holds 0"), "{text}");
        let read = store.take_namespaces();
        assert_eq!(read.get(CHANNELS), None);
        work.push(read);

        let console: Value = serde_json::from_str(&page(&server, "/operations").await?)?;
        assert_eq!(console["channelTotals"]["channels"], channels);
        let shown = console["channels"].as_array().context("no channels")?;
        assert_eq!(shown.len(), channels.min(100));
        assert_eq!(store.take_namespaces().get(CHANNELS), Some(&shown.len()));
        if channels > 1 {
            // The one with a problem is among them, and it is the first.
            assert_eq!(shown[0]["id"], "copy-0150");
            assert_eq!(shown[0]["notice"], Value::Null);
            // Then the one of a client that knows more than this server.
            assert_eq!(shown[1]["id"], "copy-0170");
            let notice = shown[1]["notice"].as_str().unwrap_or_default();
            assert!(notice.contains("syncAcceptOlderCopy"), "{notice}");
            assert_eq!(console["channelTotals"]["deadLetters"], 1);
            assert_eq!(console["channelTotals"]["notices"], 1);
            ensure!(text.contains("powerhouse_sync_older_copies 1"), "{text}");
        }
        server.close().await?;
        runtime.close().await?;
    }
    assert_eq!(work[0], work[1]);
    Ok(())
}

/// A processor has a record for each drive, and a collector asks all the time.
#[tokio::test(start_paused = true)]
async fn scrapes_do_not_read_many_records_of_processors_each_time() -> Result<()> {
    const DRIVES: &str = "processor.drives";
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let mut config = Config::default();
    config.node.memory = true;
    config.node.examples = true;
    let (key, node) = (AppKey::generate(), config.node.clone());
    let parts = Parts::in_store(store.clone(), key, None, Default::default(), node);
    let runtime = Runtime::assemble(parts.await?).await?;
    let files = Service::memory(runtime.reactor().clone());
    let every = every::every("every", &every::Log::default(), json!({}))?;
    let builder = Builder::new(config).processor(every);
    let server = builder.mount(&runtime, &files).await?;
    let drive = ph_sdk::system_models::DRIVE;
    runtime.client.create_named(drive, "Hub").await?;
    tokio::time::sleep(Duration::from_secs(5)).await;
    // The records that ten scrapes read.
    let scrapes = async || {
        store.take_namespaces();
        for _ in 0..10 {
            let text = page(&server, "/metrics").await?;
            ensure!(text.contains("powerhouse_processor_lag "), "{text}");
        }
        anyhow::Ok(store.take_namespaces().remove(DRIVES).unwrap_or_default())
    };
    let stored = store.scan(DRIVES, "", None, 100).await?;
    let few = stored.len();
    let stored = stored.first().context("no record")?;
    assert_eq!(scrapes().await?, 10 * few);

    let (factory, _) = stored.key.split_once('/').context("no factory")?;
    let mut batch = Commit::default();
    for n in 0..300 {
        let mut value = stored.value.clone();
        value["id"] = json!(format!("copy-{n:04}"));
        batch.put(DRIVES, format!("{factory}/copy-{n:04}"), value);
    }
    store.commit(batch).await?;
    assert_eq!(scrapes().await?, few + 300);
    assert_eq!(scrapes().await?, 0);
    page(&server, "/operations").await?;
    assert_eq!(store.take_namespaces().get(DRIVES), Some(&(few + 300)));
    tokio::time::sleep(Duration::from_secs(61)).await;
    assert_eq!(scrapes().await?, few + 300);
    server.close().await?;
    runtime.close().await
}
