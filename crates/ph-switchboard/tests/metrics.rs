//! A scraper reads the metrics of a protected server, and nothing else.
use anyhow::{Context, Result, ensure};
use serde_json::json;
use std::collections::BTreeMap;
#[path = "support/probe.rs"]
mod probe;
use probe::Probe;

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
