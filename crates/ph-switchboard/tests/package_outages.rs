//! What a route of a package answers if the store goes away between its calls.
use crate::outage::{Fate, Outage};
use anyhow::{Context, Result};
use ph_packages::{Artifact, ExtensionEntry, PackageManifest};
use ph_sdk::DocumentKey;
use ph_switchboard::{Builder, Config};
use serde_json::{Value, json};
use std::{path::PathBuf, time::Duration};
use tokio::time::{sleep, timeout};

#[tokio::test]
async fn a_failed_route_names_what_its_earlier_calls_wrote() -> Result<()> {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()?;
    let files = tempfile::tempdir_in(root.join("target"))?;
    std::fs::copy(
        root.join("crates/ph-switchboard/tests/fixtures/outages.ts"),
        files.path().join("outages.ts"),
    )?;
    let mut package = PackageManifest::new("outages");
    package
        .artifacts
        .push(Artifact::capture(files.path(), "outages.ts")?);
    package.extensions.push(ExtensionEntry {
        kind: "subgraph".into(),
        export: "Outages".into(),
        path: "outages.ts".into(),
        options: json!({}),
    });
    let manifest = files.path().join("powerhouse.json");
    std::fs::write(&manifest, serde_json::to_vec(&package)?)?;
    let mut config = Config::default();
    config.node.examples = true;
    config.node.memory = true;
    // An accepted write waits for the store until the lease ends.
    config.node.lease_ms = 3000;
    config.node.packages = vec![manifest];
    config.server.port = 0;
    let store = Outage::new();
    let mut builder = Builder::new(config);
    builder.runtime = builder.runtime.store(store.clone());
    builder.javascript.output = ph_extensions::Output::Print;
    let server = builder.start().await?;

    let route = format!("{}/api/outages/replace", server.url());
    let client = reqwest::Client::new();
    let writer = server.app.runtime.store().clone();
    let ready = || {
        timeout(Duration::from_secs(30), async {
            while !writer.writable() {
                sleep(Duration::from_millis(5)).await;
            }
        })
    };
    for (fate, query) in [(Fate::Refused, "?strict"), (Fate::Last, "")] {
        store.judge("SET_GOAL", fate);
        let answer = client.post(format!("{route}{query}")).send().await?;
        store.heal();
        ready().await?;
        let status = answer.status().as_u16();
        let answer: Value = answer.json().await?;
        assert_eq!(status, 500, "{answer}");
        assert_eq!(answer["code"], "WRITE_UNCONFIRMED", "{answer}");
        let id = answer["documentIds"][0].as_str().context("no document")?;
        let text = answer["error"].as_str().context("no text")?;
        assert!(text.contains(id), "{text}");
        let ctx = server.app.api.host.request(Default::default());
        ctx.require(&DocumentKey::main(id)).await?;
        // The store took only one of the two other writes.
        assert_eq!(answer["jobId"].is_string(), query.is_empty(), "{answer}");
    }
    server.stop().await?;
    Ok(())
}
