//! What a server costs while nobody uses it.
use crate::watched;
use anyhow::Result;
use ph_attachments::Service;
use ph_runtime::{AppKey, Parts, Runtime};
use ph_store::MemoryStore;
use ph_switchboard::{Builder, Config};
use serde_json::json;
use std::{sync::Arc, time::Duration};
use watched::Watched;

#[tokio::test(start_paused = true)]
async fn an_idle_server_leaves_its_store_alone() -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let mut config = Config::default();
    config.node.memory = true;
    config.node.examples = true;
    config.authorization.policy = ph_identity::AuthorizationPolicy::DocumentPermissions;
    let admin = "0x000000000000000000000000000000000000aaaa";
    config.authorization.admins.push(admin.into());
    let trigger = json!({"id":"t","triggerName":"schedule","pieceName":ph_workflow::CORE,"pieceVersion":"1",
        "config":{"mode":"interval","every":1,"unit":"hours"}});
    config.workflows.push(serde_json::from_value(
        json!({"id":"hourly","definition":{"trigger":trigger,"steps":[],"edges":[]}}),
    )?);
    let parts = Parts::in_store(
        store.clone(),
        AppKey::generate(),
        None,
        Default::default(),
        config.node.clone(),
    )
    .await?;
    let runtime = Runtime::assemble(parts).await?;
    let files = Service::memory(runtime.reactor().clone());
    let server = Builder::new(config).mount(&runtime, &files).await?;
    let client = runtime.client.clone();
    client.create_named(ph_examples::DRIVE, "Drive").await?;
    // A processor gives its lease back some seconds after its last work.
    tokio::time::sleep(Duration::from_secs(8)).await;

    store.take_reads();
    tokio::time::sleep(Duration::from_secs(10)).await;
    let reads = store.take_reads();
    let tasks = server.monitor().status();
    println!("{reads} reads in 10 seconds by {:?}", tasks.keys());
    for name in ["workflows", "powerhouse/attachments"] {
        let task = &tasks[name];
        assert_eq!((task.attempts, task.failures), (1, 0), "{name}");
    }
    assert_eq!(reads, 0);
    server.close().await?;
    runtime.close().await
}
