use anyhow::Result;
use ph_runtime::{Config, Runtime};
use ph_sdk::{Action, Admission};
use ph_store::{Commit, Store};
use serde_json::json;
use std::time::Duration;

#[tokio::test]
async fn stable_signer_recovery_keep_missing_models_read_only_and_fence_old_writer() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut cfg = Config::at(dir.path());
    cfg.lease_ms = 1200;
    let runtime = Runtime::open(cfg.clone()).await?;
    let c = runtime.client.clone();
    let did = runtime.key.did().to_owned();
    let doc = c.create_named(ph_examples::SPRINT, "Release").await?;
    assert!(Runtime::open(cfg.clone()).await.is_err());
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert!(!runtime.lost().is_cancelled());
    let job = c
        .reactor()
        .accept(
            &doc.key(),
            vec![Action::new("SET_GOAL", json!({"goal":"durable"}))],
            Admission::Local,
        )
        .await?;
    runtime.close().await?;
    assert!(c.rename(&doc.key(), "late").await.is_err());
    let mut missing = cfg.clone();
    missing.examples = false;
    let mut strict = missing.clone();
    strict.strict_models = true;
    let err = Runtime::open(strict).await.err().unwrap();
    assert!(err.to_string().contains("ModelUnavailable"), "{err}");
    // Without its model the document is read only and the job waits.
    let reduced = Runtime::open(missing).await?;
    let models = reduced.reactor().read_only_models();
    assert_eq!(models[0].to_string(), "lab/sprint v1");
    let stored = reduced.client.read().require(&doc.key()).await?;
    assert_eq!(stored.header.name, "Release");
    let err = reduced.client.rename(&doc.key(), "late").await.unwrap_err();
    assert!(format!("{err:#}").contains("ModelUnavailable"), "{err:#}");
    reduced.close().await?;
    cfg.rebuild = true;
    let reopened = Runtime::open(cfg).await?;
    assert_eq!(reopened.key.did(), did);
    let handle = reopened.reactor().handle(&job.id).await?;
    assert_eq!(handle.document().await?.state["global"]["goal"], "durable");
    reopened.close().await?;
    Ok(())
}
#[tokio::test]
async fn worker_restarts_can_acquire_secondary_leases() -> Result<()> {
    let node = Runtime::open(Config::in_memory()).await?;
    let s: &dyn Store = node.store().as_ref();
    let lease = s.acquire_lease("processor/test", "A", 5_000).await?;
    let mut batch = Commit::default();
    batch.fence(&lease).put("test", "effect", json!("applied"));
    s.commit(batch).await?;
    let changed = s.renew_lease(&lease, 2_000).await?;
    s.release_lease(&changed).await?;
    node.close().await?;
    Ok(())
}

#[tokio::test]
async fn profile_is_persistent_in_sqlite_and_mismatch_releases_the_lease() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let mut cfg = Config::at(tmp.path());
    cfg.protocol.feature_flags = Some(ph_runtime::FeatureFlags::default());
    let node = Runtime::open(cfg.clone()).await?;
    let key = node
        .client
        .create_named(ph_examples::SPRINT, "Team")
        .await?
        .key();
    node.close().await?;
    let error = Runtime::open(Config::at(tmp.path())).await.err().unwrap();
    assert!(
        error.to_string().contains("ReplayProfileMismatch"),
        "{error}"
    );
    let reopened = Runtime::open(cfg).await?;
    assert_eq!(
        reopened.reactor().local().require(&key).await?.header.name,
        "Team"
    );
    reopened.close().await?;
    Ok(())
}
