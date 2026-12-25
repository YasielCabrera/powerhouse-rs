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

#[tokio::test(start_paused = true)]
async fn an_open_runtime_deletes_expired_job_receipts() -> Result<()> {
    for (days, left) in [(3, 1), (0, 2)] {
        let mut cfg = Config::in_memory();
        cfg.job_retention_days = days;
        let runtime = Runtime::open(cfg).await?;
        runtime
            .client
            .create_named(ph_examples::SPRINT, "Old")
            .await?;
        // Move the first receipt four days back.
        let store = runtime.store();
        let row = store.scan("reactor.job", "", None, 1).await?.remove(0);
        let time = ph_wire::parse_millis(&ph_wire::timestamp())? - 4 * 24 * 60 * 60 * 1000;
        let mut job = row.value;
        job["createdAt"] = json!(ph_wire::millis_iso(time)?);
        job["completedAt"] = job["createdAt"].clone();
        let mut batch = Commit::default();
        batch.put("reactor.job", &row.key, job);
        store.commit(batch).await?;
        runtime
            .client
            .create_named(ph_examples::SPRINT, "New")
            .await?;
        assert_eq!(store.scan("reactor.job", "", None, 9).await?.len(), 2);
        tokio::time::sleep(Duration::from_secs(65)).await;
        assert_eq!(store.scan("reactor.job", "", None, 9).await?.len(), left);
        runtime.close().await?;
    }
    Ok(())
}

#[test]
fn git_ignores_only_a_data_directory_that_the_runtime_creates() -> Result<()> {
    let root = tempfile::tempdir()?;
    let ignored = |name: &str| std::fs::read_to_string(root.path().join(name).join(".gitignore"));
    Config::at(root.path().join("new")).identity()?;
    assert_eq!(ignored("new")?, "*\n");
    // The user decides about a file and a directory that exist.
    std::fs::write(root.path().join("new/.gitignore"), "/app-key.der\n")?;
    Config::at(root.path().join("new")).identity()?;
    assert_eq!(ignored("new")?, "/app-key.der\n");
    std::fs::create_dir(root.path().join("old"))?;
    Config::at(root.path().join("old")).identity()?;
    assert!(ignored("old").is_err());
    Ok(())
}

/// SQLite and the libraries create most files of a data directory.
#[cfg(windows)]
#[tokio::test]
async fn a_new_data_directory_is_private_in_a_shared_folder() -> Result<()> {
    use ph_identity::private::exposed;
    fn files(folder: &std::path::Path, all: &mut Vec<std::path::PathBuf>) -> Result<()> {
        for entry in std::fs::read_dir(folder)? {
            let path = entry?.path();
            all.push(path.clone());
            if path.is_dir() {
                files(&path, all)?;
            }
        }
        Ok(())
    }
    let root = tempfile::tempdir()?;
    let shared = std::process::Command::new("icacls")
        .arg(root.path())
        .args(["/grant", "*S-1-5-32-545:(OI)(CI)RX"])
        .output()?;
    assert!(shared.status.success(), "{shared:?}");
    std::fs::create_dir(root.path().join("own"))?;
    for (name, private) in [("srv/data", true), ("own", false)] {
        let folder = root.path().join(name);
        let runtime = Runtime::open(Config::at(&folder)).await?;
        runtime
            .client
            .create_named(ph_examples::SPRINT, "Plan")
            .await?;
        let mut all = vec![folder.clone()];
        files(&folder, &mut all)?;
        let named = |name: &str| all.iter().any(|path| path.ends_with(name));
        assert!(
            named("app-key.der") && named("reactor.sqlite3-wal"),
            "{all:?}"
        );
        for path in &all {
            // The folder of a person keeps its permissions, and SQLite uses
            // them. The keys in it are private in any case.
            let open = exposed(path, "it").is_some();
            if private || path.ends_with("app-key.der") {
                assert!(!open, "{path:?}");
            } else if path.ends_with("reactor.sqlite3") || path == &folder {
                assert!(open, "{path:?}");
            }
        }
        runtime.close().await?;
        // An existing store still opens.
        let runtime = Runtime::open(Config::at(&folder)).await?;
        assert_eq!(
            runtime
                .store()
                .scan("reactor.job", "", None, 9)
                .await?
                .len(),
            1
        );
        runtime.close().await?;
    }
    Ok(())
}

#[tokio::test]
async fn a_write_that_the_store_refuses_does_not_stop_the_start() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cfg = Config::at(dir.path());
    let runtime = Runtime::open(cfg.clone()).await?;
    let reactor = runtime.reactor();
    let key = runtime
        .client
        .create_named(ph_examples::SPRINT, "Release")
        .await?
        .key();
    let goal = |text: &str| vec![Action::new("SET_GOAL", json!({ "goal": text }))];
    let refused = reactor.accept(&key, goal("lost"), Admission::Local).await?;
    let next = reactor.accept(&key, goal("next"), Admission::Local).await?;
    // An earlier version accepted an input with more levels than its result
    // can have, and stopped each time that it ran the job.
    let deep = (0..115).fold(json!("deep"), |value, _| json!([value]));
    let mut action = Action::new("SET_GOAL", json!({"goal":"lost","extra":deep}));
    reactor
        .identity()
        .sign_for(&key.document_id, &key.branch, &mut action, "")?;
    let store = runtime.store();
    let mut input = store
        .get("reactor.input", &refused.id)
        .await?
        .value
        .unwrap();
    input["actions"] = json!([action]);
    let mut batch = Commit::default();
    batch.put("reactor.input", &refused.id, input);
    store.commit(batch).await?;
    runtime.close().await?;

    let runtime = Runtime::open(cfg).await?;
    let job = runtime.reactor().job(&refused.id).await?.unwrap();
    assert_eq!(job.error_name.as_deref(), Some("WriteRefusedError"));
    let next = runtime.reactor().handle(&next.id).await?;
    assert_eq!(next.document().await?.state["global"]["goal"], "next");
    runtime.close().await?;
    Ok(())
}
