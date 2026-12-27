use crate::{idle, outage::Outage};
use anyhow::Result;
use ph_rt::duty::{Budget, Next};
use ph_runtime::{AppKey, Config, Parts, Registry, Runtime};
use ph_sdk::{Action, Admission};
use ph_store::{Append, Commit, MemoryStore, Store, Stream};
use ph_store_sqlite::SqliteStore;
use serde_json::json;
use std::{
    sync::{Arc, atomic::Ordering::SeqCst},
    time::Duration,
};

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

/// Move the receipt of this place four days back, as if its job ran then.
async fn age(store: &dyn Store, place: usize) -> Result<()> {
    let row = store.scan("reactor.job", "", None, 99).await?.remove(place);
    let time = ph_wire::parse_millis(&ph_wire::timestamp())? - 4 * 24 * 60 * 60 * 1000;
    let mut job = row.value;
    job["createdAt"] = json!(ph_wire::millis_iso(time)?);
    job["completedAt"] = job["createdAt"].clone();
    let mut batch = Commit::default();
    batch.put("reactor.job", &row.key, job);
    store.commit(batch).await?;
    Ok(())
}
async fn receipts(store: &dyn Store) -> Result<Vec<String>> {
    let rows = store.scan("reactor.job", "", None, 99).await?;
    Ok(rows.into_iter().map(|row| row.key).collect())
}

/// The deletion does not depend on the account that is signed in.
#[tokio::test(start_paused = true)]
async fn receipts_expire_after_a_sign_out_too() -> Result<()> {
    let mut cfg = Config::in_memory();
    cfg.job_retention_days = 3;
    let mut runtime = Runtime::open(cfg).await?;
    let store = runtime.store().clone();
    for wait in [Duration::from_secs(65), Duration::from_secs(60 * 60)] {
        runtime.sign_out()?;
        let sprint = ph_examples::SPRINT;
        runtime.client.create_named(sprint, "Old").await?;
        let old = receipts(&*store).await?.len();
        for place in 0..old {
            age(&*store, place).await?;
        }
        runtime.client.create_named(sprint, "New").await?;
        let new = receipts(&*store).await?.split_off(old);
        assert_eq!(new.len(), 1);
        tokio::time::sleep(wait).await;
        assert_eq!(receipts(&*store).await?, new);
    }
    runtime.close().await
}

#[tokio::test]
async fn a_host_deletes_receipts_in_passes_of_one_row() -> Result<()> {
    let mut settings = Config::in_memory();
    settings.job_retention_days = 3;
    let store = Arc::new(MemoryStore::default());
    let (key, registry) = (ph_runtime::AppKey::generate(), Registry::new());
    let parts = Parts::in_store(store.clone(), key, None, registry, settings).await?;
    let runtime = Runtime::assemble(parts).await?;
    for n in 0..6 {
        let name = format!("Sprint {n}");
        runtime
            .client
            .create_named(ph_examples::SPRINT, &name)
            .await?;
    }
    let mut left = receipts(&*store).await?;
    // The jobs of a server run in this order, so the old ones come first.
    for n in 0..4 {
        age(&*store, n).await?;
    }
    left.drain(..4);
    // An earlier version left the keys of its finished jobs.
    let mut batch = Commit::default();
    for n in 0..3 {
        batch.delete("reactor.input", n.to_string());
    }
    store.commit(batch).await?;
    let duties = runtime.duties();
    let duty = duties.iter().find(|d| d.name() == "powerhouse/receipts");
    let duty = duty.unwrap();
    let mut passes = 1;
    while duty.pass(&Budget::new(1, 1)).await? == Next::Now {
        passes += 1;
        assert!(passes < 50, "it does not end");
    }
    assert!(passes > 4, "{passes} passes are no small steps");
    assert_eq!(receipts(&*store).await?, left);
    let rows = store.export().await?.records;
    let jobs = rows.iter().filter(|row| row.namespace == "reactor.job");
    assert!(jobs.map(|row| &row.key).eq(&left));
    assert!(rows.iter().all(|row| row.namespace != "reactor.input"));
    // The loop without a budget finds nothing else.
    assert_eq!(runtime.reactor().prune_receipts(|| false).await?, 0);
    // The other work has nothing to do, and needs no timer.
    for duty in duties.iter().filter(|d| d.name() != "powerhouse/receipts") {
        assert_eq!(duty.pass(&Budget::new(1, 1)).await?, Next::Change(None));
    }
    runtime.close().await
}

#[tokio::test]
async fn a_host_ends_a_purge_also_after_an_outage() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let store = Outage::over(SqliteStore::open(dir.path().join("store.db")).await?);
    let (key, registry) = (AppKey::generate(), Registry::new());
    let parts = Parts::in_store(store.clone(), key, None, registry, Config::in_memory());
    let runtime = Runtime::assemble(parts.await?).await?;
    let mut batch = Commit::default();
    for index in 0..1100 {
        batch.append(Append {
            stream: Stream::new("long", "main", "global"),
            index,
            operation_id: format!("op-{index}"),
            payload: json!(index),
            source_peer: None,
        });
    }
    store.inner.commit(batch).await?;
    // The program ended after the first step of the purge.
    let mut purge = Commit::default();
    purge.purge("long");
    store.inner.commit(purge).await?;
    let duties = runtime.duties();
    let duty = duties.iter().find(|d| d.name() == "powerhouse/receipts");
    let duty = duty.unwrap();
    store.down.store(true, SeqCst);
    // An error here would end the work until the next start.
    let next = duty.pass(&Budget::new(1, 1)).await?;
    assert!(next.at() < Next::after(Duration::from_secs(600)).at());
    store.down.store(false, SeqCst);
    runtime.reactor().purge_later();
    duty.woken().await;
    let mut passes = 1;
    while duty.pass(&Budget::new(1, 1)).await? == Next::Now {
        passes += 1;
        assert!(passes < 50, "it does not end");
    }
    assert!(passes > 1);
    assert!(!store.inner.purge_rest().await?);
    runtime.close().await
}

#[tokio::test(start_paused = true)]
async fn receipts_stay_without_a_retention() -> Result<()> {
    let mut cfg = Config::in_memory();
    cfg.job_retention_days = 0;
    let runtime = Runtime::open(cfg).await?;
    for name in ["Old", "New"] {
        runtime
            .client
            .create_named(ph_examples::SPRINT, name)
            .await?;
    }
    let store = runtime.store();
    age(&**store, 0).await?;
    tokio::time::sleep(Duration::from_secs(65)).await;
    assert_eq!(receipts(&**store).await?.len(), 2);
    runtime.close().await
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
    idle::idle(reactor).await;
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

#[tokio::test]
async fn a_missing_model_late_in_the_log_is_found_in_the_background() -> Result<()> {
    let store = Arc::new(MemoryStore::default());
    let open = async |examples: bool| {
        let node = Config {
            examples,
            memory: true,
            ..Default::default()
        };
        let key = AppKey::generate();
        let parts = Parts::in_store(store.clone(), key, None, Default::default(), node);
        Runtime::assemble(parts.await?).await
    };
    let runtime = open(true).await?;
    for n in 0..100 {
        let name = format!("Drive {n}");
        let drive = runtime
            .client
            .create_named("powerhouse/reactor-drive", &name);
        drive.await?;
    }
    let doc = runtime.client.create_named(ph_examples::SPRINT, "Last");
    let doc = doc.await?.key();
    runtime.close().await?;
    // As after an import, or with a store from before this record.
    let mut batch = Commit::default();
    batch.delete("runtime.used-models", "current");
    store.commit(batch).await?;

    let runtime = open(false).await?;
    let reactor = runtime.reactor();
    assert!(reactor.read_only_models().is_empty(), "read by the start");
    // It is read only all the same.
    let error = runtime.client.rename(&doc, "late").await.unwrap_err();
    assert!(
        format!("{error:#}").contains("ModelUnavailable"),
        "{error:#}"
    );
    let duties = runtime.duties();
    let duty = duties.iter().find(|d| d.name() == "powerhouse/models");
    let duty = duty.expect("the duty of the models");
    let mut passes = 1;
    while duty.pass(&Budget::new(10, 50)).await? == Next::Now {
        passes += 1;
        assert!(passes < 100, "the passes do not end");
    }
    assert!(passes > 1, "everything in one pass");
    let models = reactor.read_only_models();
    assert_eq!(models.len(), 1);
    assert_eq!(models[0].to_string(), "lab/sprint v1");
    runtime.close().await?;
    Ok(())
}
