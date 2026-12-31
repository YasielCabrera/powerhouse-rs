//! A person deletes the local data of an app.
use anyhow::Result;
use ph_runtime::{Config, Runtime};
use ph_store::Commit;
use serde_json::json;
use std::{io::ErrorKind, path::Path};

/// The names of the files in a folder, with their content.
fn files(folder: &Path) -> Result<Vec<(String, Vec<u8>)>> {
    let mut files = vec![];
    for entry in std::fs::read_dir(folder)? {
        let entry = entry?;
        if entry.file_type()?.is_file() {
            let name = entry.file_name().to_string_lossy().into_owned();
            match std::fs::read(entry.path()) {
                Ok(bytes) => files.push((name, bytes)),
                // The connections of a store close after it, and SQLite then
                // deletes the files beside the database.
                Err(error) if error.kind() == ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
    }
    files.sort();
    Ok(files)
}

#[tokio::test]
async fn a_cleared_store_has_no_documents_and_the_same_person() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let config = Config::at(dir.path());
    let runtime = Runtime::open(config.clone()).await?;
    let did = runtime.key.did().to_owned();
    let plan = runtime
        .client
        .create_named("lab/sprint", "Secret plan")
        .await?;
    let mut batch = Commit::default();
    batch.put("connect.workspace", "active", json!({"peers": ["old"]}));
    batch.put(
        "runtime.packages",
        "catalog-v1",
        json!({"kept": "as it is"}),
    );
    runtime.store().commit(batch).await?;
    let files_of = dir.path().join("attachments/a");
    std::fs::create_dir_all(&files_of)?;
    std::fs::write(files_of.join("photo"), "photo")?;

    let kept = || vec![("connect.workspace", "active", json!({"look": "dark"}))];
    runtime.close().await?;
    let store = |name: &String| name.starts_with("reactor.");
    let others = |mut all: Vec<(String, Vec<u8>)>| {
        all.retain(|(name, _)| !store(name));
        all
    };
    let before = others(files(dir.path())?);
    assert!(!before.is_empty(), "the profile has no key");
    config.clear_storage(kept()).await?;

    assert_eq!(others(files(dir.path())?), before);
    assert!(!dir.path().join("attachments").exists());
    assert!(!dir.path().join("attachments.cleared").exists());
    for (name, bytes) in files(dir.path())? {
        let found = bytes.windows(11).any(|part| part == b"Secret plan");
        assert!(!found, "{name} still has the document");
    }
    let database = config.database().await?;
    let record = database.get("runtime.packages", "catalog-v1").await?;
    assert_eq!(record.value, Some(json!({"kept": "as it is"})));
    let record = database.get("connect.workspace", "active").await?;
    assert_eq!(record.value, Some(json!({"look": "dark"})));
    let mut batch = Commit::default();
    batch.delete("runtime.packages", "catalog-v1");
    database.commit(batch).await?;
    database.close().await?;

    let runtime = Runtime::open(config).await?;
    assert_eq!(runtime.key.did(), did);
    assert!(runtime.client.read().get(&plan.key()).await?.is_none());
    let again = runtime.client.create_named("lab/sprint", "New plan");
    again.await?;
    runtime.close().await
}

#[tokio::test]
async fn a_store_somewhere_else_is_not_cleared() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut config = Config::at(dir.path());
    config.memory = true;
    assert!(config.clear_storage(vec![]).await.is_err());
    config.memory = false;
    config.postgres_env = Some("PH_TEST_DATABASE".into());
    let error = config.clear_storage(vec![]).await.unwrap_err().to_string();
    assert!(error.contains("which this app does not delete"), "{error}");
    Ok(())
}

/// A window of the same profile can still be open.
#[tokio::test]
async fn an_open_store_is_not_cleared() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut config = Config::at(dir.path());
    let runtime = Runtime::open(config.clone()).await?;
    let plan = runtime.client.create_named("lab/sprint", "Plan").await?;
    config.lease_ms = 1000;
    assert!(config.clear_storage(vec![]).await.is_err());
    runtime.client.read().require(&plan.key()).await?;
    runtime.close().await
}
