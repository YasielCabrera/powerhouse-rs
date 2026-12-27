//! A server with its identity in its store.
use crate::outage;
use anyhow::{Result, ensure};
use outage::Outage;
use ph_identity::{TokenRules, Wallet, store_account};
use ph_runtime::{
    AppKey, Builder, Claims, Config, Credentials, IdentityStore, Instances, Runtime, now,
};
use ph_store::MemoryStore;
use std::{
    path::Path,
    sync::{Arc, atomic::Ordering::SeqCst},
};

fn config(folder: &Path) -> Config {
    let mut config = Config::at(folder);
    config.identity_store = IdentityStore::Store;
    config
}
fn grant(key: &AppKey) -> Claims {
    Claims {
        address: "0x1111111111111111111111111111111111111111".into(),
        chain_id: 1,
        network_id: "eip155".into(),
        app_key: key.did().into(),
        expires_at: None,
    }
}

#[tokio::test]
async fn the_only_writer_checks_a_credential_without_its_store() -> Result<()> {
    let folder = tempfile::tempdir()?;
    AppKey::open_or_create(folder.path().join("app-key.der"))?;
    let store = Outage::new();
    let open = Builder::new(config(folder.path())).store(store.clone());
    let server = open.open().await?;
    let (key, all) = (AppKey::generate(), &server.credentials);
    let claims = grant(&key);
    all.change(|all| all.grant(&claims, None)).await?;
    let token = key.bearer(&claims.address, "eip155", 1, now(), 60, None)?;
    let request = async || {
        all.refresh().await?;
        all.authenticate(&token, now(), &TokenRules::default())
    };
    // The records that a server uses again stay in its memory.
    for _ in 0..3 {
        request().await?;
    }
    let before = store.reads.load(SeqCst);
    for _ in 0..500 {
        request().await?;
    }
    // Only the lease may read meanwhile, and not once for each request.
    let reads = store.reads.load(SeqCst) - before;
    ensure!(reads < 10, "{reads} reads for 500 requests");

    all.change(|all| all.revoke(&claims)).await?;
    assert!(request().await.is_err());
    server.close().await
}

#[tokio::test]
async fn a_cleared_store_keeps_the_identity_in_it() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let key = AppKey::open_or_create(folder.path().join("app-key.der"))?;
    let config = config(folder.path());
    let wallet = Wallet::create(folder.path().join("w.json"), "password")?;
    let proof = config.delegate(&key, &wallet, 7)?;
    config.change_account(&key, Some(&proof)).await?;
    let claims = grant(&AppKey::generate());
    config
        .change_credentials(|all| all.grant(&claims, None))
        .await?;
    let accepted = |all: &Credentials| all.is_authorized(&claims, now());

    let server = Runtime::open(config.clone()).await?;
    assert_eq!(server.account.address, wallet.address());
    server.client.create_named("lab/sprint", "Plan").await?;
    // A command works beside it, but does not write behind its back.
    assert_eq!(config.accepted_credentials().await?.len(), 1);
    let (_, own) = config.current_identity().await?;
    assert_eq!(own.address, wallet.address());
    let mut short = config.clone();
    short.lease_ms = 1000;
    let behind = short.change_credentials(|all| all.revoke(&claims));
    assert!(behind.await.is_err());
    assert!(accepted(&server.credentials)?);
    server.close().await?;

    config.clear_storage(vec![]).await?;
    let server = Runtime::open(config.clone()).await?;
    assert_eq!(server.account.address, wallet.address());
    assert!(accepted(&server.credentials)?);
    // A server that runs has the only right to write.
    server.close().await?;
    config.change_account(&key, None).await?;
    let store = config.database().await?;
    assert!(
        store_account(store.as_ref(), Some(&proof), "did:key:other", now())
            .await
            .is_err()
    );
    store.close().await?;
    let server = Runtime::open(config).await?;
    assert_ne!(server.account.address, wallet.address());
    server.close().await
}

#[tokio::test]
async fn a_trial_changes_neither_the_folder_nor_the_account() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let mut files = config(folder.path());
    files.identity_store = IdentityStore::File;
    let (key, _) = files.identity()?;
    let wallet = Wallet::create(files.wallet_path(), "password")?;
    files.activate(&key, &files.delegate(&key, &wallet, 7)?)?;
    let claims = grant(&AppKey::generate());
    files.credentials()?.grant(&claims, None)?;

    let config = config(folder.path());
    let copy = Arc::new(MemoryStore::default());
    // Only the store of the settings can have several servers, and not a copy.
    let mut several = config.clone();
    several.instances = Instances::Many;
    let trial = Builder::new(several).store(copy).trial();
    let trial = trial.open().await?;
    assert!(trial.credentials.grants()?.is_empty());
    trial.close().await?;
    assert!(files.profile_path().exists());
    // The next start still finds everything.
    let server = Runtime::open(config).await?;
    assert_eq!(server.account.address, wallet.address());
    assert!(server.credentials.is_authorized(&claims, now())?);
    server.close().await
}

#[tokio::test]
async fn a_start_without_the_setting_does_not_change_an_identity_in_the_store() -> Result<()> {
    let folder = tempfile::tempdir()?;
    AppKey::open_or_create(folder.path().join("app-key.der"))?;
    let stored = config(folder.path());
    let claims = grant(&AppKey::generate());
    let approve = |all: &Credentials| all.grant(&claims, None);
    stored.change_credentials(approve).await?;

    let mut files = stored.clone();
    files.identity_store = IdentityStore::File;
    let error = Runtime::open(files.clone()).await.err().unwrap();
    ensure!(error.to_string().contains("PH_IDENTITY_STORE"), "{error:#}");
    assert!(!folder.path().join("credentials.json").exists());

    // A command that opens no store cannot know it, and creates an empty file.
    assert!(files.accepted_credentials().await?.is_empty());
    assert!(folder.path().join("credentials.json").exists());
    assert_eq!(stored.accepted_credentials().await?.len(), 1);
    let server = Runtime::open(stored.clone()).await?;
    assert!(server.credentials.is_authorized(&claims, now())?);
    server.close().await?;
    assert!(!folder.path().join("credentials.json").exists());

    // The way back to files.
    files.change_credentials(approve).await?;
    Runtime::open(files).await?.close().await?;
    // Two different identities are never mixed.
    assert!(Runtime::open(stored).await.is_err());
    Ok(())
}
