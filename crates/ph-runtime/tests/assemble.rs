//! A server on a host without a disk: its parts are a store, a key and a
//! credential, and `Runtime::assemble` makes the rest.
use anyhow::Result;
use ph_identity::Wallet;
use ph_runtime::{AppKey, Builder, Config, Parts, Registry, Runtime, Writer, now};
use ph_sdk::{Action, Admission, DocumentKey};
use ph_store::{MemoryStore, Store};
use serde_json::{Value, json};
use std::{path::Path, sync::Arc};

/// Settings that name a folder which does not exist.
fn settings(folder: &Path) -> Result<Config> {
    let mut settings = Config::at(folder.join("data"));
    settings.drives = serde_json::from_value(json!([
        {"slug": "projects", "documentType": "powerhouse/document-drive"}
    ]))?;
    Ok(settings)
}
async fn start(
    store: &Arc<MemoryStore>,
    key: &AppKey,
    account: Option<&Value>,
    settings: &Config,
) -> Result<Runtime> {
    let (registry, settings) = (Registry::new(), settings.clone());
    let account = account.cloned();
    let parts = Parts::in_store(store.clone(), key.clone(), account, registry, settings);
    Runtime::assemble(parts.await?).await
}

#[tokio::test]
async fn a_store_and_a_key_are_a_complete_server() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let settings = settings(folder.path())?;
    let (store, key) = (Arc::new(MemoryStore::default()), AppKey::generate());
    let other = AppKey::generate();

    let server = start(&store, &key, None, &settings).await?;
    assert_eq!(server.drives.created, ["projects"]);
    let doc = server.client.create_named("lab/sprint", "Plan").await?;
    let grant = ph_runtime::Claims {
        app_key: other.did().into(),
        ..server.account.clone()
    };
    let approve = |all: &ph_runtime::Credentials| all.grant(&grant, None);
    server.credentials.change(approve).await?;
    server.records.claim_owner(&server.account).await?;
    let first = server.account.clone();
    // A write that no run finished.
    server.reactor().pause_queue();
    let goal = Action::new("SET_GOAL", json!({"goal": "durable"}));
    let reactor = server.reactor();
    reactor
        .accept(&doc.key(), vec![goal], Admission::Local)
        .await?;
    drop(server);

    let server = start(&store, &key, None, &settings).await?;
    assert_eq!(server.drives.existing, ["projects"]);
    let found = server.client.read().require(&doc.key()).await?;
    assert_eq!(found.state["global"]["goal"], "durable");
    assert_eq!(server.account, first);
    assert!(server.credentials.is_authorized(&grant, now())?);
    assert_eq!(server.records.owner().await?, Some(first.address.clone()));
    // No lease, because nobody else can have this store.
    assert!(store.lease("runtime/writer").await?.is_none());
    assert_eq!(*server.writer().borrow(), Writer::Ready);
    assert!(!server.lost().is_cancelled() && !server.regained().has_changed()?);
    let (client, lost) = (server.client.clone(), server.lost());
    server.close().await?;
    assert!(lost.is_cancelled());
    assert!(client.rename(&doc.key(), "late").await.is_err());
    assert!(!settings.data_dir.exists());
    Ok(())
}

#[tokio::test]
async fn a_given_credential_wins_over_the_stored_account() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let settings = settings(folder.path())?;
    let (store, key) = (Arc::new(MemoryStore::default()), AppKey::generate());
    let wallet = |name: &str| Wallet::create(folder.path().join(name), "password");
    let (stored, given) = (wallet("stored")?, wallet("given")?);
    let proof = settings.delegate(&key, &stored, 7)?;
    ph_identity::store_account(store.as_ref(), Some(&proof), key.did(), now()).await?;

    let mut server = start(&store, &key, None, &settings).await?;
    assert_eq!(server.account.address, stored.address());
    // The files of a native program have no say here.
    assert!(server.sign_in(&proof).is_err() && server.sign_out().is_err());
    assert!(server.switch(None, None).await.is_err());
    server.client.create_named("lab/sprint", "Plan").await?;
    server.close().await?;

    let proof = settings.delegate(&key, &given, 7)?;
    let server = start(&store, &key, Some(&proof), &settings).await?;
    assert_eq!(server.account.address, given.address());
    server.close().await?;
    let error = start(&store, &AppKey::generate(), Some(&proof), &settings).await;
    let error = error.err().expect("the key of another server").to_string();
    assert!(error.contains("another app key"), "{error}");
    assert!(!settings.data_dir.exists());
    Ok(())
}

#[tokio::test]
async fn both_starts_give_the_same_server() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let settings = settings(folder.path())?;
    let store = Arc::new(MemoryStore::default());
    let native = Builder::new(settings.clone()).store(store.clone());
    let native = native.open().await?;
    let models = |server: &Runtime| -> Vec<_> {
        let registry = server.reactor().registry();
        let name = |m: &ph_model::Model| (m.id().to_owned(), m.version());
        registry.iter().map(name).collect()
    };
    let doc = native.client.create_named("lab/sprint", "Plan").await?;
    let (key, expected) = (native.key.clone(), models(&native));
    native.close().await?;

    // Another strict start would refuse a store with other models.
    let mut strict = settings;
    strict.strict_models = true;
    let server = start(&store, &key, None, &strict).await?;
    assert_eq!(models(&server), expected);
    assert_eq!(server.drives.existing, ["projects"]);
    let key = DocumentKey::main(doc.key().document_id);
    assert_eq!(
        server.client.read().require(&key).await?.header.name,
        "Plan"
    );
    server.close().await
}
