//! A server on a host without a disk: its parts are a store, a key and a
//! credential, and `Runtime::assemble` makes the rest.
use crate::watched::Watched;
use anyhow::{Context, Result};
use ph_identity::Wallet;
use ph_runtime::{
    AppKey, Builder, Config, Handover, Instances, OtherKey, Parts, Registry, Runtime, SigningKeys,
    Writer, now,
};
use ph_sdk::{Action, Admission, DocumentKey, Grant, Principal};
use ph_store::{MemoryStore, Store};
use serde_json::{Value, json};
use std::{
    path::Path,
    sync::{Arc, atomic::Ordering::SeqCst},
};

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

/// The start of a server whose platform has these two secrets.
async fn start_with(
    store: &Arc<MemoryStore>,
    current: Option<&AppKey>,
    next: Option<&AppKey>,
    account: Option<&Value>,
    settings: &Config,
) -> Result<(Runtime, Option<OtherKey>)> {
    let keys = SigningKeys::choose(store.as_ref(), current.cloned(), next.cloned()).await?;
    let server = start(store, &keys.key, account, settings).await?;
    Ok((server, keys.other))
}
async fn hand_over(server: &Runtime, other: Option<OtherKey>) -> Result<Vec<String>> {
    let handover = Handover::new(server, &other.context("the server has only one key")?);
    let (mut moved, mut after) = (vec![], None);
    loop {
        let page = handover.page(after.as_deref(), 1).await?;
        moved.extend(page.documents);
        after = page.after;
        if after.is_none() {
            handover.finish().await?;
            moved.sort();
            return Ok(moved);
        }
    }
}

#[tokio::test]
async fn a_server_with_two_keys_changes_the_one_that_signs() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let settings = settings(folder.path())?;
    let store = Arc::new(MemoryStore::default());
    let (old, new) = (AppKey::generate(), AppKey::generate());
    let wallet = Wallet::create(folder.path().join("wallet"), "password")?;
    let proof = settings.delegate(&old, &wallet, 7)?;
    let protected = async |server: &Runtime| {
        let client = &server.client;
        let made = client.create_protected("lab/sprint", Default::default());
        let made = made.await?;
        // The change looks at the read models.
        let key = made.key.clone();
        made.readable().await?;
        anyhow::Ok(key)
    };

    let (server, other) = start_with(&store, Some(&old), None, None, &settings).await?;
    assert!(other.is_none());
    let device = protected(&server).await?;
    server.client.create_named("lab/sprint", "Open").await?;
    server.close().await?;

    // The new secret alone changes nothing.
    let secrets = (Some(&old), Some(&new));
    let (server, other) = start_with(&store, secrets.0, secrets.1, Some(&proof), &settings).await?;
    assert_eq!(server.key.did(), old.did());
    let account = protected(&server).await?;
    // The earlier key made both, before and after it had an account.
    let mut both = [&device, &account].map(|key| key.document_id.clone());
    both.sort();
    assert_eq!(hand_over(&server, other.clone()).await?, both);
    assert_eq!(hand_over(&server, other).await?, [""; 0]);
    let late = protected(&server).await?;
    server.close().await?;

    let (server, other) = start_with(&store, secrets.0, secrets.1, Some(&proof), &settings).await?;
    assert_eq!(server.key.did(), new.did());
    // The credential belongs to the earlier key.
    assert_ne!(server.account.address, wallet.address());
    let earlier = ph_identity::verify_issued_credential(&proof)?;
    assert!(!server.credentials.is_authorized(&earlier, now())?);
    let rename = |key: &DocumentKey| {
        let (client, key) = (server.client.clone(), key.clone());
        async move { client.rename(&key, "After the change").await }
    };
    rename(&account).await?;
    rename(&device).await?;
    assert!(rename(&late).await.is_err());
    // The same command again finds what the earlier key made meanwhile.
    let moved = hand_over(&server, other).await?;
    assert_eq!(moved, std::slice::from_ref(&late.document_id));
    rename(&late).await?;
    server.close().await?;

    // A second change can come before the credential of the first key is gone.
    let third = AppKey::generate();
    let secrets = (Some(&new), Some(&third));
    let copy = Arc::new(MemoryStore::default());
    copy.restore(store.export().await?).await?;
    for signs in [&new, &third] {
        let (server, other) =
            start_with(&copy, secrets.0, secrets.1, Some(&proof), &settings).await?;
        assert_eq!(server.key.did(), signs.did());
        assert_ne!(server.account.address, wallet.address());
        hand_over(&server, other).await?;
        server.close().await?;
    }

    // An account for the new key gets the same access.
    let secrets = (Some(&old), Some(&new));
    let signed = settings.delegate(&new, &wallet, 7)?;
    let account_of_new = Some(&signed);
    let (server, other) =
        start_with(&store, secrets.0, secrets.1, account_of_new, &settings).await?;
    assert_eq!(server.account.address, wallet.address());
    let mut all = [&device, &account, &late].map(|key| key.document_id.clone());
    all.sort();
    assert_eq!(hand_over(&server, other).await?, all);
    server.client.rename(&late, "By the account").await?;
    server.close().await?;

    // The new key can stay in its secret, or move to the first one.
    for (current, next) in [(None, Some(&new)), (Some(&new), None)] {
        let (server, other) = start_with(&store, current, next, None, &settings).await?;
        assert!(server.key.did() == new.did() && other.is_none());
        let read = server.client.read().require(&account).await?;
        assert_eq!(read.header.name, "After the change");
        server.close().await?;
    }
    let error = start_with(&store, Some(&old), None, None, &settings).await;
    let error = error.err().expect("the earlier key").to_string();
    assert!(
        error.contains("since its signing key was changed"),
        "{error}"
    );
    Ok(())
}

/// Somebody else can have the earlier key, so one document must not keep it.
#[tokio::test]
async fn a_document_that_refuses_the_new_key_does_not_stop_the_change() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let settings = settings(folder.path())?;
    let store = Arc::new(MemoryStore::default());
    let (old, new) = (AppKey::generate(), AppKey::generate());
    let secrets = (Some(&old), Some(&new));
    let (server, other) = start_with(&store, secrets.0, secrets.1, None, &settings).await?;
    let mut ids = vec![];
    for _ in 0..2 {
        let made = server
            .client
            .create_protected("lab/sprint", Default::default());
        let made = made.await?;
        ids.push(made.key.clone());
        made.readable().await?;
    }
    // This one has the most permissions that a document can have.
    let sharing = server.client.sharing(&ids[0]);
    for n in 1..ph_policy::MAX_AUTH_GRANTS {
        let user = Principal::Address(format!("0x{n:040x}"));
        let grant = Grant::execute(&format!("grant-{n}"), user, "*");
        sharing.set(grant).await?;
    }
    let handover = Handover::new(&server, &other.context("the server has only one key")?);
    let page = handover.page(None, 10).await?;
    assert_eq!(page.documents, [ids[1].document_id.clone()]);
    let [(document, reason)] = &page.refused[..] else {
        panic!("{:?}", page.refused);
    };
    assert_eq!(*document, ids[0].document_id);
    assert!(reason.contains("grants"), "{reason}");
    handover.finish().await?;
    server.close().await?;

    let (server, _) = start_with(&store, secrets.0, secrets.1, None, &settings).await?;
    assert_eq!(server.key.did(), new.did());
    server.client.rename(&ids[1], "By the new key").await?;
    server.close().await
}

/// A processor that catches up in one of several servers.
#[tokio::test]
async fn one_of_several_servers_reads_each_operation_once() -> Result<()> {
    const COUNT: usize = 1_000;
    let folder = tempfile::tempdir()?;
    let mut settings = settings(folder.path())?;
    settings.instances = Instances::Many;
    let store = Watched::new(Arc::new(MemoryStore::default()));
    store.shares.store(true, SeqCst);
    let (key, registry) = (AppKey::generate(), Registry::new());
    let parts = Parts::in_store(store.clone(), key, None, registry, settings);
    let server = Runtime::assemble(parts.await?).await?;
    let doc = server
        .client
        .create_named("lab/sprint", "Plan")
        .await?
        .key();
    let first = store.head().await? + 1;
    let goal = |n: usize| Action::new("SET_GOAL", json!({"goal":n.to_string()}));
    let reactor = server.reactor();
    let job = reactor.execute(&doc, (0..COUNT).map(goal).collect());
    job.await?.ensure_applied()?;
    let view = reactor.local().unrestricted();
    let _states = reactor.keep_states();
    store.take();
    for (n, ordinal) in (first..).take(COUNT).enumerate() {
        let state = view.processor_state(&doc, Some(ordinal)).await?;
        let state = state.context("no state")?.state;
        assert_eq!(state["global"]["goal"], n.to_string());
    }
    let read = store.take().read;
    assert!(read < COUNT * 5, "{read} rows for {COUNT} operations");
    server.close().await
}
