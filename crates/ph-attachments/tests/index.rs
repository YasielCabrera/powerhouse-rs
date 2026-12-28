//! Who names a file, without a replay of the document.
use crate::watched::Watched;
use anyhow::{Context, Result};
use ph_api::{Host, serve_router};
use ph_attachment_core::Files;
use ph_attachments::{FilePlace, Named, Options, Routes, Service, hash, reference, router};
use ph_examples::files;
use ph_identity::AppKey;
use ph_rt::duty::Budget;
use ph_sdk::{AUTH, Action, Client, DocumentKey, GLOBAL, Propagation, Reactor, Registry};
use ph_signing::{Identity, User};
use ph_store::{Commit, MemoryStore, Moved, Store};
use ph_wire::{Coordinates, Operation, Row};
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    sync::{Arc, atomic::Ordering::SeqCst},
    time::Duration,
};

const FILE: &[u8] = b"file";

fn open(store: &Arc<Watched>, models: Registry) -> Result<Client> {
    let store = store.clone();
    Ok(Client::new(Reactor::builder(models).store(store).build()?))
}
fn models() -> Result<Registry> {
    let mut models = Registry::new();
    models.register(files::model()?)?;
    Ok(models)
}
fn started() -> Result<(Arc<Watched>, Client)> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let client = open(&store, models()?)?;
    Ok((store, client))
}
async fn attach(client: &Client, key: &DocumentKey, data: &[u8]) -> Result<()> {
    let input = json!({"name":"note.txt","attachment":reference(&hash(data))?});
    client.apply(key, Action::new("ADD_FILE", input)).await?;
    Ok(())
}
async fn document(client: &Client, name: &str) -> Result<DocumentKey> {
    Ok(client.create_named(files::ID, name).await?.key())
}
async fn read_all(files: &Files) -> Result<()> {
    while files.advance(2).await? {}
    Ok(())
}
/// Every record of the index, without the positions.
async fn records(store: &Watched) -> Result<Vec<(String, Value)>> {
    let mut found = vec![];
    for namespace in ["attachments.names", "attachments.references"] {
        let rows = store.scan(namespace, "", None, 100).await?;
        let rows = rows.into_iter().filter(|row| !row.key.ends_with('/'));
        found.extend(rows.map(|row| (row.key, row.value)));
    }
    Ok(found)
}

#[tokio::test]
async fn a_file_is_found_at_once_and_its_document_is_read_once() -> Result<()> {
    let (store, client) = started()?;
    let files = Files::new(client.reactor().clone());
    let (key, other) = (
        document(&client, "Notes").await?,
        document(&client, "Other").await?,
    );
    let id = &key.document_id;
    let is_named = async |id: &str, data: &[u8]| files.is_named(id, &hash(data), None, false).await;
    assert!(!is_named(id, FILE).await?);
    attach(&client, &key, FILE).await?;
    store.take_logs();
    let all = (0..30).map(|_| is_named(id, FILE));
    let all = futures::future::try_join_all(all).await?;
    assert_eq!(all, [true; 30]);
    assert_eq!(store.take_logs(), [id.as_str()]);
    // Another server has nothing in its memory.
    let again = Files::new(client.reactor().clone());
    assert!(again.is_named(id, &hash(FILE), None, false).await?);
    assert_eq!(store.take_logs(), [""; 0]);

    assert!(!is_named(&other.document_id, FILE).await?);
    assert!(!is_named(id, b"nobody has this").await?);
    assert!(!files.is_named(id, "../file", None, false).await?);
    let private = BTreeSet::from(["private".to_owned()]);
    let hash = hash(FILE);
    assert!(!files.is_named(id, &hash, Some(&private), false).await?);
    let global = BTreeSet::from([GLOBAL.to_owned()]);
    assert!(files.is_named(id, &hash, Some(&global), true).await?);
    // As in TypeScript, the stored operation counts and not the state.
    client.undo(&key, GLOBAL).await?;
    assert!(is_named(id, FILE).await?);
    // A text is no reference.
    let text = json!({"description":reference(&hash)?});
    let text = Action::new("SET_DESCRIPTION", text);
    client.apply(&other, text).await?;
    assert!(!is_named(&other.document_id, FILE).await?);
    Ok(())
}

#[tokio::test]
async fn the_reader_of_the_log_goes_on_after_a_stop() -> Result<()> {
    let (store, client) = started()?;
    let mut keys = vec![];
    for name in ["One", "Two", "Three"] {
        let key = document(&client, name).await?;
        attach(&client, &key, name.as_bytes()).await?;
        attach(&client, &key, FILE).await?;
        keys.push(key);
    }
    // An earlier version noted the position of the search for unused files.
    let mut batch = Commit::default();
    let head = store.head().await?;
    batch.put("attachments.names.position", "feed", json!(head));
    store.commit(batch).await?;

    let files = Files::new(client.reactor().clone());
    // Somebody asks for one document in the middle of it.
    assert!(files.advance(3).await?);
    let last = &keys[2].document_id;
    assert!(files.is_named(last, &hash(FILE), None, false).await?);
    let files = Files::new(client.reactor().clone());
    store.take_logs();
    // Two servers read at the same time.
    let second = Files::new(client.reactor().clone());
    tokio::try_join!(read_all(&files), read_all(&second))?;
    let found = records(&store).await?;
    assert_eq!(found.len(), 12);
    for (key, name) in keys.iter().zip(["One", "Two", "Three"]) {
        let id = &key.document_id;
        let known = files.of_documents(&[id]).await?;
        let known: BTreeSet<_> = known.into_iter().map(|(_, hash, _)| hash).collect();
        assert_eq!(known, [hash(name.as_bytes()), hash(FILE)].into());
        assert!(files.is_named(id, &hash(FILE), None, true).await?);
    }
    assert_eq!(store.take_logs(), [""; 0]);
    Ok(())
}

/// The other reader ends at each possible moment of the question.
#[tokio::test(start_paused = true)]
async fn a_file_is_found_while_another_reader_notes_it() -> Result<()> {
    let (store, client) = started()?;
    let files = Files::new(client.reactor().clone());
    let other = Files::new(client.reactor().clone());
    for n in 0..30 {
        let key = document(&client, "Notes").await?;
        attach(&client, &key, FILE).await?;
        store.slow.store(true, SeqCst);
        let hash = hash(FILE);
        let question = async {
            tokio::time::sleep(Duration::from_millis(10 * n + 5)).await;
            files.is_named(&key.document_id, &hash, None, false).await
        };
        let (is_named, ()) = tokio::try_join!(question, read_all(&other))?;
        assert!(is_named, "after {n} steps");
        store.slow.store(false, SeqCst);
    }
    Ok(())
}

#[tokio::test]
async fn a_server_reads_the_log_before_somebody_asks() -> Result<()> {
    let (store, client) = started()?;
    let key = document(&client, "Notes").await?;
    attach(&client, &key, FILE).await?;
    let service = Service::memory(client.reactor().clone());
    let duties = service.duties();
    let index = duties
        .iter()
        .find(|duty| duty.name().ends_with("/index"))
        .context("no duty")?;
    index.pass(&Budget::unlimited()).await?;
    store.take_logs();
    let files = Files::new(client.reactor().clone());
    let hash = hash(FILE);
    let named = files.is_named(&key.document_id, &hash, None, false);
    assert!(named.await?);
    assert_eq!(store.take_logs(), [""; 0]);
    Ok(())
}

/// A drive that moves takes no writes during the last search.
#[tokio::test]
async fn another_search_for_the_files_of_a_drive_reads_only_new_operations() -> Result<()> {
    const HEADER: &str = "attachments.metadata";
    let (store, client) = started()?;
    let service = Service::memory(client.reactor().clone());
    let user = client.reactor().subject();
    let key = document(&client, "Notes").await?;
    let upload = async |data: &'static [u8]| {
        let options = Options::new("a.txt", "text/plain");
        let id = service.reserve(&user, options).await?.reservation_id;
        let hash = service.put(&user, &id, data.into()).await?.hash;
        attach(&client, &key, data).await?;
        // A file that came a moment ago moves in any case.
        let header = store.get(HEADER, &hash).await?.value;
        let mut header = header.context("no file")?;
        header["lastAccessedAtUtc"] = json!("2026-01-01T00:00:00.000Z");
        let mut batch = Commit::default();
        batch.put(HEADER, &hash, header);
        store.commit(batch).await?;
        anyhow::Ok(hash)
    };
    let (keys, mut named) = ([key.clone()], Named::default());
    let first = upload(b"first").await?;
    let found = service.files_of(&keys, &mut named).await?;
    let found: Vec<_> = found.iter().map(FilePlace::hash).collect();
    assert_eq!(found, [first.as_str()]);
    store.take_logs();
    assert_eq!(service.files_of(&keys, &mut named).await?.len(), 1);
    // It only asks for what came later.
    assert_eq!(store.take_logs(), [key.document_id.as_str()]);

    let second = upload(b"second").await?;
    let found = service.files_of(&keys, &mut named).await?;
    let found: BTreeSet<_> = found.iter().map(FilePlace::hash).collect();
    assert_eq!(found, [first.as_str(), second.as_str()].into());
    // The document left the drive.
    assert!(service.files_of(&[], &mut named).await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn a_model_can_come_after_the_operations() -> Result<()> {
    let (store, client) = started()?;
    let key = document(&client, "Notes").await?;
    attach(&client, &key, FILE).await?;
    let (id, hash) = (&key.document_id, hash(FILE));
    let without = open(&store, Registry::new())?;
    let without = Files::new(without.reactor().clone());
    read_all(&without).await?;
    assert!(!without.is_named(id, &hash, None, false).await?);
    let files = Files::new(client.reactor().clone());
    store.take_logs();
    assert!(files.is_named(id, &hash, None, false).await?);
    assert_eq!(store.take_logs(), [""; 0]);
    Ok(())
}

/// A peer can send an operation that the permissions of the document refuse.
#[tokio::test]
async fn a_denied_operation_names_no_file() -> Result<()> {
    let (store, client) = started()?;
    let files = Files::new(client.reactor().clone());
    let key = document(&client, "Notes").await?;
    let reactor = client.reactor();
    let grant = json!({"id":"own","effect":"allow","description":"",
        "principal":{"address":reactor.identity().user().address},
        "capability":{"can":"execute","scope":"*"}});
    let auth = json!({"version":1,"grants":[grant]});
    let mut auth = Action::new("INITIALIZE_AUTH", auth);
    auth.scope = AUTH.into();
    client.apply(&key, auth).await?;

    let user = User {
        address: "0xguest".into(),
        ..reactor.identity().user().clone()
    };
    let guest = Identity::from_key(AppKey::generate().signing_key(), "guest", user);
    let input = json!({"name":"note.txt","attachment":reference(&hash(FILE))?});
    let mut action = Action::new("ADD_FILE", input);
    guest.sign_for(&key.document_id, &key.branch, &mut action, "")?;
    let row = Row {
        context: Coordinates {
            document_id: key.document_id.clone(),
            document_type: files::ID.into(),
            scope: action.scope.clone(),
            branch: key.branch.clone(),
            ordinal: 1,
        },
        operation: Operation::new(&key, action),
    };
    reactor.ingest("peer", &[row]).await?;
    let stored = store.document(&key.document_id, "main", 0, 100).await?;
    let last = &stored.last().context("no operation")?.payload["operation"];
    assert!(last["deniedReason"].is_string() && last["error"].is_null());

    let is_named = async || {
        files
            .is_named(&key.document_id, &hash(FILE), None, false)
            .await
    };
    assert!(!is_named().await?);
    read_all(&files).await?;
    assert!(!is_named().await?);
    // Its text still names the file, so nobody deletes that as an unused one.
    assert_eq!(records(&store).await?.len(), 2);
    Ok(())
}

/// It answers for its files until nobody reads it, but changes no data.
#[tokio::test]
async fn a_store_that_moved_away_takes_the_index() -> Result<()> {
    let (store, client) = started()?;
    let files = Files::new(client.reactor().clone());
    let key = document(&client, "Notes").await?;
    attach(&client, &key, FILE).await?;
    let (unused, hash) = ("attachments.unused", hash(FILE));
    let mut batch = Commit::default();
    batch.put(unused, &hash, json!({}));
    store.commit(batch).await?;
    let mut batch = Commit::default();
    batch.close(&Moved {
        to: "https://example.com".into(),
        id: "move".into(),
        at: 1,
        target: None,
    });
    store.commit(batch).await?;
    read_all(&files).await?;
    assert_eq!(files.position().await?, store.head().await?);
    assert!(store.get(unused, &hash).await?.value.is_some());
    Ok(())
}

#[tokio::test]
async fn an_erased_document_leaves_no_record() -> Result<()> {
    let (store, client) = started()?;
    let files = Files::new(client.reactor().clone());
    let (key, other) = (
        document(&client, "Notes").await?,
        document(&client, "Other").await?,
    );
    attach(&client, &key, FILE).await?;
    attach(&client, &other, FILE).await?;
    read_all(&files).await?;
    assert_eq!(records(&store).await?.len(), 4);
    client.delete(&key, Propagation::Orphan).await?;
    read_all(&files).await?;
    client.reactor().purge(&key.document_id).await?;
    read_all(&files).await?;
    let found = records(&store).await?;
    assert_eq!(found.len(), 2);
    assert!(found.iter().all(|row| row.0.contains(&other.document_id)));
    let hash = hash(FILE);
    let named = files.is_named(&key.document_id, &hash, None, false);
    assert!(!named.await?);
    Ok(())
}

#[tokio::test]
async fn many_reads_of_a_file_read_the_log_once() -> Result<()> {
    const BLOCK: usize = 256 * 1024;
    let (store, client) = started()?;
    let service = Service::memory(client.reactor().clone());
    let key = document(&client, "Notes").await?;
    let data = vec![7; 10 * BLOCK];
    let user = client.reactor().subject();
    let options = Options::new("a.bin", "application/octet-stream");
    let id = service.reserve(&user, options).await?.reservation_id;
    let hash = service.put(&user, &id, data.clone().into()).await?.hash;
    let host = Host::open(client.reactor().clone());
    let routes = router(Routes::new(host, service.clone()));
    let server = serve_router(routes, "127.0.0.1:0".parse()?).await?;
    let id = &key.document_id;
    let url = format!("http://{}/attachments/{hash}", server.address);
    let get = async || {
        anyhow::Ok(
            reqwest::get(format!("{url}?documentId={id}"))
                .await?
                .status(),
        )
    };
    assert_eq!(get().await?, 404);

    attach(&client, &key, &data).await?;
    let document = client.read().require(&key).await?;
    store.take_logs();
    for block in 0..10 {
        let input = json!({"offset":block * BLOCK});
        let part = service.read_reference(&document, &hash, "download", &input);
        assert!(!part.await?.as_str().context("no block")?.is_empty());
    }
    assert!(store.take_logs().len() <= 1);
    client.undo(&key, GLOBAL).await?;
    store.take_logs();
    let all = futures::future::try_join_all((0..30).map(|_| get())).await?;
    assert!(all.iter().all(|status| *status == 200), "{all:?}");
    assert!(store.take_logs().len() <= 1);
    client.delete(&key, Propagation::Orphan).await?;
    assert_eq!(get().await?, 404);
    server.stop().await
}
