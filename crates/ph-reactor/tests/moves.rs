//! A drive moves to another server of the same installation and back. The
//! operations stay as they were, and everything else follows from them.
use crate::pages::compare;
use anyhow::{Context, Result};
use ph_reactor::{
    Action, Creation, DocumentKey, Filter, MemoryStore, NewNames, Reactor, Reserve, Sent, Store,
    Taken, Window,
};
use ph_store::{Commit, Event};
use ph_store_sqlite::SqliteStore;
use ph_wire::{Relationship, millis_iso, parse_millis, timestamp};
use serde_json::json;
use std::{collections::BTreeSet, sync::Arc};

const DRIVE: &str = ph_system_models::DRIVE;
const FILE: &str = ph_examples::SPRINT;

/// No other server has a name.
struct Free;
#[async_trait::async_trait]
impl Reserve for Free {
    async fn reserve(&self, _: NewNames) -> Result<Option<String>> {
        Ok(None)
    }
}
fn open(store: Arc<dyn Store>) -> Result<Reactor> {
    let mut registry = ph_examples::registry()?;
    ph_system_models::register(&mut registry)?;
    let reactor = Reactor::builder(registry).store(store).build()?;
    reactor.reserve_names_with(Arc::new(Free))?;
    Ok(reactor)
}
async fn create(r: &Reactor, kind: &str, name: &str) -> Result<DocumentKey> {
    let options = Creation {
        name: name.into(),
        slug: name.into(),
        ..Default::default()
    };
    Ok(r.create(kind, options).await?.document().await?.key())
}
async fn send(r: &Reactor, key: &DocumentKey, action: Action) -> Result<()> {
    let job = r.submit(key, vec![action]).await?.readable().await?;
    job.ensure_applied()
}
async fn link(r: &Reactor, drive: &DocumentKey, file: &str, kind: &str) -> Result<()> {
    let link = Relationship::new(drive, file, ph_drive::CHILD);
    let link = link.metadata(ph_drive::metadata(FILE, None));
    send(r, drive, link.action(&format!("{kind}_RELATIONSHIP"))).await
}
fn rename(name: &str, late: i64) -> Result<Action> {
    let mut action = Action::new("SET_NAME", json!({"name":name}));
    action.timestamp_utc_ms = millis_iso(parse_millis(&timestamp())? - late)?;
    Ok(action)
}
/// The log of a document without its places, which are of one store.
async fn log(r: &Reactor, key: &DocumentKey) -> Result<Vec<Event>> {
    let rows = r.store().document(&key.document_id, &key.branch, 0, 1024);
    let rows = rows.await?.into_iter();
    Ok(rows.map(|row| Event { ordinal: 0, ..row }).collect())
}
/// Send all documents. `twice` begins each of them again in the middle, as
/// after the end of a server.
async fn send_all(from: &Reactor, to: &Reactor, keys: &[DocumentKey], twice: bool) -> Result<()> {
    for key in keys {
        let mut sent = Sent::default();
        loop {
            let part = from.part_of(key, &mut sent).await?;
            let again = part.clone();
            match to.take_part(part).await? {
                Taken::All => break,
                Taken::Some(count) => sent = from.sent(key, count).await?,
            }
            if twice {
                to.take_part(again).await?;
            }
        }
        if twice {
            let first = from.part_of(key, &mut Sent::default()).await?;
            assert_eq!(to.take_part(first).await?, Taken::All);
        }
    }
    Ok(())
}
async fn forget(r: &Reactor, keys: &[DocumentKey]) -> Result<()> {
    let ids: BTreeSet<_> = keys.iter().map(|key| &key.document_id).collect();
    for id in ids {
        r.forget_document(id, keys).await?;
        r.forget_document(id, keys).await?;
        while !r.store().is_purge_done(id).await? {
            r.store().purge_rest().await?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_drive_moves_there_and_back() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let store = SqliteStore::open(dir.path().join("other")).await?;
    let (here, there) = (
        open(Arc::new(MemoryStore::default()))?,
        open(Arc::new(store))?,
    );
    let drive = create(&here, DRIVE, "drive").await?;
    let mut files = vec![];
    for n in 0..3 {
        let file = create(&here, FILE, &format!("file-{n}")).await?;
        link(&here, &drive, &file.document_id, "ADD").await?;
        for n in 0..5 {
            send(&here, &file, rename(&format!("name {n}"), 0)?).await?;
        }
        // This one goes before others, which then get a new index.
        send(&here, &file, rename("late", 60_000)?).await?;
        files.push(file);
    }
    tokio::time::sleep(std::time::Duration::from_millis(3)).await;
    send(&here, &files[0], rename("later", 60_000)?).await?;
    let (gone, apart) = (files[1].clone(), create(&here, FILE, "apart").await?);
    link(&here, &drive, &gone.document_id, "REMOVE").await?;
    let deleted = Action::scoped(
        "document",
        "DELETE_DOCUMENT",
        json!({"documentId":gone.document_id}),
    );
    send(&here, &gone, deleted).await?;

    let none = BTreeSet::new();
    let keys = here.documents_of_drive(&drive.document_id, &none).await?;
    assert_eq!(keys.last(), Some(&drive));
    assert_eq!(keys.len(), 4, "with the removed file, without {apart:?}");
    let ids: BTreeSet<_> = keys.iter().map(|key| key.document_id.clone()).collect();
    let mut logs = vec![];
    let mut documents = vec![];
    let read = async |r: &Reactor, key: &DocumentKey| {
        let view = r.local().unrestricted();
        view.get_scopes(key, None, true).await?.context("missing")
    };
    for key in &keys {
        logs.push(log(&here, key).await?);
        documents.push(read(&here, key).await?);
    }

    // The last change of the first file has an old time.
    let order = async |r: &Reactor| {
        let filter = Filter {
            document_type: Some(FILE.into()),
            ..Filter::default()
        };
        let visible = |id: &str| id != apart.document_id;
        let window = Window {
            offset: 0,
            limit: 10,
            visible: &visible,
        };
        anyhow::Ok(r.local().find_ids(&filter, &window).await?.0)
    };
    let expected = [&files[0], &files[2]].map(|key| key.document_id.clone());
    assert_eq!(order(&here).await?, expected);
    here.close_documents(&ids).await;
    let refused = send(&here, &drive, rename("no", 0)?).await.unwrap_err();
    assert!(refused.to_string().contains("DRIVE_MOVING"), "{refused}");
    send(&here, &apart, rename("yes", 0)?).await?;
    assert!(!here.has_jobs(&ids).await?);

    let mut places = [&here, &there];
    for _ in 0..3 {
        let [from, to] = places;
        send_all(from, to, &keys, true).await?;
        forget(from, &keys).await?;
        for (n, key) in keys.iter().enumerate() {
            assert_eq!(log(to, key).await?, logs[n]);
            assert_eq!(read(to, key).await?, documents[n]);
            assert!(log(from, key).await?.is_empty());
            assert!(!from.is_document_id_taken(&key.document_id).await?);
        }
        assert_eq!(order(to).await?, expected);
        from.check().await?.passed()?;
        to.check().await?.passed()?;
        let slug = to.resolve(&DocumentKey::main("file-0")).await?;
        assert_eq!(slug, files[0]);
        assert_eq!(
            from.resolve(&DocumentKey::main("file-0"))
                .await?
                .document_id,
            "file-0"
        );
        places.reverse();
    }
    here.open_documents(&ids);
    // The odd number of moves ends there.
    send(&there, &files[0], rename("after", 0)?).await?;
    send(&here, &apart, rename("still", 0)?).await?;
    here.check().await?.passed()?;
    there.check().await?.passed()
}

#[tokio::test]
async fn a_move_takes_nothing_from_another_drive() -> Result<()> {
    let r = open(Arc::new(MemoryStore::default()))?;
    let (one, two) = (
        create(&r, DRIVE, "one").await?,
        create(&r, DRIVE, "two").await?,
    );
    let file = create(&r, FILE, "file").await?;
    let none = BTreeSet::new();
    link(&r, &one, &file.document_id, "ADD").await?;
    link(&r, &two, &file.document_id, "ADD").await?;
    let shared = r.documents_of_drive(&one.document_id, &none).await;
    let shared = shared.unwrap_err().to_string();
    assert!(shared.contains(&two.document_id), "{shared}");
    // Then only the other one has it.
    link(&r, &one, &file.document_id, "REMOVE").await?;
    let keys = r.documents_of_drive(&one.document_id, &none).await?;
    assert_eq!(keys, std::slice::from_ref(&one));
    assert!(
        r.documents_of_drive(&file.document_id, &none)
            .await
            .is_err()
    );
    let also = BTreeSet::from([file.document_id.clone()]);
    assert_eq!(r.documents_of_drive(&one.document_id, &also).await?, [one]);
    Ok(())
}

/// The second drive removed the file before the first one took it away. When
/// it is back and the second drive adds it again, its names there are complete.
#[tokio::test]
async fn a_file_that_was_away_keeps_its_name_in_another_drive() -> Result<()> {
    let r = open(Arc::new(MemoryStore::default()))?;
    let away = open(Arc::new(MemoryStore::default()))?;
    let (one, two) = (
        create(&r, DRIVE, "one").await?,
        create(&r, DRIVE, "two").await?,
    );
    let (file, other) = (
        create(&r, FILE, "file").await?,
        create(&r, FILE, "other").await?,
    );
    for key in [&file, &other] {
        send(&r, key, rename("Plan", 0)?).await?;
        link(&r, &two, &key.document_id, "ADD").await?;
    }
    link(&r, &two, &file.document_id, "REMOVE").await?;
    link(&r, &one, &file.document_id, "ADD").await?;
    let none = BTreeSet::new();
    let keys = r.documents_of_drive(&one.document_id, &none).await?;
    assert_eq!(keys, [file.clone(), one]);
    send_all(&r, &away, &keys, false).await?;
    forget(&r, &keys).await?;
    // Earlier versions also removed what tells the drives of the file.
    let mut batch = Commit::default();
    batch.delete("reactor.card", file.storage_key());
    r.store().commit(batch).await?;
    send_all(&away, &r, &keys, false).await?;
    let folder = ph_drive::add_folder("a", "Folder", None);
    send(&r, &two, folder).await?;
    let link = Relationship::new(&two, &file.document_id, ph_drive::CHILD);
    let link = link.metadata(ph_drive::metadata(FILE, Some("a")));
    send(&r, &two, link.action("ADD_RELATIONSHIP")).await?;
    compare(&r, &two, "").await?;
    r.check().await?.passed()
}

/// A drive lists the document all the time, as with the copy of a group that
/// starts again.
#[tokio::test]
async fn a_drive_lists_a_document_that_was_away() -> Result<()> {
    let r = open(Arc::new(MemoryStore::default()))?;
    let away = open(Arc::new(MemoryStore::default()))?;
    let drive = create(&r, DRIVE, "drive").await?;
    let file = create(&r, FILE, "file").await?;
    link(&r, &drive, &file.document_id, "ADD").await?;
    let keys = std::slice::from_ref(&file);
    send_all(&r, &away, keys, false).await?;
    forget(&r, keys).await?;
    r.check().await?.passed()?;
    send(&away, &file, rename("Plan", 0)?).await?;
    send_all(&away, &r, keys, false).await?;
    let nodes = compare(&r, &drive, "").await?;
    let node = nodes.get(&file.document_id).context("no file")?;
    assert_eq!(node.name, "Plan");
    r.check().await?.passed()
}

#[tokio::test]
async fn a_document_can_come_back_after_a_removal() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let stores: [Arc<dyn Store>; 2] = [
        Arc::new(MemoryStore::default()),
        Arc::new(SqliteStore::open(dir.path().join("store")).await?),
    ];
    for store in stores {
        let stream = ph_store::Stream::new("doc", "main", "global");
        let row = |index: u64| ph_store::Append {
            stream: stream.clone(),
            index,
            operation_id: format!("{index}"),
            payload: json!({}),
            source_peer: None,
        };
        let mut batch = Commit::default();
        for index in 0..1200 {
            batch.append(row(index));
        }
        store.commit(batch).await?;
        let mut batch = Commit::default();
        store.commit(batch.remove("doc").clone()).await?;
        assert!(store.document("doc", "main", 0, 10).await?.is_empty());
        assert!(!store.is_purged("doc").await?);
        while store.purge_rest().await? {}
        assert!(store.is_purge_done("doc").await?);
        let mut batch = Commit::default();
        store.commit(batch.append(row(0)).clone()).await?;
        let found = store.document("doc", "main", 0, 10).await?;
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].ordinal, 1201);
    }
    // The gaps in the log are no damage.
    SqliteStore::open(dir.path().join("store"))
        .await?
        .export()
        .await?;
    Ok(())
}

/// Every name that somebody reserved.
#[derive(Default)]
struct Asked(std::sync::Mutex<Vec<NewNames>>);
#[async_trait::async_trait]
impl Reserve for Asked {
    async fn reserve(&self, new: NewNames) -> Result<Option<String>> {
        self.0.lock().unwrap().push(new);
        Ok(None)
    }
}

#[tokio::test]
async fn a_creation_that_is_refused_for_its_author_reserves_no_name() -> Result<()> {
    let mut registry = ph_examples::registry()?;
    ph_system_models::register(&mut registry)?;
    let reactor = Reactor::builder(registry).build()?;
    let asked = Arc::new(Asked::default());
    reactor.reserve_names_with(asked.clone())?;
    let names = || std::mem::take(&mut *asked.0.lock().unwrap());

    let over = || anyhow::bail!("the session is over");
    let author = reactor.with_author(reactor.identity().clone(), over);
    let error = create(&author, FILE, "late").await.unwrap_err();
    assert!(format!("{error:#}").contains("the session is over"));
    assert!(names().is_empty());

    // Somebody else signed the creation than the caller.
    let known = create(&reactor, FILE, "known").await?;
    assert!(names().iter().any(|new| new.slugs.contains("known")));
    let caller = ph_reactor::Subject {
        key: Some("did:key:zOther".into()),
        address: None,
    };
    let mut slug = Action::scoped("header", "SET_SLUG", json!({"slug":"other"}));
    let signer = reactor.identity();
    signer.sign(&known.document_id, &mut slug, "")?;
    let admission = ph_reactor::Admission::Client(caller);
    let refused = reactor.submit_as(&known, vec![slug], admission).await;
    assert!(refused.is_err());
    assert!(names().is_empty());
    Ok(())
}
