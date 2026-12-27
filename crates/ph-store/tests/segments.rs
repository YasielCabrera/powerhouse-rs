//! Old operations of the embedded store in files. A move or a purge can end at
//! any place, and every read gives the same answer as before.
use crate::{
    common::{self, append},
    host::{Folder, Host},
    watched::{Watched, archive_all},
};
use async_trait::async_trait;
use ph_store::{
    Commit, MemoryStore, Result, Store, StoreError, Stream,
    embedded::{Cell, EmbeddedStore, Param, Sql},
    segments::{Files, Segments},
    transfer::copy,
};
use serde_json::json;
use std::{
    collections::BTreeMap,
    ops::Range,
    sync::{
        Arc,
        atomic::{AtomicU64, AtomicUsize, Ordering::SeqCst},
    },
};

const ALL: u64 = u64::MAX >> 1;

/// What one program does with the disk and the bucket. It ends before the step
/// that has no number left.
#[derive(Clone)]
struct Program {
    left: Arc<AtomicUsize>,
    host: Host,
    folder: Folder,
    /// Milliseconds that its clock is ahead.
    ahead: Arc<AtomicU64>,
}
impl Program {
    fn step(&self) -> Result<()> {
        let left = |left: usize| left.checked_sub(1);
        match self.left.try_update(SeqCst, SeqCst, left) {
            Ok(_) => Ok(()),
            Err(_) => Err(StoreError::Backend("the program ended".into())),
        }
    }
}
impl Sql for Program {
    fn run(&self, text: &str, params: &[Param<'_>]) -> Result<Vec<Vec<Cell>>> {
        self.host.run(text, params)
    }
    fn transaction(&self, work: &mut dyn FnMut() -> Result<()>) -> Result<()> {
        self.step()?;
        self.host.transaction(work)
    }
    fn now_ms(&self) -> u64 {
        self.host.now_ms() + self.ahead.load(SeqCst)
    }
}
#[async_trait]
impl Files for Program {
    async fn write(&self, name: &str, bytes: Vec<u8>) -> Result<()> {
        self.step()?;
        self.folder.write(name, bytes).await
    }
    async fn read(&self, name: &str, part: Range<u64>) -> Result<Option<Vec<u8>>> {
        self.step()?;
        self.folder.read(name, part).await
    }
    async fn remove(&self, name: &str) -> Result<()> {
        self.step()?;
        self.folder.remove(name).await
    }
    async fn list(&self, prefix: &str) -> Result<Vec<String>> {
        self.step()?;
        self.folder.list(prefix).await
    }
}

type Embedded = EmbeddedStore<Program>;
/// A program that ends after this number of steps.
fn start(host: &Host, folder: &Folder, steps: usize) -> Result<Arc<Embedded>> {
    let program = Program {
        left: Arc::new(AtomicUsize::new(usize::MAX)),
        host: host.clone(),
        folder: folder.clone(),
        ahead: Default::default(),
    };
    let store = EmbeddedStore::open(program.clone())?;
    program.left.store(steps, SeqCst);
    Ok(Arc::new(store.with_files(Arc::new(program))))
}
async fn open() -> Result<(Host, Folder, Arc<Embedded>)> {
    let (host, folder) = (Host::new().await, Folder::default());
    let store = start(&host, &folder, usize::MAX)?;
    Ok((host, folder, store))
}
/// The names of all files that a row of the store knows, without the notes.
fn known(host: &Host) -> Vec<String> {
    let names = "SELECT name FROM ph_store_segments WHERE first_ordinal IS NOT NULL ORDER BY name";
    let rows = host.run(names, &[]).unwrap().into_iter();
    let names = rows.map(|row| match &row[0] {
        Cell::Text(name) => name.clone(),
        _ => panic!("no name"),
    });
    names.collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_contract_holds_with_a_move_after_each_10_operations() -> Result<()> {
    let (host, folder, store) = open().await?;
    let moving = Watched::new(store.clone());
    moving.archive.store(10, SeqCst);
    common::contract(moving.clone(), store.clone()).await?;
    assert!(!known(&host).is_empty());
    let image = store.export().await?;
    let again = start(&host, &folder, usize::MAX)?;
    assert_eq!(again.export().await?, image);

    let (host, _, store) = open().await?;
    let moving = Watched::new(store);
    moving.archive.store(10, SeqCst);
    common::an_export_shows_one_moment(moving).await?;
    assert!(!known(&host).is_empty());
    Ok(())
}

/// Several documents, branches and scopes with their operations mixed.
async fn fill(store: &dyn Store, rounds: u64) -> Result<()> {
    let mut next = BTreeMap::new();
    for round in 0..rounds {
        let mut batch = Commit::default();
        for n in 0..=round % 7 {
            let doc = format!("doc-{}", (round * 5 + n) % 4);
            let branch = ["main", "main", "next"][(round / 3 % 3) as usize];
            let scope = ["global", "global", "local", "auth"][((round + n) % 4) as usize];
            let index = next.entry((doc.clone(), branch, scope)).or_insert(0);
            let mut new = append(&doc, branch, scope, *index);
            new.operation_id = format!("{scope}-{index}");
            new.payload["round"] = json!(round);
            batch.append(new);
            *index += 1;
        }
        store.commit(batch).await?;
    }
    Ok(())
}
/// Every kind of read gives the same answer in both stores.
async fn same(a: &dyn Store, b: &dyn Store) -> Result<()> {
    let head = a.head().await?;
    assert_eq!(b.head().await?, head);
    let docs = ["doc-0", "doc-1", "doc-2", "doc-3", "nobody"];
    let afters = [0, 1, 7, head / 3, head / 2, head - 3, head, head + 5];
    for limit in [1, 3, 50, 1000] {
        for after in afters {
            assert_eq!(a.feed(after, limit).await?, b.feed(after, limit).await?);
            for branch in ["main", "next"] {
                let (some, end) = (&docs[1..], head * 2 / 3);
                let found = a.collection(some, branch, after, end, limit).await?;
                assert_eq!(found, b.collection(some, branch, after, end, limit).await?);
                let places: Vec<_> = found.iter().map(|event| event.ordinal).collect();
                for store in [a, b] {
                    let found = store.positions(some, branch, after, end, limit).await?;
                    assert_eq!(found, places);
                }
                for doc in docs {
                    assert_eq!(
                        a.document(doc, branch, after, limit).await?,
                        b.document(doc, branch, after, limit).await?,
                    );
                    for scope in ["global", "local", "auth", "none"] {
                        let stream = Stream::new(doc, branch, scope);
                        assert_eq!(
                            a.stream(&stream, after, limit).await?,
                            b.stream(&stream, after, limit).await?,
                            "{stream:?} {after} {limit}",
                        );
                    }
                }
            }
        }
    }
    for doc in docs {
        for id in ["global-0", "global-9", "auth-3", "local-999", "none"] {
            let ids = ["other".to_owned(), id.to_owned()];
            assert_eq!(
                a.has_operations(doc, "main", &ids).await?,
                b.has_operations(doc, "main", &ids).await?,
                "{doc} {id}",
            );
        }
    }
    let some = [head, 2, 40, 3, head / 2, head + 9, 2];
    assert_eq!(a.events_at(&some).await?, b.events_at(&some).await?);
    assert_eq!(a.export().await?, b.export().await?);
    Ok(())
}

#[tokio::test]
async fn every_read_is_the_same_with_segments() -> Result<()> {
    let plain = MemoryStore::default();
    let (host, folder, store) = open().await?;
    fill(&plain, 120).await?;
    fill(store.as_ref(), 120).await?;
    let all = host.count("ph_store_events");
    // First the older half, then the rest in another segment.
    for through in [all as u64 / 2, all as u64] {
        for doc in ["doc-0", "doc-1", "doc-2", "doc-3"] {
            store.move_out(doc, "main", through, 5).await?;
        }
        same(store.as_ref(), &plain).await?;
        same(start(&host, &folder, usize::MAX)?.as_ref(), &plain).await?;
    }
    archive_all(store.as_ref()).await?;
    same(store.as_ref(), &plain).await?;
    // The last one of each stream stays.
    let streams = "(SELECT DISTINCT document_id,branch,scope FROM ph_store_events)";
    assert_eq!(host.count("ph_store_events"), host.count(streams));
    assert_eq!(folder.names(), known(&host));

    // The next operations need no file.
    folder.reads.store(0, SeqCst);
    let stream = Stream::new("doc-0", "main", "global");
    let index = store.stream(&stream, 0, 1000).await?.len() as u64;
    let store = start(&host, &folder, usize::MAX)?;
    folder.reads.store(0, SeqCst);
    let mut batch = Commit::default();
    batch.append(append("doc-0", "main", "global", index));
    store.commit(batch).await?;
    let ids = [String::from("a new one")];
    assert!(!store.has_operations("doc-0", "main", &ids).await?);
    store.feed(all as u64, 10).await?;
    assert_eq!(folder.reads.load(SeqCst), 0);
    Ok(())
}

/// A larger log than a segment, so a document has several.
#[tokio::test]
async fn a_long_history_has_several_segments() -> Result<()> {
    let (host, _, store) = open().await?;
    let plain = MemoryStore::default();
    for part in 0..5 {
        let mut batch = Commit::default();
        for n in part * 500..(part + 1) * 500 {
            batch.append(append("doc-0", "main", "global", n));
            // An operation of more than a segment gets one of its own.
            let mut other = append("doc-1", "main", "global", n);
            if n == 700 {
                other.payload = json!("x".repeat(2_500_000));
            }
            batch.append(other);
        }
        plain.commit(batch.clone()).await?;
        store.commit(batch).await?;
    }
    archive_all(store.as_ref()).await?;
    assert_eq!(known(&host).len(), 3 + 4);
    assert_eq!(host.count("ph_store_events"), 2);
    assert_eq!(host.count("ph_store_parts"), 0);
    same(store.as_ref(), &plain).await?;
    let copied = MemoryStore::default();
    copy(store.begin_export().await?.as_mut(), &copied).await?;
    assert_eq!(copied.export().await?, plain.export().await?);
    Ok(())
}

#[tokio::test]
async fn a_move_can_end_at_each_step() -> Result<()> {
    let mut ends = 0;
    loop {
        let (host, folder, store) = open().await?;
        fill(store.as_ref(), 40).await?;
        store.move_out("doc-1", "main", 30, 1).await?;
        let image = store.export().await?;
        let first = known(&host);

        let ended = start(&host, &folder, ends)?;
        let ended = archive_all(ended.as_ref()).await.is_err();
        let store = start(&host, &folder, usize::MAX)?;
        assert_eq!(store.export().await?, image, "after {ends} steps");
        let names = folder.names();
        assert!(first.iter().all(|name| names.contains(name)));

        // The next program deletes what no segment has.
        let again = store.clean().await?;
        assert_eq!(folder.names(), known(&host), "after {ends} steps");
        let notes = "ph_store_segments WHERE first_ordinal IS NULL";
        assert_eq!(again.is_some(), host.count(notes) > 0);
        assert!(host.count(notes) <= 1);
        // The upload of the ended program arrives only now.
        let late = host.run(
            "SELECT name FROM ph_store_segments WHERE first_ordinal IS NULL",
            &[],
        )?;
        if let Some(Cell::Text(name)) = late.first().map(|row| &row[0]) {
            let mut files = folder.files.lock().unwrap();
            files.insert(name.clone(), b"late".to_vec());
        }
        if let Some(again) = again {
            let now = store.now_ms().await?;
            assert!(again > now && again <= now + 3_600_000);
            store.sql().ahead.store(again - now + 1, SeqCst);
            assert_eq!(store.clean().await?, None);
        }
        assert_eq!(folder.names(), known(&host));
        assert_eq!(host.count(notes), 0);
        archive_all(store.as_ref()).await?;
        assert_eq!(store.export().await?, image);
        if !ended {
            break;
        }
        ends += 1;
    }
    assert!(ends > 20, "{ends} steps");
    Ok(())
}

#[tokio::test]
async fn a_purge_can_end_at_each_step() -> Result<()> {
    let mut ends = 0;
    loop {
        let (host, folder, store) = open().await?;
        fill(store.as_ref(), 40).await?;
        store.move_out("doc-1", "main", 20, 1).await?;
        archive_all(store.as_ref()).await?;
        // A file that no row knows, as after the platform took the database back.
        let rows = "SELECT document_id,MIN(name) FROM ph_store_segments GROUP BY document_id";
        for row in host.run(rows, &[])? {
            let [Cell::Text(doc), Cell::Text(name)] = &row[..] else {
                panic!("no names");
            };
            let place = name.split_once('/').unwrap().0;
            let mut files = folder.files.lock().unwrap();
            files.insert(format!("{place}/unknown-{doc}"), b"old".to_vec());
        }

        let ended = start(&host, &folder, ends)?;
        let mut purge = Commit::default();
        purge.purge("doc-1");
        let committed = ended.commit(purge.clone()).await.is_ok();
        let mut result = Ok(committed);
        while matches!(result, Ok(true)) {
            result = ended.purge_rest().await;
        }
        let ended = !committed || result.is_err();

        let store = start(&host, &folder, usize::MAX)?;
        assert_eq!(store.is_purged("doc-1").await?, committed);
        if !committed {
            store.commit(purge).await?;
        }
        let shown = |event: &ph_store::Event| event.stream.document_id == "doc-1";
        assert!(store.document("doc-1", "main", 0, 10).await?.is_empty());
        assert!(!store.feed(0, 1000).await?.iter().any(shown));
        let image = store.export().await?;
        assert!(!image.events.iter().any(shown));
        while store.purge_rest().await? {}
        assert_eq!(store.export().await?, image);
        let rows = "ph_store_segments WHERE document_id='doc-1'";
        assert_eq!(host.count(rows), 0);
        assert_eq!(host.count("ph_store_events WHERE document_id='doc-1'"), 0);
        assert_eq!(host.count("ph_store_kv WHERE namespace='store.purges'"), 0);
        // Only the unknown files of the others stay.
        let names = folder.names().into_iter();
        let (unknown, names): (Vec<_>, Vec<_>) = names.partition(|name| name.contains("unknown"));
        assert_eq!(names, known(&host));
        assert_eq!(unknown.len(), 3);
        assert!(!unknown.iter().any(|name| name.contains("doc-1")));
        if !ended {
            break;
        }
        ends += 1;
    }
    assert!(ends > 5, "{ends} steps");
    Ok(())
}

#[tokio::test]
async fn a_purge_whose_files_stay_holds_up_no_other_one() -> Result<()> {
    let (host, folder, store) = open().await?;
    fill(store.as_ref(), 60).await?;
    archive_all(store.as_ref()).await?;
    // A program without the bucket.
    let without = EmbeddedStore::open(host.clone())?;
    let mut batch = Commit::default();
    batch.append(append("small", "main", "global", 0));
    without.commit(batch).await?;
    for id in ["doc-1", "small"] {
        let mut batch = Commit::default();
        batch.purge(id);
        without.commit(batch).await?;
    }
    let error = loop {
        match without.purge_rest().await {
            Ok(true) => {}
            Ok(false) => panic!("the files are still there"),
            Err(error) => break error,
        }
    };
    assert!(error.to_string().contains("in files"), "{error}");
    assert!(without.is_purge_done("small").await?);
    assert!(!without.is_purge_done("doc-1").await?);
    let program = start(&host, &folder, usize::MAX)?;
    while program.purge_rest().await? {}
    assert!(program.is_purge_done("doc-1").await?);
    Ok(())
}

/// The move has its file already when somebody purges the document.
#[tokio::test]
async fn a_purge_during_a_move_deletes_its_file() -> Result<()> {
    for turns in 0..12 {
        let (host, folder, store) = open().await?;
        fill(store.as_ref(), 40).await?;
        let moving = tokio::spawn({
            let store = store.clone();
            async move { store.move_out("doc-1", "main", ALL, 1).await }
        });
        for _ in 0..turns {
            tokio::task::yield_now().await;
        }
        let mut purge = Commit::default();
        store.commit(purge.purge("doc-1").clone()).await?;
        while store.purge_rest().await? {}
        moving.await.unwrap()?;
        assert!(folder.names().is_empty(), "after {turns} turns");
        let rows = "ph_store_segments WHERE first_ordinal IS NOT NULL";
        assert_eq!(host.count(rows), 0);
        assert!(store.document("doc-1", "main", 0, 10).await?.is_empty());
    }
    Ok(())
}

/// Never a shorter history: the caller can try again.
#[tokio::test]
async fn a_read_without_its_file_is_an_error() -> Result<()> {
    let (host, folder, store) = open().await?;
    fill(store.as_ref(), 60).await?;
    archive_all(store.as_ref()).await?;
    let image = store.export().await?;
    let stream = Stream::new("doc-1", "main", "global");
    let last = store.stream(&stream, 0, 1000).await?.len() as u64 - 1;
    let refused = async |store: &Embedded, text: &str| -> Result<()> {
        let of = |result: Result<()>| {
            let error = result.expect_err("a read without its file");
            assert!(error.is_temporary(), "{error}");
            assert!(error.to_string().contains(text), "{error}");
        };
        of(store.stream(&stream, 0, 10).await.map(drop));
        of(store.document("doc-1", "main", 0, 10).await.map(drop));
        of(store.feed(0, 10).await.map(drop));
        let some = ["doc-1", "doc-2"];
        of(store.collection(&some, "main", 0, 50, 10).await.map(drop));
        of(store.events_at(&[1, 2, 3, 4, 5, 6]).await.map(drop));
        of(store.export().await.map(drop));
        let ids = ["global-0".to_owned()];
        of(store.has_operations("doc-1", "main", &ids).await.map(drop));
        // What the database has is still there.
        assert_eq!(store.stream(&stream, last, 10).await?.len(), 1);
        Ok(())
    };
    let program = start(&host, &folder, usize::MAX)?;
    let files = std::mem::take(&mut *folder.files.lock().unwrap());
    refused(&program, "is missing").await?;
    // Another file with this name.
    let wrong = |bytes: &Vec<u8>| bytes.iter().map(|byte| byte ^ 1).collect();
    let broken = files
        .iter()
        .map(|(name, bytes)| (name.clone(), wrong(bytes)));
    *folder.files.lock().unwrap() = broken.collect();
    refused(&program, "digest").await?;
    // A program without a bucket.
    let without = EmbeddedStore::open(host.clone())?;
    assert!(without.segments().is_none());
    let error = without.feed(0, 10).await.unwrap_err();
    assert!(error.to_string().contains("in files"), "{error}");
    let mut batch = Commit::default();
    batch.append(append("doc-1", "main", "global", last + 1));
    without.commit(batch).await?;

    *folder.files.lock().unwrap() = files;
    let mut now = program.export().await?;
    assert_eq!(now.events.pop().unwrap().index, last + 1);
    assert_eq!(now.events, image.events);
    Ok(())
}
