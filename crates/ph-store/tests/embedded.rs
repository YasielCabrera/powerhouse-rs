//! The embedded store on a native SQLite that refuses what a Durable Object
//! refuses. `crates/ph-store-object/tests` has the same contract in workerd.
use crate::{common, host::Host};

use ph_store::{
    Commit, Import, Keys, Layout, MemoryStore, Moved, Moves, Result, Store, StoreError,
    embedded::{Cell, EmbeddedStore, Param, Sql},
    sql::{EMBEDDED_MIGRATIONS, Migration},
    transfer::copy,
};
use serde_json::{Value, json};
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
};

async fn open() -> (Host, Arc<EmbeddedStore<Host>>) {
    let host = Host::new().await;
    let store = EmbeddedStore::open(host.clone()).unwrap();
    (host, Arc::new(store))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn contract_reopen_and_restore() -> Result<()> {
    let (host, a) = open().await;
    common::contract(a.clone(), a.clone()).await?;
    let image = a.export().await?;
    assert_eq!(EmbeddedStore::open(host)?.export().await?, image);
    let (_, restored) = open().await;
    restored.restore(image.clone()).await?;
    assert_eq!(restored.export().await?, image);
    Ok(())
}

#[tokio::test]
async fn the_store_moves_in_parts() -> Result<()> {
    let (_, store) = open().await;
    common::an_export_shows_one_moment(store).await?;
    let (host, store) = open().await;
    common::an_import_is_complete_or_absent(store.as_ref()).await?;
    assert_eq!(host.count("ph_store_parts"), 2);
    Ok(())
}

/// The object can stop between two parts of an import.
#[tokio::test]
async fn a_store_opens_only_after_the_end_of_an_import() -> Result<()> {
    let (_, source) = open().await;
    let mut batch = Commit::default();
    for n in 0..1200 {
        batch
            .append(common::append("doc", "main", "global", n))
            .put("records", n.to_string(), json!("x".repeat(3000)));
    }
    source.commit(batch).await?;
    let (host, store) = open().await;
    let mut export = source.begin_export().await?;
    let mut import = store.begin_import().await?;
    for _ in 0..2 {
        import.add(export.next().await?.lines).await?;
    }
    drop(import);
    let unfinished = |result: Result<()>| matches!(result, Err(StoreError::Unfinished));
    assert!(host.count("ph_store_events") > 0);
    assert!(unfinished(store.head().await.map(drop)));
    assert!(unfinished(store.commit(Commit::default()).await.map(drop)));
    assert!(unfinished(store.export().await.map(drop)));
    assert!(unfinished(EmbeddedStore::open(host.clone()).map(drop)));

    // It can come from a program with an earlier version of the tables.
    host.change("UPDATE ph_store_clock SET version=-3; DROP TABLE ph_store_segments");
    let store = EmbeddedStore::unfinished(host.clone());
    assert!(unfinished(store.head().await.map(drop)));
    // Only the last import may write.
    let mut first = store.begin_import().await?;
    let second = store.begin_import().await?;
    let lines = source.begin_export().await?.next().await?.lines;
    assert!(first.add(lines).await.is_err_and(|e| e.is_conflict()));
    assert!(first.finish(0).await.is_err_and(|e| e.is_conflict()));
    drop(second);
    copy(source.begin_export().await?.as_mut(), &store).await?;
    let store = EmbeddedStore::open(host)?;
    assert_eq!(store.export().await?, source.export().await?);
    Ok(())
}

#[tokio::test]
async fn a_long_value_lies_in_parts_that_nobody_sees() -> Result<()> {
    let (host, store) = open().await;
    // The first character has one byte, so that each part would end inside of
    // a character of three bytes.
    let long = json!(format!("x{}", "速".repeat(7_000_000)));
    let mut event = common::append("doc", "main", "global", 0);
    event.payload = long.clone();
    let mut batch = Commit::default();
    batch
        .put("values", "a", long.clone())
        .put("values", "b", json!("!1-2"))
        .append(event.clone());
    store.commit(batch).await?;
    assert_eq!(host.count("ph_store_parts"), 44);

    assert_eq!(store.get("values", "a").await?.value, Some(long.clone()));
    let found = store.scan("values", "", None, 10).await?;
    let values: Vec<_> = found.into_iter().map(|entry| entry.value).collect();
    assert_eq!(values, [long.clone(), json!("!1-2")]);
    let found = store.lookup("values", &["a"]).await?;
    assert_eq!(found[0].value, long);
    let mut lengths = Vec::new();
    let all = Keys {
        namespace: "values",
        start: String::new(),
        end: "z".into(),
    };
    let mut each = |_, entry: ph_store::Entry| lengths.push(entry.value.to_string().len());
    store.visit(&[all], &mut each).await?;
    assert_eq!(lengths, [21_000_003, 6]);
    assert_eq!(store.feed(0, 10).await?, [event.clone().at(1)]);

    let image = store.export().await?;
    let (_, restored) = open().await;
    restored.restore(image.clone()).await?;
    assert_eq!(restored.export().await?, image);

    // The parts of a value go away with the value.
    let mut refused = Commit::default();
    refused.put("values", "c", long).append(event);
    assert!(store.commit(refused).await.unwrap_err().is_conflict());
    assert_eq!(host.count("ph_store_parts"), 44);
    let mut batch = Commit::default();
    batch.put("values", "a", json!(1));
    store.commit(batch).await?;
    assert_eq!(host.count("ph_store_parts"), 22);
    let mut batch = Commit::default();
    batch.put("values", "gone", json!("x".repeat(3_000_000)));
    store.commit(batch).await?;
    assert_eq!(host.count("ph_store_parts"), 26);
    let mut batch = Commit::default();
    batch.forget("values", "gone");
    store.commit(batch).await?;
    assert_eq!(host.count("ph_store_parts"), 22);
    let mut batch = Commit::default();
    batch.purge("doc");
    store.commit(batch).await?;
    assert_eq!(host.count("ph_store_parts"), 0);
    Ok(())
}

#[tokio::test]
async fn a_value_without_all_of_its_parts_is_an_error() -> Result<()> {
    let (host, store) = open().await;
    let mut batch = Commit::default();
    batch.put("values", "a", json!("x".repeat(2_500_000)));
    store.commit(batch).await?;
    host.change("DELETE FROM ph_store_parts WHERE id=2");
    let error = store.get("values", "a").await.unwrap_err();
    assert!(error.to_string().contains("is not complete: !1-3"));
    Ok(())
}

/// The host checks the size of each value and the number of the parameters.
#[tokio::test]
async fn long_lists_of_names_fit_into_statements() -> Result<()> {
    let (host, store) = open().await;
    let name = |n: usize| format!("{n:04}{}", "\u{1}".repeat(700));
    let names: Vec<_> = (0..1000).map(name).collect();
    let mut batch = Commit::default();
    for (n, name) in names.iter().enumerate() {
        batch.put("names", name, json!(n));
    }
    // The order of the documents is not the order of their events.
    for name in names.iter().rev() {
        batch.append(common::append(name, "main", "global", 0));
    }
    store.commit(batch).await?;
    let list: Vec<_> = names.iter().map(String::as_str).collect();
    assert_eq!(store.lookup("names", &list).await?.len(), 1000);
    for limit in [1, 300, 1000] {
        let found = store.collection(&list, "main", 5, 990, limit).await?;
        let ordinals: Vec<_> = found.iter().map(|event| event.ordinal).collect();
        let end = (5 + u64::from(limit)).min(990);
        assert_eq!(ordinals, (6..=end).collect::<Vec<_>>());
        let places = store.positions(&list, "main", 5, 990, limit).await?;
        assert_eq!(places, ordinals);
    }
    let mut ids = names.clone();
    assert!(!store.has_operations(&names[0], "main", &ids).await?);
    // An ID that no operation can have is not stored on the way.
    ids.push("x".repeat(3_000_000));
    assert!(!store.has_operations(&names[0], "main", &ids).await?);
    assert_eq!(host.count("ph_store_parts"), 0);
    ids.push("op-0".into());
    assert!(store.has_operations(&names[0], "main", &ids).await?);
    Ok(())
}

#[tokio::test]
async fn a_purge_deletes_pages_of_500_rows() -> Result<()> {
    let (host, store) = open().await;
    let mut batch = Commit::default();
    for index in 0..1200 {
        batch.append(common::append("doc", "main", "global", index));
    }
    store.commit(batch).await?;
    let mut purge = Commit::default();
    store.commit(purge.purge("doc").clone()).await?;
    let mut left = vec![host.count("ph_store_events")];
    // The next program of the host finds the place in the database.
    let store = EmbeddedStore::open(host.clone())?;
    while store.purge_rest().await? {
        left.push(host.count("ph_store_events"));
    }
    assert_eq!(left, [700, 200, 0]);
    let records = "ph_store_kv WHERE namespace<>'runtime.layout'";
    assert_eq!(host.count(records), 0);
    Ok(())
}

#[tokio::test]
async fn a_later_version_is_refused_and_kept() -> Result<()> {
    let (host, store) = open().await;
    // It has no record of a form that says who can read it.
    host.change("UPDATE ph_store_clock SET version=99; DELETE FROM ph_store_kv");
    let mut batch = Commit::default();
    batch.put("job", "a", json!(1));
    let later = |result: Result<()>| matches!(result, Err(StoreError::Schema(99)));
    assert!(later(store.commit(batch).await.map(drop)));
    assert!(later(store.head().await.map(drop)));
    assert!(later(store.export().await.map(drop)));
    assert!(later(EmbeddedStore::open(host.clone()).map(drop)));
    assert_eq!(host.count("ph_store_kv"), 0);
    assert_eq!(host.count("ph_store_clock WHERE version=99"), 1);
    Ok(())
}

/// A new store waits for one move, and never forgets one that somebody gave up.
#[tokio::test]
async fn a_new_store_takes_only_the_move_that_it_waits_for() -> Result<()> {
    let (_, source) = open().await;
    let mut batch = Commit::default();
    batch.put("records", "a", json!(1));
    source.commit(batch).await?;

    let (host, store) = open().await;
    let (revision, mut moves) = Moves::read(store.as_ref()).await?;
    assert!(moves.admits(None) && !moves.admits(Some("one")));
    moves.refuse("one");
    let mut batch = Commit::default();
    store
        .commit(batch.moves_of_new(revision, &moves).clone())
        .await?;
    assert_eq!(store.import_moves().await?, None);
    store.give_up(&["runtime.moved", "runtime.layout"]).await?;

    let set = async |id: &str, wait: bool| {
        let store = EmbeddedStore::unfinished(host.clone());
        let mut moves = store.import_moves().await?.expect("an unfinished store");
        let takes = !wait || moves.wait(id);
        if !wait {
            moves.refuse(id);
        }
        store.set_import_moves(&moves).await?;
        Ok::<_, StoreError>((takes, moves))
    };
    assert!(!set("one", true).await?.0);
    assert!(set("two", true).await?.0);
    assert!(!set("two", false).await?.1.admits(Some("two")));
    // A later one changes nothing for the two before it, also after a later
    // version of the program came.
    assert!(set("three", true).await?.0);
    host.change("UPDATE ph_store_clock SET version=version+1");
    assert!(!set("one", true).await?.0 && !set("two", true).await?.0);
    let (_, moves) = set("three", true).await?;
    assert!(moves.admits(Some("three")) && !moves.admits(None));
    host.change("UPDATE ph_store_clock SET version=version-1");

    // The parts of an earlier import go, and the moves stay.
    let store = EmbeddedStore::unfinished(host.clone());
    let mut export = source.begin_export().await?;
    let mut import = store.start_import().await?;
    assert_eq!(store.import_moves().await?, Some(moves));
    let page = export.next().await?;
    import.add(page.lines).await?;
    Box::new(import)
        .finish(page.head.expect("one page"))
        .await?;
    let store = EmbeddedStore::open(host)?;
    assert_eq!(Moved::arrived(&store).await?.as_deref(), Some("three"));
    assert_eq!(Moves::read(&store).await?.1, Moves::default());
    assert_eq!(store.export().await?, source.export().await?);
    Ok(())
}

/// The program after the present one. The present one can still read a store
/// after its first change, and not after the second one.
#[derive(Clone)]
struct Later<const CHANGES: usize>(Host);
impl<const CHANGES: usize> Sql for Later<CHANGES> {
    const MIGRATIONS: &'static [Migration] = {
        const ALL: [Migration; EMBEDDED_MIGRATIONS.len() + 2] = {
            let mut all = [EMBEDDED_MIGRATIONS[0]; EMBEDDED_MIGRATIONS.len() + 2];
            let own = EMBEDDED_MIGRATIONS.len();
            let mut at = 0;
            while at < own {
                all[at] = EMBEDDED_MIGRATIONS[at];
                at += 1;
            }
            let slow = Migration::slow("slow", "CREATE TABLE test_slow (id INTEGER)");
            all[own] = slow.readable_from(own as u32);
            all[own + 1] = Migration::new("quick", "CREATE TABLE test_quick (id INTEGER)");
            all
        };
        ALL.split_at(EMBEDDED_MIGRATIONS.len() + CHANGES).0
    };
    fn run(&self, text: &str, params: &[Param<'_>]) -> Result<Vec<Vec<Cell>>> {
        self.0.run(text, params)
    }
    fn transaction(&self, work: &mut dyn FnMut() -> Result<()>) -> Result<()> {
        self.0.transaction(work)
    }
    fn now_ms(&self) -> u64 {
        self.0.now_ms()
    }
}
async fn layout(store: &impl Store) -> Result<Layout> {
    Ok(Layout::read(store).await?.1.expect("a record of the form"))
}

#[tokio::test]
async fn an_earlier_program_uses_only_a_store_that_it_can_read() -> Result<()> {
    let (host, first) = open().await;
    let write = |n: u64| {
        let mut batch = Commit::default();
        batch.put("records", n.to_string(), json!(n)).clone()
    };
    first.commit(write(1)).await?;
    // The last change of the form took only an index away.
    let found = layout(first.as_ref()).await?;
    assert_eq!((found.reads, found.slow.len()), (6, 0));

    let later = EmbeddedStore::open(Later::<1>(host.clone()))?;
    let own = EMBEDDED_MIGRATIONS.len() as u32;
    let found = layout(&later).await?;
    assert_eq!((found.reads, found.mixed), (own, false));
    assert_eq!(Vec::from_iter(&found.slow), ["slow"]);

    // The program that already runs, and a new start of it, go on. What they
    // write has the old form, so the conversion looks at everything again.
    first.commit(write(2)).await?;
    let again = EmbeddedStore::open(host.clone())?;
    again.commit(write(3)).await?;
    let (revision, mut found) = Layout::read(&later).await?;
    let found = found.as_mut().expect("a record of the form");
    assert!(found.mixed && !found.complete("slow", ["slow", "other"]));
    assert_eq!(Vec::from_iter(&found.slow), ["other", "slow"]);
    found.slow.remove("other");
    let mut batch = Commit::default();
    later.commit(batch.layout(revision, found).clone()).await?;
    let (revision, mut found) = Layout::read(&later).await?;
    let found = found.as_mut().expect("a record of the form");
    assert!(found.complete("slow", ["slow"]));
    let mut batch = Commit::default();
    later.commit(batch.layout(revision, found).clone()).await?;
    let done = EmbeddedStore::open(Later::<1>(host.clone()))?;
    assert!(layout(&done).await?.slow.is_empty());
    // It writes about itself all the time, and that is in no old form.
    let mut batch = Commit::default();
    batch.put("runtime.workers", "first", json!(1));
    first.commit(batch).await?;
    assert!(!layout(&done).await?.mixed);
    // It also closes and opens the store without a change of its form.
    let version = format!("ph_store_clock WHERE version % 1000000={}", own + 1);
    let moved = ph_store::Moved {
        to: "https://new.example".into(),
        id: "move".into(),
        at: 1,
        target: None,
    };
    for closes in [true, false] {
        let mut batch = Commit::default();
        match closes {
            true => batch.close(&moved),
            false => batch.reopen(),
        };
        first.commit(batch).await?;
        assert_eq!(host.count(&version), 1);
    }
    // An earlier program that wrote after the end makes work again.
    first.commit(write(4)).await?;
    let back = EmbeddedStore::open(Later::<1>(host.clone()))?;
    assert_eq!(Vec::from_iter(layout(&back).await?.slow), ["slow"]);

    // An archive does not have the record, and a store from one looks at all.
    let image = back.export().await?;
    assert_eq!(image, first.export().await?);
    let copy = EmbeddedStore::open(Later::<1>(Host::new().await))?;
    assert!(layout(&copy).await?.slow.is_empty());
    copy.restore(image.clone()).await?;
    assert_eq!(Vec::from_iter(layout(&copy).await?.slow), ["slow"]);

    // An import would give the store the form of the earlier program.
    let empty = Host::new().await;
    EmbeddedStore::open(Later::<1>(empty.clone()))?;
    let earlier = EmbeddedStore::open(empty.clone())?;
    let refused = |result: Result<()>| matches!(result, Err(StoreError::Newer(_)));
    assert!(refused(earlier.give_up(&[]).await));
    assert!(refused(earlier.start_import().await.map(drop)));
    let later = EmbeddedStore::open(Later::<1>(empty.clone()))?;
    later.give_up(&["runtime.layout"]).await?;
    assert!(refused(earlier.start_import().await.map(drop)));
    assert_eq!(
        empty.count(&format!("ph_store_clock WHERE version=-{}", own + 1)),
        1
    );

    // The next change is too much for it.
    EmbeddedStore::open(Later::<2>(host.clone()))?;
    let records = host.count("ph_store_kv");
    let refused = |result: Result<()>| matches!(result, Err(StoreError::Newer(version)) if version == env!("CARGO_PKG_VERSION"));
    assert!(refused(first.commit(write(5)).await.map(drop)));
    assert!(refused(first.head().await.map(drop)));
    assert!(refused(EmbeddedStore::open(host.clone()).map(drop)));
    assert_eq!(host.count("ph_store_kv"), records);
    Ok(())
}

/// Its scans name the index, because each marker of a deleted key costs money.
#[tokio::test]
async fn an_object_keeps_the_index_of_the_live_keys() -> Result<()> {
    let (host, store) = open().await;
    let mut write = Commit::default();
    write.put("a", "live", json!(1));
    store.commit(write).await?;
    let index = "sqlite_master WHERE name='ph_store_live_keys'";
    assert_eq!(host.count(index), 1);
    host.change("UPDATE ph_store_clock SET version=6");
    let store = EmbeddedStore::open(host.clone())?;
    assert_eq!(host.count(index), 1);
    assert_eq!(store.scan("a", "", None, 10).await?.len(), 1);
    Ok(())
}

/// A store of the first version had none of these.
const NO_PARTS: &str = "DROP TRIGGER ph_store_kv_parts; DROP TRIGGER ph_store_forgotten_parts;
    DROP TRIGGER ph_store_event_parts; DROP TABLE ph_store_parts";

#[tokio::test]
async fn an_earlier_version_is_converted_in_one_transaction() -> Result<()> {
    let (host, store) = open().await;
    let mut batch = Commit::default();
    batch.append(common::append("doc", "main", "global", 0));
    store.commit(batch).await?;
    let image = store.export().await?;
    let index = "sqlite_master WHERE name='ph_store_operation'";

    // The second step fails here, because its index is already there.
    host.change("UPDATE ph_store_clock SET version=1");
    host.change(NO_PARTS);
    assert!(EmbeddedStore::open(host.clone()).is_err());
    assert_eq!(host.count("ph_store_clock WHERE version=1"), 1);
    assert_eq!(host.count("sqlite_master WHERE name='ph_store_parts'"), 0);

    host.change("DROP INDEX ph_store_operation; DROP TABLE ph_store_segments");
    let store = EmbeddedStore::open(host.clone())?;
    assert_eq!(host.count(index), 1);
    assert_eq!(store.export().await?, image);
    Ok(())
}

#[tokio::test]
async fn an_earlier_version_of_a_moved_store_stays_closed() -> Result<()> {
    let (host, store) = open().await;
    let mut batch = Commit::default();
    batch.close(&ph_store::Moved {
        to: "https://new.example".into(),
        id: "move".into(),
        at: 1,
        target: None,
    });
    store.commit(batch).await?;
    assert_eq!(store.moved_to().as_deref(), Some("https://new.example"));
    // A program without this mark finds a version that is later than its own.
    assert_eq!(host.count("ph_store_clock WHERE version>1000000"), 1);
    host.change(
        "UPDATE ph_store_clock SET version=1000001; DROP INDEX ph_store_operation; DROP TABLE ph_store_segments",
    );
    host.change(NO_PARTS);
    let store = EmbeddedStore::open(host.clone())?;
    assert_eq!(store.moved_to().as_deref(), Some("https://new.example"));
    let mut write = Commit::default();
    write.put("jobs", "a", json!(1));
    assert!(matches!(
        store.commit(write.clone()).await,
        Err(StoreError::Moved(_))
    ));
    let mut open = Commit::default();
    store.commit(open.reopen().clone()).await?;
    assert_eq!(store.moved_to(), None);
    store.commit(write).await.map(drop)
}

#[tokio::test]
async fn a_log_without_its_end_is_refused() -> Result<()> {
    let (host, store) = open().await;
    let mut batch = Commit::default();
    batch.append(common::append("doc", "main", "global", 0));
    store.commit(batch).await?;
    host.change("DELETE FROM ph_store_events");
    assert!(matches!(
        EmbeddedStore::open(host),
        Err(StoreError::Backend(_))
    ));
    Ok(())
}

#[tokio::test]
async fn a_failed_statement_undoes_the_commit() -> Result<()> {
    let (host, store) = open().await;
    host.change("CREATE TRIGGER fail BEFORE UPDATE ON ph_store_clock BEGIN SELECT RAISE(ABORT,'injected'); END");
    let mut batch = Commit::default();
    batch
        .put("job", "a", json!("x".repeat(2_500_000)))
        .append(common::append("A", "main", "global", 0))
        .purge("B");
    let error = store.commit(batch.clone()).await.unwrap_err();
    assert!(matches!(error, StoreError::Unwritten(_)));
    assert!(store.get("job", "a").await?.value.is_none());
    assert!(store.feed(0, 999).await?.is_empty());
    assert!(!store.is_purged("B").await?);
    assert_eq!(host.count("ph_store_parts"), 0);
    host.change("DROP TRIGGER fail");
    assert_eq!(store.commit(batch).await?.ordinals, [1]);
    Ok(())
}

/// No call waits for this database, so only the pauses of the store let
/// others go on.
#[tokio::test]
async fn a_crowd_of_writers_lets_others_go_on() -> Result<()> {
    let (_, store) = open().await;
    let (commits, reads) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let mut tasks = Vec::new();
    for task in 0..60 {
        let (store, commits) = (store.clone(), commits.clone());
        tasks.push(tokio::spawn(async move {
            for n in 0..10 {
                let mut batch = Commit::default();
                batch.put("crowd", format!("{task}"), json!(n));
                store.commit(batch).await.unwrap();
                commits.fetch_add(1, SeqCst);
            }
        }));
    }
    let reader = tokio::spawn({
        let (store, commits) = (store.clone(), commits.clone());
        async move {
            store.head().await.unwrap();
            commits.load(SeqCst)
        }
    });
    // Rows count too, so a crowd of readers does the same.
    assert!(reader.await.unwrap() < 300);
    for task in tasks {
        task.await.unwrap();
    }
    assert_eq!(commits.load(SeqCst), 600);

    let done = Arc::new(AtomicBool::new(false));
    let mut tasks = Vec::new();
    for _ in 0..60 {
        let (store, reads, done) = (store.clone(), reads.clone(), done.clone());
        tasks.push(tokio::spawn(async move {
            while !done.load(SeqCst) && reads.fetch_add(1, SeqCst) < 100_000 {
                store.scan("crowd", "", None, 100).await.unwrap();
            }
        }));
    }
    tokio::spawn(async move { done.store(true, SeqCst) })
        .await
        .unwrap();
    for task in tasks {
        task.await.unwrap();
    }
    assert!(reads.load(SeqCst) < 1000, "{reads:?} reads");
    Ok(())
}

/// A call that finds nothing is work too, and others need their turn.
#[tokio::test]
async fn calls_that_find_nothing_let_others_go_on() -> Result<()> {
    let (_, store) = open().await;
    let done = Arc::new(AtomicBool::new(false));
    let other = done.clone();
    tokio::spawn(async move { other.store(true, SeqCst) });
    let mut calls = 0;
    while !done.load(SeqCst) && calls < 10_000 {
        assert!(!store.is_purged("nobody").await?);
        calls += 1;
    }
    assert!(calls < 2000, "{calls} calls");
    Ok(())
}

/// A caller can stop to poll one call and wait for another one, for example in
/// a branch of `select!`.
#[tokio::test]
async fn a_call_that_nobody_polls_blocks_no_other() -> Result<()> {
    let (_, store) = open().await;
    let mut left = Vec::new();
    for n in 0..100 {
        let mut call = store.get("a", "b");
        // Those that come into a pause stay there.
        if futures::poll!(&mut call).is_pending() {
            left.push(call);
        }
        let mut batch = Commit::default();
        batch.put("a", "b", json!(n));
        let commit = store.commit(batch);
        let time = std::time::Duration::from_secs(10);
        tokio::time::timeout(time, commit).await.expect("a pause")?;
    }
    assert!(!left.is_empty());
    for call in left {
        call.await?;
    }
    Ok(())
}

/// Counters are numbers of JavaScript there.
#[tokio::test]
async fn a_counter_that_is_not_exact_is_refused() -> Result<()> {
    let (_, store) = open().await;
    let mut batch = Commit::default();
    batch.put("a", "b", Value::Null);
    store.commit(batch).await?;
    let mut image = store.export().await?;
    let (_, empty) = open().await;
    image.records[0].revision = 1 << 53;
    let refused = empty.restore(image.clone()).await;
    assert!(matches!(refused, Err(StoreError::Invalid(_))));
    image.records[0].revision -= 1;
    empty.restore(image).await
}

#[tokio::test]
async fn a_later_program_goes_on_with_an_import() -> Result<()> {
    let source = MemoryStore::default();
    let mut batch = Commit::default();
    for n in 0..1000 {
        batch
            .append(common::append("doc", "main", "global", n))
            .put("records", format!("{n:04}"), json!(n));
    }
    source.commit(batch).await?;
    let mut lines = Vec::new();
    let mut export = source.begin_export().await?;
    let head = loop {
        let page = export.next().await?;
        lines.extend(page.lines);
        if let Some(head) = page.head {
            break head;
        }
    };

    // A store with only the records of its start can become a copy.
    let (host, store) = open().await;
    let mut batch = Commit::default();
    batch
        .put("start", "key", json!(1))
        .put("start", "gone", json!(1));
    store.commit(batch).await?;
    assert!(
        store
            .give_up(&["other"])
            .await
            .is_err_and(|e| e.is_conflict())
    );
    assert_eq!(store.get("start", "key").await?.revision, 1);
    store.give_up(&["other", "start", "runtime.layout"]).await?;
    let refused = store.commit(Commit::default()).await;
    assert!(matches!(refused, Err(StoreError::Unfinished)));
    assert_eq!(store.import_note().await?, None);
    drop(store);

    let mut done = 0;
    for stop in [300, 1100, 2000] {
        assert!(matches!(
            EmbeddedStore::open(host.clone()),
            Err(StoreError::Unfinished)
        ));
        let store = EmbeddedStore::unfinished(host.clone());
        let mut import = match store.continue_import().await? {
            Some((import, note)) => {
                assert_eq!((note, done > 0), (json!(done), true));
                import
            }
            None => store.start_import().await?,
        };
        import
            .add_noted(lines[done..stop].to_vec(), json!(stop))
            .await?;
        assert_eq!(store.import_note().await?, Some(json!(stop)));
        // A page that fails changes neither the store nor the import.
        let wrong = lines[..1].to_vec();
        assert!(import.add_noted(wrong, json!("wrong")).await.is_err());
        assert_eq!(store.import_note().await?, Some(json!(stop)));
        if stop == 2000 {
            Box::new(import).finish(head).await?;
        }
        done = stop;
    }
    let store = EmbeddedStore::open(host.clone())?;
    assert_eq!(store.export().await?, source.export().await?);
    assert_eq!(store.import_note().await?, None);

    // An operation can never go, also without records.
    let refused = store.give_up(&["records"]).await;
    assert!(refused.is_err_and(|e| e.is_conflict()));
    Ok(())
}
