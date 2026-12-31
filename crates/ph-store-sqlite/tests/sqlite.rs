use crate::common;
use crate::groups::{self, Watched};
use crate::migration;
use crate::places;
use ph_store::{
    Append, Commit, Result, Store, StoreError, Stream, lookup_around, scan_around, sql::Backend,
};
use ph_store_sqlite::SqliteStore;
use serde_json::json;
use std::{path::PathBuf, sync::Arc, time::Duration};

fn scratch() -> tempfile::TempDir {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../target");
    std::fs::create_dir_all(&dir).unwrap();
    tempfile::tempdir_in(dir).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn file_contract_reopen_and_restore() -> Result<()> {
    let dir = scratch();
    let path = dir.path().join(if cfg!(windows) {
        "independent # ⚡.sqlite"
    } else {
        "independent #? ⚡.sqlite"
    });
    let a = Arc::new(SqliteStore::open(&path).await?);
    let b = Arc::new(SqliteStore::open(&path).await?);
    common::contract(a.clone(), b.clone()).await?;
    let snapshot = a.export().await?;
    a.close().await;
    b.close().await;
    let db = SqliteStore::open(&path).await?;
    assert_eq!(snapshot, db.export().await?);
    let restored = SqliteStore::memory().await?;
    restored.restore(snapshot.clone()).await?;
    assert_eq!(snapshot, restored.export().await?);
    db.close().await;
    restored.close().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_store_moves_in_parts() -> Result<()> {
    let dir = scratch();
    let store = SqliteStore::open(dir.path().join("a.sqlite")).await?;
    common::an_export_shows_one_moment(Arc::new(store.clone())).await?;
    store.close().await;
    let store = SqliteStore::open(dir.path().join("b.sqlite")).await?;
    common::an_import_is_complete_or_absent(&store).await?;
    store.close().await;
    Ok(())
}

async fn is_busy(pool: &sqlx::SqlitePool, mode: &str) -> sqlx::Result<bool> {
    let checkpoint = format!("PRAGMA wal_checkpoint({mode})");
    let busy = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(checkpoint));
    Ok(busy.fetch_one(pool).await? != 0)
}
/// SQLite does not wait for the checkpoint of another connection.
#[tokio::test]
async fn a_file_moves_after_another_checkpoint() -> Result<()> {
    let dir = scratch();
    let path = dir.path().join("a.sqlite");
    let store = SqliteStore::open(&path).await?;
    let other = SqliteStore::open(&path).await?;
    let mut reader = other.pool().begin().await?;
    let count = sqlx::query("SELECT COUNT(*) FROM ph_store_kv");
    count.fetch_one(&mut *reader).await?;
    let mut batch = Commit::default();
    batch.put("job", "a", json!(1));
    store.commit(batch).await?;
    // This one waits for the reader.
    let pool = other.pool().clone();
    let checkpoint = tokio::spawn(async move {
        while is_busy(&pool, "TRUNCATE").await? {}
        Ok::<_, sqlx::Error>(())
    });
    while !is_busy(store.pool(), "PASSIVE").await? {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // On a slow disk a checkpoint takes this long.
    let (moved, ended) = tokio::join!(store.close_for_move(), async {
        tokio::time::sleep(Duration::from_secs(1)).await;
        reader.rollback().await
    });
    ended?;
    moved?;
    checkpoint.await.unwrap()?;
    other.close().await;
    Ok(())
}

/// A commit goes to the `-wal` first. A second connection, also one of the same
/// store, can keep SQLite from moving it into the database file at the end.
#[tokio::test]
async fn a_file_that_moves_has_everything() -> Result<()> {
    let dir = scratch();
    let path = dir.path().join("a.sqlite");
    let store = SqliteStore::open(&path).await?;
    let other = SqliteStore::exported(&path).await?;
    let mut batch = Commit::default();
    batch.put("job", "a", json!(1));
    store.commit(batch).await?;
    store.close_for_move().await?;
    let moved = dir.path().join("b.sqlite");
    std::fs::copy(&path, &moved).unwrap();
    other.close().await;
    let store = SqliteStore::open(&moved).await?;
    assert_eq!(store.get("job", "a").await?.value, Some(json!(1)));

    // This one still reads what was there before the commit.
    let other = SqliteStore::exported(&moved).await?;
    let mut reader = other.pool().begin().await?;
    let count = sqlx::query("SELECT COUNT(*) FROM main.ph_store_kv");
    count.fetch_one(&mut *reader).await?;
    let mut batch = Commit::default();
    batch.put("job", "a", json!(2));
    store.commit(batch).await?;
    let mut all = vec![];
    for _ in 0..store.pool().options().get_max_connections() {
        let mut connection = store.pool().acquire().await?;
        let now = sqlx::query("PRAGMA busy_timeout=0");
        now.execute(&mut *connection).await?;
        all.push(connection);
    }
    drop(all);
    let error = store.close_for_move().await.unwrap_err().to_string();
    assert!(error.contains("another connection"), "{error}");
    reader.rollback().await?;
    other.close().await;
    let store = SqliteStore::open(&moved).await?;
    assert_eq!(store.get("job", "a").await?.value, Some(json!(2)));
    store.close().await;
    Ok(())
}

/// A Durable Object keeps long values in parts. The names are those of
/// `ph_store::embedded`.
#[tokio::test]
async fn the_file_of_an_object_is_read_and_not_changed() -> Result<()> {
    let dir = scratch();
    let path = dir.path().join("object.sqlite");
    let store = SqliteStore::open(&path).await?;
    let mut batch = Commit::default();
    let mut event = common::append("a", "main", "global", 0);
    event.payload = json!("one two three");
    batch
        .append(event)
        .put("records", "long", json!("four five"))
        .put("records", "gone", json!(1))
        .put("records", "short", json!("!1-2"));
    store.commit(batch).await?;
    let mut batch = Commit::default();
    batch.delete("records", "gone");
    store.commit(batch).await?;
    let image = store.export().await?;
    sqlx::raw_sql(
        "CREATE TABLE ph_worker_sockets(id TEXT);
         CREATE TABLE ph_store_parts(id INTEGER PRIMARY KEY, payload TEXT NOT NULL) STRICT;
         INSERT INTO ph_store_parts VALUES(8,'two'),(9,' three\"'),(7,'\"one '),
             (10,'\"four'),(11,' five\"');
         UPDATE ph_store_events SET payload='!7-9';
         UPDATE ph_store_kv SET payload='!10-11' WHERE entry_key='long';
         UPDATE ph_store_clock SET version=3",
    )
    .execute(store.pool())
    .await?;
    store.close().await;
    let bytes = std::fs::read(&path).unwrap();

    let object = SqliteStore::exported(&path).await?;
    assert_eq!(object.export().await?, image);
    object.close().await;
    assert_eq!(std::fs::read(&path).unwrap(), bytes);
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);

    // The last changes of a native server are not in the database file yet.
    let path = dir.path().join("native.sqlite");
    let native = SqliteStore::open(&path).await?;
    let mut batch = Commit::default();
    batch.put("job", "a", json!(1));
    for n in 0..600 {
        batch.append(common::append("purged", "main", "global", n));
    }
    native.commit(batch).await?;
    let mut batch = Commit::default();
    native.commit(batch.purge("purged").clone()).await?;
    let wal = dir.path().join("native.sqlite-wal");
    assert!(std::fs::metadata(wal).unwrap().len() > 0);
    let read = SqliteStore::exported(&path).await?;
    let image = read.export().await?;
    assert_eq!(image, native.export().await?);
    // The file still has rows of the purged document.
    assert!(native.purge_rest().await?);
    assert_eq!((image.events.len(), image.records.len()), (0, 1));
    read.close().await;
    native.close().await;
    let empty = dir.path().join("empty.sqlite");
    std::fs::write(&empty, b"").unwrap();
    assert!(SqliteStore::exported(&empty).await.is_err());
    Ok(())
}

/// Old operations of an object lie in a bucket, so its file has not all of them.
#[tokio::test]
async fn a_file_with_operations_elsewhere_is_refused() -> Result<()> {
    let dir = scratch();
    let path = dir.path().join("object.sqlite");
    let store = SqliteStore::open(&path).await?;
    let mut batch = Commit::default();
    batch.append(common::append("a", "main", "global", 0));
    store.commit(batch).await?;
    let add =
        "INSERT INTO ph_store_segments(name,document_id,branch,noted_at) VALUES('n','a','main',1)";
    sqlx::query(add).execute(store.pool()).await?;
    store.close().await;
    // The operations of a move that did not end are still in the database.
    let read = SqliteStore::exported(&path).await?;
    assert_eq!(read.export().await?.events.len(), 1);
    read.close().await;
    let store = SqliteStore::open(&path).await?;
    sqlx::query("UPDATE ph_store_segments SET first_ordinal=1,last_ordinal=1,contents='{}'")
        .execute(store.pool())
        .await?;
    store.close().await;
    for refused in [
        SqliteStore::exported(&path).await,
        SqliteStore::open(&path).await,
    ] {
        let error = refused.map(drop).expect_err("a refusal").to_string();
        assert!(error.contains("1 files of a bucket"), "{error}");
        assert!(error.contains("ph-rs backup --url"), "{error}");
    }
    Ok(())
}

#[tokio::test]
async fn rollback_uncommitted_metadata_and_events() -> Result<()> {
    let db = SqliteStore::memory().await?;
    sqlx::query("CREATE TRIGGER fail_commit BEFORE UPDATE ON ph_store_clock BEGIN SELECT RAISE(ABORT,'injected'); END")
        .execute(db.pool()).await?;
    let mut batch = Commit::default();
    batch
        .put("job", "a", json!(1))
        .append(common::append("A", "main", "global", 0))
        .purge("B");
    assert!(matches!(
        db.commit(batch.clone()).await,
        Err(StoreError::Unwritten(_))
    ));
    assert_eq!(db.head().await?, 0);
    assert!(db.get("job", "a").await?.value.is_none());
    assert!(db.feed(0, 999).await?.is_empty());
    assert!(!db.is_purged("B").await?);
    sqlx::query("DROP TRIGGER fail_commit")
        .execute(db.pool())
        .await?;
    assert_eq!(db.commit(batch).await?.ordinals, [1]);
    db.close().await;
    Ok(())
}

#[tokio::test]
async fn newer_schema_fails_closed() -> Result<()> {
    let dir = scratch();
    let path = dir.path().join("v2.sqlite");
    let db = SqliteStore::open(&path).await?;
    let later = i64::from(ph_store::LAYOUT) + 1;
    // The record tells which versions can use the store.
    sqlx::raw_sql("DELETE FROM ph_store_kv WHERE namespace='runtime.layout'")
        .execute(db.pool())
        .await?;
    sqlx::query("UPDATE ph_store_clock SET version=$1")
        .bind(later)
        .execute(db.pool())
        .await?;
    assert!(matches!(
        db.commit(Commit::default()).await,
        Err(StoreError::Schema(n)) if n == later
    ));
    assert!(matches!(db.export().await, Err(StoreError::Schema(n)) if n == later));
    db.close().await;
    assert!(matches!(
        SqliteStore::open(path).await,
        Err(StoreError::Schema(n)) if n == later
    ));
    Ok(())
}

#[tokio::test]
async fn truncated_event_log_fails_closed() -> Result<()> {
    let dir = scratch();
    let path = dir.path().join("truncated.sqlite");
    let db = SqliteStore::open(&path).await?;
    let mut write = Commit::default();
    write.append(common::append("a", "main", "global", 0));
    db.commit(write).await?;
    sqlx::query("DELETE FROM ph_store_events")
        .execute(db.pool())
        .await?;
    db.close().await;
    assert!(matches!(
        SqliteStore::open(&path).await,
        Err(StoreError::Backend(_))
    ));
    Ok(())
}

#[tokio::test]
async fn v1_store_upgrades_with_all_history_and_relocated_rows() -> Result<()> {
    let dir = scratch();
    let path = dir.path().join("before-index.sqlite");
    let db = SqliteStore::open(&path).await?;
    let mut write = Commit::default();
    let mut again = common::append("a", "main", "global", 1);
    again.operation_id = "op-0".into();
    write
        .append(common::append("a", "main", "global", 0))
        .append(again);
    db.commit(write).await?;
    let before = db.export().await?;
    sqlx::raw_sql(
        "DROP INDEX ph_store_operation; DROP TABLE ph_store_segments;
         UPDATE ph_store_clock SET version=1",
    )
    .execute(db.pool())
    .await?;
    db.close().await;
    let db = SqliteStore::open(path).await?;
    assert_eq!(db.export().await?, before);
    assert!(db.has_operations("a", "main", &["op-0".into()]).await?);
    let count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM sqlite_schema WHERE name='ph_store_operation' AND type='index'",
    )
    .fetch_one(db.pool())
    .await?;
    assert_eq!(count, 1);
    db.close().await;
    Ok(())
}

/// Each write of a record would change it, and no statement here reads it.
#[tokio::test]
async fn a_file_loses_the_index_of_the_live_keys() -> Result<()> {
    let dir = scratch();
    let path = dir.path().join("live-keys.sqlite");
    let indexes = async |db: &SqliteStore| -> Result<i64> {
        let found = "SELECT COUNT(*) FROM sqlite_schema WHERE name='ph_store_live_keys'";
        Ok(sqlx::query_scalar(found).fetch_one(db.pool()).await?)
    };
    let db = SqliteStore::open(&path).await?;
    assert_eq!(indexes(&db).await?, 0);
    let mut write = Commit::default();
    write.put("a", "live", json!(1)).put("a", "gone", json!(1));
    db.commit(write).await?;
    let mut write = Commit::default();
    write.delete("a", "gone");
    db.commit(write).await?;
    let before = db.export().await?;

    // The store as the version before this change left it.
    sqlx::raw_sql(
        "CREATE INDEX ph_store_live_keys ON ph_store_kv (namespace, entry_key)
         WHERE payload IS NOT NULL;
         DELETE FROM ph_store_kv WHERE namespace='runtime.layout';
         UPDATE ph_store_clock SET version=6",
    )
    .execute(db.pool())
    .await?;
    db.close().await;
    let db = SqliteStore::open(&path).await?;
    assert_eq!(indexes(&db).await?, 0);
    assert_eq!(db.export().await?, before);
    assert_eq!(db.scan("a", "", None, 10).await?.len(), 1);
    // That version can still use the store.
    let (_, layout) = ph_store::Layout::read(&db).await?;
    assert_eq!(layout.map(|layout| layout.reads), Some(6));
    let earlier = migration::Earlier(db.clone());
    ph_store::sql::migrate(&earlier).await?;
    migration::used_by_both(&earlier, &db).await?;
    ph_store::sql::migrate(&db).await?;
    db.close().await;
    Ok(())
}

#[tokio::test]
async fn failed_upgrade_rolls_back_ddl_and_version() -> Result<()> {
    let db = SqliteStore::memory().await?;
    let attempt = ph_store::sql::migrate(&migration::BrokenUpgrade(&db)).await;
    assert!(matches!(attempt, Err(StoreError::Backend(_))));
    let probes: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM sqlite_schema WHERE name='ph_upgrade_probe'")
            .fetch_one(db.pool())
            .await?;
    assert_eq!(probes, 0);
    ph_store::sql::migrate(&db).await?;
    assert_eq!(db.head().await?, 0);
    db.close().await;
    Ok(())
}

#[tokio::test]
async fn the_schema_of_an_earlier_version_is_read_and_kept() -> Result<()> {
    let folder = tempfile::tempdir().unwrap();
    let path = folder.path().join("store.sqlite3");
    let db = SqliteStore::open(&path).await?;
    let names: Vec<_> = SqliteStore::MIGRATIONS.iter().map(|m| m.name).collect();
    let newest = names.len() as i64;
    let found = SqliteStore::schema(&path).await?;
    assert_eq!((found.version, found.pending), (newest, vec![]));
    sqlx::query("UPDATE ph_store_clock SET version=2")
        .execute(db.pool())
        .await?;
    db.close().await;
    for _ in 0..2 {
        let found = SqliteStore::schema(&path).await?;
        assert_eq!((found.version, &found.pending[..]), (2, &names[2..]));
    }
    Ok(())
}

/// SQLite tells nobody that it has nothing of a commit whose end failed, so
/// this is unknown.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn commits_that_wait_share_a_flush() -> anyhow::Result<()> {
    let dir = scratch();
    let path = dir.path().join("groups.sqlite");
    let a = SqliteStore::open(&path).await?;
    let b = SqliteStore::open(&path).await?;
    let faults = groups::Faults {
        refuses: "CREATE TRIGGER refuses BEFORE INSERT ON ph_store_kv
            WHEN NEW.entry_key='refused' BEGIN SELECT RAISE(ABORT,'injected'); END",
        breaks: "CREATE TABLE parents (id INTEGER PRIMARY KEY);
            CREATE TABLE children (id INTEGER REFERENCES parents DEFERRABLE INITIALLY DEFERRED);
            CREATE TRIGGER breaks AFTER INSERT ON ph_store_kv
            WHEN NEW.entry_key='broken' BEGIN INSERT INTO children VALUES(1); END",
        known: false,
        ends: "CREATE TRIGGER ends BEFORE INSERT ON ph_store_kv
            WHEN NEW.entry_key='ends' BEGIN SELECT RAISE(ROLLBACK,'the disk is full'); END",
        cause: "the disk is full",
    };
    groups::contract(Watched::new(a), Watched::new(b), faults).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn random_commits_give_the_same_in_a_group() -> anyhow::Result<()> {
    let dir = scratch();
    let alone = SqliteStore::open(dir.path().join("alone.sqlite")).await?;
    let grouped = SqliteStore::open(dir.path().join("grouped.sqlite")).await?;
    groups::random(Watched::new(alone), Watched::new(grouped)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 16)]
async fn the_reads_of_a_caller_leave_room_for_edits_and_leases() -> anyhow::Result<()> {
    let dir = scratch();
    let store = SqliteStore::open(dir.path().join("a.sqlite")).await?;
    places::many_reads_of_a_caller_leave_room(Arc::new(store.clone())).await?;
    store.close().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn all_kinds_of_work_end_with_many_connections_and_with_one() -> anyhow::Result<()> {
    let dir = scratch();
    let many = SqliteStore::open(dir.path().join("a.sqlite")).await?;
    let one = SqliteStore::memory().await?;
    let work = |store: &SqliteStore| places::everybody_gets_a_place(Arc::new(store.clone()));
    tokio::try_join!(work(&many), work(&one))?;
    many.close().await;
    one.close().await;
    Ok(())
}

/// The store works, and nobody waits for a record that no later read can have.
#[tokio::test]
async fn a_damaged_record_has_a_name_and_hides_no_other() -> Result<()> {
    let store = SqliteStore::memory().await?;
    // The text of a document name in a storage key is Base64.
    let head = |n: usize| ["main:YQ", "main:Yg", "main:Yw", "main:ZA"][n];
    let mut batch = Commit::default();
    for n in 0..4 {
        batch.put("reactor.head", head(n), json!({"n": n}));
    }
    let stream = Stream {
        document_id: "a".into(),
        branch: "main".into(),
        scope: "global".into(),
    };
    batch.append(Append {
        stream,
        index: 0,
        operation_id: "first".into(),
        payload: json!({}),
        source_peer: None,
    });
    store.commit(batch).await?;
    for cut in [
        "UPDATE ph_store_kv SET payload='{\"n\":' WHERE entry_key IN ('main:Yg','main:ZA')",
        "UPDATE ph_store_events SET payload=''",
    ] {
        sqlx::query(cut).execute(store.pool()).await.unwrap();
    }

    let error = store.get("reactor.head", head(1)).await.unwrap_err();
    assert!(!error.is_temporary() && !error.is_conflict());
    let text = error.to_string();
    assert!(
        text.contains("reactor.head") && text.contains("document b"),
        "{text}"
    );
    let StoreError::Damaged(damage) = error else {
        panic!("{error}")
    };
    assert_eq!((&*damage.key, damage.revision), (head(1), 1));
    // The key can be a secret, and then only the namespace is in the text.
    let secret = ph_store::Damage::new("identity.credentials", "secret", 1);
    assert!(!format!("{secret} {secret:?}").contains("secret"));

    for size in [1, 2, 3, 10] {
        let (mut sound, mut damaged, mut after) = (vec![], vec![], None);
        loop {
            let page = scan_around(&store, "reactor.head", "", after.as_deref(), size).await?;
            sound.extend(page.entries.into_iter().map(|row| row.key));
            damaged.extend(page.damaged.into_iter().map(|row| row.key));
            after = page.next;
            if after.is_none() {
                break;
            }
        }
        assert_eq!(sound, [head(0), head(2)], "{size}");
        assert_eq!(damaged, [head(1), head(3)], "{size}");
    }
    let keys = [head(3), head(2), head(1)];
    let (sound, damaged) = lookup_around(&store, "reactor.head", &keys).await?;
    assert_eq!((sound.len(), damaged.len()), (1, 2));

    let error = store.feed(0, 10).await.unwrap_err();
    let StoreError::Damaged(damage) = error else {
        panic!("{error}")
    };
    assert_eq!(damage.document().as_deref(), Some("a"));
    assert_eq!(damage.position(), Some(1));
    // A copy must not lack something without a word.
    assert!(matches!(store.export().await, Err(StoreError::Damaged(_))));

    // Its revision is enough to write it again.
    let mut batch = Commit::default();
    batch
        .guard("reactor.head", head(1), 1)
        .put("reactor.head", head(1), json!({}));
    store.commit(batch).await?;
    assert_eq!(store.get("reactor.head", head(1)).await?.revision, 2);
    store.close().await;
    Ok(())
}

/// The load test looks at the memory of the unused connections, because they
/// need up to a minute to close.
#[tokio::test]
async fn the_idle_timeout_of_the_pool_is_half_a_minute() -> Result<()> {
    let dir = scratch();
    let store = SqliteStore::open(dir.path().join("a.sqlite")).await?;
    let options = store.pool().options();
    assert_eq!(options.get_idle_timeout(), Some(Duration::from_secs(30)));
    assert_eq!(options.get_min_connections(), 0);
    store.close().await;
    Ok(())
}

/// What the pool does with all of its connections after a rest.
async fn close_unused(store: &SqliteStore) -> sqlx::Result<()> {
    while store.pool().size() > 0 {
        store.pool().acquire().await?.close().await?;
    }
    Ok(())
}

/// Without its last connection, SQLite moves all changes into the database file
/// and deletes the others. The next edit then writes much more.
#[tokio::test]
async fn an_idle_store_keeps_its_files_open() -> anyhow::Result<()> {
    let dir = scratch();
    let wal = dir.path().join("a.sqlite-wal");
    let store = SqliteStore::open(dir.path().join("a.sqlite")).await?;
    let before = std::fs::metadata(&wal)?.len();
    assert!(before > 0);
    close_unused(&store).await?;
    assert_eq!(std::fs::metadata(&wal)?.len(), before);
    assert_eq!(store.head().await?, 0);
    store.close().await;
    assert!(!wal.exists());
    Ok(())
}

/// So a read that needs one more connection also works on a full disk.
#[tokio::test]
async fn a_new_connection_writes_nothing() -> anyhow::Result<()> {
    let dir = scratch();
    let path = dir.path().join("a.sqlite");
    for _ in ["a new file", "a known file"] {
        let store = SqliteStore::open(&path).await?;
        sqlx::query("PRAGMA wal_checkpoint(TRUNCATE)")
            .execute(store.pool())
            .await?;
        let mut open = Vec::new();
        for _ in 0..4 {
            let mut connection = store.pool().acquire().await?;
            let mode: i64 = sqlx::query_scalar("PRAGMA auto_vacuum")
                .fetch_one(&mut *connection)
                .await?;
            assert_eq!(mode, 2);
            open.push(connection);
        }
        assert_eq!(std::fs::metadata(dir.path().join("a.sqlite-wal"))?.len(), 0);
        drop(open);
        store.close().await;
    }
    Ok(())
}
