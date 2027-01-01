use crate::common;
use crate::groups::{self, Watched};
use crate::migration;
use crate::places;

use crate::pooler;
use crate::support;
use ph_store::{Commit, Result, Store, StoreError, sql::Backend};
use ph_store_pg::PgStore;
use ph_store_sqlite::SqliteStore;
use serde_json::json;
use std::{sync::Arc, time::Duration};
use support::Cluster;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs initdb and pg_ctl on PATH, creates a private cluster"]
async fn the_store_moves_in_parts() -> Result<()> {
    let cluster = Cluster::start();
    let store = PgStore::connect(&cluster.url()).await?;
    common::an_import_is_complete_or_absent(&store).await?;
    let store = Arc::new(store);
    common::an_export_shows_one_moment(store.clone()).await?;

    // Somebody takes the pages slower than the database allows a transaction.
    sqlx::query("ALTER DATABASE postgres SET idle_in_transaction_session_timeout='100ms'")
        .execute(store.pool())
        .await?;
    let slow = PgStore::connect(&cluster.url()).await?;
    let mut export = slow.begin_export().await?;
    while export.next().await?.head.is_none() {
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs initdb and pg_ctl on PATH, creates a private cluster"]
async fn postgres_contract() -> Result<()> {
    let cluster = Cluster::start();
    let url = cluster.url();
    let (a, b) = tokio::try_join!(PgStore::connect(&url), PgStore::connect(&url))?;
    let a = Arc::new(a);
    let b = Arc::new(b);
    let listeners: String = sqlx::query_scalar("SHOW listen_addresses")
        .fetch_one(a.pool())
        .await?;
    // No other computer reaches the cluster. On Unix no other account does.
    let expected = if cfg!(windows) { "127.0.0.1" } else { "" };
    assert_eq!(listeners, expected);
    common::contract(a.clone(), b.clone()).await?;
    let snapshot = a.export().await?;
    let mut blocker = b.pool().begin().await?;
    sqlx::query("LOCK TABLE ph_store_kv IN ACCESS SHARE MODE")
        .execute(&mut *blocker)
        .await?;
    assert_eq!(a.reclaim(2000).await?, ph_store::Reclaim::Busy);
    blocker.rollback().await?;
    let full = "DO $$ BEGIN RAISE 'no space left' USING ERRCODE = '53100'; END $$";
    let full = sqlx::raw_sql(full).execute(a.pool()).await.unwrap_err();
    assert!(StoreError::from(full).is_full());
    // Explicitly check a connection out first, since compaction never queues.
    drop(a.pool().acquire().await?);
    tokio::task::yield_now().await;
    assert!(matches!(
        a.reclaim(3000).await?,
        ph_store::Reclaim::Done { .. }
    ));
    assert_eq!(a.export().await?, snapshot);

    // Failure after inserting KV rows, appending events and applying a fence
    // must roll back every write, including the assigned ordinal.
    sqlx::query("ALTER TABLE ph_store_clock ADD CONSTRAINT inject_failure CHECK(head=0) NOT VALID")
        .execute(a.pool())
        .await?;
    let mut change = Commit::default();
    change
        .put("x", "y", json!(1))
        .append(common::append("new", "main", "global", 0))
        .purge("two");
    assert!(matches!(
        a.commit(change.clone()).await,
        Err(StoreError::Unwritten(_))
    ));
    assert_eq!(snapshot, b.export().await?);
    sqlx::query("ALTER TABLE ph_store_clock DROP CONSTRAINT inject_failure")
        .execute(a.pool())
        .await?;
    assert_eq!(a.commit(change).await?.ordinals, [snapshot.head + 1]);
    assert!(b.is_purged("two").await?);
    let snapshot = b.export().await?;

    let local = SqliteStore::memory().await?;
    local.restore(snapshot.clone()).await?;
    assert_eq!(snapshot, local.export().await?);

    let mut unfinished = a.pool().begin().await?;
    for statement in [
        "UPDATE ph_store_clock SET head=0",
        "DELETE FROM ph_store_events",
        "DELETE FROM ph_store_kv",
        "DELETE FROM ph_store_purges",
    ] {
        sqlx::query(statement).execute(&mut *unfinished).await?;
    }
    assert_eq!(snapshot, b.export().await?);
    cluster.crash_and_restart();
    drop(unfinished);
    a.close().await;
    b.close().await;
    let database = PgStore::connect(&url).await?;
    assert_eq!(snapshot, database.export().await?);
    let attempt = ph_store::sql::migrate(&migration::BrokenUpgrade(&database)).await;
    assert!(matches!(attempt, Err(StoreError::Backend(_))));
    let rollback: bool = sqlx::query_scalar("SELECT to_regclass('ph_upgrade_probe') IS NULL")
        .fetch_one(database.pool())
        .await?;
    assert!(rollback);
    ph_store::sql::migrate(&database).await?;
    assert_eq!(snapshot, database.export().await?);
    sqlx::query("CREATE DATABASE ph_store_copy")
        .execute(database.pool())
        .await?;
    let copy = PgStore::connect(&url.replace("/postgres?", "/ph_store_copy?")).await?;
    copy.restore(local.export().await?).await?;
    assert_eq!(snapshot, copy.export().await?);
    let earlier = migration::Earlier(copy.clone());
    ph_store::sql::migrate(&earlier).await?;
    migration::used_by_both(&earlier, &copy).await?;
    ph_store::sql::migrate(&copy).await?;
    let later = i64::from(ph_store::LAYOUT) + 1;
    sqlx::raw_sql("DELETE FROM ph_store_kv WHERE namespace='runtime.layout'")
        .execute(database.pool())
        .await?;
    sqlx::query("UPDATE ph_store_clock SET version=$1")
        .bind(later)
        .execute(database.pool())
        .await?;
    assert!(matches!(
        database.commit(Commit::default()).await,
        Err(StoreError::Schema(n)) if n == later
    ));
    assert!(matches!(
        database.export().await,
        Err(StoreError::Schema(n)) if n == later
    ));
    assert!(matches!(
        PgStore::connect(&url).await,
        Err(StoreError::Schema(n)) if n == later
    ));
    copy.close().await;
    local.close().await;
    database.close().await;
    drop(cluster);
    Ok(())
}

/// `ph-reactor` checks what this store answers after it was compacted. Here
/// both databases must become smaller and end with the same records.
/// Each transaction can get another connection of the server there.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs initdb and pg_ctl on PATH, creates a private cluster"]
async fn a_transaction_pooler_between_the_store_and_the_server_changes_nothing()
-> anyhow::Result<()> {
    let cluster = Cluster::start();
    let pooler = pooler::Pooler::start(&cluster).await;
    let limits = || ph_store_pg::PoolLimits {
        max_connections: 4,
        acquire_timeout: std::time::Duration::from_secs(20),
    };
    let source = ph_store_pg::Source::parse(pooler.url())?;
    assert!(!source.is_typescript(limits()).await?);
    let a = Arc::new(source.open(limits()).await?);
    let b = Arc::new(source.open(limits()).await?);
    common::contract(a.clone(), b.clone()).await?;
    // It needs a connection of its own for a longer time.
    let reclaimed = a.reclaim(2000).await?;
    assert!(matches!(reclaimed, ph_store::Reclaim::Unsupported(_)));
    a.close().await;
    b.close().await;
    Ok(())
}

/// The driver checks a connection when it goes back into the pool, and nobody
/// waits for that.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs initdb and pg_ctl on PATH, creates a private cluster"]
async fn a_read_sends_no_message_of_its_own_to_check_the_connection() -> anyhow::Result<()> {
    let cluster = Cluster::start();
    let pooler = pooler::Pooler::start(&cluster).await;
    let limits = ph_store_pg::PoolLimits {
        max_connections: 1,
        ..Default::default()
    };
    let store = ph_store_pg::Source::parse(pooler.url())?
        .open(limits)
        .await?;
    let returned = async || {
        while store.pool().num_idle() == 0 {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    };
    returned().await;
    let before = pooler.checks();
    for _ in 0..2 {
        store.get("test", "value").await?;
        returned().await;
    }
    assert_eq!(pooler.checks() - before, 2);

    // An edit asks for the lock with its second request. The answers after
    // that hold up every other server.
    let lease = store.acquire_lease("writer", "me", 60_000).await?;
    let mut edit = Commit::default();
    edit.fence(&lease)
        .put("view", "a", json!(1))
        .put("head", "a", json!(1))
        .forget("job", "a")
        .append(common::append("a", "main", "global", 0));
    let before = pooler.requests();
    store.commit(edit).await?;
    assert_eq!(pooler.requests() - before, 2 + 4);
    Ok(())
}

/// The database can be on another computer, and all other servers wait for the
/// lock until it has answered everything.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs initdb and pg_ctl on PATH, creates a private cluster"]
async fn a_group_asks_the_database_a_few_times_and_not_for_each_commit() -> anyhow::Result<()> {
    let cluster = Cluster::start();
    let pooler = pooler::Pooler::start(&cluster).await;
    let store = ph_store_pg::Source::parse(pooler.url())?;
    let store = Watched::new(store.open(Default::default()).await?);
    let lease = store.acquire_lease("writer", "me", 60_000).await?;
    let edits = (0..40).map(|n| {
        let mut edit = Commit::default();
        edit.fence(&lease)
            .guard("head", n.to_string(), 0)
            .put("head", n.to_string(), json!(n))
            .append(common::append(&n.to_string(), "main", "global", 0));
        edit
    });
    let edits: Vec<_> = edits.collect();
    let (before, count) = (pooler.requests(), edits.len());
    let commits = groups::queued(&store, edits, groups::Flush::Go).await;
    for answer in futures::future::join_all(commits).await {
        answer?;
    }
    // Alone, each needs four and a savepoint. A fast computer needs about 15 for
    // all of them, and a slow one more, because it makes more groups.
    let asked = pooler.requests() - before;
    assert!(asked < 4 * count, "{asked}");
    Ok(())
}

/// The commits of a group share one read and one write.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs initdb and pg_ctl on PATH, creates a private cluster"]
async fn random_commits_give_the_same_in_a_group() -> anyhow::Result<()> {
    let (alone, grouped) = (Cluster::start(), Cluster::start());
    let alone = PgStore::connect(&alone.url()).await?;
    let grouped = PgStore::connect(&grouped.url()).await?;
    groups::random(Watched::new(alone), Watched::new(grouped)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs initdb and pg_ctl on PATH, creates a private cluster"]
async fn a_connection_knows_the_statement_for_any_number_of_rows() -> anyhow::Result<()> {
    let cluster = Cluster::start();
    let limits = ph_store_pg::PoolLimits {
        max_connections: 1,
        ..Default::default()
    };
    let source = ph_store_pg::Source::parse(&cluster.url())?;
    let store = source.open(limits).await?;
    let texts = [r#"{"a", \"b\\", NULL}"#, "", "NULL", r"\", "速度⚡\n'"];
    let name = |n: usize, text: &str| format!("{text}{n}");
    let count = "SELECT COUNT(*) FROM pg_prepared_statements WHERE statement LIKE 'WITH part%'";
    let mut known: Vec<i64> = vec![];
    for rows in 1..=texts.len() {
        let mut batch = Commit::default();
        for (n, text) in texts.iter().take(rows).enumerate() {
            batch.put("texts", name(n, text), json!({"text": text}));
            batch.forget("other", name(n, text));
            let document = format!("{rows}{}", name(n, text));
            batch.append(common::append(&document, "main", "global", 0));
        }
        store.commit(batch).await?;
        known.push(sqlx::query_scalar(count).fetch_one(store.pool()).await?);
    }
    for (n, text) in texts.iter().enumerate() {
        let found = store.get("texts", &name(n, text)).await?;
        assert_eq!(found.value, Some(json!({"text": text})));
    }
    let events = store.feed(0, 100).await?;
    assert_eq!(events.len(), 15);
    for (event, (n, text)) in events[10..].iter().zip(texts.iter().enumerate()) {
        assert_eq!(event.stream.document_id, format!("5{}", name(n, text)));
        assert_eq!(event.payload["nul"], "\0");
    }
    assert!(
        known[0] > 0 && known.iter().all(|n| *n == known[0]),
        "{known:?}"
    );
    Ok(())
}

/// The database learns the size of a table only some time after it grew. A plan
/// that reads all of it was cheap for a new store, also one over an index.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs initdb and pg_ctl on PATH, creates a private cluster"]
async fn a_commit_of_a_connection_that_saw_a_tiny_store_reads_only_its_rows() -> anyhow::Result<()>
{
    const ROWS: i64 = 20_000;
    let cluster = Cluster::start();
    let pooler = pooler::Pooler::start(&cluster).await;
    let limits = ph_store_pg::PoolLimits {
        max_connections: 1,
        ..Default::default()
    };
    let store = ph_store_pg::Source::parse(&cluster.url())?;
    let store = store.open(limits).await?;
    let pooled = ph_store_pg::Source::parse(pooler.url())?;
    let pooled = pooled.open(limits).await?;
    let stores = [("direct", &store), ("pooled", &pooled)];
    let work = async |store: &PgStore, document: &str, n: u64| -> anyhow::Result<()> {
        let mut edit = Commit::default();
        for part in ["view", "head", "card"] {
            edit.put(part, format!("{document}{n}"), json!(n));
        }
        edit.forget("job", format!("{document}{n}"))
            .append(common::append(document, "main", "global", n));
        store.commit(edit).await?;
        let gone = format!("gone-{document}-{n}");
        let mut new = Commit::default();
        new.append(common::append(&gone, "main", "global", 0));
        store.commit(new).await?;
        let mut purge = Commit::default();
        store.commit(purge.purge(gone).clone()).await?;
        Ok(())
    };
    let sql = async |text: &'static str| sqlx::raw_sql(text).execute(store.pool()).await;
    let tables = "relname IN ('ph_store_kv','ph_store_events','ph_store_purges')";
    let read = async || -> anyhow::Result<i64> {
        // The numbers of a connection arrive at its end or after a while.
        for (_, store) in stores {
            let mut own = store.pool().acquire().await?;
            let mut tx = sqlx::Connection::begin(&mut *own).await?;
            sqlx::raw_sql("SELECT pg_stat_force_next_flush()")
                .execute(&mut *tx)
                .await?;
            tx.commit().await?;
        }
        let rows = format!(
            "SELECT (SUM(seq_tup_read) + (SELECT SUM(idx_tup_read)
             FROM pg_stat_user_indexes WHERE {tables}))::bigint
             FROM pg_stat_user_tables WHERE {tables}"
        );
        let rows = sqlx::query_scalar(sqlx::AssertSqlSafe(rows));
        Ok(rows.fetch_one(store.pool()).await?)
    };
    for table in ["kv", "events", "purges"] {
        let text = format!("ALTER TABLE ph_store_{table} SET (autovacuum_enabled=off)");
        sqlx::raw_sql(sqlx::AssertSqlSafe(text))
            .execute(store.pool())
            .await?;
    }
    // Without statistics, and with those of tables that had one row.
    let one_row = "UPDATE pg_class SET reltuples=1, relpages=GREATEST(1,
         pg_relation_size(oid)/8192) WHERE relname LIKE 'ph_store_%'";
    for (at, statistics) in ["SELECT 1", one_row].into_iter().enumerate() {
        sql("DELETE FROM ph_store_kv WHERE namespace='other';
             DELETE FROM ph_store_purges WHERE document_id LIKE 'other%'")
        .await?;
        sql(statistics).await?;
        let first = at as u64 * 16;
        for (document, store) in stores {
            for n in first..first + 8 {
                work(store, document, n).await?;
            }
        }
        sql(
            "INSERT INTO ph_store_kv(namespace,entry_key,revision,payload)
             SELECT 'other', md5(n::text), 1, '1' FROM generate_series(1,20000) n;
             INSERT INTO ph_store_purges SELECT 'other' || n FROM generate_series(1,20000) n",
        )
        .await?;
        for (document, store) in stores {
            let before = read().await?;
            for n in first + 8..first + 16 {
                work(store, document, n).await?;
            }
            let rows = read().await? - before;
            assert!(rows < ROWS / 20, "{document}, {statistics}: {rows} rows");
        }
    }
    let planned = "SELECT SUM(custom_plans)::bigint, SUM(generic_plans)::bigint
         FROM pg_prepared_statements WHERE statement LIKE 'WITH%'";
    let planned: (i64, i64) = sqlx::query_as(planned).fetch_one(store.pool()).await?;
    assert!(planned.0 == 0 && planned.1 > 100, "{planned:?}");
    Ok(())
}

/// Each question costs the way over the network, and PostgreSQL may not read
/// the rest of a large folder for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs initdb and pg_ctl on PATH, creates a private cluster"]
async fn several_places_are_one_question_that_reads_only_their_rows() -> anyhow::Result<()> {
    let cluster = Cluster::start();
    let pooler = pooler::Pooler::start(&cluster).await;
    let limits = ph_store_pg::PoolLimits {
        max_connections: 1,
        ..Default::default()
    };
    let direct = ph_store_pg::Source::parse(&cluster.url())?;
    let direct = direct.open(limits).await?;
    let pooled = ph_store_pg::Source::parse(pooler.url())?;
    let pooled = pooled.open(limits).await?;
    let sql = async |text: &'static str| sqlx::raw_sql(text).execute(direct.pool()).await;
    sql("ALTER TABLE ph_store_kv SET (autovacuum_enabled=off);
         INSERT INTO ph_store_kv(namespace,entry_key,revision,payload)
         SELECT 'order', kind || lpad(n::text, 6, '0'), 1, '1'
         FROM generate_series(1,2000) n, unnest(ARRAY['file:','folder:']) kind;
         INSERT INTO ph_store_kv(namespace,entry_key,revision,payload)
         SELECT 'name', 'n' || lpad(n::text, 6, '0') || ':1', 1, '1'
         FROM generate_series(1,300) n;
         INSERT INTO ph_store_kv(namespace,entry_key,revision,payload)
         SELECT 'name', name || lpad(n::text, 6, '0'), 1, '1'
         FROM (VALUES ('popular:',900),('too-popular:',1500)) names(name,many),
         generate_series(1,many) n")
    .await?;
    let scan = |prefix, after| ph_store::Scan {
        namespace: "order",
        prefix,
        after,
    };
    let first = [scan("file:", None), scan("folder:", None)];
    let late = [
        scan("file:", Some("file:001000")),
        scan("folder:", Some("folder:001000")),
    ];
    let name = |name: &str| ph_store::Keys {
        namespace: "name",
        start: format!("{name}:"),
        end: format!("{name};"),
    };
    let names: Vec<_> = (0..50).map(|n| name(&format!("n{:06}", n * 6))).collect();
    let popular: Vec<_> = names.iter().cloned().chain([name("popular")]).collect();
    let too_popular: Vec<_> = names.iter().cloned().chain([name("too-popular")]).collect();

    // With a pooler, each question also has a begin and an end. The end goes out
    // when the connection returns.
    let requests = async || {
        while pooled.pool().num_idle() == 0 {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        pooler.requests()
    };
    let asked = async |ranges: &[ph_store::Keys<'_>]| -> anyhow::Result<(usize, usize)> {
        let (before, mut rows) = (requests().await, 0);
        pooled.visit_short(ranges, &mut |_, _| rows += 1).await?;
        Ok((requests().await - before, rows))
    };
    let before = requests().await;
    pooled.get("name", "missing").await?;
    let one = requests().await - before;
    // No range has an entry 0, and 49 of the names are here.
    assert_eq!(asked(&names).await?, (one, 49));
    assert_eq!(asked(&popular).await?, (one, 949));
    // Too much for one answer. It is complete all the same.
    let (questions, rows) = asked(&too_popular).await?;
    assert!(questions > one && rows == 1549, "{questions}, {rows}");
    for scans in [&first, &late] {
        let before = requests().await;
        let found = pooled.scans(scans, 51).await?;
        assert_eq!(requests().await - before, one);
        assert!(found.iter().all(|page| page.len() == 51));
    }

    let read = async |store: &PgStore| -> anyhow::Result<i64> {
        // The numbers of a connection arrive at its end or after a while.
        let mut own = store.pool().acquire().await?;
        let mut tx = sqlx::Connection::begin(&mut *own).await?;
        sqlx::raw_sql("SELECT pg_stat_force_next_flush()")
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        drop(own);
        let rows = "SELECT (seq_tup_read + (SELECT SUM(idx_tup_read)
             FROM pg_stat_user_indexes WHERE relname='ph_store_kv'))::bigint
             FROM pg_stat_user_tables WHERE relname='ph_store_kv'";
        Ok(sqlx::query_scalar(rows).fetch_one(direct.pool()).await?)
    };
    // PostgreSQL uses one plan for all values after some calls.
    const CALLS: i64 = 12;
    // A small estimate makes PostgreSQL read all of a folder and sort it.
    let many = "INSERT INTO ph_store_kv(namespace,entry_key,revision,payload)
         SELECT 'order', kind || lpad(n::text, 6, '0'), 1, '1'
         FROM generate_series(2001,20000) n, unnest(ARRAY['file:','folder:']) kind";
    for statistics in [
        "SELECT 1",
        "ANALYZE ph_store_kv",
        many,
        "ANALYZE ph_store_kv",
    ] {
        sql(statistics).await?;
        for (way, store) in [("direct", &direct), ("pooled", &pooled)] {
            for scans in [&first, &late] {
                let before = read(store).await?;
                for _ in 0..CALLS {
                    store.scans(scans, 51).await?;
                }
                let rows = (read(store).await? - before) / CALLS;
                assert!(
                    rows <= 110,
                    "{way}, {statistics}: {rows} rows of two places"
                );
            }
            let before = read(store).await?;
            for _ in 0..CALLS {
                store.visit_short(&names, &mut |_, _| {}).await?;
            }
            let rows = (read(store).await? - before) / CALLS;
            assert!(rows <= 110, "{way}, {statistics}: {rows} rows of 50 names");
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs initdb and pg_ctl on PATH, creates a private cluster"]
async fn a_request_goes_on_when_every_connection_of_the_pool_ended() -> anyhow::Result<()> {
    let cluster = Cluster::start();
    let pooler = pooler::Pooler::start(&cluster).await;
    let source = ph_store_pg::Source::parse(pooler.url())?;
    let pooled = source.open(ph_store_pg::PoolLimits::default()).await?;
    for store in [PgStore::connect(&cluster.url()).await?, pooled] {
        let end_all = async || -> anyhow::Result<()> {
            // Several at once, so that the pool has several. It drops those
            // that ended before.
            loop {
                let mut held = vec![];
                for _ in 0..4 {
                    held.push(store.pool().acquire().await?);
                }
                drop(held);
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                if store.pool().num_idle() >= 4 {
                    break;
                }
            }
            cluster.sql(
                "postgres",
                "SELECT pg_terminate_backend(pid, 60000) FROM pg_stat_activity
                 WHERE pid <> pg_backend_pid() AND backend_type = 'client backend'",
            );
            Ok(())
        };
        let mut batch = Commit::default();
        batch.put("test", "value", json!(1));
        end_all().await?;
        let revision = store.commit(batch).await?.revisions[0];
        end_all().await?;
        assert_eq!(store.get("test", "value").await?.revision, revision);
        end_all().await?;
        let mut rows = 0;
        let range = ph_store::Keys {
            namespace: "test",
            start: "a".into(),
            end: "z".into(),
        };
        store.visit(&[range], &mut |_, _| rows += 1).await?;
        assert_eq!(rows, 1);
    }
    Ok(())
}

/// Another program holds the lock of all commits for a while.
#[tokio::test]
#[ignore = "needs initdb and pg_ctl on PATH, creates a private cluster"]
async fn a_commit_that_waits_long_leaves_most_connections_free() -> anyhow::Result<()> {
    use std::time::Duration;
    let cluster = Cluster::start();
    let store = PgStore::connect(&cluster.url()).await?;
    let mut other = store.pool().begin().await?;
    sqlx::query("UPDATE ph_store_clock SET head=head")
        .execute(&mut *other)
        .await?;
    let mut batch = Commit::default();
    batch.put("test", "waits", json!(1));
    let commit = tokio::spawn({
        let store = store.clone();
        async move { store.commit(batch).await }
    });
    // The second writer starts after 4 seconds, and the third one after 12.
    tokio::time::sleep(Duration::from_secs(10)).await;
    let writers: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pg_stat_activity
         WHERE wait_event_type='Lock' AND query LIKE 'SELECT%ph_store_clock%FOR UPDATE'",
    )
    .fetch_one(&mut *other)
    .await?;
    assert_eq!(writers, 2);
    other.rollback().await?;
    commit.await??;
    assert_eq!(store.get("test", "waits").await?.revision, 1);
    Ok(())
}

/// A platform freezes a server while it holds the lock of all commits.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs initdb and pg_ctl on PATH, creates a private cluster"]
async fn a_server_that_freezes_in_a_commit_does_not_stop_the_others() -> anyhow::Result<()> {
    use std::time::Duration;
    let cluster = Cluster::start();
    let stays = PgStore::connect(&cluster.url()).await?;
    // Nothing of this server goes on while nobody drives its runtime.
    let mut builder = tokio::runtime::Builder::new_current_thread();
    let server = builder.enable_all().build()?;
    let url = cluster.url();
    let step =
        |time: Duration| tokio::task::block_in_place(|| server.block_on(tokio::time::sleep(time)));
    let connecting = server.spawn(async move { PgStore::connect(&url).await });
    while !connecting.is_finished() {
        step(Duration::from_millis(5));
    }
    let frozen = connecting.await??;
    let commit = |store: PgStore| {
        server.spawn(async move {
            let mut batch = Commit::default();
            batch.put("test", "frozen", json!(1));
            store.commit(batch).await
        })
    };
    let first = commit(frozen.clone());
    // What the last request of the frozen server for the lock does.
    let request = async || -> anyhow::Result<Option<String>> {
        let seen = sqlx::query_scalar(
            "SELECT CASE WHEN wait_event_type='Lock' THEN 'waits' ELSE state END
             FROM pg_stat_activity WHERE query LIKE 'SELECT%ph_store_clock%FOR UPDATE'",
        );
        Ok(seen.fetch_optional(stays.pool()).await?)
    };
    // Another commit has the lock first, so the frozen server gets it while it
    // stands still.
    let mut other = stays.pool().begin().await?;
    sqlx::query("UPDATE ph_store_clock SET head=head")
        .execute(&mut *other)
        .await?;
    while request().await?.as_deref() != Some("waits") {
        step(Duration::from_millis(1));
    }
    other.rollback().await?;
    while request().await?.as_deref() != Some("idle in transaction") {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let mut batch = Commit::default();
    batch.put("test", "stays", json!(1));
    tokio::time::timeout(Duration::from_secs(30), stays.commit(batch)).await??;
    assert_eq!(stays.get("test", "frozen").await?.revision, 0);
    // It goes on, and learns that it has to begin again.
    let run = async |work: tokio::task::JoinHandle<Result<ph_store::Receipt>>| {
        while !work.is_finished() {
            step(Duration::from_millis(5));
        }
        work.await
    };
    assert!(matches!(run(first).await?, Err(StoreError::Unwritten(_))));
    run(commit(frozen)).await??;
    tokio::task::block_in_place(|| drop(server));
    assert_eq!(stays.get("test", "frozen").await?.revision, 1);
    Ok(())
}

async fn compacted(store: Arc<dyn Store>) -> anyhow::Result<ph_store::Snapshot> {
    let fixture = include_str!("../../ph-reactor/tests/fixtures/earlier-store.json");
    let mut fixture: serde_json::Value = serde_json::from_str(fixture)?;
    let earlier: ph_store::Snapshot = serde_json::from_value(fixture["store"].take())?;
    store.restore(earlier).await?;
    let r = ph_reactor::Reactor::builder(ph_examples::registry()?)
        .config(ph_reactor::Config {
            job_retention: Some(std::time::Duration::ZERO),
            ..Default::default()
        })
        .store(store.clone())
        .build()?;
    let changed = r.compact(|| false).await?;
    assert!(changed.documents > 0 && changed.keyframes_rewritten > 0 && changed.receipts > 0);
    assert_eq!(r.compact(|| false).await?, Default::default());
    assert!(matches!(
        store.reclaim(5_000).await?,
        ph_store::Reclaim::Done { before, after, .. } if after < before
    ));
    Ok(store.export().await?)
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs initdb and pg_ctl on PATH, creates a private cluster"]
async fn both_databases_compact_a_store_of_an_earlier_version() -> anyhow::Result<()> {
    let cluster = Cluster::start();
    let postgres = compacted(Arc::new(PgStore::connect(&cluster.url()).await?)).await?;
    let directory = tempfile::tempdir()?;
    let file = SqliteStore::open(directory.path().join("store.db")).await?;
    assert_eq!(postgres, compacted(Arc::new(file)).await?);
    Ok(())
}

/// Another process converts the same database at the same time.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs initdb and pg_ctl on PATH, creates a private cluster"]
async fn two_processes_convert_the_links_of_an_earlier_version() -> anyhow::Result<()> {
    let cluster = Cluster::start();
    let url = cluster.url();
    for fixture in [
        include_str!("../../ph-reactor/tests/fixtures/inline-links.json"),
        include_str!("../../ph-reactor/tests/fixtures/records-3.json"),
    ] {
        convert_twice_at_once(&url, fixture).await?;
    }
    Ok(())
}
async fn convert_twice_at_once(url: &str, fixture: &str) -> anyhow::Result<()> {
    let mut fixture: serde_json::Value = serde_json::from_str(fixture)?;
    let earlier: ph_store::Snapshot = serde_json::from_value(fixture["store"].take())?;
    let open = |store: Arc<dyn Store>| {
        let mut registry = ph_examples::registry()?;
        ph_system_models::register(&mut registry)?;
        ph_reactor::Reactor::builder(registry)
            .config(ph_reactor::Config {
                keyframes: serde_json::from_value(json!({"default":{"interval":4}}))?,
                ..Default::default()
            })
            .store(store)
            .build()
    };
    let values = |image: ph_store::Snapshot| {
        let rows = image.records.into_iter();
        let rows = rows.filter(|r| r.namespace != "reactor.settings");
        rows.filter_map(|r| Some(((r.namespace, r.key), r.value?)))
            .collect::<std::collections::BTreeMap<_, _>>()
    };
    let alone = Arc::new(ph_store::MemoryStore::resume(earlier.clone())?);
    open(alone.clone())?.verify_profile().await?;
    let expected = values(alone.export().await?);
    for expects in ["reactor.link", "reactor.drive-order"] {
        let found = expected.keys().any(|(namespace, _)| namespace == expects);
        assert!(found, "{expects}");
    }
    for _ in 0..3 {
        let first = Arc::new(PgStore::connect(url).await?);
        first.restore(earlier.clone()).await?;
        let second = Arc::new(PgStore::connect(url).await?);
        let (a, b) = (open(first.clone())?, open(second)?);
        let (a, b) = tokio::join!(a.verify_profile(), b.verify_profile());
        a?;
        b?;
        assert_eq!(values(first.export().await?), expected);
        sqlx::query("DROP SCHEMA public CASCADE")
            .execute(first.pool())
            .await?;
        sqlx::query("CREATE SCHEMA public")
            .execute(first.pool())
            .await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs initdb and pg_ctl on PATH, creates a private cluster"]
async fn commits_that_wait_share_a_flush() -> anyhow::Result<()> {
    let cluster = Cluster::start();
    let a = PgStore::connect(&cluster.url()).await?;
    let b = PgStore::connect(&cluster.url()).await?;
    let faults = groups::Faults {
        refuses: "ALTER TABLE ph_store_kv ADD CONSTRAINT refuses CHECK(entry_key<>'refused')",
        breaks: "CREATE TABLE parents (id BIGINT PRIMARY KEY);
            CREATE TABLE children (id BIGINT REFERENCES parents DEFERRABLE INITIALLY DEFERRED);
            CREATE FUNCTION breaks() RETURNS trigger LANGUAGE plpgsql AS
            'BEGIN INSERT INTO children VALUES(1); RETURN NEW; END';
            CREATE TRIGGER breaks AFTER INSERT ON ph_store_kv FOR EACH ROW
            WHEN (NEW.entry_key='broken') EXECUTE FUNCTION breaks()",
        known: true,
        ends: "CREATE FUNCTION ends() RETURNS trigger LANGUAGE plpgsql AS
            'BEGIN PERFORM pg_terminate_backend(pg_backend_pid()); PERFORM pg_sleep(60); RETURN NEW; END';
            CREATE TRIGGER ends AFTER INSERT ON ph_store_kv FOR EACH ROW
            WHEN (NEW.entry_key='ends') EXECUTE FUNCTION ends()",
        cause: "57P01",
    };
    let (a, b) = (Watched::new(a), Watched::new(b));
    groups::contract(a.clone(), b, faults).await?;

    // The other servers wait for the lock, so a slow group ends early.
    sqlx::raw_sql(
        "CREATE FUNCTION waits() RETURNS trigger LANGUAGE plpgsql AS
         'BEGIN PERFORM pg_sleep(0.1); RETURN NEW; END';
         CREATE TRIGGER waits AFTER INSERT ON ph_store_kv FOR EACH ROW
         WHEN (NEW.namespace='slow') EXECUTE FUNCTION waits()",
    )
    .execute(a.pool())
    .await?;
    let slow = (0..12).map(|n| {
        let mut batch = Commit::default();
        batch.put("slow", n.to_string(), json!(n));
        batch
    });
    let before = a.flushes();
    let commits = groups::queued(&a, slow.collect(), groups::Flush::Go).await;
    for answer in futures::future::join_all(commits).await {
        answer?;
    }
    // At most three of them begin in a quarter of a second, and one is first.
    let flushes = a.flushes() - before;
    assert!(flushes > 4, "{flushes}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 16)]
#[ignore = "needs initdb and pg_ctl on PATH, creates a private cluster"]
async fn the_work_of_a_server_shares_the_connections() -> anyhow::Result<()> {
    let cluster = Cluster::start();
    let store = PgStore::connect(&cluster.url()).await?;
    places::many_reads_of_a_caller_leave_room(Arc::new(store)).await?;
    let limit = Duration::from_secs(1);
    for max_connections in [2, 1] {
        let store = async |acquire_timeout| {
            let limits = ph_store_pg::PoolLimits {
                max_connections,
                acquire_timeout,
            };
            PgStore::connect_with(&cluster.url(), limits).await
        };
        let all = store(Duration::from_secs(30)).await?;
        places::everybody_gets_a_place(Arc::new(all)).await?;
        if max_connections > 1 {
            continue;
        }
        // The limit is that of the pool, and somebody who waits hears of it.
        let one = store(limit).await?;
        let export = one.begin_export().await?;
        let start = std::time::Instant::now();
        let late = one.get("place", "a").await;
        assert!(matches!(late, Err(StoreError::Backend(_))), "{late:?}");
        assert!(start.elapsed() >= limit);
        drop(export);
        one.get("place", "a").await?;
    }
    Ok(())
}
