//! Durable local storage for a Reactor on a native device.
use ph_store::{
    Result, StoreError,
    sql::{self, Backend, Dialect, Migration, Schema},
};
use sqlx::{
    ConnectOptions, Connection, Sqlite, SqliteConnection, SqlitePool,
    sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous},
};
use std::{path::Path, time::Duration};

pub mod explore;

#[derive(Clone, Debug)]
pub struct SqliteStore {
    monitor: std::sync::Arc<sql::PoolMonitor>,
    pool: SqlitePool,
    /// One connection that does no work. When the last connection to a file
    /// closes, SQLite moves its changes into it and deletes the other two files.
    /// An idle app would then write three times as much for its next edit. The
    /// pool cannot keep one: it closes all unused ones before it opens another.
    kept: std::sync::Arc<tokio::sync::Mutex<Option<SqliteConnection>>>,
    writers: std::sync::Arc<sql::Writers>,
}

/// The times between two attempts at what SQLite refuses at once while another
/// connection does the same. It does not look at `busy_timeout` then.
const BACKOFF: [Duration; 7] = {
    let ms = Duration::from_millis;
    [ms(5), ms(10), ms(20), ms(40), ms(80), ms(160), ms(320)]
};

/// An import converts the records of an earlier version.
const EXPORTED_CLOCK: &str = "CREATE TEMP VIEW ph_store_clock AS
    SELECT singleton, 7 AS version, head FROM main.ph_store_clock";
const _: () = assert!(ph_store::LAYOUT == 7);
/// See `ph_store::embedded` for the name of the parts, such as `!7-9`.
const EXPORTED_VALUES: &str = "
CREATE TEMP VIEW ph_store_kv AS
SELECT namespace, entry_key, revision,
    CASE WHEN substr(payload,1,1)='!' THEN (
        SELECT group_concat(part.payload, '' ORDER BY part.id) FROM main.ph_store_parts AS part
        WHERE part.id BETWEEN CAST(substr(kv.payload,2) AS INTEGER)
        AND CAST(substr(kv.payload,instr(kv.payload,'-')+1) AS INTEGER)
    ) ELSE payload END AS payload
FROM main.ph_store_kv AS kv;
CREATE TEMP VIEW ph_store_events AS
SELECT ordinal, document_id, branch, scope, stream_index, operation_id,
    CASE WHEN substr(payload,1,1)='!' THEN (
        SELECT group_concat(part.payload, '' ORDER BY part.id) FROM main.ph_store_parts AS part
        WHERE part.id BETWEEN CAST(substr(event.payload,2) AS INTEGER)
        AND CAST(substr(event.payload,instr(event.payload,'-')+1) AS INTEGER)
    ) ELSE payload END AS payload,
    source_peer
FROM main.ph_store_events AS event;
";

/// Reads run side by side, so a computer with more processors uses more
/// connections. Two more are for the commits and the edits, which do not wait
/// for the reads. The pool opens one only while all others are busy, and closes
/// it after [`UNUSED`].
fn connections() -> u32 {
    let processors = std::thread::available_parallelism().map_or(1, usize::from);
    processors.clamp(4, 10) as u32 + 2
}

/// A connection has a thread and up to 2 MB of pages, so it does not stay open
/// long after a busy moment. The pool looks for unused ones once in this time.
/// Opening one again takes less than a millisecond.
const UNUSED: Duration = Duration::from_secs(30);

impl SqliteStore {
    /// Open or create an app-owned database. SQLx handles paths directly, so
    /// special characters in file names are not interpreted as URL options.
    pub async fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        if path.as_os_str().is_empty() {
            return Err(StoreError::Invalid("empty database path".into()));
        }
        if path == Path::new(":memory:") {
            return Self::memory().await;
        }
        let options = SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(true)
            .pragma("secure_delete", "ON")
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(SqliteSynchronous::Full)
            .pragma("fullfsync", "ON")
            .busy_timeout(Duration::from_secs(15));
        // A file has this mode from its first page on. SQLite writes each time
        // that a connection asks for it, and then none could open on a full disk.
        let is_new = std::fs::metadata(path).map_or(true, |file| file.len() == 0);
        let first = match is_new {
            true => options.clone().pragma("auto_vacuum", "INCREMENTAL"),
            false => options.clone(),
        };
        // Two processes creating the same database may both start with a
        // shared lock. Upgrading to WAL can fail with SQLITE_BUSY immediately
        // (SQLite bypasses busy_timeout to avoid a lock upgrade deadlock).
        // Retry only this connection step, never an ambiguous write.
        let mut backoff = BACKOFF.into_iter();
        let pool = loop {
            match SqlitePoolOptions::new()
                .max_connections(connections())
                .idle_timeout(UNUSED)
                // A connection to a file does not break while it waits.
                .test_before_acquire(false)
                .connect_with(first.clone())
                .await
            {
                Ok(pool) => break pool,
                Err(sqlx::Error::Database(error))
                    if error
                        .code()
                        .as_deref()
                        .and_then(|c| c.parse::<u32>().ok())
                        .is_some_and(|code| code & 0xff == 5) =>
                {
                    let Some(delay) = backoff.next() else {
                        return Err(sqlx::Error::Database(error).into());
                    };
                    tokio::time::sleep(delay).await;
                }
                Err(error) => return Err(error.into()),
            }
        };
        let mode: String = sqlx::query_scalar("PRAGMA journal_mode")
            .fetch_one(&pool)
            .await?;
        if mode != "wal" {
            return Err(StoreError::Backend("SQLite WAL mode unavailable".into()));
        }
        pool.set_connect_options(options.clone());
        let store = Self::initialize(pool).await?;
        *store.kept.lock().await = Some(options.connect().await?);
        Ok(store)
    }

    /// The schema of a database file. This opens it only to read.
    pub async fn schema(path: impl AsRef<Path>) -> Result<Schema> {
        let options = SqliteConnectOptions::new()
            .filename(path)
            .read_only(true)
            .busy_timeout(Duration::from_secs(15));
        let mut db = options.connect().await?;
        let schema = sql::schema::<Self, _>(&mut db).await;
        db.close().await?;
        schema
    }

    /// Single-connection SQLite store for isolated, ephemeral sessions.
    pub async fn memory() -> Result<Self> {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .test_before_acquire(false)
            .max_lifetime(None)
            .idle_timeout(None)
            .connect("sqlite::memory:")
            .await?;
        Self::initialize(pool).await
    }

    /// Read the database file of a Durable Object, as `cf durable-objects
    /// export` writes it. Its long values lie in parts, and the views join
    /// them. This changes nothing in the file. Only an export works.
    pub async fn exported(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        // The last changes of a native server can be in a file of their own,
        // which SQLite then reads too. Without one, it needs no other files, so
        // the folder can be read-only.
        let alone = !["-wal", "-journal"].into_iter().any(|end| {
            let mut name = path.as_os_str().to_owned();
            name.push(end);
            Path::new(&name).exists()
        });
        let options = SqliteConnectOptions::new()
            .filename(path)
            .read_only(true)
            .immutable(alone)
            .busy_timeout(Duration::from_secs(15));
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .max_lifetime(None)
            .idle_timeout(None)
            .connect_with(options)
            .await?;
        let schema = sql::schema::<Self, _>(&mut *pool.acquire().await?).await?;
        if schema.version == 0 {
            return Err(StoreError::Invalid("the file has no store".into()));
        }
        if !(1..=i64::from(ph_store::LAYOUT)).contains(&schema.version) {
            return Err(StoreError::Schema(schema.version));
        }
        let table = "SELECT COUNT(*) FROM main.sqlite_master WHERE name=$1";
        let table = async |name: &str| -> Result<bool> {
            let found: i64 = sqlx::query_scalar(table)
                .bind(name)
                .fetch_one(&pool)
                .await?;
            Ok(found > 0)
        };
        let parts = table("ph_store_parts").await?;
        if table("ph_store_segments").await? {
            let old = sqlx::query_scalar(ph_store::sql::SEGMENTS);
            ph_store::sql::no_segments(old.fetch_one(&pool).await?)?;
        }
        // A temporary view hides the table with its name.
        sqlx::raw_sql(EXPORTED_CLOCK).execute(&pool).await?;
        if parts {
            sqlx::raw_sql(EXPORTED_VALUES).execute(&pool).await?;
        }
        Ok(Self {
            pool,
            monitor: Default::default(),
            kept: Default::default(),
            writers: Default::default(),
        })
    }

    async fn initialize(pool: SqlitePool) -> Result<Self> {
        let encoding: String = sqlx::query_scalar("PRAGMA encoding")
            .fetch_one(&pool)
            .await?;
        if encoding != "UTF-8" {
            return Err(StoreError::Invalid(
                "SQLite requires UTF-8 database encoding".into(),
            ));
        }
        let store = Self {
            pool,
            monitor: Default::default(),
            kept: Default::default(),
            writers: Default::default(),
        };
        sql::migrate(&store).await?;
        Ok(store)
    }

    /// Drain all connections, including those shared with cloned handles.
    pub async fn close(&self) {
        self.pool.close().await;
        if let Some(kept) = self.kept.lock().await.take() {
            // Nothing waits for its result, like for those of the pool.
            let _ = kept.close().await;
        }
    }

    /// Close the database with everything in its one file, so that the file can
    /// be moved without its `-wal`. After `close` the last changes can still be
    /// there: two connections that close at the same moment stop each other,
    /// and SQLite reports that to nobody.
    pub async fn close_for_move(&self) -> Result<()> {
        let last = std::iter::repeat(BACKOFF[BACKOFF.len() - 1]);
        let mut backoff = BACKOFF.into_iter().chain(last);
        let began = std::time::Instant::now();
        let busy = loop {
            let busy = match self.pool.acquire().await {
                Ok(mut connection) => empty_wal(&mut connection).await,
                Err(error) => Err(error),
            };
            // SQLite waits for a reader, but not for another checkpoint. That
            // one can take seconds on a slow disk.
            let has_waited = began.elapsed() > Duration::from_secs(5);
            match (&busy, backoff.next()) {
                (Ok(true), Some(delay)) if !has_waited => tokio::time::sleep(delay).await,
                _ => break busy,
            }
        };
        self.close().await;
        if busy? {
            let error = "another connection keeps changes out of the database file";
            return Err(StoreError::Backend(error.into()));
        }
        Ok(())
    }
}

/// Move all changes from the `-wal` into the database file. True if another
/// connection prevents it.
async fn empty_wal(db: &mut SqliteConnection) -> sqlx::Result<bool> {
    // A connection that made the file, while another one wrote everything in
    // it, has read nothing yet. SQLite then reads the file inside of the
    // checkpoint, which waits for the end of this read until the busy timeout.
    let read = sqlx::query("SELECT COUNT(*) FROM sqlite_master");
    read.fetch_one(&mut *db).await?;
    let busy = sqlx::query_scalar::<_, i64>("PRAGMA wal_checkpoint(TRUNCATE)");
    Ok(busy.fetch_one(db).await? != 0)
}

impl Backend for SqliteStore {
    type Db = Sqlite;
    const DIALECT: Dialect = Dialect::Sqlite;
    const MIGRATIONS: &'static [Migration] = sql::SQLITE_MIGRATIONS;
    fn pool(&self) -> &SqlitePool {
        &self.pool
    }
    fn writers(&self) -> &sql::Writers {
        &self.writers
    }
    fn monitor(&self) -> &sql::PoolMonitor {
        &self.monitor
    }
    async fn compact(&self, budget_ms: u64) -> Result<ph_store::Reclaim> {
        use ph_store::Reclaim;
        let Some((mut connection, _place)) = sql::spare(self).await? else {
            return Ok(Reclaim::Busy);
        };
        let db = &mut *connection;
        let mode: i64 = sqlx::query_scalar("PRAGMA auto_vacuum")
            .fetch_one(&mut *db)
            .await?;
        if mode != 2 {
            return Ok(Reclaim::Unsupported(
                "This database predates incremental vacuum. Stop writers and use an offline SQLite vacuum to enable it.",
            ));
        }
        let size = "SELECT page_count * page_size FROM pragma_page_count(), pragma_page_size()";
        let before: i64 = sqlx::query_scalar(size).fetch_one(&mut *db).await?;
        // SQLite releases a bounded number of free pages per statement.
        // A concurrent writer wins. Later requests can continue the work.
        let start = std::time::Instant::now();
        let mut left: i64 = sqlx::query_scalar("PRAGMA freelist_count")
            .fetch_one(&mut *db)
            .await?;
        while left > 0 && start.elapsed() < Duration::from_millis(budget_ms) {
            let step = sqlx::query("PRAGMA incremental_vacuum(256)")
                .execute(&mut *db)
                .await;
            if matches!(&step, Err(sqlx::Error::Database(e)) if e.code().as_deref().and_then(|n|n.parse::<u32>().ok()).is_some_and(|n|matches!(n&255,5|6)))
            {
                return Ok(Reclaim::Busy);
            }
            step?;
            let free: i64 = sqlx::query_scalar("PRAGMA freelist_count")
                .fetch_one(&mut *db)
                .await?;
            if free >= left {
                break;
            }
            left = free;
        }
        let after: i64 = sqlx::query_scalar(size).fetch_one(&mut *db).await?;
        sqlx::query("PRAGMA wal_checkpoint(PASSIVE)")
            .execute(&mut *db)
            .await?;
        Ok(Reclaim::Done {
            before: before as u64,
            after: after as u64,
            more: left > 0,
            message: if left == 0 {
                "SQLite incremental vacuum completed. Sizes cover the database, excluding its WAL."
            } else {
                "SQLite reclaimed a bounded set of free pages. Retry when quiet to release remaining space."
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_checkpoint_does_not_wait_for_its_own_connection() -> sqlx::Result<()> {
        let dir = tempfile::tempdir()?;
        let options = SqliteConnectOptions::new()
            .filename(dir.path().join("a.sqlite"))
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal)
            .busy_timeout(Duration::from_millis(500));
        let mut first = options.connect().await?;
        let mut other = options.connect().await?;
        sqlx::query("CREATE TABLE a (b)")
            .execute(&mut other)
            .await?;
        assert!(!empty_wal(&mut first).await?);
        first.close().await?;
        other.close().await
    }
}
