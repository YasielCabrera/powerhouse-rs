//! Durable local storage for a Reactor on a native device.
use ph_store::{
    Result, StoreError,
    sql::{self, Backend, Dialect, Migration, Schema},
};
use sqlx::{
    ConnectOptions, Connection, Sqlite, SqlitePool,
    sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous},
};
use std::{path::Path, time::Duration};

pub mod explore;

#[derive(Clone, Debug)]
pub struct SqliteStore {
    monitor: std::sync::Arc<sql::PoolMonitor>,
    pool: SqlitePool,
    turns: std::sync::Arc<tokio::sync::Mutex<()>>,
}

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
            .pragma("auto_vacuum", "INCREMENTAL")
            .pragma("secure_delete", "ON")
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(SqliteSynchronous::Full)
            .pragma("fullfsync", "ON")
            .busy_timeout(Duration::from_secs(15));
        // Two processes creating the same database may both start with a
        // shared lock. Upgrading to WAL can fail with SQLITE_BUSY immediately
        // (SQLite bypasses busy_timeout to avoid a lock upgrade deadlock).
        // Retry only this connection step, never an ambiguous write.
        let mut backoff = [5, 10, 20, 40, 80, 160, 320].into_iter();
        let pool = loop {
            match SqlitePoolOptions::new()
                .max_connections(4)
                .connect_with(options.clone())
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
                    tokio::time::sleep(Duration::from_millis(delay)).await;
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
        Self::initialize(pool).await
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
            turns: Default::default(),
        };
        sql::migrate(&store).await?;
        Ok(store)
    }

    /// Drain all connections, including those shared with cloned handles.
    pub async fn close(&self) {
        self.pool.close().await;
    }
}

impl Backend for SqliteStore {
    type Db = Sqlite;
    const DIALECT: Dialect = Dialect::Sqlite;
    const MIGRATIONS: &'static [Migration] = &[
        Migration::new("0001_store", include_str!("../migrations/0001_store.sql")),
        Migration::new(
            "0002_operation_lookup",
            include_str!("../migrations/0002_operation_lookup.sql"),
        ),
        Migration::new(
            "0003_links_apart",
            include_str!("../migrations/0003_links_apart.sql"),
        ),
        Migration::new(
            "0004_analytics_rows",
            include_str!("../migrations/0004_analytics_rows.sql"),
        ),
    ];
    fn pool(&self) -> &SqlitePool {
        &self.pool
    }
    fn turns(&self) -> Option<&tokio::sync::Mutex<()>> {
        Some(&self.turns)
    }
    fn monitor(&self) -> Option<&std::sync::Arc<sql::PoolMonitor>> {
        Some(&self.monitor)
    }
    async fn compact(&self, budget_ms: u64) -> Result<ph_store::Reclaim> {
        use ph_store::Reclaim;
        let Some(mut connection) = self.pool.try_acquire() else {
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
            message: if left == 0 {
                "SQLite incremental vacuum completed. Sizes cover the database, excluding its WAL."
            } else {
                "SQLite reclaimed a bounded set of free pages. Retry when quiet to release remaining space."
            },
        })
    }
}
