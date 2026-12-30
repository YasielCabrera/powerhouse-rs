//! PostgreSQL storage for server Reactors.
use ph_store::{
    Result, StoreError,
    sql::{self, Backend, Dialect, Migration},
};
use sqlx::{Connection, PgPool, Postgres, Row, postgres::PgPoolOptions};
mod source;
pub use source::{OpenError, Source};

/// Connections one process may hold, and how long a caller waits for one.
#[derive(Clone, Copy, Debug)]
pub struct PoolLimits {
    pub max_connections: u32,
    pub acquire_timeout: std::time::Duration,
}
impl Default for PoolLimits {
    fn default() -> Self {
        Self {
            max_connections: 8,
            acquire_timeout: std::time::Duration::from_secs(30),
        }
    }
}

/// A connection that was idle for so long is checked before its next use.
const QUIET: std::time::Duration = std::time::Duration::from_secs(30);

impl PoolLimits {
    fn pool(self) -> PgPoolOptions {
        PgPoolOptions::new()
            .max_connections(self.max_connections)
            .acquire_timeout(self.acquire_timeout)
            // Each read would wait for one more answer. The store tries again
            // on another connection when one ended.
            .test_before_acquire(false)
            // A network can drop a quiet connection without a word. Then only
            // the time limit of the pool ends the wait for an answer.
            .before_acquire(|connection, meta| {
                Box::pin(async move {
                    if meta.idle_for >= QUIET {
                        connection.ping().await?;
                    }
                    Ok(true)
                })
            })
    }
}

#[derive(Clone, Debug)]
pub struct PgStore {
    monitor: std::sync::Arc<sql::PoolMonitor>,
    pool: PgPool,
    writers: std::sync::Arc<sql::Writers>,
    pooled: bool,
}

impl PgStore {
    /// Use a dedicated database or search path. For a remote server, choose
    /// sslmode=verify-full and provision trusted roots for the deployment.
    pub async fn connect(url: &str) -> Result<Self> {
        Self::connect_with(url, PoolLimits::default()).await
    }

    pub async fn connect_with(url: &str, limits: PoolLimits) -> Result<Self> {
        Self::from_pool(limits.pool().connect(url).await?).await
    }

    /// Bind an application-provided pool and initialize the storage schema.
    pub async fn from_pool(pool: PgPool) -> Result<Self> {
        Self::open(pool, false).await
    }
    /// `pooled` tells that a transaction pooler is between here and the server.
    async fn open(pool: PgPool, pooled: bool) -> Result<Self> {
        let encoding: String = sqlx::raw_sql("SHOW server_encoding")
            .fetch_one(&pool)
            .await?
            .try_get(0)?;
        if encoding != "UTF8" {
            return Err(StoreError::Invalid(
                "PostgreSQL requires UTF8 server encoding".into(),
            ));
        }
        let store = Self {
            pool,
            monitor: Default::default(),
            writers: Default::default(),
            pooled,
        };
        sql::migrate(&store).await?;
        Ok(store)
    }

    /// Drain all connections, including those shared with cloned handles.
    pub async fn close(&self) {
        self.pool.close().await;
    }
}

const _: () = assert!(PgStore::MIGRATIONS.len() == ph_store::LAYOUT as usize);
impl Backend for PgStore {
    type Db = Postgres;
    const DIALECT: Dialect = Dialect::Postgres;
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
        Migration::new(
            "0005_purges_in_pages",
            include_str!("../migrations/0005_purges_in_pages.sql"),
        ),
        Migration::new(
            "0006_segments",
            include_str!("../migrations/0006_segments.sql"),
        ),
        Migration::new(
            "0007_no_live_keys",
            include_str!("../migrations/0007_no_live_keys.sql"),
        )
        .readable_from(6),
    ];
    fn pool(&self) -> &PgPool {
        &self.pool
    }
    fn writers(&self) -> &sql::Writers {
        &self.writers
    }
    fn monitor(&self) -> &sql::PoolMonitor {
        &self.monitor
    }
    fn takes_many(&self) -> bool {
        true
    }
    fn pooled(&self) -> bool {
        self.pooled
    }
    async fn compact(&self, budget_ms: u64) -> Result<ph_store::Reclaim> {
        use ph_store::Reclaim;
        if self.pooled {
            // Its time limits belong to a session.
            return Ok(Reclaim::Unsupported(
                "The server reaches PostgreSQL through a transaction pooler. Run VACUUM (FULL) ph_store_kv on a direct connection while no server runs.",
            ));
        }
        if budget_ms < 500 {
            return Ok(Reclaim::Busy);
        }
        let Some((connection, _place)) = sql::spare(self).await? else {
            return Ok(Reclaim::Busy);
        };
        // A separate, disposable connection prevents session settings from
        // leaking to the application. Set server-side deadlines so even an
        // interrupted administrator cannot leave a table lock behind.
        let mut db = connection.detach();
        sqlx::query("SELECT set_config('lock_timeout','150ms',false), set_config('statement_timeout',$1,false)")
            .bind(format!("{}ms",budget_ms.min(10_000))).execute(&mut db).await?;
        let size = "SELECT pg_total_relation_size('ph_store_kv'::regclass)";
        let before: i64 = sqlx::query_scalar(size).fetch_one(&mut db).await?;
        // Only derived state and metadata live here. The immutable signed
        // operation table, purge log and database clock are left alone.
        match sqlx::query("VACUUM (FULL) ph_store_kv")
            .execute(&mut db)
            .await
        {
            Err(sqlx::Error::Database(e)) if e.code().as_deref() == Some("55P03") => {
                return Ok(Reclaim::Busy);
            }
            Err(sqlx::Error::Database(e)) if e.code().as_deref() == Some("57014") => {
                return Ok(Reclaim::Unsupported(
                    "The table is too large to rewrite within the time limit. PostgreSQL reuses its free space. To make it smaller, stop the server and run VACUUM (FULL) ph_store_kv in the database.",
                ));
            }
            other => {
                other?;
            }
        }
        let after: i64 = sqlx::query_scalar(size).fetch_one(&mut db).await?;
        Ok(Reclaim::Done {
            before: before as u64,
            after: after as u64,
            more: false,
            message: "Rewrote the PostgreSQL table shared by keyframes, projections and metadata.",
        })
    }
}
