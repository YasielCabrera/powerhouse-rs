//! Shared transactional engine for native SQLx adapters.
//!
//! Only native stores enable this module. The concrete adapter supplies a typed
//! connection pool and a dialect. There is no process-wide driver registry.

pub use crate::engine::{
    Dialect, Migration, SEGMENTS, SQLITE_MIGRATIONS, lowest_reader, no_segments,
};
use crate::{
    Commit, Deleted, Entry, Event, Export, Import, Keys, Receipt, Record, Result, Store,
    StoreError, Stream, Visitor,
    engine::{self, Param, Reading, Session, Statement},
    transfer::{Checks, Line, Page},
    validation,
};
use async_trait::async_trait;
use sqlx::{
    AssertSqlSafe, ColumnIndex, Connection, Database, Decode, Encode, Executor, IntoArguments,
    Pool, Row, SqlSafeStr, Transaction, Type, pool::PoolConnection, query, raw_sql,
};
use std::{
    borrow::Cow,
    sync::{
        Arc, RwLock, Weak,
        atomic::{AtomicUsize, Ordering},
    },
};

#[derive(Debug, Default)]
pub struct PoolMonitor {
    waiting: AtomicUsize,
    observer: RwLock<Option<Weak<dyn crate::PoolObserver>>>,
}
struct Waiting<'a>(&'a AtomicUsize);
impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}
/// A connection of the pool is not checked before its use, because each read
/// would then wait twice. So its first statement can find that it ended.
async fn acquire<B: Backend>(backend: &B) -> Result<PoolConnection<B::Db>> {
    let Some(m) = backend.monitor() else {
        return Ok(backend.pool().acquire().await?);
    };
    let observer = m
        .observer
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .as_ref()
        .and_then(Weak::upgrade);
    m.waiting.fetch_add(1, Ordering::Relaxed);
    let waiting = Waiting(&m.waiting);
    let start = std::time::Instant::now();
    let connection = backend.pool().acquire().await?;
    drop(waiting);
    if let Some(observer) = observer {
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            observer.acquired(start.elapsed())
        }));
    }
    Ok(connection)
}
/// After one connection ended, the others of the pool often ended too. The pool
/// drops each one that fails here.
async fn acquire_checked<B: Backend>(backend: &B) -> Result<PoolConnection<B::Db>> {
    let options = backend.pool().options();
    let mut left = options.get_max_connections();
    let checked = async {
        loop {
            let mut connection = acquire(backend).await?;
            match connection.ping().await {
                Err(error) if is_broken(&error) && left > 0 => left -= 1,
                answer => {
                    answer?;
                    return Ok(connection);
                }
            }
        }
    };
    // A connection can also end without a word.
    let limit = options.get_acquire_timeout();
    let checked = tokio::time::timeout(limit, checked).await;
    checked.unwrap_or_else(|_| Err(sqlx::Error::PoolTimedOut.into()))
}

impl Dialect {
    fn write(self) -> &'static str {
        match self {
            Self::Sqlite | Self::Embedded => "BEGIN IMMEDIATE",
            Self::Postgres => "BEGIN ISOLATION LEVEL READ COMMITTED",
        }
    }
    fn snapshot(self) -> &'static str {
        match self {
            Self::Sqlite | Self::Embedded => "BEGIN",
            Self::Postgres => "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY",
        }
    }
    fn now(self) -> &'static str {
        match self {
            Self::Sqlite | Self::Embedded => "SELECT CAST(unixepoch('subsec') * 1000 AS INTEGER)",
            Self::Postgres => "SELECT floor(EXTRACT(epoch FROM clock_timestamp())*1000)::bigint",
        }
    }
}

/// The schema of a database, and what the next start would change.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Schema {
    /// 0 for a database without tables of a store.
    pub version: i64,
    /// The names of the migrations that have not run.
    pub pending: Vec<&'static str>,
}

/// The turn of a writer, its transaction and the present head.
type Writer<'a, DB> = (
    Option<tokio::sync::MutexGuard<'a, ()>>,
    Transaction<'static, DB>,
    engine::Head,
);
/// The same with a commit that only has to end.
type Prepared<'a, DB> = (
    Option<tokio::sync::MutexGuard<'a, ()>>,
    Transaction<'static, DB>,
    Receipt,
);

pub trait Backend: Send + Sync {
    type Db: Database;
    const DIALECT: Dialect;
    /// Append-only, one script per schema revision starting with version 1.
    const MIGRATIONS: &'static [Migration];
    fn pool(&self) -> &Pool<Self::Db>;
    fn monitor(&self) -> Option<&Arc<PoolMonitor>> {
        None
    }
    /// The writers of this process wait here for each other, in their order.
    /// SQLite has one writer at a time, and those that find it busy only ask
    /// again after a pause, which gets longer.
    fn turns(&self) -> Option<&tokio::sync::Mutex<()>> {
        None
    }
    /// Whether a connection keeps nothing between two transactions, because a
    /// pooler gives each one to another connection of the server. A statement
    /// is prepared before it runs, so then each read needs a transaction.
    fn pooled(&self) -> bool {
        false
    }
    /// See [`Store::takes_many`].
    fn takes_many(&self) -> bool {
        false
    }
    fn compact(&self, _budget_ms: u64) -> impl Future<Output = Result<crate::Reclaim>> + Send {
        async {
            Ok(crate::Reclaim::Unsupported(
                "Online compaction is unavailable for this SQL adapter.",
            ))
        }
    }
    /// Tests can suspend a real SQL writer just before or after COMMIT.
    #[cfg(feature = "test-hooks")]
    fn observe_commit(&self, _committed: bool) {}
}

impl From<sqlx::Error> for StoreError {
    fn from(e: sqlx::Error) -> Self {
        if let sqlx::Error::Database(db) = &e
            && let Some(code) = db.code()
        {
            if matches!(&*code, "40001" | "40P01") {
                return Self::Conflict("database transaction serialization".into());
            }
            // These messages name the user.
            if code.starts_with("28") {
                let text = format!("the database refused the login (SQLSTATE {code})");
                return Self::Backend(text);
            }
            if &*code == "53300" {
                let text = "the database has too many connections (SQLSTATE 53300)";
                return Self::Backend(text.into());
            }
            // SQLite has shorter codes, and its messages already name them.
            if code.len() == 5 {
                return Self::Backend(format!("{e} (SQLSTATE {code})"));
            }
        }
        Self::Backend(e.to_string())
    }
}

/// A row of an answer. The bounds of sqlx stay in this module.
struct SqlRow<R>(R);
impl<R: Row<Database = DB>, DB: Database<Row = R>> engine::Row for SqlRow<R>
where
    usize: ColumnIndex<R>,
    for<'a> i64: Decode<'a, DB> + Type<DB>,
    for<'a> Option<String>: Decode<'a, DB> + Type<DB>,
{
    fn int(&mut self, column: usize) -> Result<i64> {
        Ok(self.0.try_get(column)?)
    }
    fn text(&mut self, column: usize) -> Result<Option<String>> {
        Ok(self.0.try_get(column)?)
    }
}

/// One connection, or the transaction that is open on it.
struct Connected<'c, B: Backend>(&'c mut <B::Db as Database>::Connection);

impl<B: Backend<Db = DB>, DB: Database> Session for Connected<'_, B>
where
    DB::Arguments: IntoArguments<DB>,
    usize: ColumnIndex<DB::Row>,
    for<'a> i64: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> String: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> Option<String>: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> &'a str: Encode<'a, DB> + Type<DB>,
    for<'a> &'a mut DB::Connection: Executor<'a, Database = DB>,
{
    type Row = SqlRow<DB::Row>;
    const DIALECT: Dialect = B::DIALECT;
    const MIGRATIONS: &'static [Migration] = B::MIGRATIONS;

    async fn rows(&mut self, s: Statement<'_>) -> Result<Vec<Self::Row>> {
        Ok(self.fetch(&s).await?)
    }
    async fn script(&mut self, text: &'static str) -> Result<()> {
        raw_sql(text).execute(&mut *self.0).await?;
        Ok(())
    }
    async fn now_ms(&mut self) -> Result<u64> {
        let now = self.first(Statement::new(B::DIALECT.now())).await?;
        now.map_or(Ok(0), |mut row| engine::Row::counter(&mut row, 0))
    }
}

impl<B: Backend<Db = DB>, DB: Database> Connected<'_, B>
where
    DB::Arguments: IntoArguments<DB>,
    for<'a> i64: Encode<'a, DB> + Type<DB>,
    for<'a> Option<String>: Encode<'a, DB> + Type<DB>,
    for<'a> &'a str: Encode<'a, DB> + Type<DB>,
    for<'a> &'a mut DB::Connection: Executor<'a, Database = DB>,
{
    async fn fetch(&mut self, s: &Statement<'_>) -> sqlx::Result<Vec<SqlRow<DB::Row>>> {
        let text = match &s.text {
            Cow::Borrowed(text) => text.into_sql_str(),
            // Only the engine makes such a text, and every value is a parameter.
            Cow::Owned(text) => AssertSqlSafe(text.clone()).into_sql_str(),
        };
        let mut q = query::<DB>(text);
        for param in &s.params {
            q = match param {
                Param::Int(n) => q.bind(*n),
                Param::Text(text) => q.bind(&**text),
                Param::Null => q.bind(None::<String>),
            };
        }
        let rows = q.fetch_all(&mut *self.0).await?;
        Ok(rows.into_iter().map(SqlRow).collect())
    }
}

/// Whether the connection ended, and not only the statement. The database also
/// tells the reason when an operator or a restart ends it.
fn is_broken(error: &sqlx::Error) -> bool {
    match error {
        sqlx::Error::Io(_) | sqlx::Error::Protocol(_) => true,
        sqlx::Error::Database(error) => error
            .code()
            .is_some_and(|code| code.starts_with("57P") || code.starts_with("08")),
        _ => false,
    }
}

/// Takes a connection of the pool for its first statement, so that a request
/// that is not valid never waits for one.
struct Pooled<'a, B: Backend>(&'a B, Option<Held<B::Db>>);
enum Held<DB: Database> {
    Connection(PoolConnection<DB>),
    /// It only reads, so its end is a rollback.
    Transaction(Transaction<'static, DB>),
}

impl<'a, B: Backend> Pooled<'a, B> {
    fn new(backend: &'a B) -> Self {
        Self(backend, None)
    }
    /// `checked` asks a new connection first whether it works.
    async fn connection(&mut self, checked: bool) -> Result<Connected<'_, B>> {
        let held = match &mut self.1 {
            Some(held) => held,
            empty if self.0.pooled() => empty.insert(Held::Transaction(snapshot(self.0).await?)),
            empty => {
                let connection = match checked {
                    true => acquire_checked(self.0).await?,
                    false => acquire(self.0).await?,
                };
                empty.insert(Held::Connection(connection))
            }
        };
        Ok(Connected(match held {
            Held::Connection(connection) => &mut **connection,
            Held::Transaction(transaction) => &mut **transaction,
        }))
    }
}
impl<B: Backend<Db = DB>, DB: Database> Session for Pooled<'_, B>
where
    DB::Arguments: IntoArguments<DB>,
    usize: ColumnIndex<DB::Row>,
    for<'a> i64: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> String: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> Option<String>: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> &'a str: Encode<'a, DB> + Type<DB>,
    for<'a> &'a mut DB::Connection: Executor<'a, Database = DB>,
{
    type Row = SqlRow<DB::Row>;
    const DIALECT: Dialect = B::DIALECT;
    const MIGRATIONS: &'static [Migration] = B::MIGRATIONS;

    async fn rows(&mut self, s: Statement<'_>) -> Result<Vec<Self::Row>> {
        match self.connection(false).await?.fetch(&s).await {
            // It only reads, so it can run again on another connection.
            Err(error) if is_broken(&error) => {
                self.1 = None;
                Ok(self.connection(true).await?.fetch(&s).await?)
            }
            rows => Ok(rows?),
        }
    }
    async fn script(&mut self, text: &'static str) -> Result<()> {
        self.connection(false).await?.script(text).await
    }
    async fn now_ms(&mut self) -> Result<u64> {
        let now = self.first(Statement::new(B::DIALECT.now())).await?;
        now.map_or(Ok(0), |mut row| engine::Row::counter(&mut row, 0))
    }
}

pub async fn migrate<B: Backend<Db = DB>, DB: Database>(adapter: &B) -> Result<()>
where
    DB::Arguments: IntoArguments<DB>,
    usize: ColumnIndex<DB::Row>,
    for<'a> i64: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> String: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> Option<String>: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> &'a str: Encode<'a, DB> + Type<DB>,
    for<'a> &'a mut DB::Connection: Executor<'a, Database = DB>,
{
    let mut tx = adapter.pool().begin_with(B::DIALECT.write()).await?;
    let mut session = Connected::<B>(&mut tx);
    if matches!(B::DIALECT, Dialect::Postgres) {
        // CREATE TABLE IF NOT EXISTS alone races in PostgreSQL catalogs.
        session
            .script(
                "SET LOCAL synchronous_commit=on;
                 SELECT pg_advisory_xact_lock(1885892453, 1)",
            )
            .await?;
    }
    engine::migrate(&mut session).await?;
    tx.commit().await?;
    Ok(())
}

/// Read the version of the schema. This changes nothing.
pub async fn schema<B: Backend<Db = DB>, DB: Database>(db: &mut DB::Connection) -> Result<Schema>
where
    DB::Arguments: IntoArguments<DB>,
    usize: ColumnIndex<DB::Row>,
    for<'a> i64: Decode<'a, DB> + Type<DB>,
    for<'a> &'a mut DB::Connection: Executor<'a, Database = DB>,
{
    let tables = match B::DIALECT {
        Dialect::Sqlite | Dialect::Embedded => {
            "SELECT COUNT(*) FROM sqlite_master WHERE name='ph_store_clock'"
        }
        Dialect::Postgres => "SELECT COUNT(to_regclass('ph_store_clock'))",
    };
    // These two are not prepared, so they also work through a pooler.
    let tables: i64 = raw_sql(tables).fetch_one(&mut *db).await?.try_get(0)?;
    let version = if tables == 0 {
        None
    } else {
        raw_sql("SELECT version FROM ph_store_clock WHERE singleton=1")
            .fetch_optional(&mut *db)
            .await?
    };
    let (version, _) = engine::form(version.map_or(Ok(0), |row| row.try_get(0))?);
    // An object marks a store like this while an import fills it.
    let done = usize::try_from(version).map_err(|_| StoreError::Unfinished)?;
    let pending = B::MIGRATIONS.iter().skip(done).map(|step| step.name);
    Ok(Schema {
        version,
        pending: pending.collect(),
    })
}

/// Nothing happened yet when this fails, so another connection can begin.
async fn begin_with<B: Backend>(
    adapter: &B,
    begin: sqlx::SqlStr,
) -> Result<Transaction<'static, B::Db>> {
    match Transaction::begin(acquire(adapter).await?, Some(begin.clone())).await {
        Err(error) if is_broken(&error) => {
            let connection = acquire_checked(adapter).await?;
            Ok(Transaction::begin(connection, Some(begin)).await?)
        }
        begun => Ok(begun?),
    }
}

async fn writer<B: Backend<Db = DB>, DB: Database>(adapter: &B) -> Result<Writer<'_, DB>>
where
    DB::Arguments: IntoArguments<DB>,
    usize: ColumnIndex<DB::Row>,
    for<'a> i64: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> String: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> Option<String>: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> &'a str: Encode<'a, DB> + Type<DB>,
    for<'a> &'a mut DB::Connection: Executor<'a, Database = DB>,
{
    // A writer that waits needs no connection, so readers can have it.
    let turn = match adapter.turns() {
        Some(turns) => Some(turns.lock().await),
        None => None,
    };
    let begin = B::DIALECT.write().into_sql_str();
    let mut tx = begin_with(adapter, begin).await?;
    let mut session = Connected::<B>(&mut tx);
    if matches!(B::DIALECT, Dialect::Postgres) {
        // A platform can freeze this process here, and it holds the lock that
        // every other server needs. The database then ends the transaction,
        // before the leases of the others end.
        session
            .script(
                "SET LOCAL synchronous_commit=on;
                 SET LOCAL idle_in_transaction_session_timeout='3s'",
            )
            .await?;
    }
    let head = engine::locked_head(&mut session).await?;
    Ok((turn, tx, head))
}
/// Everything of a commit except its end. If this fails, the store has nothing
/// of it.
async fn prepare<B: Backend<Db = DB>, DB: Database>(
    adapter: &B,
    batch: Commit,
) -> Result<Prepared<'_, DB>>
where
    DB::Arguments: IntoArguments<DB>,
    usize: ColumnIndex<DB::Row>,
    for<'a> i64: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> String: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> Option<String>: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> &'a str: Encode<'a, DB> + Type<DB>,
    for<'a> &'a mut DB::Connection: Executor<'a, Database = DB>,
{
    let inputs = batch.inputs()?;
    let (turn, mut tx, head) = writer(adapter).await?;
    let mut session = Connected::<B>(&mut tx);
    let receipt = engine::decide(&mut session, &batch, inputs, head).await?;
    engine::write(&mut session, batch, &receipt, head).await?;
    Ok((turn, tx, receipt))
}
/// Whether the database refused the end of a commit. It then has nothing of it.
/// After a broken connection nobody knows that.
fn is_refused(error: &sqlx::Error) -> bool {
    let sqlx::Error::Database(db) = error else {
        return false;
    };
    // PostgreSQL: integrity (23), a transaction that ended (25 and 40), and no
    // disk or memory (53). SQLite: a full disk, with all of its variants.
    db.code().is_some_and(|code| match code.len() {
        5 => {
            let refusals = ["23", "25", "40", "53"];
            refusals.iter().any(|class| code.starts_with(class)) && &*code != "40003"
        }
        _ => code.parse::<u32>().is_ok_and(|code| code & 0xff == 13),
    })
}
/// A transaction in which every read shows the same commit.
async fn snapshot<B: Backend>(adapter: &B) -> Result<Transaction<'static, B::Db>> {
    let begin = B::DIALECT.snapshot().into_sql_str();
    begin_with(adapter, begin).await
}

#[async_trait]
impl<B: Backend<Db = DB>, DB: Database> Store for B
where
    DB::Arguments: IntoArguments<DB>,
    usize: ColumnIndex<DB::Row>,
    for<'a> i64: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> String: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> Option<String>: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> &'a str: Encode<'a, DB> + Type<DB>,
    for<'a> &'a mut DB::Connection: Executor<'a, Database = DB>,
{
    fn takes_many(&self) -> bool {
        Backend::takes_many(self)
    }
    fn writable(&self) -> bool {
        !self.pool().is_closed()
    }
    fn pool_stats(&self) -> Option<crate::PoolStats> {
        Some(crate::PoolStats {
            size: self.pool().size(),
            idle: self.pool().num_idle(),
            waiting: self
                .monitor()
                .map_or(0, |m| m.waiting.load(Ordering::Relaxed)),
        })
    }
    fn observe_pool(&self, observer: Weak<dyn crate::PoolObserver>) {
        if let Some(monitor) = self.monitor() {
            *monitor.observer.write().unwrap_or_else(|e| e.into_inner()) = Some(observer);
        }
    }
    async fn reclaim(&self, budget_ms: u64) -> Result<crate::Reclaim> {
        self.compact(budget_ms).await
    }
    async fn get(&self, ns: &str, key: &str) -> Result<Record> {
        engine::get(&mut Pooled::new(self), ns, key).await
    }
    async fn lookup(&self, ns: &str, keys: &[&str]) -> Result<Vec<Entry>> {
        engine::lookup(&mut Pooled::new(self), ns, keys).await
    }
    async fn scan(
        &self,
        ns: &str,
        prefix: &str,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<Entry>> {
        engine::scan(&mut Pooled::new(self), ns, prefix, after, limit).await
    }
    async fn deleted(&self, ns: &str, after: Option<&str>, limit: u32) -> Result<Deleted> {
        engine::deleted(&mut Pooled::new(self), ns, after, limit).await
    }
    async fn visit(&self, ranges: &[Keys<'_>], each: Visitor<'_>) -> Result<()> {
        validation::ranges(ranges)?;
        let mut tx = snapshot(self).await?;
        engine::visit(&mut Connected::<B>(&mut tx), ranges, each).await?;
        tx.commit().await?;
        Ok(())
    }
    async fn stream(&self, stream: &Stream, from_index: u64, limit: u32) -> Result<Vec<Event>> {
        engine::stream(&mut Pooled::new(self), stream, from_index, limit).await
    }
    async fn has_operations(&self, id: &str, branch: &str, ids: &[String]) -> Result<bool> {
        engine::has_operations(&mut Pooled::new(self), id, branch, ids).await
    }
    async fn document(
        &self,
        doc: &str,
        branch: &str,
        after: u64,
        limit: u32,
    ) -> Result<Vec<Event>> {
        engine::document(&mut Pooled::new(self), doc, branch, after, limit).await
    }
    async fn feed(&self, after: u64, limit: u32) -> Result<Vec<Event>> {
        engine::feed(&mut Pooled::new(self), after, limit).await
    }
    async fn collection(
        &self,
        ids: &[&str],
        branch: &str,
        after: u64,
        through: u64,
        limit: u32,
    ) -> Result<Vec<Event>> {
        engine::collection(&mut Pooled::new(self), ids, branch, after, through, limit).await
    }
    async fn events_at(&self, ordinals: &[u64]) -> Result<Vec<Event>> {
        engine::events_at(&mut Pooled::new(self), ordinals).await
    }
    async fn head(&self) -> Result<u64> {
        engine::head(&mut Pooled::new(self)).await
    }
    async fn now_ms(&self) -> Result<u64> {
        Pooled::new(self).now_ms().await
    }
    async fn is_purged(&self, doc: &str) -> Result<bool> {
        engine::is_purged(&mut Pooled::new(self), doc).await
    }

    async fn commit(&self, batch: Commit) -> Result<Receipt> {
        let prepared = prepare(self, batch).await;
        let (_turn, tx, receipt) = prepared.map_err(StoreError::unwritten)?;
        #[cfg(feature = "test-hooks")]
        self.observe_commit(false);
        tx.commit()
            .await
            .map_err(|error| match is_refused(&error) {
                true => StoreError::from(error).unwritten(),
                false => error.into(),
            })?;
        #[cfg(feature = "test-hooks")]
        self.observe_commit(true);
        Ok(receipt)
    }

    async fn purge_rest(&self) -> Result<bool> {
        let (_turn, mut tx, _) = writer(self).await?;
        let found = engine::purge_rest(&mut Connected::<B>(&mut tx), "")
            .await?
            .is_some();
        tx.commit().await?;
        Ok(found)
    }

    async fn begin_export(&self) -> Result<Box<dyn Export + '_>> {
        let mut tx = snapshot(self).await?;
        if matches!(B::DIALECT, Dialect::Postgres) {
            // Somebody can take the pages slowly, so the limit of the database
            // is too short. Without any, a process that hangs would keep the
            // rows of this moment forever.
            Connected::<B>(&mut tx)
                .script("SET LOCAL idle_in_transaction_session_timeout='10min'")
                .await?;
        }
        Ok(Box::new(Exporting {
            backend: self,
            tx: Some(tx),
            at: Reading::default(),
        }))
    }

    async fn begin_import(&self) -> Result<Box<dyn Import + '_>> {
        let (turn, mut tx, head) = writer(self).await?;
        let mut session = Connected::<B>(&mut tx);
        if matches!(B::DIALECT, Dialect::Postgres) {
            // The next page can take longer to read than any commit. An empty
            // store has no other servers that work with it.
            session
                .script("SET LOCAL idle_in_transaction_session_timeout=0")
                .await?;
        }
        engine::empty(&mut session, head).await?;
        Ok(Box::new(Importing::<B> {
            tx,
            _turn: turn,
            checks: Checks::default(),
        }))
    }
}

/// All pages come from one transaction.
struct Exporting<'a, B: Backend> {
    backend: &'a B,
    tx: Option<Transaction<'static, B::Db>>,
    at: Reading,
}
#[async_trait]
impl<B: Backend<Db = DB>, DB: Database> Export for Exporting<'_, B>
where
    DB::Arguments: IntoArguments<DB>,
    usize: ColumnIndex<DB::Row>,
    for<'a> i64: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> String: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> Option<String>: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> &'a str: Encode<'a, DB> + Type<DB>,
    for<'a> &'a mut DB::Connection: Executor<'a, Database = DB>,
{
    async fn next(&mut self) -> Result<Page> {
        let Some(mut tx) = self.tx.take() else {
            return Err(StoreError::Invalid("the export has ended".into()));
        };
        let page = engine::export(&mut Connected::<B>(&mut tx), &mut self.at).await?;
        if page.head.is_none() {
            self.tx = Some(tx);
            return Ok(page);
        }
        let mut session = Connected::<B>(&mut tx);
        let before = engine::purges_so_far(&mut session).await?;
        // The store can have only this connection.
        tx.rollback().await?;
        if engine::purges_so_far(&mut Pooled::new(self.backend)).await? != before {
            return Err(crate::transfer::purged());
        }
        Ok(page)
    }
}
/// Without its end, the transaction leaves an empty store.
struct Importing<'a, B: Backend> {
    tx: Transaction<'static, B::Db>,
    _turn: Option<tokio::sync::MutexGuard<'a, ()>>,
    checks: Checks,
}
#[async_trait]
impl<B: Backend<Db = DB>, DB: Database> Import for Importing<'_, B>
where
    DB::Arguments: IntoArguments<DB>,
    usize: ColumnIndex<DB::Row>,
    for<'a> i64: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> String: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> Option<String>: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> &'a str: Encode<'a, DB> + Type<DB>,
    for<'a> &'a mut DB::Connection: Executor<'a, Database = DB>,
{
    async fn add(&mut self, lines: Vec<Line>) -> Result<()> {
        let mut session = Connected::<B>(&mut self.tx);
        engine::import(&mut session, &mut self.checks, lines).await
    }
    async fn finish(mut self: Box<Self>, head: u64) -> Result<()> {
        let mut session = Connected::<B>(&mut self.tx);
        while engine::purge_rest(&mut session, "").await?.is_some() {}
        engine::finish(&mut session, &self.checks, head).await?;
        self.tx.commit().await?;
        Ok(())
    }
}
