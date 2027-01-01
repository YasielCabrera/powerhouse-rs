//! Shared transactional engine for native SQLx adapters.
//!
//! Only native stores enable this module. The concrete adapter supplies a typed
//! connection pool and a dialect. There is no process-wide driver registry.

mod group;
mod places;

pub use crate::engine::{
    Dialect, EMBEDDED_MIGRATIONS, Migration, SEGMENTS, SQLITE_MIGRATIONS, lowest_reader,
    no_segments,
};
use crate::{
    Commit, Deleted, Entry, Event, Export, Import, Keys, Receipt, Record, Result, Scan, Store,
    StoreError, Stream, TextVisitor, Visitor,
    engine::{self, Param, Reading, Session, Statement},
    share::Share,
    transfer::{Checks, Line, Page},
    validation,
};
use async_trait::async_trait;
pub use group::Writers;
use group::{PATIENCE, in_turn, write_all};
use places::{Place, Places};
use sqlx::{
    AssertSqlSafe, ColumnIndex, Connection, Database, Decode, Encode, Executor, IntoArguments,
    Pool, Row, SqlSafeStr, Transaction, Type, pool::PoolConnection, query, raw_sql,
};
use std::{
    borrow::Cow,
    ops::{Deref, DerefMut},
    sync::{
        Arc, RwLock, Weak,
        atomic::{AtomicUsize, Ordering},
    },
};

#[derive(Debug, Default)]
pub struct PoolMonitor {
    /// Who gets the next connection.
    places: Arc<Places>,
    waiting: AtomicUsize,
    observer: RwLock<Option<Weak<dyn crate::PoolObserver>>>,
}
struct Waiting<'a>(&'a AtomicUsize);
impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}
/// A connection of the pool with its place, or the transaction that is open on
/// it. The place comes back when the database is ready for others.
struct Taken<DB: Database> {
    held: Option<Held<DB>>,
    place: Option<Place>,
    /// A statement has no answer yet.
    running: bool,
}
enum Held<DB: Database> {
    Connection(PoolConnection<DB>),
    Transaction(Transaction<'static, DB>),
}
/// Only `begin`, `commit`, `rollback` and the end take the connection out.
const TAKEN: &str = "a connection that is in use";
impl<DB: Database> Deref for Taken<DB> {
    type Target = DB::Connection;
    fn deref(&self) -> &Self::Target {
        match self.held.as_ref().expect(TAKEN) {
            Held::Connection(connection) => connection,
            Held::Transaction(transaction) => transaction,
        }
    }
}
impl<DB: Database> DerefMut for Taken<DB> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        match self.held.as_mut().expect(TAKEN) {
            Held::Connection(connection) => connection,
            Held::Transaction(transaction) => transaction,
        }
    }
}
impl<DB: Database> Taken<DB> {
    async fn commit(mut self) -> sqlx::Result<()> {
        let place = self.place.take();
        if let Some(Held::Transaction(transaction)) = self.held.take() {
            transaction.commit().await?;
        }
        drop(place);
        Ok(())
    }
    async fn rollback(mut self) -> sqlx::Result<()> {
        let place = self.place.take();
        if let Some(Held::Transaction(transaction)) = self.held.take() {
            transaction.rollback().await?;
        }
        drop(place);
        Ok(())
    }
}
impl<DB: Database> Drop for Taken<DB> {
    /// A caller can go away in the middle of a statement, and the database
    /// still works on it.
    fn drop(&mut self) {
        let (held, place) = (self.held.take(), self.place.take());
        let busy = self.running || matches!(held, Some(Held::Transaction(_)));
        let Some(held) = held.filter(|_| busy) else {
            return;
        };
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                let _ = match held {
                    Held::Connection(mut connection) => connection.ping().await,
                    Held::Transaction(transaction) => transaction.rollback().await,
                };
                drop(place);
            });
        }
    }
}

/// Wait for a place and a connection, in the order of the share. A connection
/// of the pool is not checked before its use, because each read would then wait
/// twice. So its first statement can find that it ended.
async fn acquire<B: Backend>(backend: &B, share: Share) -> Result<Taken<B::Db>> {
    let (pool, monitor) = (backend.pool(), backend.monitor());
    let observer = monitor
        .observer
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .as_ref()
        .and_then(Weak::upgrade);
    monitor.waiting.fetch_add(1, Ordering::Relaxed);
    let waiting = Waiting(&monitor.waiting);
    let start = std::time::Instant::now();
    let options = pool.options();
    let found = async {
        let place = monitor.places.enter(options.get_max_connections(), share);
        let place = place.await;
        Ok((place, pool.acquire().await?))
    };
    let found = tokio::time::timeout(options.get_acquire_timeout(), found).await;
    let (place, connection) = found.unwrap_or(Err(sqlx::Error::PoolTimedOut))?;
    drop(waiting);
    if let Some(observer) = observer {
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            observer.acquired(start.elapsed())
        }));
    }
    Ok(Taken {
        held: Some(Held::Connection(connection)),
        place: Some(place),
        running: false,
    })
}
/// After one connection ended, the others of the pool often ended too. The pool
/// drops each one that fails here. The new one has the place of the old one.
async fn replace<B: Backend>(backend: &B, taken: &mut Taken<B::Db>) -> Result<()> {
    taken.held = None;
    taken.running = false;
    let pool = backend.pool();
    let options = pool.options();
    let mut left = options.get_max_connections();
    let checked = async {
        loop {
            let mut connection = pool.acquire().await?;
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
    let checked = tokio::time::timeout(options.get_acquire_timeout(), checked).await;
    let connection = checked.unwrap_or(Err(sqlx::Error::PoolTimedOut))?;
    taken.held = Some(Held::Connection(connection));
    Ok(())
}
/// A connection for work that only runs while there is room for it. Hold both
/// until its end.
pub async fn spare<B: Backend>(backend: &B) -> Result<Option<(PoolConnection<B::Db>, Place)>> {
    let (pool, places) = (backend.pool(), &backend.monitor().places);
    let size = pool.options().get_max_connections();
    let Some(place) = places.try_enter(size, &Share::long()) else {
        return Ok(None);
    };
    // Its last user can still be about to give it back.
    Ok(Some((pool.acquire().await?, place)))
}

impl Dialect {
    fn write(self) -> &'static str {
        match self {
            Self::Sqlite | Self::Embedded => "BEGIN IMMEDIATE",
            // A platform can freeze this process later, and it holds the lock
            // that every other server needs. The database then ends the
            // transaction, before the leases of the others end. A server that
            // works leaves the lock much sooner, see `GROUP_TIME`.
            //
            // A plan for the values of each statement takes as long as the
            // statement, and all others wait for the lock. So a connection makes
            // one plan for each text and keeps it. It often makes it while the
            // tables are empty, and then a read of the complete table looks
            // cheap. The next statistics can be far away, so the plan has to use
            // an index from the beginning. This also needs statements that ask
            // for each key: a join can still read a complete index.
            Self::Postgres => {
                "BEGIN ISOLATION LEVEL READ COMMITTED;
                 SET LOCAL synchronous_commit=on;
                 SET LOCAL idle_in_transaction_session_timeout='3s';
                 SET LOCAL plan_cache_mode=force_generic_plan;
                 SET LOCAL enable_seqscan=off"
            }
        }
    }
    fn snapshot(self) -> &'static str {
        match self {
            Self::Sqlite | Self::Embedded => "BEGIN",
            Self::Postgres => "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY",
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

/// The transaction of a writer and the present head.
type Writer<DB> = (Taken<DB>, engine::Head);

pub trait Backend: Send + Sync {
    type Db: Database;
    const DIALECT: Dialect;
    /// Append-only, one script per schema revision starting with version 1.
    const MIGRATIONS: &'static [Migration];
    fn pool(&self) -> &Pool<Self::Db>;
    fn monitor(&self) -> &PoolMonitor;
    fn writers(&self) -> &Writers;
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
    /// Tests can suspend a real SQL writer just before or after COMMIT, and
    /// count the flushes.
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
    for<'a> &'a str: Decode<'a, DB> + Type<DB>,
{
    fn int(&mut self, column: usize) -> Result<i64> {
        Ok(self.0.try_get(column)?)
    }
    fn text(&mut self, column: usize) -> Result<Option<String>> {
        Ok(self.0.try_get(column)?)
    }
    fn stored(&mut self, column: usize) -> Result<Option<String>> {
        match self.0.try_get(column) {
            Err(sqlx::Error::ColumnDecode { .. }) => Ok(Some(String::new())),
            text => Ok(text?),
        }
    }
    fn with_text(&mut self, column: usize, read: impl FnOnce(&str)) -> Result<()> {
        match self.0.try_get(column) {
            Err(sqlx::Error::ColumnDecode { .. }) => read(""),
            text => read(text?),
        }
        Ok(())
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
    for<'a> &'a str: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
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
        now(self).await
    }
}

impl<B: Backend<Db = DB>, DB: Database> Connected<'_, B>
where
    DB::Arguments: IntoArguments<DB>,
    for<'a> i64: Encode<'a, DB> + Type<DB>,
    for<'a> Option<String>: Encode<'a, DB> + Type<DB>,
    for<'a> &'a str: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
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

async fn now<S: Session>(s: &mut S) -> Result<u64> {
    let time = S::DIALECT.time().unwrap_or("NULL");
    let now = s.first(Statement::new(format!("SELECT {time}"))).await?;
    now.map_or(Ok(0), |mut row| engine::Row::counter(&mut row, 0))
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
/// that is not valid never waits for one. A transaction here only reads, so its
/// end is a rollback.
struct Pooled<'a, B: Backend>(&'a B, Option<Taken<B::Db>>);

impl<'a, B: Backend> Pooled<'a, B> {
    fn new(backend: &'a B) -> Self {
        Self(backend, None)
    }
    async fn taken(&mut self) -> Result<&mut Taken<B::Db>> {
        Ok(match &mut self.1 {
            Some(taken) => taken,
            empty => empty.insert(match self.0.pooled() {
                true => snapshot(self.0, Share::now()).await?,
                false => acquire(self.0, Share::now()).await?,
            }),
        })
    }
}
impl<B: Backend<Db = DB>, DB: Database> Session for Pooled<'_, B>
where
    DB::Arguments: IntoArguments<DB>,
    usize: ColumnIndex<DB::Row>,
    for<'a> i64: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> String: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> Option<String>: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> &'a str: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> &'a mut DB::Connection: Executor<'a, Database = DB>,
{
    type Row = SqlRow<DB::Row>;
    const DIALECT: Dialect = B::DIALECT;
    const MIGRATIONS: &'static [Migration] = B::MIGRATIONS;

    async fn rows(&mut self, s: Statement<'_>) -> Result<Vec<Self::Row>> {
        let taken = self.taken().await?;
        taken.running = true;
        let mut rows = Connected::<B>(taken).fetch(&s).await;
        // It only reads, so it can run again on another connection.
        if rows.as_ref().is_err_and(is_broken) {
            let mut taken = self.1.take().expect(TAKEN);
            replace(self.0, &mut taken).await?;
            if self.0.pooled() {
                taken = begin(taken, B::DIALECT.snapshot()).await?;
            }
            taken.running = true;
            rows = Connected::<B>(self.1.insert(taken)).fetch(&s).await;
        }
        if let Some(taken) = &mut self.1 {
            taken.running = false;
        }
        Ok(rows?)
    }
    async fn script(&mut self, text: &'static str) -> Result<()> {
        Connected::<B>(self.taken().await?).script(text).await
    }
    async fn now_ms(&mut self) -> Result<u64> {
        now(self).await
    }
}

pub async fn migrate<B: Backend<Db = DB>, DB: Database>(adapter: &B) -> Result<()>
where
    DB::Arguments: IntoArguments<DB>,
    usize: ColumnIndex<DB::Row>,
    for<'a> i64: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> String: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> Option<String>: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> &'a str: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> &'a mut DB::Connection: Executor<'a, Database = DB>,
{
    let mut tx = adapter.pool().begin_with(B::DIALECT.write()).await?;
    let mut session = Connected::<B>(&mut tx);
    if matches!(B::DIALECT, Dialect::Postgres) {
        // CREATE TABLE IF NOT EXISTS alone races in PostgreSQL catalogs.
        session
            .script("SELECT pg_advisory_xact_lock(1885892453, 1)")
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

async fn begin<DB: Database>(mut taken: Taken<DB>, begin: &'static str) -> sqlx::Result<Taken<DB>> {
    if let Some(Held::Connection(connection)) = taken.held.take() {
        let transaction = Transaction::begin(connection, Some(begin.into_sql_str())).await?;
        taken.held = Some(Held::Transaction(transaction));
    }
    Ok(taken)
}
/// Nothing happened yet when the first one fails, so another connection can
/// begin.
async fn begin_with<B: Backend>(
    adapter: &B,
    script: &'static str,
    share: Share,
) -> Result<Taken<B::Db>> {
    let taken = acquire(adapter, share.clone()).await?;
    match begin(taken, script).await {
        Err(error) if is_broken(&error) => {
            let mut taken = acquire(adapter, share).await?;
            replace(adapter, &mut taken).await?;
            Ok(begin(taken, script).await?)
        }
        begun => Ok(begun?),
    }
}

/// Begin a transaction that excludes every other writer. The caller has the turn.
async fn writer<B: Backend<Db = DB>, DB: Database>(adapter: &B) -> Result<Writer<DB>>
where
    DB::Arguments: IntoArguments<DB>,
    usize: ColumnIndex<DB::Row>,
    for<'a> i64: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> String: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> Option<String>: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> &'a str: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> &'a mut DB::Connection: Executor<'a, Database = DB>,
{
    let mut tx = begin_with(adapter, B::DIALECT.write(), Share::first()).await?;
    let head = engine::locked_head(&mut Connected::<B>(&mut tx)).await?;
    Ok((tx, head))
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
async fn snapshot<B: Backend>(adapter: &B, share: Share) -> Result<Taken<B::Db>> {
    begin_with(adapter, B::DIALECT.snapshot(), share).await
}

#[async_trait]
impl<B: Backend<Db = DB> + Clone + 'static, DB: Database> Store for B
where
    DB::Arguments: IntoArguments<DB>,
    usize: ColumnIndex<DB::Row>,
    for<'a> i64: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> String: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> Option<String>: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> &'a str: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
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
            waiting: self.monitor().waiting.load(Ordering::Relaxed),
        })
    }
    fn observe_pool(&self, observer: Weak<dyn crate::PoolObserver>) {
        let known = &self.monitor().observer;
        *known.write().unwrap_or_else(|e| e.into_inner()) = Some(observer);
    }
    async fn reclaim(&self, budget_ms: u64) -> Result<crate::Reclaim> {
        self.compact(budget_ms).await
    }
    async fn get(&self, ns: &str, key: &str) -> Result<Record> {
        engine::get(&mut Pooled::new(self), ns, key).await
    }
    async fn records(
        &self,
        names: &[(&str, &str)],
        purges: &[&str],
    ) -> Result<(Vec<Record>, Vec<bool>)> {
        engine::records_of(&mut Pooled::new(self), names, purges).await
    }
    async fn lookup(&self, ns: &str, keys: &[&str]) -> Result<Vec<Entry>> {
        engine::lookup(&mut Pooled::new(self), ns, keys).await
    }
    async fn lookup_text(&self, ns: &str, keys: &[&str], each: TextVisitor<'_>) -> Result<()> {
        engine::lookup_text(&mut Pooled::new(self), ns, keys, each).await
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
    async fn scans(&self, scans: &[Scan<'_>], limit: u32) -> Result<Vec<Vec<Entry>>> {
        engine::scans(&mut Pooled::new(self), scans, limit).await
    }
    async fn deleted(&self, ns: &str, after: Option<&str>, limit: u32) -> Result<Deleted> {
        engine::deleted(&mut Pooled::new(self), ns, after, limit).await
    }
    async fn visit(&self, ranges: &[Keys<'_>], each: Visitor<'_>) -> Result<()> {
        validation::ranges(ranges)?;
        let mut tx = snapshot(self, Share::now()).await?;
        engine::visit(&mut Connected::<B>(&mut tx), ranges, each).await?;
        tx.commit().await?;
        Ok(())
    }
    async fn visit_short(&self, ranges: &[Keys<'_>], each: Visitor<'_>) -> Result<()> {
        validation::ranges(ranges)?;
        if ranges.is_empty() {
            return Ok(());
        }
        // One statement shows one commit. Its connection goes back before
        // another question, because the pool can have only one.
        let found = engine::visit_short(&mut Pooled::new(self), ranges).await?;
        match found {
            Some(found) => {
                let found = found.into_iter();
                found.for_each(|(index, entry)| each(index, entry));
                Ok(())
            }
            None => self.visit(ranges, each).await,
        }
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
        batch.inputs()?;
        let (answer, starts) = self.writers().queue(batch);
        // A task of its own goes on when this caller goes away, because other
        // commits can be in the same group.
        if starts {
            write_all(self.clone(), 0);
        }
        answer.await.unwrap_or_else(|_| {
            let text = "the program ended before the database answered a commit";
            Err(StoreError::Backend(text.into()))
        })
    }

    async fn purge_rest(&self) -> Result<bool> {
        let backend = self.clone();
        let page = tokio::spawn(async move {
            let page = async {
                let (mut tx, _) = writer(&backend).await?;
                let found = engine::purge_rest(&mut Connected::<B>(&mut tx), "").await?;
                tx.commit().await?;
                Ok(found.is_some())
            };
            in_turn(&backend, page, PATIENCE, || {}).await
        });
        page.await
            .unwrap_or_else(|error| Err(StoreError::Backend(format!("a purge stopped: {error}"))))
    }

    async fn begin_export(&self) -> Result<Box<dyn Export + '_>> {
        let mut tx = snapshot(self, Share::long()).await?;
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
        // Nobody else writes to an empty store that waits for this.
        let turn = self.writers().turn().await;
        let (mut tx, head) = writer(self).await?;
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
    tx: Option<Taken<B::Db>>,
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
    for<'a> &'a str: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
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
    tx: Taken<B::Db>,
    _turn: tokio::sync::MutexGuard<'a, ()>,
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
    for<'a> &'a str: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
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
