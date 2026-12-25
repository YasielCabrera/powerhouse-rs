//! Shared transactional engine for native SQLx adapters.
//!
//! Only native stores enable this module. The concrete adapter supplies a typed
//! connection pool and a dialect. There is no process-wide driver registry.

use crate::{
    Commit, Entry, Event, Keys, Receipt, Record, Result, SNAPSHOT_VERSION, Snapshot, Store,
    StoreError, StoredRecord, Stream, Visitor, validation,
};
use async_trait::async_trait;
use serde_json::Value;
use sqlx::SqlSafeStr;
use sqlx::{
    ColumnIndex, Database, Decode, Encode, Executor, IntoArguments, Pool, QueryBuilder, Row,
    Transaction, Type, query,
};
use std::sync::{
    Arc, RwLock, Weak,
    atomic::{AtomicUsize, Ordering},
};
use std::{collections::BTreeMap, marker::PhantomData};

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
async fn acquire<B: Backend>(backend: &B) -> Result<sqlx::pool::PoolConnection<B::Db>> {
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

const CLOCK: &str = "CREATE TABLE IF NOT EXISTS ph_store_clock (
    singleton BIGINT NOT NULL PRIMARY KEY CHECK(singleton=1),
    version BIGINT NOT NULL, head BIGINT NOT NULL CHECK(head>=0)
)";
const HEAD: &str = "SELECT head,version FROM ph_store_clock WHERE singleton=1";
// Eight bindings per event fit even the older SQLite limit of 999.
const CHUNK: usize = 100;
/// Entries that a visit holds in memory at once.
const VISIT: i64 = 1000;

#[derive(Clone, Copy, Debug)]
pub enum Dialect {
    Sqlite,
    Postgres,
}

impl Dialect {
    fn write(self) -> &'static str {
        match self {
            Self::Sqlite => "BEGIN IMMEDIATE",
            Self::Postgres => "BEGIN ISOLATION LEVEL READ COMMITTED",
        }
    }
    fn snapshot(self) -> &'static str {
        match self {
            Self::Sqlite => "BEGIN",
            Self::Postgres => "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY",
        }
    }
    fn now(self) -> &'static str {
        match self {
            Self::Sqlite => "SELECT CAST(unixepoch('subsec') * 1000 AS INTEGER)",
            Self::Postgres => "SELECT floor(EXTRACT(epoch FROM clock_timestamp())*1000)::bigint",
        }
    }
}

/// One step of the storage schema.
#[derive(Clone, Copy, Debug)]
pub struct Migration {
    pub name: &'static str,
    script: &'static str,
}
impl Migration {
    pub const fn new(name: &'static str, script: &'static str) -> Self {
        Self { name, script }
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
    u64,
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

fn nonnegative(n: i64) -> Result<u64> {
    n.try_into()
        .map_err(|_| StoreError::Backend("negative stored counter".into()))
}

fn decode(text: String) -> Result<Value> {
    serde_json::from_str(&text)
        .map_err(|e| StoreError::Backend(format!("invalid stored JSON: {e}")))
}

fn prefix_end(prefix: &str) -> Option<String> {
    for (i, c) in prefix.char_indices().rev() {
        let mut next = u32::from(c) + 1;
        if next == 0xD800 {
            next = 0xE000;
        }
        if let Some(next) = char::from_u32(next) {
            let mut result = prefix[..i].to_owned();
            result.push(next);
            return Some(result);
        }
    }
    None
}

pub async fn migrate<B: Backend<Db = DB>, DB: Database>(adapter: &B) -> Result<()>
where
    DB::Arguments: IntoArguments<DB>,
    usize: ColumnIndex<DB::Row>,
    for<'a> i64: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> &'a mut DB::Connection: Executor<'a, Database = DB>,
{
    let mut tx = adapter.pool().begin_with(B::DIALECT.write()).await?;
    if matches!(B::DIALECT, Dialect::Postgres) {
        query("SET LOCAL synchronous_commit=on")
            .execute(&mut *tx)
            .await?;
        // CREATE TABLE IF NOT EXISTS alone races in PostgreSQL catalogs.
        query("SELECT pg_advisory_xact_lock(1885892453, 1)")
            .execute(&mut *tx)
            .await?;
    }
    query(CLOCK).execute(&mut *tx).await?;
    query(
        "INSERT INTO ph_store_clock(singleton,version,head) VALUES(1,0,0)
         ON CONFLICT(singleton) DO NOTHING",
    )
    .execute(&mut *tx)
    .await?;
    let lock = match B::DIALECT {
        Dialect::Sqlite => "SELECT version FROM ph_store_clock WHERE singleton=1",
        Dialect::Postgres => "SELECT version FROM ph_store_clock WHERE singleton=1 FOR UPDATE",
    };
    let version: i64 = query(lock).fetch_one(&mut *tx).await?.try_get(0)?;
    if !(0..=B::MIGRATIONS.len() as i64).contains(&version) {
        return Err(StoreError::Schema(version));
    }
    for (index, migration) in B::MIGRATIONS.iter().enumerate().skip(version as usize) {
        sqlx::raw_sql(migration.script).execute(&mut *tx).await?;
        query("UPDATE ph_store_clock SET version=$1 WHERE singleton=1")
            .bind(index as i64 + 1)
            .execute(&mut *tx)
            .await?;
    }
    for sql in [
        "SELECT namespace,entry_key,revision,payload FROM ph_store_kv WHERE 1=0",
        "SELECT ordinal,document_id,branch,scope,stream_index,operation_id,payload,source_peer FROM ph_store_events WHERE 1=0",
        "SELECT document_id FROM ph_store_purges WHERE 1=0",
    ] {
        query(sql).execute(&mut *tx).await?;
    }
    // An indexed tail check rejects a truncated or mismatched backup. A
    // purge can legitimately leave the final ordinal absent from the log.
    let inconsistent = query(
        "SELECT head FROM ph_store_clock, (SELECT COALESCE(MAX(ordinal),0) AS tail
         FROM ph_store_events) AS log
         WHERE head < tail OR (head > tail AND NOT EXISTS (SELECT 1 FROM ph_store_purges))",
    )
    .fetch_optional(&mut *tx)
    .await?;
    if inconsistent.is_some() {
        return Err(StoreError::Backend("inconsistent event log head".into()));
    }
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
        Dialect::Sqlite => "SELECT COUNT(*) FROM sqlite_master WHERE name='ph_store_clock'",
        Dialect::Postgres => "SELECT COUNT(to_regclass('ph_store_clock'))",
    };
    let tables: i64 = query(tables).fetch_one(&mut *db).await?.try_get(0)?;
    let version = if tables == 0 {
        None
    } else {
        query("SELECT version FROM ph_store_clock WHERE singleton=1")
            .fetch_optional(&mut *db)
            .await?
    };
    let version = version.map_or(Ok(0), |row| row.try_get(0))?;
    let done = usize::try_from(version).map_err(|_| StoreError::Schema(version))?;
    let pending = B::MIGRATIONS.iter().skip(done).map(|step| step.name);
    Ok(Schema {
        version,
        pending: pending.collect(),
    })
}

struct Sql<DB>(PhantomData<DB>);

impl<DB: Database> Sql<DB>
where
    DB::Arguments: IntoArguments<DB>,
    usize: ColumnIndex<DB::Row>,
    for<'a> i64: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> String: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> Option<String>: Decode<'a, DB> + Encode<'a, DB> + Type<DB>,
    for<'a> &'a str: Encode<'a, DB> + Type<DB>,
    for<'a> &'a mut DB::Connection: Executor<'a, Database = DB>,
{
    fn event(row: DB::Row) -> Result<Event> {
        Ok(Event {
            ordinal: nonnegative(row.try_get(0)?)?,
            stream: Stream {
                document_id: row.try_get(1)?,
                branch: row.try_get(2)?,
                scope: row.try_get(3)?,
            },
            index: nonnegative(row.try_get(4)?)?,
            operation_id: row.try_get(5)?,
            payload: decode(row.try_get(6)?)?,
            source_peer: row.try_get(7)?,
        })
    }

    fn record(row: DB::Row) -> Result<Record> {
        Ok(Record {
            revision: nonnegative(row.try_get(0)?)?,
            value: row
                .try_get::<Option<String>, _>(1)?
                .map(decode)
                .transpose()?,
        })
    }

    fn checked_head<B: Backend<Db = DB>>(row: DB::Row) -> Result<u64> {
        let version: i64 = row.try_get(1)?;
        if version != B::MIGRATIONS.len() as i64 {
            return Err(StoreError::Schema(version));
        }
        nonnegative(row.try_get(0)?)
    }

    async fn writer<B: Backend<Db = DB>>(adapter: &B) -> Result<Writer<'_, DB>> {
        let dialect = B::DIALECT;
        // A writer that waits needs no connection, so readers can have it.
        let turn = match adapter.turns() {
            Some(turns) => Some(turns.lock().await),
            None => None,
        };
        let mut tx = Transaction::begin(
            acquire(adapter).await?,
            Some(dialect.write().into_sql_str()),
        )
        .await?;
        // A database sequence may allocate ordinals to transactions that
        // finish out of order. Reserve the head through the whole commit.
        let sql = match dialect {
            Dialect::Sqlite => HEAD,
            Dialect::Postgres => {
                query("SET LOCAL synchronous_commit=on")
                    .execute(&mut *tx)
                    .await?;
                "SELECT head,version FROM ph_store_clock WHERE singleton=1 FOR UPDATE"
            }
        };
        let head = Self::checked_head::<B>(query(sql).fetch_one(&mut *tx).await?)?;
        Ok((turn, tx, head))
    }

    /// Read only the requested revisions and stream heads, in bounded SQL
    /// batches. The input position joins each result to its original key
    /// without relying on the server's default sorting or collation.
    async fn read_inputs(
        tx: &mut Transaction<'_, DB>,
        inputs: &mut validation::Inputs<'_>,
    ) -> Result<()> {
        let mut keys = inputs.records.iter_mut().collect::<Vec<_>>();
        for chunk in keys.chunks_mut(CHUNK) {
            let mut q = QueryBuilder::<DB>::new("WITH wanted(pos,ns,k) AS (");
            q.push_values(chunk.iter().enumerate(), |mut row, (pos, ((ns, k), _))| {
                row.push_bind(pos as i64).push_bind(*ns).push_bind(*k);
            });
            q.push(") SELECT COALESCE(r.revision,0), CASE WHEN r.namespace=")
                .push_bind(crate::lease::NAMESPACE)
                .push(
                    " THEN r.payload ELSE NULL END
                       FROM wanted w LEFT JOIN ph_store_kv r
                       ON r.namespace=w.ns AND r.entry_key=w.k
                       ORDER BY w.pos",
                );
            let rows = q.build().fetch_all(&mut **tx).await?;
            if rows.len() != chunk.len() {
                return Err(StoreError::Backend("inconsistent metadata lookup".into()));
            }
            for ((_, record), row) in chunk.iter_mut().zip(rows) {
                **record = Self::record(row)?;
            }
        }
        let mut streams = inputs.streams.iter_mut().collect::<Vec<_>>();
        for chunk in streams.chunks_mut(CHUNK) {
            let mut q = QueryBuilder::<DB>::new("WITH wanted(pos,doc,branch,scope) AS (");
            q.push_values(chunk.iter().enumerate(), |mut row, (pos, (stream, _))| {
                row.push_bind(pos as i64)
                    .push_bind(stream.document_id.as_str())
                    .push_bind(stream.branch.as_str())
                    .push_bind(stream.scope.as_str());
            });
            q.push(
                ") SELECT p.document_id, COALESCE((
                        SELECT e.stream_index FROM ph_store_events e
                        WHERE e.document_id=w.doc AND e.branch=w.branch AND e.scope=w.scope
                        ORDER BY e.stream_index DESC LIMIT 1
                    ),-1)
                    FROM wanted w LEFT JOIN ph_store_purges p ON p.document_id=w.doc
                    ORDER BY w.pos",
            );
            let rows = q.build().fetch_all(&mut **tx).await?;
            if rows.len() != chunk.len() {
                return Err(StoreError::Backend("inconsistent stream lookup".into()));
            }
            for ((_, next), row) in chunk.iter_mut().zip(rows) {
                if let Some(doc) = row.try_get::<Option<String>, _>(0)? {
                    return Err(StoreError::Purged(doc));
                }
                let index: i64 = row.try_get(1)?;
                if index != -1 {
                    **next = validation::increment(nonnegative(index)?)?;
                }
            }
        }
        Ok(())
    }

    async fn write_rows(
        tx: &mut Transaction<'_, DB>,
        records: Vec<StoredRecord>,
        events: Vec<Event>,
        purges: Vec<String>,
        new_head: Option<u64>,
    ) -> Result<()> {
        for chunk in records.chunks(CHUNK) {
            let mut q = QueryBuilder::<DB>::new(
                "INSERT INTO ph_store_kv(namespace,entry_key,revision,payload) ",
            );
            q.push_values(chunk, |mut row, record| {
                row.push_bind(record.namespace.as_str())
                    .push_bind(record.key.as_str())
                    .push_bind(record.revision as i64)
                    .push_bind(record.value.as_ref().map(Value::to_string));
            });
            q.push(" ON CONFLICT(namespace,entry_key) DO UPDATE SET revision=excluded.revision,payload=excluded.payload");
            q.build().execute(&mut **tx).await?;
        }
        for chunk in events.chunks(CHUNK) {
            let mut q = QueryBuilder::<DB>::new(
                "INSERT INTO ph_store_events(ordinal,document_id,branch,scope,stream_index,operation_id,payload,source_peer) ",
            );
            q.push_values(chunk, |mut row, event| {
                row.push_bind(event.ordinal as i64)
                    .push_bind(event.stream.document_id.as_str())
                    .push_bind(event.stream.branch.as_str())
                    .push_bind(event.stream.scope.as_str())
                    .push_bind(event.index as i64)
                    .push_bind(event.operation_id.as_str())
                    .push_bind(event.payload.to_string())
                    .push_bind(event.source_peer.clone());
            });
            q.build().execute(&mut **tx).await?;
        }
        for chunk in purges.chunks(CHUNK) {
            let mut q = QueryBuilder::<DB>::new("INSERT INTO ph_store_purges(document_id) ");
            q.push_values(chunk, |mut row, id| {
                row.push_bind(id.as_str());
            });
            q.push(" ON CONFLICT(document_id) DO NOTHING");
            q.build().execute(&mut **tx).await?;
            let mut q =
                QueryBuilder::<DB>::new("DELETE FROM ph_store_events WHERE document_id IN (");
            let mut ids = q.separated(",");
            for id in chunk {
                ids.push_bind(id.as_str());
            }
            q.push(")");
            q.build().execute(&mut **tx).await?;
        }
        if let Some(head) = new_head {
            query("UPDATE ph_store_clock SET head=$1 WHERE singleton=1")
                .bind(validation::counter(head)?)
                .execute(&mut **tx)
                .await?;
        }
        Ok(())
    }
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
        validation::key(ns, key)?;
        let row =
            query("SELECT revision,payload FROM ph_store_kv WHERE namespace=$1 AND entry_key=$2")
                .bind(ns)
                .bind(key)
                .fetch_optional(&mut *acquire(self).await?)
                .await?;
        Ok(row.map(Sql::<DB>::record).transpose()?.unwrap_or_default())
    }

    async fn lookup(&self, ns: &str, keys: &[&str]) -> Result<Vec<Entry>> {
        let keys = validation::live_keys(ns, keys)?
            .into_iter()
            .collect::<Vec<_>>();
        if keys.is_empty() {
            return Ok(vec![]);
        }
        let mut connection = acquire(self).await?;
        let mut entries = Vec::with_capacity(keys.len());
        for chunk in keys.chunks(512) {
            let mut stmt = QueryBuilder::<DB>::new(
                "SELECT entry_key,revision,payload FROM ph_store_kv WHERE namespace=",
            );
            stmt.push_bind(ns)
                .push(" AND payload IS NOT NULL AND entry_key IN (");
            let mut list = stmt.separated(",");
            for key in chunk {
                list.push_bind(*key);
            }
            stmt.push(") ORDER BY entry_key");
            for row in stmt.build().fetch_all(&mut *connection).await? {
                entries.push(Entry {
                    key: row.try_get(0)?,
                    revision: nonnegative(row.try_get(1)?)?,
                    value: decode(row.try_get(2)?)?,
                });
            }
        }
        Ok(entries)
    }

    async fn scan(
        &self,
        ns: &str,
        prefix: &str,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<Entry>> {
        validation::scan(ns, prefix, after, limit)?;
        let mut q = QueryBuilder::<DB>::new(
            "SELECT entry_key,revision,payload FROM ph_store_kv WHERE namespace=",
        );
        // SQLite looks up only one lower bound, and reads all rows from there.
        let (from, start) = match after {
            Some(after) if after >= prefix => (" AND entry_key > ", after),
            _ => (" AND entry_key >= ", prefix),
        };
        q.push_bind(ns)
            .push(" AND payload IS NOT NULL")
            .push(from)
            .push_bind(start);
        if let Some(end) = prefix_end(prefix) {
            q.push(" AND entry_key < ").push_bind(end);
        }
        q.push(" ORDER BY entry_key LIMIT ")
            .push_bind(i64::from(limit));
        q.build()
            .fetch_all(&mut *acquire(self).await?)
            .await?
            .into_iter()
            .map(|row| {
                Ok(Entry {
                    key: row.try_get(0)?,
                    revision: nonnegative(row.try_get(1)?)?,
                    value: decode(row.try_get(2)?)?,
                })
            })
            .collect()
    }

    async fn visit(&self, ranges: &[Keys<'_>], each: Visitor<'_>) -> Result<()> {
        validation::ranges(ranges)?;
        let snapshot = B::DIALECT.snapshot().into_sql_str();
        let mut tx = Transaction::begin(acquire(self).await?, Some(snapshot)).await?;
        for (index, range) in ranges.iter().enumerate() {
            let mut start = range.start.clone();
            let mut from = " AND entry_key >= ";
            loop {
                let mut page = QueryBuilder::<DB>::new(
                    "SELECT entry_key,revision,payload FROM ph_store_kv WHERE namespace=",
                );
                page.push_bind(range.namespace)
                    .push(" AND payload IS NOT NULL")
                    .push(from)
                    .push_bind(start.as_str())
                    .push(" AND entry_key < ")
                    .push_bind(range.end.as_str())
                    .push(" ORDER BY entry_key LIMIT ")
                    .push_bind(VISIT);
                let rows = page.build().fetch_all(&mut *tx).await?;
                let done = rows.len() < VISIT as usize;
                let mut last = None;
                for row in rows {
                    let key: String = row.try_get(0)?;
                    last = Some(key.clone());
                    let entry = Entry {
                        key,
                        revision: nonnegative(row.try_get(1)?)?,
                        value: decode(row.try_get(2)?)?,
                    };
                    each(index, entry);
                }
                match last {
                    Some(key) if !done => (start, from) = (key, " AND entry_key > "),
                    _ => break,
                }
            }
        }
        tx.commit().await?;
        Ok(())
    }

    async fn stream(&self, stream: &Stream, from_index: u64, limit: u32) -> Result<Vec<Event>> {
        validation::page(from_index, limit)?;
        stream.validate()?;
        query(
            "SELECT ordinal,document_id,branch,scope,stream_index,operation_id,payload,source_peer
             FROM ph_store_events
             WHERE document_id=$1 AND branch=$2 AND scope=$3 AND stream_index >= $4
             ORDER BY stream_index LIMIT $5",
        )
        .bind(stream.document_id.as_str())
        .bind(stream.branch.as_str())
        .bind(stream.scope.as_str())
        .bind(from_index as i64)
        .bind(i64::from(limit))
        .fetch_all(&mut *acquire(self).await?)
        .await?
        .into_iter()
        .map(Sql::<DB>::event)
        .collect()
    }

    async fn has_operations(&self, id: &str, branch: &str, ids: &[String]) -> Result<bool> {
        validation::document(id)?;
        validation::branch(branch)?;
        for chunk in ids.chunks(CHUNK) {
            let mut stmt =
                QueryBuilder::<DB>::new("SELECT 1 FROM ph_store_events WHERE document_id=");
            stmt.push_bind(id)
                .push(" AND branch=")
                .push_bind(branch)
                .push(" AND operation_id IN (");
            let mut list = stmt.separated(",");
            for candidate in chunk {
                list.push_bind(candidate.as_str());
            }
            stmt.push(") LIMIT 1");
            if stmt
                .build()
                .fetch_optional(&mut *acquire(self).await?)
                .await?
                .is_some()
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    async fn document(
        &self,
        doc: &str,
        branch: &str,
        after: u64,
        limit: u32,
    ) -> Result<Vec<Event>> {
        validation::document(doc)?;
        validation::branch(branch)?;
        validation::page(after, limit)?;
        query(
            "SELECT ordinal,document_id,branch,scope,stream_index,operation_id,payload,source_peer
             FROM ph_store_events WHERE document_id=$1 AND branch=$2 AND ordinal > $3
             ORDER BY ordinal LIMIT $4",
        )
        .bind(doc)
        .bind(branch)
        .bind(after as i64)
        .bind(i64::from(limit))
        .fetch_all(&mut *acquire(self).await?)
        .await?
        .into_iter()
        .map(Sql::<DB>::event)
        .collect()
    }

    async fn feed(&self, after: u64, limit: u32) -> Result<Vec<Event>> {
        validation::page(after, limit)?;
        query(
            "SELECT ordinal,document_id,branch,scope,stream_index,operation_id,payload,source_peer
             FROM ph_store_events WHERE ordinal > $1 ORDER BY ordinal LIMIT $2",
        )
        .bind(after as i64)
        .bind(i64::from(limit))
        .fetch_all(&mut *acquire(self).await?)
        .await?
        .into_iter()
        .map(Sql::<DB>::event)
        .collect()
    }

    async fn collection(
        &self,
        ids: &[&str],
        branch: &str,
        after: u64,
        through: u64,
        limit: u32,
    ) -> Result<Vec<Event>> {
        let names = validation::selected(ids, branch, after, through, limit)?
            .into_iter()
            .collect::<Vec<_>>();
        if names.is_empty() || after >= through {
            return Ok(Vec::new());
        }
        let mut connection = acquire(self).await?;
        // Keep below SQLite's small parameter budget. Each subset returns
        // its first N rows. Their union contains the first N globally.
        let mut rows = Vec::new();
        let mut upper = through;
        for chunk in names.chunks(512) {
            let mut stmt = QueryBuilder::<DB>::new(
                "SELECT ordinal,document_id,branch,scope,stream_index,operation_id,payload,source_peer
                 FROM ph_store_events WHERE branch=");
            stmt.push_bind(branch)
                .push(" AND ordinal > ")
                .push_bind(after as i64)
                .push(" AND ordinal <= ")
                .push_bind(upper as i64)
                .push(" AND document_id IN (");
            let mut list = stmt.separated(",");
            for id in chunk {
                list.push_bind(*id);
            }
            stmt.push(") ORDER BY ordinal LIMIT ")
                .push_bind(i64::from(limit));
            for row in stmt.build().fetch_all(&mut *connection).await? {
                rows.push(Sql::<DB>::event(row)?);
            }
            if names.len() > 512 {
                rows.sort_unstable_by_key(|row| row.ordinal);
                rows.truncate(limit as usize);
                if rows.len() == limit as usize {
                    upper = rows[limit as usize - 1].ordinal - 1;
                    if upper <= after {
                        break;
                    }
                }
            }
        }
        Ok(rows)
    }
    async fn events_at(&self, ordinals: &[u64]) -> Result<Vec<Event>> {
        let positions = validation::positions(ordinals)?;
        if positions.is_empty() {
            return Ok(vec![]);
        }
        let mut connection = acquire(self).await?;
        let mut result = Vec::with_capacity(positions.len());
        for chunk in positions.chunks(512) {
            let mut stmt = QueryBuilder::<DB>::new(
                "SELECT ordinal,document_id,branch,scope,stream_index,operation_id,payload,source_peer
                 FROM ph_store_events WHERE ordinal IN (");
            let mut list = stmt.separated(",");
            for n in chunk {
                list.push_bind(*n as i64);
            }
            stmt.push(") ORDER BY ordinal");
            for row in stmt.build().fetch_all(&mut *connection).await? {
                result.push(Sql::<DB>::event(row)?);
            }
        }
        Ok(result)
    }

    async fn head(&self) -> Result<u64> {
        Sql::<DB>::checked_head::<B>(query(HEAD).fetch_one(&mut *acquire(self).await?).await?)
    }

    async fn now_ms(&self) -> Result<u64> {
        nonnegative(
            query(B::DIALECT.now())
                .fetch_one(&mut *acquire(self).await?)
                .await?
                .try_get(0)?,
        )
    }

    async fn is_purged(&self, doc: &str) -> Result<bool> {
        validation::document(doc)?;
        Ok(
            query("SELECT document_id FROM ph_store_purges WHERE document_id=$1")
                .bind(doc)
                .fetch_optional(&mut *acquire(self).await?)
                .await?
                .is_some(),
        )
    }

    async fn commit(&self, batch: Commit) -> Result<Receipt> {
        let mut inputs = batch.inputs()?;
        let (_turn, mut tx, head) = Sql::<DB>::writer(self).await?;
        Sql::<DB>::read_inputs(&mut tx, &mut inputs).await?;
        let now = if batch.requires_time() {
            nonnegative(
                query(B::DIALECT.now())
                    .fetch_one(&mut *tx)
                    .await?
                    .try_get(0)?,
            )?
        } else {
            0
        };
        let receipt = batch.decide(inputs, head, now)?;
        // One final value per key keeps repeated in-batch writes legal on Postgres.
        let records = batch
            .changes
            .into_iter()
            .zip(&receipt.revisions)
            .map(|((ns, key, value), revision)| ((ns, key), (*revision, value)))
            .collect::<BTreeMap<_, _>>()
            .into_iter()
            .map(|((namespace, key), (revision, value))| StoredRecord {
                namespace,
                key,
                revision,
                value,
            })
            .collect();
        let events = batch
            .appends
            .into_iter()
            .zip(&receipt.ordinals)
            .map(|(a, n)| a.at(*n))
            .collect();
        let new_head = (head != receipt.head).then_some(receipt.head);
        Sql::<DB>::write_rows(&mut tx, records, events, batch.purges, new_head).await?;
        #[cfg(feature = "test-hooks")]
        self.observe_commit(false);
        tx.commit().await?;
        #[cfg(feature = "test-hooks")]
        self.observe_commit(true);
        Ok(receipt)
    }

    async fn export(&self) -> Result<Snapshot> {
        let mut tx = Transaction::begin(
            acquire(self).await?,
            Some(B::DIALECT.snapshot().into_sql_str()),
        )
        .await?;
        let head = Sql::<DB>::checked_head::<B>(query(HEAD).fetch_one(&mut *tx).await?)?;
        let records = query(
            "SELECT namespace,entry_key,revision,payload
             FROM ph_store_kv ORDER BY namespace,entry_key",
        )
        .fetch_all(&mut *tx)
        .await?
        .into_iter()
        .map(|row| {
            Ok(StoredRecord {
                namespace: row.try_get(0)?,
                key: row.try_get(1)?,
                revision: nonnegative(row.try_get(2)?)?,
                value: row
                    .try_get::<Option<String>, _>(3)?
                    .map(decode)
                    .transpose()?,
            })
        })
        .collect::<Result<_>>()?;
        let events = query(
            "SELECT ordinal,document_id,branch,scope,stream_index,operation_id,payload,source_peer
             FROM ph_store_events ORDER BY ordinal",
        )
        .fetch_all(&mut *tx)
        .await?
        .into_iter()
        .map(Sql::<DB>::event)
        .collect::<Result<_>>()?;
        let purged = query("SELECT document_id FROM ph_store_purges ORDER BY document_id")
            .fetch_all(&mut *tx)
            .await?
            .into_iter()
            .map(|row| row.try_get(0))
            .collect::<sqlx::Result<_>>()?;
        tx.commit().await?;
        Ok(Snapshot {
            version: SNAPSHOT_VERSION,
            head,
            records,
            events,
            purged,
        })
    }

    async fn restore(&self, mut snapshot: Snapshot) -> Result<()> {
        snapshot.prepare_restore()?;
        let (_turn, mut tx, head) = Sql::<DB>::writer(self).await?;
        if head != 0
            || query("SELECT namespace FROM ph_store_kv LIMIT 1")
                .fetch_optional(&mut *tx)
                .await?
                .is_some()
            || query("SELECT document_id FROM ph_store_purges LIMIT 1")
                .fetch_optional(&mut *tx)
                .await?
                .is_some()
        {
            return Err(StoreError::Conflict(
                "restore requires an empty store".into(),
            ));
        }
        Sql::<DB>::write_rows(
            &mut tx,
            snapshot.records,
            snapshot.events,
            snapshot.purged,
            Some(snapshot.head),
        )
        .await?;
        tx.commit().await?;
        Ok(())
    }
}
