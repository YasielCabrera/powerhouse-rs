//! The SQL of every relational store, with the order of its steps.
//!
//! A [`Session`] runs one statement at a time. The adapters add connections,
//! locks and transactions around it, and nothing else decides what a commit
//! means.

use crate::{
    Commit, Deleted, Entry, Event, Keys, Receipt, Record, Result, SNAPSHOT_VERSION, Snapshot,
    StoreError, StoredRecord, Stream, Visitor, validation,
};
use serde_json::Value;
use std::{borrow::Cow, collections::BTreeMap};

/// One step of the storage schema.
#[derive(Clone, Copy, Debug)]
pub struct Migration {
    // Only the adapters of sqlx tell it.
    #[allow(dead_code)]
    pub name: &'static str,
    pub(crate) script: &'static str,
}
impl Migration {
    pub const fn new(name: &'static str, script: &'static str) -> Self {
        Self { name, script }
    }
}

/// The steps of each store in SQLite, in a file or in a Durable Object.
pub const SQLITE_MIGRATIONS: &[Migration] = &[
    Migration::new(
        "0001_store",
        include_str!("../migrations/sqlite/0001_store.sql"),
    ),
    Migration::new(
        "0002_operation_lookup",
        include_str!("../migrations/sqlite/0002_operation_lookup.sql"),
    ),
    Migration::new(
        "0003_links_apart",
        include_str!("../migrations/sqlite/0003_links_apart.sql"),
    ),
    Migration::new(
        "0004_analytics_rows",
        include_str!("../migrations/sqlite/0004_analytics_rows.sql"),
    ),
    Migration::new(
        "0005_purges_in_pages",
        include_str!("../migrations/sqlite/0005_purges_in_pages.sql"),
    ),
];

// Each build has only some of the adapters.
#[allow(dead_code)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Dialect {
    Sqlite,
    Postgres,
    /// SQLite with the limits and the prices of a Durable Object: 100
    /// parameters in a statement, and each row that a statement reads counts.
    Embedded,
}

/// Parameters of one statement in a Durable Object.
const PARAMETERS: usize = 100;
/// A longer list becomes one parameter there. SQLite then reads two rows for
/// each item, so a short one stays apart.
const SHORT_LIST: usize = 48;
/// A list as JSON stays below the limit of one value.
const LIST_BYTES: usize = 1_000_000;

impl Dialect {
    /// Rows of one statement, if each has this many parameters and all share
    /// one more. Eight of them fit even the older SQLite limit of 999.
    fn rows(self, columns: usize) -> usize {
        match self {
            Self::Embedded => (PARAMETERS - 1) / columns,
            _ => 100,
        }
    }
    /// Cut a list into the parts that one statement can take.
    fn lists<T>(self, items: &[T], bytes: impl Fn(&T) -> usize) -> Vec<&[T]> {
        if self != Self::Embedded {
            return items.chunks(512).collect();
        }
        let (mut lists, mut start, mut size) = (Vec::new(), 0, 0);
        for (n, item) in items.iter().enumerate() {
            // JSON writes one byte as at most six.
            let item = 6 * bytes(item) + 3;
            if size + item > LIST_BYTES && n > start {
                lists.push(&items[start..n]);
                (start, size) = (n, 0);
            }
            size += item;
        }
        if start < items.len() {
            lists.push(&items[start..]);
        }
        lists
    }
    /// Deleted keys leave a marker. The planner prefers the primary key, which
    /// reads all markers, and each of them costs money in a Durable Object.
    fn live_keys(self) -> &'static str {
        match self {
            Self::Embedded => " INDEXED BY ph_store_live_keys",
            _ => "",
        }
    }
}

/// A parameter of a statement.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Param<'a> {
    Int(i64),
    Text(Cow<'a, str>),
    Null,
}
impl From<i64> for Param<'_> {
    fn from(n: i64) -> Self {
        Self::Int(n)
    }
}
impl From<u32> for Param<'_> {
    fn from(n: u32) -> Self {
        Self::Int(n.into())
    }
}
impl<'a> From<&'a str> for Param<'a> {
    fn from(text: &'a str) -> Self {
        Self::Text(Cow::Borrowed(text))
    }
}
impl From<String> for Param<'_> {
    fn from(text: String) -> Self {
        Self::Text(Cow::Owned(text))
    }
}
impl<'a, T: Into<Param<'a>>> From<Option<T>> for Param<'a> {
    fn from(value: Option<T>) -> Self {
        value.map_or(Self::Null, Into::into)
    }
}

/// One statement. Its parameters are `$1`, `$2` and so on, in this order.
#[derive(Debug)]
pub(crate) struct Statement<'a> {
    pub text: Cow<'static, str>,
    pub params: Vec<Param<'a>>,
    /// The column of the answer with the JSON of a record or an event.
    #[allow(dead_code)]
    pub payload: Option<usize>,
}
impl<'a> Statement<'a> {
    pub fn new(text: impl Into<Cow<'static, str>>) -> Self {
        Self {
            text: text.into(),
            params: Vec::new(),
            payload: None,
        }
    }
    fn fixed<const N: usize>(text: &'static str, params: [Param<'a>; N]) -> Self {
        Self {
            params: params.into(),
            ..Self::new(text)
        }
    }
    fn payload(mut self, column: usize) -> Self {
        self.payload = Some(column);
        self
    }
    fn push(&mut self, text: &str) -> &mut Self {
        self.text.to_mut().push_str(text);
        self
    }
    fn bind(&mut self, value: impl Into<Param<'a>>) -> &mut Self {
        use std::fmt::Write;
        self.params.push(value.into());
        let _ = write!(self.text.to_mut(), "${}", self.params.len());
        self
    }
    fn separated<T>(
        &mut self,
        items: impl IntoIterator<Item = T>,
        mut each: impl FnMut(&mut Self, T),
    ) -> &mut Self {
        for (n, item) in items.into_iter().enumerate() {
            if n > 0 {
                self.push(",");
            }
            each(self, item);
        }
        self
    }
    fn values<T, const N: usize>(
        &mut self,
        items: impl IntoIterator<Item = T>,
        row: impl Fn(T) -> [Param<'a>; N],
    ) -> &mut Self {
        self.push("VALUES ");
        self.separated(items, |s, item| {
            s.push("(")
                .separated(row(item), |s, value| {
                    s.bind(value);
                })
                .push(")");
        })
    }
    /// ` IN (...)`
    fn within<T: Copy + Into<Param<'a>> + serde::Serialize>(
        &mut self,
        dialect: Dialect,
        items: &[T],
    ) -> Result<&mut Self> {
        if dialect == Dialect::Embedded && items.len() > SHORT_LIST {
            let list = serde_json::to_string(items)
                .map_err(|e| StoreError::Backend(format!("a list of names: {e}")))?;
            self.push(" IN (SELECT value FROM json_each(").bind(list);
            return Ok(self.push("))"));
        }
        self.push(" IN (").separated(items, |s, item| {
            s.bind(*item);
        });
        Ok(self.push(")"))
    }
}

/// A row of an answer. Each cell is read once.
pub(crate) trait Row {
    fn int(&mut self, column: usize) -> Result<i64>;
    fn text(&mut self, column: usize) -> Result<Option<String>>;

    fn counter(&mut self, column: usize) -> Result<u64> {
        let n = self.int(column)?;
        n.try_into()
            .map_err(|_| StoreError::Backend("negative stored counter".into()))
    }
    fn name(&mut self, column: usize) -> Result<String> {
        self.text(column)?
            .ok_or_else(|| StoreError::Backend("missing stored text".into()))
    }
    fn json(&mut self, column: usize) -> Result<Option<Value>> {
        let text = self.text(column)?;
        text.map(|text| {
            serde_json::from_str(&text)
                .map_err(|e| StoreError::Backend(format!("invalid stored JSON: {e}")))
        })
        .transpose()
    }
    fn value(&mut self, column: usize) -> Result<Value> {
        self.json(column)?
            .ok_or_else(|| StoreError::Backend("missing stored JSON".into()))
    }
}

/// A connection, or a transaction that is open on it.
pub(crate) trait Session: Send {
    type Row: Row + Send;
    const DIALECT: Dialect;
    const MIGRATIONS: &'static [Migration];

    fn rows(&mut self, s: Statement<'_>) -> impl Future<Output = Result<Vec<Self::Row>>> + Send;
    /// Run several statements without parameters.
    fn script(&mut self, text: &'static str) -> impl Future<Output = Result<()>> + Send;
    fn now_ms(&mut self) -> impl Future<Output = Result<u64>> + Send;

    fn first(
        &mut self,
        s: Statement<'_>,
    ) -> impl Future<Output = Result<Option<Self::Row>>> + Send {
        async { Ok(self.rows(s).await?.into_iter().next()) }
    }
}

const CLOCK: &str = "CREATE TABLE IF NOT EXISTS ph_store_clock (
    singleton BIGINT NOT NULL PRIMARY KEY CHECK(singleton=1),
    version BIGINT NOT NULL, head BIGINT NOT NULL CHECK(head>=0)
)";
const HEAD: &str = "SELECT head,version FROM ph_store_clock WHERE singleton=1";
const LOCKED_HEAD: &str = "SELECT head,version FROM ph_store_clock WHERE singleton=1 FOR UPDATE";
/// Entries that a visit holds in memory at once.
const VISIT: usize = 1000;

/// The rows of operations that one transaction of a purge deletes.
const PURGE_PAGE: u32 = 500;

/// The operations, without those that a purge has yet to delete. The list of
/// these purges is almost always empty, and then it costs at most one row.
macro_rules! events {
    ($rest:literal) => {
        concat!(
            "SELECT ordinal,document_id,branch,scope,stream_index,operation_id,payload,source_peer
             FROM ph_store_events WHERE document_id NOT IN
             (SELECT entry_key FROM ph_store_kv WHERE namespace='store.purges')",
            $rest
        )
    };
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

/// Create the tables, or bring those of an earlier version up to date. A later
/// version is refused. The caller holds a transaction that excludes others.
pub(crate) async fn migrate<S: Session>(s: &mut S) -> Result<()> {
    s.script(CLOCK).await?;
    s.script(
        "INSERT INTO ph_store_clock(singleton,version,head) VALUES(1,0,0)
         ON CONFLICT(singleton) DO NOTHING",
    )
    .await?;
    let version = head_row(s, true).await?.int(1)?;
    let steps = S::MIGRATIONS;
    if !(0..=steps.len() as i64).contains(&version) {
        return Err(StoreError::Schema(version));
    }
    for (index, step) in steps.iter().enumerate().skip(version as usize) {
        s.script(step.script).await?;
        s.rows(Statement::fixed(
            "UPDATE ph_store_clock SET version=$1 WHERE singleton=1",
            [(index as i64 + 1).into()],
        ))
        .await?;
    }
    for sql in [
        "SELECT namespace,entry_key,revision,payload FROM ph_store_kv WHERE 1=0",
        events!(" AND 1=0"),
        "SELECT document_id FROM ph_store_purges WHERE 1=0",
    ] {
        s.rows(Statement::new(sql)).await?;
    }
    // An indexed tail check rejects a truncated or mismatched backup. A
    // purge can legitimately leave the final ordinal absent from the log.
    let inconsistent = s
        .first(Statement::new(
            "SELECT head FROM ph_store_clock, (SELECT COALESCE(MAX(ordinal),0) AS tail
             FROM ph_store_events) AS log
             WHERE head < tail OR (head > tail AND NOT EXISTS (SELECT 1 FROM ph_store_purges))",
        ))
        .await?;
    if inconsistent.is_some() {
        return Err(StoreError::Backend("inconsistent event log head".into()));
    }
    Ok(())
}

async fn head_row<S: Session>(s: &mut S, lock: bool) -> Result<S::Row> {
    // A database sequence may allocate ordinals to transactions that finish
    // out of order. Reserve the head through the whole commit.
    let sql = match S::DIALECT {
        Dialect::Postgres if lock => LOCKED_HEAD,
        _ => HEAD,
    };
    s.first(Statement::new(sql))
        .await?
        .ok_or_else(|| StoreError::Backend("the store has no clock".into()))
}
async fn checked<S: Session>(s: &mut S, lock: bool) -> Result<u64> {
    let mut row = head_row(s, lock).await?;
    let version = row.int(1)?;
    if version != S::MIGRATIONS.len() as i64 {
        return Err(StoreError::Schema(version));
    }
    row.counter(0)
}
pub(crate) async fn head<S: Session>(s: &mut S) -> Result<u64> {
    checked(s, false).await
}
/// The head for a writer, whose transaction keeps it until its end.
pub(crate) async fn locked_head<S: Session>(s: &mut S) -> Result<u64> {
    checked(s, true).await
}

fn event<R: Row>(mut row: R) -> Result<Event> {
    Ok(Event {
        ordinal: row.counter(0)?,
        stream: Stream {
            document_id: row.name(1)?,
            branch: row.name(2)?,
            scope: row.name(3)?,
        },
        index: row.counter(4)?,
        operation_id: row.name(5)?,
        payload: row.value(6)?,
        source_peer: row.text(7)?,
    })
}
async fn events<S: Session>(s: &mut S, statement: Statement<'_>) -> Result<Vec<Event>> {
    let rows = s.rows(statement.payload(6)).await?;
    rows.into_iter().map(event).collect()
}
fn entry<R: Row>(mut row: R) -> Result<Entry> {
    Ok(Entry {
        key: row.name(0)?,
        revision: row.counter(1)?,
        value: row.value(2)?,
    })
}
/// Live entries of one namespace. The caller adds the condition for the keys.
fn entries<'a>(namespace: &'a str, index: &str) -> Statement<'a> {
    let mut statement =
        Statement::new("SELECT entry_key,revision,payload FROM ph_store_kv").payload(2);
    statement
        .push(index)
        .push(" WHERE namespace=")
        .bind(namespace)
        .push(" AND payload IS NOT NULL AND entry_key");
    statement
}
fn record<R: Row>(mut row: R) -> Result<Record> {
    Ok(Record {
        revision: row.counter(0)?,
        value: row.json(1)?,
    })
}

pub(crate) async fn get<S: Session>(s: &mut S, ns: &str, key: &str) -> Result<Record> {
    validation::key(ns, key)?;
    let statement = Statement::fixed(
        "SELECT revision,payload FROM ph_store_kv WHERE namespace=$1 AND entry_key=$2",
        [ns.into(), key.into()],
    );
    let row = s.first(statement.payload(1)).await?;
    Ok(row.map(record).transpose()?.unwrap_or_default())
}

pub(crate) async fn lookup<S: Session>(s: &mut S, ns: &str, keys: &[&str]) -> Result<Vec<Entry>> {
    let keys = validation::live_keys(ns, keys)?
        .into_iter()
        .collect::<Vec<_>>();
    let mut found = Vec::with_capacity(keys.len());
    for list in S::DIALECT.lists(&keys, |key| key.len()) {
        let mut statement = entries(ns, "");
        statement
            .within(S::DIALECT, list)?
            .push(" ORDER BY entry_key");
        for row in s.rows(statement).await? {
            found.push(entry(row)?);
        }
    }
    Ok(found)
}

pub(crate) async fn scan<S: Session>(
    s: &mut S,
    ns: &str,
    prefix: &str,
    after: Option<&str>,
    limit: u32,
) -> Result<Vec<Entry>> {
    validation::scan(ns, prefix, after, limit)?;
    // SQLite looks up only one lower bound, and reads all rows from there.
    let (from, start) = match after {
        Some(after) if after >= prefix => (">", after),
        _ => (">=", prefix),
    };
    let mut statement = entries(ns, S::DIALECT.live_keys());
    statement.push(from).bind(start);
    if let Some(end) = prefix_end(prefix) {
        statement.push(" AND entry_key<").bind(end);
    }
    statement.push(" ORDER BY entry_key LIMIT ").bind(limit);
    s.rows(statement).await?.into_iter().map(entry).collect()
}

pub(crate) async fn deleted<S: Session>(
    s: &mut S,
    ns: &str,
    after: Option<&str>,
    limit: u32,
) -> Result<Deleted> {
    validation::scan(ns, "", after, limit)?;
    let statement = Statement::fixed(
        "SELECT entry_key,revision,CAST(CASE WHEN payload IS NULL THEN 1 ELSE 0 END AS BIGINT)
         FROM ph_store_kv WHERE namespace=$1 AND entry_key > $2 ORDER BY entry_key LIMIT $3",
        [ns.into(), after.unwrap_or("").into(), limit.into()],
    );
    let rows = s.rows(statement).await?;
    let full = rows.len() == limit as usize;
    let (mut found, mut last) = (Deleted::default(), None);
    for mut row in rows {
        let key = row.name(0)?;
        if row.int(2)? == 1 {
            found.keys.push((key.clone(), row.counter(1)?));
        }
        last = Some(key);
    }
    found.next = last.filter(|_| full);
    Ok(found)
}

/// The caller holds a transaction, so that all pages show the same commit.
pub(crate) async fn visit<S: Session>(
    s: &mut S,
    ranges: &[Keys<'_>],
    each: Visitor<'_>,
) -> Result<()> {
    for (index, range) in ranges.iter().enumerate() {
        let (mut from, mut start) = (">=", range.start.clone());
        loop {
            let mut page = entries(range.namespace, S::DIALECT.live_keys());
            page.push(from)
                .bind(start.as_str())
                .push(" AND entry_key<")
                .bind(range.end.as_str())
                .push(" ORDER BY entry_key LIMIT ")
                .bind(VISIT as i64);
            let rows = s.rows(page).await?;
            let done = rows.len() < VISIT;
            let mut last = None;
            for row in rows {
                let entry = entry(row)?;
                last = Some(entry.key.clone());
                each(index, entry);
            }
            match last {
                Some(key) if !done => (from, start) = (">", key),
                _ => break,
            }
        }
    }
    Ok(())
}

pub(crate) async fn stream<S: Session>(
    s: &mut S,
    stream: &Stream,
    from_index: u64,
    limit: u32,
) -> Result<Vec<Event>> {
    validation::page(from_index, limit)?;
    stream.validate()?;
    let statement = Statement::fixed(
        events!(
            " AND document_id=$1 AND branch=$2 AND scope=$3 AND stream_index >= $4
             ORDER BY stream_index LIMIT $5"
        ),
        [
            stream.document_id.as_str().into(),
            stream.branch.as_str().into(),
            stream.scope.as_str().into(),
            (from_index as i64).into(),
            limit.into(),
        ],
    );
    events(s, statement).await
}

pub(crate) async fn document<S: Session>(
    s: &mut S,
    doc: &str,
    branch: &str,
    after: u64,
    limit: u32,
) -> Result<Vec<Event>> {
    validation::document(doc)?;
    validation::branch(branch)?;
    validation::page(after, limit)?;
    let statement = Statement::fixed(
        events!(
            " AND document_id=$1 AND branch=$2 AND ordinal > $3
             ORDER BY ordinal LIMIT $4"
        ),
        [
            doc.into(),
            branch.into(),
            (after as i64).into(),
            limit.into(),
        ],
    );
    events(s, statement).await
}

pub(crate) async fn has_operations<S: Session>(
    s: &mut S,
    id: &str,
    branch: &str,
    ids: &[String],
) -> Result<bool> {
    validation::document(id)?;
    validation::branch(branch)?;
    // No stored operation has another ID, and a very long one fits into no
    // statement.
    let ids = ids
        .iter()
        .map(String::as_str)
        .filter(|id| validation::operation_id(id).is_ok())
        .collect::<Vec<_>>();
    for list in S::DIALECT.lists(&ids, |id| id.len()) {
        let mut statement = Statement::new(
            "SELECT 1 FROM ph_store_events WHERE document_id NOT IN
             (SELECT entry_key FROM ph_store_kv WHERE namespace='store.purges')
             AND document_id=",
        );
        statement
            .bind(id)
            .push(" AND branch=")
            .bind(branch)
            .push(" AND operation_id")
            .within(S::DIALECT, list)?
            .push(" LIMIT 1");
        if s.first(statement).await?.is_some() {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(crate) async fn feed<S: Session>(s: &mut S, after: u64, limit: u32) -> Result<Vec<Event>> {
    validation::page(after, limit)?;
    let statement = Statement::fixed(
        events!(" AND ordinal > $1 ORDER BY ordinal LIMIT $2"),
        [(after as i64).into(), limit.into()],
    );
    events(s, statement).await
}

pub(crate) async fn collection<S: Session>(
    s: &mut S,
    ids: &[&str],
    branch: &str,
    after: u64,
    through: u64,
    limit: u32,
) -> Result<Vec<Event>> {
    let names = validation::selected(ids, branch, after, through, limit)?
        .into_iter()
        .collect::<Vec<_>>();
    if after >= through {
        return Ok(Vec::new());
    }
    // Each list returns its first N rows. Their union contains the first N
    // of all.
    let lists = S::DIALECT.lists(&names, |id| id.len());
    let mut found = Vec::new();
    let mut upper = through;
    for list in &lists {
        let mut statement = Statement::new(events!(" AND branch="));
        statement
            .bind(branch)
            .push(" AND ordinal > ")
            .bind(after as i64)
            .push(" AND ordinal <= ")
            .bind(upper as i64)
            .push(" AND document_id")
            .within(S::DIALECT, list)?
            .push(" ORDER BY ordinal LIMIT ")
            .bind(limit);
        found.extend(events(s, statement).await?);
        if lists.len() > 1 {
            found.sort_unstable_by_key(|event| event.ordinal);
            found.truncate(limit as usize);
            if found.len() == limit as usize {
                upper = found[limit as usize - 1].ordinal - 1;
                if upper <= after {
                    break;
                }
            }
        }
    }
    Ok(found)
}

pub(crate) async fn events_at<S: Session>(s: &mut S, ordinals: &[u64]) -> Result<Vec<Event>> {
    let positions = validation::positions(ordinals)?
        .into_iter()
        .map(|n| n as i64)
        .collect::<Vec<_>>();
    let mut found = Vec::with_capacity(positions.len());
    for list in S::DIALECT.lists(&positions, |_| 20) {
        let mut statement = Statement::new(events!(" AND ordinal"));
        statement
            .within(S::DIALECT, list)?
            .push(" ORDER BY ordinal");
        found.extend(events(s, statement).await?);
    }
    Ok(found)
}

pub(crate) async fn is_purged<S: Session>(s: &mut S, doc: &str) -> Result<bool> {
    validation::document(doc)?;
    let statement = Statement::fixed(
        "SELECT document_id FROM ph_store_purges WHERE document_id=$1",
        [doc.into()],
    );
    Ok(s.first(statement).await?.is_some())
}

/// Read what the batch depends on, and check all of its conditions. The
/// caller took `head` with [`locked_head`] in the same transaction.
pub(crate) async fn decide<'a, S: Session>(
    s: &mut S,
    batch: &'a Commit,
    mut inputs: validation::Inputs<'a>,
    head: u64,
) -> Result<Receipt> {
    read_inputs(s, &mut inputs).await?;
    let now = if batch.requires_time() {
        s.now_ms().await?
    } else {
        0
    };
    batch.decide(inputs, head, now)
}

/// Read only the requested revisions and stream heads, in bounded SQL
/// batches. The input position joins each result to its original key
/// without relying on the server's default sorting or collation.
async fn read_inputs<S: Session>(s: &mut S, inputs: &mut validation::Inputs<'_>) -> Result<()> {
    let mut keys = inputs.records.iter_mut().collect::<Vec<_>>();
    for chunk in keys.chunks_mut(S::DIALECT.rows(3)) {
        let mut q = Statement::new("WITH wanted(pos,ns,k) AS (").payload(1);
        q.values(chunk.iter().enumerate(), |(pos, ((ns, k), _))| {
            [(pos as i64).into(), (*ns).into(), (*k).into()]
        });
        q.push(") SELECT COALESCE(r.revision,0), CASE WHEN r.namespace=")
            .bind(crate::lease::NAMESPACE)
            .push(
                " THEN r.payload ELSE NULL END
                   FROM wanted w LEFT JOIN ph_store_kv r
                   ON r.namespace=w.ns AND r.entry_key=w.k
                   ORDER BY w.pos",
            );
        let rows = s.rows(q).await?;
        if rows.len() != chunk.len() {
            return Err(StoreError::Backend("inconsistent metadata lookup".into()));
        }
        for ((_, found), row) in chunk.iter_mut().zip(rows) {
            **found = record(row)?;
        }
    }
    let mut streams = inputs.streams.iter_mut().collect::<Vec<_>>();
    for chunk in streams.chunks_mut(S::DIALECT.rows(4)) {
        let mut q = Statement::new("WITH wanted(pos,doc,branch,scope) AS (");
        q.values(chunk.iter().enumerate(), |(pos, (stream, _))| {
            [
                (pos as i64).into(),
                stream.document_id.as_str().into(),
                stream.branch.as_str().into(),
                stream.scope.as_str().into(),
            ]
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
        let rows = s.rows(q).await?;
        if rows.len() != chunk.len() {
            return Err(StoreError::Backend("inconsistent stream lookup".into()));
        }
        for ((_, next), mut row) in chunk.iter_mut().zip(rows) {
            if let Some(doc) = row.text(0)? {
                return Err(StoreError::Purged(doc));
            }
            if row.int(1)? != -1 {
                **next = validation::increment(row.counter(1)?)?;
            }
        }
    }
    Ok(())
}

/// Write a batch that [`decide`] accepted.
pub(crate) async fn write<S: Session>(
    s: &mut S,
    batch: Commit,
    receipt: &Receipt,
    head: u64,
) -> Result<()> {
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
        .collect::<Vec<_>>();
    let events = batch
        .appends
        .into_iter()
        .zip(&receipt.ordinals)
        .map(|(a, n)| a.at(*n))
        .collect::<Vec<_>>();
    let new_head = (head != receipt.head).then_some(receipt.head);
    write_rows(s, &records, &events, &batch.purges, new_head).await?;
    for id in &batch.purges {
        purge_page(s, id).await?;
    }
    // Two parameters for each, and an index looks up every pair.
    for chunk in batch.forgotten.chunks(S::DIALECT.rows(2)) {
        let mut q = Statement::new("DELETE FROM ph_store_kv WHERE ");
        for (n, (namespace, key)) in chunk.iter().enumerate() {
            q.push(if n > 0 {
                " OR (namespace="
            } else {
                "(namespace="
            })
            .bind(namespace.as_str())
            .push(" AND entry_key=")
            .bind(key.as_str())
            .push(")");
        }
        s.rows(q).await?;
    }
    Ok(())
}

async fn write_rows<S: Session>(
    s: &mut S,
    records: &[StoredRecord],
    events: &[Event],
    purges: &[String],
    new_head: Option<u64>,
) -> Result<()> {
    for chunk in records.chunks(S::DIALECT.rows(4)) {
        let mut q =
            Statement::new("INSERT INTO ph_store_kv(namespace,entry_key,revision,payload) ");
        q.values(chunk, |record| {
            [
                record.namespace.as_str().into(),
                record.key.as_str().into(),
                (record.revision as i64).into(),
                record.value.as_ref().map(Value::to_string).into(),
            ]
        });
        q.push(" ON CONFLICT(namespace,entry_key) DO UPDATE SET revision=excluded.revision,payload=excluded.payload");
        s.rows(q).await?;
    }
    for chunk in events.chunks(S::DIALECT.rows(8)) {
        let mut q = Statement::new(
            "INSERT INTO ph_store_events(ordinal,document_id,branch,scope,stream_index,operation_id,payload,source_peer) ",
        );
        q.values(chunk, |event| {
            [
                (event.ordinal as i64).into(),
                event.stream.document_id.as_str().into(),
                event.stream.branch.as_str().into(),
                event.stream.scope.as_str().into(),
                (event.index as i64).into(),
                event.operation_id.as_str().into(),
                event.payload.to_string().into(),
                event.source_peer.as_deref().into(),
            ]
        });
        s.rows(q).await?;
    }
    for chunk in purges.chunks(S::DIALECT.rows(1)) {
        let mut q = Statement::new("INSERT INTO ph_store_purges(document_id) ");
        q.values(chunk, |id| [id.as_str().into()]);
        q.push(" ON CONFLICT(document_id) DO NOTHING");
        s.rows(q).await?;
    }
    if let Some(head) = new_head {
        s.rows(Statement::fixed(
            "UPDATE ph_store_clock SET head=$1 WHERE singleton=1",
            [validation::counter(head)?.into()],
        ))
        .await?;
    }
    Ok(())
}

/// Delete the first rows of a purged document. While others can be left,
/// `store.purges` has a row for it, which hides them from every reader. So a
/// program that ends between two pages goes on with the rows that are there.
///
/// An archive of old operations outside of these tables joins the purge here:
/// its row in this namespace may go only after its copies are gone.
async fn purge_page<S: Session>(s: &mut S, id: &str) -> Result<()> {
    // The order of the index, so that a page reads only its own rows.
    let page = Statement::fixed(
        "DELETE FROM ph_store_events WHERE ordinal IN (
             SELECT ordinal FROM ph_store_events WHERE document_id=$1
             ORDER BY branch,ordinal LIMIT $2
         ) RETURNING ordinal",
        [id.into(), PURGE_PAGE.into()],
    );
    let more = s.rows(page).await?.len() == PURGE_PAGE as usize;
    let mark = if more {
        "INSERT INTO ph_store_kv(namespace,entry_key,revision,payload)
         VALUES('store.purges',$1,1,'true') ON CONFLICT(namespace,entry_key) DO NOTHING"
    } else {
        "DELETE FROM ph_store_kv WHERE namespace='store.purges' AND entry_key=$1"
    };
    s.rows(Statement::fixed(mark, [id.into()])).await?;
    Ok(())
}

/// One more page of a purge that has rows left. False if there is none. The
/// caller holds the transaction of a writer.
pub(crate) async fn purge_rest<S: Session>(s: &mut S) -> Result<bool> {
    let left = Statement::new(
        "SELECT entry_key FROM ph_store_kv WHERE namespace='store.purges'
         ORDER BY entry_key LIMIT 1",
    );
    let Some(mut row) = s.first(left).await? else {
        return Ok(false);
    };
    purge_page(s, &row.name(0)?).await?;
    Ok(true)
}

/// The caller holds a transaction, so that all tables show the same commit.
pub(crate) async fn export<S: Session>(s: &mut S) -> Result<Snapshot> {
    let head = head(s).await?;
    let records = Statement::new(
        "SELECT namespace,entry_key,revision,payload
         FROM ph_store_kv WHERE namespace<>'store.purges' ORDER BY namespace,entry_key",
    );
    let records = s.rows(records.payload(3)).await?;
    let records = records
        .into_iter()
        .map(|mut row| {
            Ok(StoredRecord {
                namespace: row.name(0)?,
                key: row.name(1)?,
                revision: row.counter(2)?,
                value: row.json(3)?,
            })
        })
        .collect::<Result<_>>()?;
    let events = events(s, Statement::new(events!(" ORDER BY ordinal"))).await?;
    let purged = Statement::new("SELECT document_id FROM ph_store_purges ORDER BY document_id");
    let purged = s.rows(purged).await?;
    let purged = purged.into_iter().map(|mut row| row.name(0));
    Ok(Snapshot {
        version: SNAPSHOT_VERSION,
        head,
        records,
        events,
        purged: purged.collect::<Result<_>>()?,
    })
}

/// Fill an empty store with a snapshot that passed `prepare_restore`.
pub(crate) async fn restore<S: Session>(s: &mut S, snapshot: Snapshot, head: u64) -> Result<()> {
    let records = Statement::new("SELECT namespace FROM ph_store_kv LIMIT 1");
    let purges = Statement::new("SELECT document_id FROM ph_store_purges LIMIT 1");
    if head != 0 || s.first(records).await?.is_some() || s.first(purges).await?.is_some() {
        return Err(StoreError::Conflict(
            "restore requires an empty store".into(),
        ));
    }
    write_rows(
        s,
        &snapshot.records,
        &snapshot.events,
        &snapshot.purged,
        Some(snapshot.head),
    )
    .await
}
