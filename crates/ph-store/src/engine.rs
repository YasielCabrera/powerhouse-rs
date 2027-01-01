//! The SQL of every relational store, with the order of its steps.
//!
//! A [`Session`] runs one statement at a time. The adapters add connections,
//! locks and transactions around it, and nothing else decides what a commit
//! means.

use crate::{
    Commit, Damage, Deleted, Entry, Event, Keys, Layout, Moves, Receipt, Record, Result,
    StoreError, StoredRecord, Stream, TextVisitor, Visitor, layout, moved,
    transfer::{Checks, IMPORT, Line, PAGE, Page, ROW, Room, Text},
    validation,
};
use serde_json::{Value, value::RawValue};
use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet},
    fmt::Display,
};

/// One change of the form of a store. Its place in the list is its number.
#[derive(Clone, Copy, Debug)]
pub struct Migration {
    pub name: &'static str,
    pub(crate) script: &'static str,
    /// Work beside the requests converts the rest after the script. It has the
    /// name of the migration, see [`crate::Layout`].
    pub slow: bool,
    /// The lowest form that a program must know to use the store after this. By
    /// default it is this one.
    reads: Option<u32>,
}
impl Migration {
    /// A quick change. The script runs before the first request, so it touches a
    /// fixed number of rows, however large the store is, or drops something.
    pub const fn new(name: &'static str, script: &'static str) -> Self {
        Self {
            name,
            script,
            slow: false,
            reads: None,
        }
    }
    /// A slow change. The program must read both forms from now on.
    pub const fn slow(name: &'static str, script: &'static str) -> Self {
        let mut own = Self::new(name, script);
        own.slow = true;
        own
    }
    /// A program that knows only the first `layout` migrations can still read
    /// and write the store after this one.
    pub const fn readable_from(mut self, layout: u32) -> Self {
        self.reads = Some(layout);
        self
    }
}
/// The lowest form that a program must know to use a store after all of these.
pub fn lowest_reader(all: &[Migration]) -> u32 {
    let reads = |(index, step): (usize, &Migration)| step.reads.unwrap_or(index as u32 + 1);
    all.iter().enumerate().map(reads).max().unwrap_or(0)
}

/// The steps of a store in a SQLite file.
#[cfg(all(feature = "sql", not(target_arch = "wasm32")))]
pub const SQLITE_MIGRATIONS: &[Migration] =
    &in_sqlite(include_str!("../migrations/sqlite/0007_no_live_keys.sql"));
/// The steps of a store in a Durable Object. Only its scans name the index of
/// the live keys, see [`Dialect::live_keys`].
pub const EMBEDDED_MIGRATIONS: &[Migration] = &in_sqlite("SELECT 1");
const fn in_sqlite(no_live_keys: &'static str) -> [Migration; crate::LAYOUT as usize] {
    [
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
        Migration::new(
            "0006_segments",
            include_str!("../migrations/sqlite/0006_segments.sql"),
        ),
        // No earlier program needs the index.
        Migration::new("0007_no_live_keys", no_live_keys).readable_from(6),
    ]
}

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
    /// one more. In SQLite, eight of them fit even the older limit of 999.
    fn rows(self, columns: usize) -> usize {
        match self {
            Self::Embedded => (PARAMETERS - 1) / columns,
            Self::Sqlite => 100,
            // Most get each column as one parameter, see `Statement::table`. The
            // others stay far below its limit of 65,535.
            Self::Postgres => 1000,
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
    /// The present time in milliseconds, for a statement that reads something
    /// else too. A Durable Object asks its host.
    pub(crate) fn time(self) -> Option<&'static str> {
        match self {
            Self::Sqlite => Some("CAST(unixepoch('subsec') * 1000 AS INTEGER)"),
            Self::Postgres => Some("floor(EXTRACT(epoch FROM clock_timestamp())*1000)::bigint"),
            Self::Embedded => None,
        }
    }
    /// Deleted keys leave a marker. The planner of SQLite prefers the primary
    /// key, which reads all markers, and each of them costs money in a Durable
    /// Object. In a file they cost less than the index, which each write of a
    /// record changes. PostgreSQL reads a page of its table for each marker, and
    /// finds the index by itself.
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
    /// The rows of a statement. PostgreSQL gets each column as one list. So the
    /// text does not depend on the number of rows, and the connection knows the
    /// statement the next time. A new one costs another answer.
    fn table<T, const N: usize>(
        &mut self,
        dialect: Dialect,
        types: [&str; N],
        items: impl IntoIterator<Item = T>,
        row: impl Fn(T) -> [Param<'a>; N],
    ) -> &mut Self {
        if dialect != Dialect::Postgres {
            return self.values(items, row);
        }
        let mut columns = [const { String::new() }; N];
        for item in items {
            for (column, value) in columns.iter_mut().zip(row(item)) {
                column.push(if column.is_empty() { '{' } else { ',' });
                match value {
                    Param::Int(n) => column.push_str(&n.to_string()),
                    Param::Null => column.push_str("NULL"),
                    Param::Text(text) => {
                        column.push('"');
                        for part in text.split_inclusive(['"', '\\']) {
                            let end = part.len() - usize::from(part.ends_with(['"', '\\']));
                            column.push_str(&part[..end]);
                            if end < part.len() {
                                column.push('\\');
                                column.push_str(&part[end..]);
                            }
                        }
                        column.push('"');
                    }
                }
            }
        }
        self.push("SELECT * FROM unnest(")
            .separated(columns.into_iter().zip(types), |s, (column, kind)| {
                s.bind(column + "}").push("::").push(kind).push("[]");
            })
            .push(")")
    }
    /// ` IN (SELECT ...)`. PostgreSQL gets a list, so that it looks each value up,
    /// however small it believes the table to be.
    fn found_by(&mut self, dialect: Dialect, query: impl FnOnce(&mut Self)) -> &mut Self {
        let is_list = dialect == Dialect::Postgres;
        self.push(if is_list { "=ANY(ARRAY(" } else { " IN (" });
        query(self);
        self.push(if is_list { "))" } else { ")" })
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

    /// The text of a JSON value. Bytes that are no text are an empty one, which
    /// is no JSON either.
    fn stored(&mut self, column: usize) -> Result<Option<String>> {
        self.text(column)
    }
    fn counter(&mut self, column: usize) -> Result<u64> {
        let n = self.int(column)?;
        n.try_into()
            .map_err(|_| StoreError::Backend("negative stored counter".into()))
    }
    fn name(&mut self, column: usize) -> Result<String> {
        self.text(column)?
            .ok_or_else(|| StoreError::Backend("missing stored text".into()))
    }
    /// A stored text that a caller only reads. A row can have it without a copy.
    fn with_text(&mut self, column: usize, read: impl FnOnce(&str)) -> Result<()> {
        read(&self.stored(column)?.unwrap_or_default());
        Ok(())
    }
    /// `place` names the row if its value is damaged.
    fn json(&mut self, column: usize, place: impl FnOnce() -> Damage) -> Result<Option<Value>> {
        let text = self.stored(column)?;
        let value = text.map(|text| serde_json::from_str(&text)).transpose();
        value.map_err(|_| place().into())
    }
    /// The text of a JSON value, which must be one.
    fn raw(&mut self, column: usize, place: impl FnOnce() -> Damage) -> Result<Option<Text>> {
        let text = self.stored(column)?;
        let value = text.map(RawValue::from_string).transpose();
        value.map_err(|_| place().into())
    }
}

/// A connection, or a transaction that is open on it.
pub(crate) trait Session: Send {
    type Row: Row + Send;
    const DIALECT: Dialect;
    const MIGRATIONS: &'static [Migration];

    fn rows(&mut self, s: Statement<'_>) -> impl Future<Output = Result<Vec<Self::Row>>> + Send;
    /// Whether there can be files of segments that no row knows, see [`purge_page`].
    fn has_files(&self) -> bool {
        false
    }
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

/// What a closed store adds to the version of its tables, see [`crate::Moved`].
/// So a program that knows no such mark refuses the store.
const CLOSED: i64 = 1_000_000;
/// The last form whose stores do not have the record of [`Layout`].
const UNNOTED: i64 = 6;
/// The version of the tables, and whether the store is closed.
pub(crate) fn form(version: i64) -> (i64, bool) {
    match version >= CLOSED {
        true => (version - CLOSED, true),
        false => (version, false),
    }
}
fn stored(layout: i64, closed: bool) -> i64 {
    layout + if closed { CLOSED } else { 0 }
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
    let (version, closed) = form(head_row(s, true).await?.int(1)?);
    let steps = S::MIGRATIONS;
    if version < 0 {
        return Err(StoreError::Unfinished);
    }
    let own = steps.len() as i64;
    if version > own {
        later::<S>(s, version).await?;
    }
    for (index, step) in steps.iter().enumerate().skip(version as usize) {
        s.script(step.script).await?;
        s.rows(Statement::fixed(
            "UPDATE ph_store_clock SET version=$1 WHERE singleton=1",
            [stored(index as i64 + 1, closed).into()],
        ))
        .await?;
    }
    if version <= own && own > UNNOTED {
        note(s, version).await?;
    }
    for sql in [
        "SELECT namespace,entry_key,revision,payload FROM ph_store_kv WHERE 1=0",
        events!(" AND 1=0"),
        "SELECT document_id FROM ph_store_purges WHERE 1=0",
    ] {
        s.rows(Statement::new(sql)).await?;
    }
    if S::DIALECT == Dialect::Sqlite
        && let Some(mut row) = s.first(Statement::new(SEGMENTS)).await?
    {
        no_segments(row.int(0)?)?;
    }
    // An indexed tail check rejects a truncated or mismatched backup. A
    // purge can legitimately leave the final ordinal absent from the log.
    let inconsistent = s
        .first(Statement::new(
            "SELECT head FROM ph_store_clock, (SELECT COALESCE(MAX(ordinal),0) AS tail
             FROM ph_store_events) AS log
             WHERE singleton=1 AND (head < tail
                 OR (head > tail AND NOT EXISTS (SELECT 1 FROM ph_store_purges)))",
        ))
        .await?;
    if inconsistent.is_some() {
        return Err(StoreError::Backend("inconsistent event log head".into()));
    }
    Ok(())
}

/// A program of an earlier version can use this store only if the store says so.
async fn later<S: Session>(s: &mut S, version: i64) -> Result<(u64, Layout)> {
    let record = get(s, layout::NAMESPACE, layout::KEY).await?;
    let Some(found) = Layout::of(record.value)? else {
        return Err(StoreError::Schema(version));
    };
    if i64::from(found.reads) > S::MIGRATIONS.len() as i64 {
        return Err(StoreError::Newer(found.program));
    }
    Ok((record.revision, found))
}
/// An import, or the wait for one, gives the store the form of this program.
/// So it does not begin in a store that a later program made.
async fn imports<S: Session>(s: &mut S, version: i64) -> Result<()> {
    if version <= S::MIGRATIONS.len() as i64 {
        return Ok(());
    }
    let record = get(s, layout::NAMESPACE, layout::KEY).await?;
    Err(match Layout::of(record.value)? {
        Some(found) => StoreError::Newer(found.program),
        None => StoreError::Schema(version),
    })
}
/// Write the record of a store that has the form of this program now.
async fn note<S: Session>(s: &mut S, before: i64) -> Result<()> {
    let steps = S::MIGRATIONS;
    let record = get(s, layout::NAMESPACE, layout::KEY).await?;
    let found = Layout::of(record.value)?;
    let mixed = found.as_ref().is_some_and(|found| found.mixed);
    // A new store has nothing to convert. Any record of an earlier program can
    // have an old form.
    let first = match (before, mixed) {
        (0, _) => steps.len(),
        (_, true) => 0,
        (before, false) => before as usize,
    };
    let slow = steps.iter().skip(first).filter(|step| step.slow);
    let mut slow: BTreeSet<_> = slow.map(|step| step.name.to_owned()).collect();
    slow.extend(found.iter().flat_map(|found| found.slow.clone()));
    let own = steps.len() as i64;
    if before == own && !mixed && found.is_some() {
        return Ok(());
    }
    let next = Layout {
        reads: lowest_reader(steps),
        program: env!("CARGO_PKG_VERSION").into(),
        slow,
        mixed: false,
    };
    write_layout(s, record.revision, &next).await
}
async fn write_layout<S: Session>(s: &mut S, revision: u64, layout: &Layout) -> Result<()> {
    let record = StoredRecord {
        namespace: layout::NAMESPACE.into(),
        key: layout::KEY.into(),
        revision: revision + 1,
        value: Some(serde_json::json!(layout)),
    };
    write_rows::<S, Value>(s, &[record], &[], &[], None).await
}

/// The segments of a store in SQLite, see [`crate::segments`].
pub const SEGMENTS: &str = "SELECT COUNT(*) FROM ph_store_segments WHERE first_ordinal IS NOT NULL";
/// Only a store in a Durable Object can read segments. Everywhere else, their
/// operations would be missing without a word.
pub fn no_segments(found: i64) -> Result<()> {
    if found == 0 {
        return Ok(());
    }
    Err(StoreError::Invalid(format!(
        "this database is not complete, because the old operations of its server are in {found} files of a bucket. Read the complete store from the running server with `ph-rs backup --url`"
    )))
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
/// The version of a store while an import fills it in several transactions: the
/// one of its tables, below zero. Every program refuses it.
#[cfg(feature = "embedded")]
fn importing<S: Session>() -> i64 {
    -(S::MIGRATIONS.len() as i64)
}
/// The place of a writer.
#[derive(Clone, Copy)]
pub(crate) struct Head {
    pub ordinal: u64,
    /// The form of the store. It is later than the one of this program after a
    /// change that this program can go on with.
    version: i64,
    closed: bool,
}
impl Head {
    /// Whether a commit has to look at nothing but its own records and streams.
    #[cfg(all(feature = "sql", not(target_arch = "wasm32")))]
    pub fn is_usual<S: Session>(self) -> bool {
        !self.closed && !self.is_later::<S>()
    }
    /// Whether this program is earlier than the store.
    fn is_later<S: Session>(self) -> bool {
        self.version > S::MIGRATIONS.len() as i64
    }
}
async fn checked<S: Session>(s: &mut S, lock: bool) -> Result<Head> {
    let mut row = head_row(s, lock).await?;
    let (version, closed) = form(row.int(1)?);
    if version < 0 {
        return Err(StoreError::Unfinished);
    }
    let own = S::MIGRATIONS.len() as i64;
    if version < own {
        return Err(StoreError::Schema(version));
    }
    if version > own {
        // Only while an earlier program uses the store.
        later::<S>(s, version).await?;
    }
    Ok(Head {
        ordinal: row.counter(0)?,
        version,
        closed,
    })
}
pub(crate) async fn head<S: Session>(s: &mut S) -> Result<u64> {
    Ok(checked(s, false).await?.ordinal)
}
/// The head for a writer, whose transaction keeps it until its end.
pub(crate) async fn locked_head<S: Session>(s: &mut S) -> Result<Head> {
    checked(s, true).await
}

fn event<R: Row, P>(
    mut row: R,
    payload: impl Fn(&mut R, &dyn Fn() -> Damage) -> Result<Option<P>>,
) -> Result<Event<P>> {
    let ordinal = row.counter(0)?;
    let stream = Stream {
        document_id: row.name(1)?,
        branch: row.name(2)?,
        scope: row.name(3)?,
    };
    let payload = payload(&mut row, &|| Damage::of_event(&stream, ordinal))?
        .ok_or_else(|| StoreError::Backend("missing stored JSON".into()))?;
    Ok(Event {
        ordinal,
        stream,
        index: row.counter(4)?,
        operation_id: row.name(5)?,
        payload,
        source_peer: row.text(7)?,
    })
}
async fn events<S: Session>(s: &mut S, statement: Statement<'_>) -> Result<Vec<Event>> {
    let rows = s.rows(statement.payload(6)).await?;
    let read = |row: S::Row| event(row, |row, place| row.json(6, place));
    rows.into_iter().map(read).collect()
}
fn entry<R: Row>(namespace: &str, mut row: R) -> Result<Entry> {
    let (key, revision) = (row.name(0)?, row.counter(1)?);
    let value = row.json(2, || Damage::new(namespace, &key, revision))?;
    Ok(Entry {
        value: value.ok_or_else(|| StoreError::Backend("missing stored JSON".into()))?,
        key,
        revision,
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
fn record<R: Row>(namespace: &str, key: &str, mut row: R) -> Result<Record> {
    let revision = row.counter(0)?;
    let value = row.json(1, || Damage::new(namespace, key, revision))?;
    Ok(Record { revision, value })
}

pub(crate) async fn get<S: Session>(s: &mut S, ns: &str, key: &str) -> Result<Record> {
    validation::key(ns, key)?;
    let statement = Statement::fixed(
        "SELECT revision,payload FROM ph_store_kv WHERE namespace=$1 AND entry_key=$2",
        [ns.into(), key.into()],
    );
    let row = s.first(statement.payload(1)).await?;
    let record = row.map(|row| record(ns, key, row)).transpose()?;
    Ok(record.unwrap_or_default())
}

/// See [`crate::Store::records`]. No record has an empty namespace, so such a
/// row asks for a purge.
pub(crate) async fn records_of<S: Session>(
    s: &mut S,
    names: &[(&str, &str)],
    purges: &[&str],
) -> Result<(Vec<Record>, Vec<bool>)> {
    for (ns, key) in names {
        validation::key(ns, key)?;
    }
    for doc in purges {
        validation::document(doc)?;
    }
    let (mut records, mut purged) = (vec![], vec![]);
    let purges = purges.iter().map(|doc| ("", *doc));
    let wanted: Vec<_> = names.iter().copied().chain(purges).collect();
    for chunk in wanted.chunks(S::DIALECT.rows(3)) {
        let mut q = Statement::new("WITH wanted(pos,ns,k) AS (").payload(1);
        q.values(chunk.iter().enumerate(), |(pos, (ns, key))| {
            [(pos as i64).into(), (*ns).into(), (*key).into()]
        });
        q.push(
            ") SELECT COALESCE(r.revision,0), r.payload,
             (SELECT COUNT(*) FROM ph_store_purges p WHERE w.ns='' AND p.document_id=w.k)
             FROM wanted w LEFT JOIN ph_store_kv r
             ON r.namespace=w.ns AND r.entry_key=w.k
             ORDER BY w.pos",
        );
        let rows = s.rows(q).await?;
        if rows.len() != chunk.len() {
            return Err(StoreError::Backend("inconsistent record lookup".into()));
        }
        for ((ns, key), mut row) in chunk.iter().zip(rows) {
            match ns.is_empty() {
                true => purged.push(row.int(2)? > 0),
                false => records.push(record(ns, key, row)?),
            }
        }
    }
    Ok((records, purged))
}

pub(crate) async fn lookup<S: Session>(s: &mut S, ns: &str, keys: &[&str]) -> Result<Vec<Entry>> {
    let mut found = Vec::with_capacity(keys.len());
    let each = |row| {
        found.push(entry(ns, row)?);
        Ok(())
    };
    each_of(s, ns, keys, each).await?;
    Ok(found)
}
pub(crate) async fn lookup_text<S: Session>(
    s: &mut S,
    ns: &str,
    keys: &[&str],
    each: TextVisitor<'_>,
) -> Result<()> {
    let each = |mut row: S::Row| {
        let (key, revision) = (row.name(0)?, row.counter(1)?);
        row.with_text(2, |text| each(&key, revision, text))
    };
    each_of(s, ns, keys, each).await
}
/// The rows of the live records with these keys, in the order of the keys.
async fn each_of<S: Session>(
    s: &mut S,
    ns: &str,
    keys: &[&str],
    mut each: impl FnMut(S::Row) -> Result<()>,
) -> Result<()> {
    let keys = validation::live_keys(ns, keys)?
        .into_iter()
        .collect::<Vec<_>>();
    for list in S::DIALECT.lists(&keys, |key| key.len()) {
        let mut statement = entries(ns, "");
        statement
            .within(S::DIALECT, list)?
            .push(" ORDER BY entry_key");
        for row in s.rows(statement).await? {
            each(row)?;
        }
    }
    Ok(())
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
    let rows = s.rows(statement).await?.into_iter();
    rows.map(|row| entry(ns, row)).collect()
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

/// The same scans with one question for each [`TOGETHER`] of them, if a network
/// makes a question expensive.
#[cfg(all(feature = "sql", not(target_arch = "wasm32")))]
pub(crate) async fn scans<S: Session>(
    s: &mut S,
    scans: &[crate::Scan<'_>],
    limit: u32,
) -> Result<Vec<Vec<Entry>>> {
    /// The text of the statement depends on the number of scans, and a
    /// connection remembers only some texts.
    const TOGETHER: usize = 4;
    let mut ends = vec![];
    for scan in scans {
        validation::scan(scan.namespace, scan.prefix, scan.after, limit)?;
        ends.push(prefix_end(scan.prefix));
    }
    let mut found = vec![];
    for (scans, ends) in scans.chunks(TOGETHER).zip(ends.chunks(TOGETHER)) {
        if S::DIALECT != Dialect::Postgres || scans.len() < 2 || ends.contains(&None) {
            for x in scans {
                found.push(scan(s, x.namespace, x.prefix, x.after, limit).await?);
            }
            continue;
        }
        // Each scan has parameters of its own. PostgreSQL then sees how short
        // its range is, and reads only the rows up to the limit.
        let mut statement = Statement::new("").payload(2);
        for (n, (scan, end)) in scans.iter().zip(ends).enumerate() {
            let after = scan.after.filter(|after| *after >= scan.prefix);
            let end = end.as_deref().unwrap_or_default();
            statement
                .push(if n == 0 { "(" } else { " UNION ALL (" })
                .push("SELECT entry_key,revision,payload,")
                .push(["0", "1", "2", "3"][n])
                .push("::BIGINT FROM ph_store_kv WHERE namespace=")
                .bind(scan.namespace)
                .push(" AND payload IS NOT NULL AND entry_key")
                .push(if after.is_some() { ">" } else { ">=" })
                .bind(after.unwrap_or(scan.prefix))
                .push(" AND entry_key<")
                .bind(end)
                .push(" ORDER BY entry_key LIMIT ")
                .bind(i64::from(limit))
                .push(")");
        }
        let places = scans.iter().map(|scan| scan.namespace);
        let first = found.len();
        found.resize_with(first + scans.len(), Vec::new);
        for (n, entry) in several(s, statement, &places.collect::<Vec<_>>()).await? {
            found[first + n].push(entry);
        }
    }
    Ok(found)
}
/// The entries of a statement that reads several places, with the number of the
/// place. They come in the order of the places and of their keys.
#[cfg(all(feature = "sql", not(target_arch = "wasm32")))]
async fn several<S: Session>(
    s: &mut S,
    statement: Statement<'_>,
    places: &[&str],
) -> Result<Vec<(usize, Entry)>> {
    let mut found = vec![];
    for mut row in s.rows(statement).await? {
        let n = row.counter(3)? as usize;
        let namespace = places.get(n).copied();
        let namespace = namespace.ok_or_else(|| StoreError::Backend("an unknown place".into()))?;
        found.push((n, entry(namespace, row)?));
    }
    found.sort_by(|(m, a), (n, b)| (m, &a.key).cmp(&(n, &b.key)));
    Ok(found)
}
/// What [`visit`] gives, with one question and without a transaction. `None` if
/// it is too much for one answer, or if this store needs no such question. The
/// text of the statement does not depend on the number of ranges. So PostgreSQL
/// does not know how long they are, and can read all of a long one for nothing.
#[cfg(all(feature = "sql", not(target_arch = "wasm32")))]
pub(crate) async fn visit_short<S: Session>(
    s: &mut S,
    ranges: &[Keys<'_>],
) -> Result<Option<Vec<(usize, Entry)>>> {
    if S::DIALECT != Dialect::Postgres {
        return Ok(None);
    }
    let mut statement =
        Statement::new("SELECT k.entry_key,k.revision,k.payload,p.n FROM (").payload(2);
    let types = ["BIGINT", "TEXT", "TEXT", "TEXT"];
    statement.table(
        S::DIALECT,
        types,
        ranges.iter().enumerate(),
        |(n, range)| {
            [
                (n as i64).into(),
                range.namespace.into(),
                range.start.as_str().into(),
                range.end.as_str().into(),
            ]
        },
    );
    statement
        .push(
            ") AS p(n,namespace,low,high) CROSS JOIN LATERAL (
             SELECT entry_key,revision,payload FROM ph_store_kv
             WHERE namespace=p.namespace COLLATE \"C\" AND payload IS NOT NULL
             AND entry_key>=p.low COLLATE \"C\" AND entry_key<p.high COLLATE \"C\" OFFSET 0
             ) k LIMIT ",
        )
        .bind(VISIT as i64);
    let places: Vec<_> = ranges.iter().map(|range| range.namespace).collect();
    let found = several(s, statement, &places).await?;
    Ok((found.len() < VISIT).then_some(found))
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
                let entry = entry(range.namespace, row)?;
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
/// caller took `head` with [`locked_head`] in the same transaction. It also
/// gets the time that decided about the leases, or zero without any.
pub(crate) async fn decide<'a, S: Session>(
    s: &mut S,
    batch: &'a Commit,
    mut inputs: validation::Inputs<'a>,
    head: Head,
) -> Result<(Receipt, u64)> {
    if let Err(refused) = batch.admitted(head.closed) {
        if !matches!(refused, StoreError::Moved(_)) {
            return Err(refused);
        }
        let (namespace, key) = crate::moved::RECORD;
        let mark = crate::Moved::of(get(s, namespace, key).await?.value)?;
        return Err(StoreError::Moved(mark.map_or_else(String::new, |m| m.to)));
    }
    let timed = batch.requires_time();
    let now = match read_inputs(s, &mut inputs, timed).await? {
        None if timed => s.now_ms().await?,
        now => now.unwrap_or(0),
    };
    inputs.none_purged()?;
    Ok((batch.decide(inputs, head.ordinal, now)?, now))
}

/// The results of the first of some commits.
#[cfg(all(feature = "sql", not(target_arch = "wasm32")))]
pub(crate) struct Together {
    pub results: Vec<Result<Receipt>>,
    /// The time that decided about the leases, or zero without any.
    pub now: u64,
    /// The place of the next commit in the same transaction.
    pub head: Head,
}
/// Decide and write several commits that are [`Commit::is_plain`], in this
/// order. Each one sees those before it, although all share one read and one
/// write. The caller took `head` in the same transaction, and nobody closed the
/// store. An error of the database leaves the transaction without a use.
///
/// The commits after one whose lease ends within `room` milliseconds have no
/// result, because it does not wait for them.
#[cfg(all(feature = "sql", not(target_arch = "wasm32")))]
pub(crate) async fn write_together<S: Session>(
    s: &mut S,
    batches: &[&Commit],
    mut head: Head,
    room: u64,
) -> Result<Together> {
    let mut known = validation::Inputs::default();
    let wanted: Vec<_> = batches.iter().map(|batch| batch.inputs()).collect();
    for one in wanted.iter().flatten() {
        let names = one.records.keys().map(|name| (*name, Default::default()));
        known.records.extend(names);
        known.streams.extend(&one.streams);
    }
    let timed = batches.iter().any(|batch| batch.requires_time());
    let now = match read_inputs(s, &mut known, timed).await? {
        None if timed => s.now_ms().await?,
        now => now.unwrap_or(0),
    };
    let (mut rows, mut results, before) = (Rows::default(), vec![], head.ordinal);
    for (batch, wanted) in batches.iter().zip(wanted) {
        let decided = wanted.and_then(|mut inputs| {
            for (name, record) in &mut inputs.records {
                record.clone_from(&known.records[name]);
            }
            for (stream, next) in &mut inputs.streams {
                *next = known.streams[stream];
                if known.purged.contains(&stream.document_id) {
                    inputs.purged.insert(stream.document_id.clone());
                }
            }
            inputs.none_purged()?;
            batch.decide(inputs, head.ordinal, now)
        });
        if let Ok(receipt) = &decided {
            for ((ns, key, _), revision) in batch.changes.iter().zip(&receipt.revisions) {
                if let Some(record) = known.records.get_mut(&(ns.as_str(), key.as_str())) {
                    record.revision = *revision;
                }
            }
            for (ns, key) in &batch.forgotten {
                if let Some(record) = known.records.get_mut(&(ns.as_str(), key.as_str())) {
                    *record = Default::default();
                }
            }
            for row in &batch.appends {
                known.streams.insert(&row.stream, row.index + 1);
            }
            head.ordinal = receipt.head;
            rows.add(batch, receipt);
        }
        results.push(decided);
        let is_short = batch.held_for(now).is_some_and(|left| left <= room);
        if is_short && results.last().is_some_and(Result::is_ok) {
            break;
        }
    }
    let new_head = (head.ordinal != before).then_some(head.ordinal);
    rows.write(s, &[], new_head).await?;
    Ok(Together { results, now, head })
}

/// A revision and its value.
type Last<'a> = (u64, Option<&'a Value>);
/// The rows of one commit, or of several in their order.
#[derive(Default)]
struct Rows<'a> {
    /// The last revision and value of each record, or `None` for one that is
    /// forgotten. No row may change twice in one statement of PostgreSQL.
    records: BTreeMap<(&'a str, &'a str), Option<Last<'a>>>,
    events: Vec<Event<&'a Value>>,
}
impl<'a> Rows<'a> {
    fn add(&mut self, batch: &'a Commit, receipt: &Receipt) {
        for ((ns, key, value), revision) in batch.changes.iter().zip(&receipt.revisions) {
            let last = Some((*revision, value.as_ref()));
            self.records.insert((ns, key), last);
        }
        let forgotten = batch.forgotten.iter();
        self.records
            .extend(forgotten.map(|(ns, key)| ((ns.as_str(), key.as_str()), None)));
        let appends = batch.appends.iter().zip(&receipt.ordinals);
        self.events.extend(appends.map(|(a, n)| Event {
            ordinal: *n,
            stream: a.stream.clone(),
            index: a.index,
            operation_id: a.operation_id.clone(),
            payload: &a.payload,
            source_peer: a.source_peer.clone(),
        }));
    }
    async fn write<S: Session>(
        self,
        s: &mut S,
        fenced: &[String],
        new_head: Option<u64>,
    ) -> Result<()> {
        let (mut records, mut forgotten) = (vec![], vec![]);
        for ((namespace, key), last) in self.records {
            match last {
                Some((revision, value)) => records.push(StoredRecord {
                    namespace: namespace.into(),
                    key: key.into(),
                    revision,
                    value,
                }),
                None => forgotten.push((namespace, key)),
            }
        }
        let mut writes = Writes::default();
        add_rows(s, &mut writes, &records, &self.events, fenced, new_head).await?;
        add_forgotten(s, &mut writes, &forgotten).await?;
        writes.end(s).await
    }
}

/// Read only the requested revisions and stream heads, in bounded SQL
/// batches. The input position joins each result to its original key
/// without relying on the server's default sorting or collation.
///
/// If it is `timed`, the records come with the present time where a statement
/// can ask for it. A commit with a lease always reads one.
async fn read_inputs<S: Session>(
    s: &mut S,
    inputs: &mut validation::Inputs<'_>,
    timed: bool,
) -> Result<Option<u64>> {
    let time = S::DIALECT.time().filter(|_| timed);
    let mut now = None;
    let mut keys = inputs.records.iter_mut().collect::<Vec<_>>();
    for chunk in keys.chunks_mut(S::DIALECT.rows(3)) {
        let mut q = Statement::new("WITH wanted(pos,ns,k) AS (").payload(1);
        let types = ["bigint", "text", "text"];
        q.table(
            S::DIALECT,
            types,
            chunk.iter().enumerate(),
            |(pos, ((ns, k), _))| [(pos as i64).into(), (*ns).into(), (*k).into()],
        );
        q.push(") SELECT COALESCE(r.revision,0), CASE WHEN r.namespace=")
            .bind(crate::lease::NAMESPACE)
            .push(" THEN r.payload ELSE NULL END");
        if let Some(time) = time {
            q.push(",").push(time);
        }
        q.push(
            // PostgreSQL keeps its plan, and a join with a table that it believes
            // to be tiny reads all of it. The limit makes it look up each key.
            match S::DIALECT {
                Dialect::Postgres => {
                    " FROM wanted w LEFT JOIN LATERAL (
                         SELECT * FROM ph_store_kv k
                         WHERE k.namespace=w.ns AND k.entry_key=w.k LIMIT 1
                     ) r ON true ORDER BY w.pos"
                }
                _ => {
                    " FROM wanted w LEFT JOIN ph_store_kv r
                     ON r.namespace=w.ns AND r.entry_key=w.k
                     ORDER BY w.pos"
                }
            },
        );
        let rows = s.rows(q).await?;
        if rows.len() != chunk.len() {
            return Err(StoreError::Backend("inconsistent metadata lookup".into()));
        }
        for (((ns, key), found), mut row) in chunk.iter_mut().zip(rows) {
            if time.is_some() {
                now = Some(row.counter(2)?);
            }
            **found = record(ns, key, row)?;
        }
    }
    let mut streams = inputs.streams.iter_mut().collect::<Vec<_>>();
    for chunk in streams.chunks_mut(S::DIALECT.rows(4)) {
        let mut q = Statement::new("WITH wanted(pos,doc,branch,scope) AS (");
        let types = ["bigint", "text", "text", "text"];
        let items = chunk.iter().enumerate();
        q.table(S::DIALECT, types, items, |(pos, (stream, _))| {
            [
                (pos as i64).into(),
                stream.document_id.as_str().into(),
                stream.branch.as_str().into(),
                stream.scope.as_str().into(),
            ]
        });
        q.push(
            ") SELECT (
                    SELECT p.document_id FROM ph_store_purges p WHERE p.document_id=w.doc
                ), COALESCE((
                    SELECT e.stream_index FROM ph_store_events e
                    WHERE e.document_id=w.doc AND e.branch=w.branch AND e.scope=w.scope
                    ORDER BY e.stream_index DESC LIMIT 1
                ),-1)
                FROM wanted w ORDER BY w.pos",
        );
        let rows = s.rows(q).await?;
        if rows.len() != chunk.len() {
            return Err(StoreError::Backend("inconsistent stream lookup".into()));
        }
        for ((_, next), mut row) in chunk.iter_mut().zip(rows) {
            if let Some(doc) = row.text(0)? {
                inputs.purged.insert(doc);
            } else if row.int(1)? != -1 {
                **next = validation::increment(row.counter(1)?)?;
            }
        }
    }
    Ok(now)
}

/// Write a batch that [`decide`] accepted. The result is the place of the next
/// commit in the same transaction.
pub(crate) async fn write<S: Session>(
    s: &mut S,
    batch: &Commit,
    receipt: &Receipt,
    head: Head,
) -> Result<Head> {
    let closes = batch.closes();
    if let Some(closed) = closes {
        version(s, stored(head.version, closed)).await?;
    }
    if head.is_later::<S>() && !batch.is_of_program() {
        let (revision, mut found) = later::<S>(s, head.version).await?;
        if !found.mixed {
            found.mixed = true;
            write_layout(s, revision, &found).await?;
        }
    }
    let mut rows = Rows::default();
    rows.add(batch, receipt);
    let new_head = (head.ordinal != receipt.head).then_some(receipt.head);
    rows.write(s, &batch.fenced(), new_head).await?;
    for id in batch.purges.iter().chain(&batch.removals) {
        purge_page(s, id).await?;
    }
    Ok(Head {
        ordinal: receipt.head,
        closed: closes.unwrap_or(head.closed),
        ..head
    })
}

/// The statements that write one commit.
///
/// PostgreSQL gets them as one. Each answer of a server on another computer
/// takes time, and all other writers wait for it. No two of them may change the
/// same row. SQLite has no such statement, and it answers in this process.
#[derive(Default)]
struct Writes<'a>(Option<Statement<'a>>);
/// About the parameters of one statement in PostgreSQL. A part has at most 8,
/// for any number of rows.
const TOGETHER: usize = 32;
impl<'a> Writes<'a> {
    /// The place for the next one, which must have a parameter.
    async fn next<S: Session>(&mut self, s: &mut S) -> Result<&mut Statement<'a>> {
        let joined = S::DIALECT == Dialect::Postgres;
        let before = self.0.as_ref().map_or(0, |q| q.params.len());
        let fits = joined && before > 0 && before < TOGETHER;
        if !fits {
            self.end(s).await?;
        }
        let q = self.0.get_or_insert_with(|| Statement::new(""));
        if joined {
            q.push(if fits { "), part" } else { "WITH part" });
            q.push(&format!("{before} AS ("));
        }
        Ok(q)
    }
    async fn end<S: Session>(&mut self, s: &mut S) -> Result<()> {
        let Some(mut q) = self.0.take() else {
            return Ok(());
        };
        if S::DIALECT == Dialect::Postgres {
            q.push(") SELECT 1");
        }
        s.rows(q).await.map(drop)
    }
}

async fn forget<S: Session>(s: &mut S, names: &[(&str, &str)]) -> Result<()> {
    let mut writes = Writes::default();
    add_forgotten(s, &mut writes, names).await?;
    writes.end(s).await
}
async fn add_forgotten<'a, S: Session>(
    s: &mut S,
    writes: &mut Writes<'a>,
    names: &[(&'a str, &'a str)],
) -> Result<()> {
    // Two parameters for each, and an index looks up every pair. PostgreSQL then
    // compares each row with all pairs of the part.
    for chunk in names.chunks(S::DIALECT.rows(2).min(100)) {
        let q = writes.next(s).await?;
        if S::DIALECT == Dialect::Postgres {
            // The lists alone also lead to the rows. See `read_inputs`.
            let first = q.params.len() + 1;
            let lists = format!(
                " AND k.namespace=ANY(${first}::text[]) AND k.entry_key=ANY(${}::text[])",
                first + 1
            );
            q.push("DELETE FROM ph_store_kv k USING (")
                .table(S::DIALECT, ["text"; 2], chunk, |(namespace, key)| {
                    [(*namespace).into(), (*key).into()]
                })
                .push(
                    ") AS gone(namespace,entry_key)
                     WHERE k.namespace=gone.namespace AND k.entry_key=gone.entry_key",
                )
                .push(&lists);
            continue;
        }
        q.push("DELETE FROM ph_store_kv WHERE ");
        for (n, (namespace, key)) in chunk.iter().enumerate() {
            q.push(if n > 0 {
                " OR (namespace="
            } else {
                "(namespace="
            })
            .bind(*namespace)
            .push(" AND entry_key=")
            .bind(*key)
            .push(")");
        }
    }
    Ok(())
}

async fn write_rows<S: Session, V: Display>(
    s: &mut S,
    records: &[StoredRecord<V>],
    events: &[Event<V>],
    purges: &[String],
    new_head: Option<u64>,
) -> Result<()> {
    let mut writes = Writes::default();
    add_rows(s, &mut writes, records, events, purges, new_head).await?;
    writes.end(s).await
}
async fn add_rows<'a, S: Session, V: Display>(
    s: &mut S,
    writes: &mut Writes<'a>,
    records: &'a [StoredRecord<V>],
    events: &'a [Event<V>],
    purges: &'a [String],
    new_head: Option<u64>,
) -> Result<()> {
    for chunk in records.chunks(S::DIALECT.rows(4)) {
        let q = writes.next(s).await?;
        q.push("INSERT INTO ph_store_kv(namespace,entry_key,revision,payload) ");
        let types = ["text", "text", "bigint", "text"];
        q.table(S::DIALECT, types, chunk, |record| {
            [
                record.namespace.as_str().into(),
                record.key.as_str().into(),
                (record.revision as i64).into(),
                record.value.as_ref().map(V::to_string).into(),
            ]
        });
        q.push(" ON CONFLICT(namespace,entry_key) DO UPDATE SET revision=excluded.revision,payload=excluded.payload");
    }
    for chunk in events.chunks(S::DIALECT.rows(8)) {
        let q = writes.next(s).await?;
        q.push(
            "INSERT INTO ph_store_events(ordinal,document_id,branch,scope,stream_index,operation_id,payload,source_peer) ",
        );
        let types = [
            "bigint", "text", "text", "text", "bigint", "text", "text", "text",
        ];
        q.table(S::DIALECT, types, chunk, |event| {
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
    }
    for chunk in purges.chunks(S::DIALECT.rows(1)) {
        let q = writes.next(s).await?;
        q.push("INSERT INTO ph_store_purges(document_id) ");
        q.table(S::DIALECT, ["text"], chunk, |id| [id.as_str().into()]);
        q.push(" ON CONFLICT(document_id) DO NOTHING");
    }
    if let Some(head) = new_head {
        let q = writes.next(s).await?;
        q.push("UPDATE ph_store_clock SET head=")
            .bind(validation::counter(head)?)
            .push(" WHERE singleton=1");
    }
    Ok(())
}

/// Delete the first rows of a purged document. While others can be left,
/// `store.purges` has a row for it, which hides them from every reader. So a
/// program that ends between two pages goes on with the rows that are there.
///
/// The document can also have operations in segments. The row in this namespace
/// may go only after their files are gone, see [`purge_segments`].
async fn purge_page<S: Session>(s: &mut S, id: &str) -> Result<Left> {
    // The order of the index, so that a page reads only its own rows.
    let mut page = Statement::new("DELETE FROM ph_store_events WHERE ordinal");
    page.found_by(S::DIALECT, |q| {
        q.push("SELECT ordinal FROM ph_store_events WHERE document_id=")
            .bind(id)
            .push(" ORDER BY branch,ordinal LIMIT ")
            .bind(PURGE_PAGE);
    })
    .push(" RETURNING ordinal");
    let mut left = Left::Nothing;
    if s.rows(page).await?.len() == PURGE_PAGE as usize {
        left = Left::Rows;
    } else if S::DIALECT == Dialect::Embedded {
        // Also the file of a move that did not end. A database that went back to
        // an earlier moment does not know its later files.
        let files = Statement::fixed(
            "SELECT 1 FROM ph_store_segments WHERE document_id=$1 LIMIT 1",
            [id.into()],
        );
        if s.has_files() || s.first(files).await?.is_some() {
            left = Left::Files;
        }
    }
    let mark = if left != Left::Nothing {
        "INSERT INTO ph_store_kv(namespace,entry_key,revision,payload)
         VALUES('store.purges',$1,1,'true') ON CONFLICT(namespace,entry_key) DO NOTHING"
    } else {
        "DELETE FROM ph_store_kv WHERE namespace='store.purges' AND entry_key=$1"
    };
    s.rows(Statement::fixed(mark, [id.into()])).await?;
    Ok(left)
}
/// What a purge still has to delete.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Left {
    Rows,
    Files,
    Nothing,
}

/// One more page of the first purge after this document that has something
/// left. `None` if there is none. The caller holds the transaction of a writer.
pub(crate) async fn purge_rest<S: Session>(
    s: &mut S,
    after: &str,
) -> Result<Option<(String, Left)>> {
    let left = Statement::fixed(
        "SELECT entry_key FROM ph_store_kv WHERE namespace='store.purges'
         AND entry_key>$1 ORDER BY entry_key LIMIT 1",
        [after.into()],
    );
    let Some(mut row) = s.first(left).await? else {
        return Ok(None);
    };
    let id = row.name(0)?;
    let left = purge_page(s, &id).await?;
    Ok(Some((id, left)))
}

/// Rows whose sizes an export looks up at once. It begins with a few, and then
/// follows the number that fits, because some stores join a long value for its
/// size.
const FEW: i64 = 4;
const SIZES: i64 = 500;
/// Changed names that wait during an export, before it copies them.
const CHANGED: usize = 10_000;

/// How far an export is. A name after its last record or purge comes later in
/// any case, so only the changes before it matter.
#[derive(Default)]
pub(crate) struct Reading {
    event: u64,
    record: (String, String),
    purge: String,
    changed: BTreeSet<(String, String)>,
    purged: BTreeSet<String>,
    /// The pages since it saw the last record for the first time.
    late: usize,
    /// How many rows had room the last time.
    fitting: usize,
}
impl Reading {
    fn sizes(&self) -> i64 {
        (self.fitting as i64 * 2).clamp(FEW, SIZES)
    }
    /// A commit changed these records and purged these documents. An export
    /// that has the store as it was at one moment needs no notes.
    #[cfg(feature = "embedded")]
    pub fn note(&mut self, records: &[(String, String)], purges: &[String]) {
        let read = records
            .iter()
            .filter(|name| **name <= self.record && !crate::moved::stays(&name.0));
        self.changed.extend(read.cloned());
        self.purged.extend(purges.iter().cloned());
    }
}

/// The next page of an export. Nobody else may change the store before this
/// returns. The last page is the one with everything that was left, so all
/// pages together are the store of this moment.
pub(crate) async fn export<S: Session>(s: &mut S, at: &mut Reading) -> Result<Page> {
    let head = head(s).await?;
    // The store can change faster than somebody reads the pages, so the last
    // ones become larger until everything fits.
    let mut room = Room::new(PAGE << at.late.min(4));
    let mut lines = Vec::new();
    let early = at.changed.len() + at.purged.len() > CHANGED;
    let done = (!early || changes(s, at, &mut lines, &mut room).await?)
        && log(s, at, &mut lines, &mut room).await?
        && records(s, at, &mut lines, &mut room).await?
        && purges(s, at, &mut lines, &mut room).await?;
    if done || at.late > 0 {
        at.late += 1;
    }
    let done = done && changes(s, at, &mut lines, &mut room).await?;
    let head = done.then_some(head);
    Ok(Page { lines, head })
}

/// It never becomes smaller.
#[cfg(all(feature = "sql", not(target_arch = "wasm32")))]
pub(crate) async fn purges_so_far<S: Session>(s: &mut S) -> Result<i64> {
    let count = Statement::new("SELECT COUNT(*) FROM ph_store_purges");
    s.first(count).await?.map_or(Ok(0), |mut row| row.int(0))
}

/// Of these rows, how many fit. The last column has the size of each.
fn fitting<R: Row>(rows: &mut [R], column: usize, room: &mut Room) -> Result<usize> {
    for (n, row) in rows.iter_mut().enumerate() {
        if !room.take(row.int(column)? as usize + ROW) {
            return Ok(n);
        }
    }
    Ok(rows.len())
}
/// The bytes of a payload, without reading them.
fn size(dialect: Dialect) -> &'static str {
    match dialect {
        // A long value lies in parts of a megabyte, see `embedded`.
        Dialect::Embedded => {
            "CASE WHEN substr(payload,1,1)='!' THEN 1000000 * (1
             + CAST(substr(payload,instr(payload,'-')+1) AS INTEGER)
             - CAST(substr(payload,2) AS INTEGER))
             ELSE COALESCE(octet_length(payload),0) END"
        }
        _ => "CAST(COALESCE(octet_length(payload),0) AS BIGINT)",
    }
}

/// The next ordinals of the log in the database, with the size of each.
async fn sizes<S: Session>(s: &mut S, after: u64, through: u64, limit: i64) -> Result<Vec<S::Row>> {
    let mut sizes = Statement::new("SELECT ordinal,");
    sizes
        .push(size(S::DIALECT))
        .push(
            " FROM ph_store_events WHERE document_id NOT IN
             (SELECT entry_key FROM ph_store_kv WHERE namespace='store.purges')
             AND ordinal > ",
        )
        .bind(after as i64)
        .push(" AND ordinal <= ")
        .bind(validation::counter(through)?)
        .push(" ORDER BY ordinal LIMIT ")
        .bind(limit);
    s.rows(sizes).await
}
/// These operations with the text of their payloads.
async fn texts<S: Session>(s: &mut S, statement: Statement<'_>) -> Result<Vec<Event<Text>>> {
    let rows = s.rows(statement.payload(6)).await?;
    let read = |row: S::Row| event(row, |row, place| row.raw(6, place));
    rows.into_iter().map(read).collect()
}
async fn page<S: Session>(s: &mut S, after: u64, through: u64) -> Result<Vec<Event<Text>>> {
    let page = Statement::fixed(
        events!(" AND ordinal > $1 AND ordinal <= $2 ORDER BY ordinal"),
        [(after as i64).into(), (through as i64).into()],
    );
    texts(s, page).await
}

/// Each of these returns whether it reached the end.
async fn log<S: Session>(
    s: &mut S,
    at: &mut Reading,
    lines: &mut Vec<Line>,
    room: &mut Room,
) -> Result<bool> {
    while !room.is_full() {
        let limit = at.sizes();
        let mut rows = sizes(s, at.event, i64::MAX as u64, limit).await?;
        let fitting = fitting(&mut rows, 1, room)?;
        at.fitting = fitting;
        if fitting > 0 {
            let last = rows[fitting - 1].counter(0)?;
            let events = page(s, at.event, last).await?;
            lines.extend(events.into_iter().map(Line::Event));
            at.event = last;
        }
        if fitting == rows.len() && rows.len() < limit as usize {
            return Ok(true);
        }
    }
    Ok(false)
}
async fn records<S: Session>(
    s: &mut S,
    at: &mut Reading,
    lines: &mut Vec<Line>,
    room: &mut Room,
) -> Result<bool> {
    while !room.is_full() {
        let limit = at.sizes();
        let mut sizes = Statement::new("SELECT namespace,entry_key,");
        sizes
            .push(size(S::DIALECT))
            .push(
                " FROM ph_store_kv WHERE namespace NOT IN ('store.purges','runtime.moved','runtime.layout')
                 AND (namespace,entry_key) > (",
            )
            .bind(at.record.0.as_str())
            .push(",")
            .bind(at.record.1.as_str())
            .push(") ORDER BY namespace,entry_key LIMIT ")
            .bind(limit);
        let mut rows = s.rows(sizes).await?;
        let fitting = fitting(&mut rows, 2, room)?;
        at.fitting = fitting;
        if fitting > 0 {
            let row = &mut rows[fitting - 1];
            let last = (row.name(0)?, row.name(1)?);
            let page = Statement::fixed(
                "SELECT namespace,entry_key,revision,payload FROM ph_store_kv
                 WHERE namespace NOT IN ('store.purges','runtime.moved','runtime.layout')
                 AND (namespace,entry_key) > ($1,$2) AND (namespace,entry_key) <= ($3,$4)
                 ORDER BY namespace,entry_key",
                [
                    at.record.0.as_str().into(),
                    at.record.1.as_str().into(),
                    last.0.as_str().into(),
                    last.1.as_str().into(),
                ],
            );
            for mut row in s.rows(page.payload(3)).await? {
                let (namespace, key) = (row.name(0)?, row.name(1)?);
                let revision = row.counter(2)?;
                let value = row.raw(3, || Damage::new(&namespace, &key, revision))?;
                lines.push(Line::Record(StoredRecord {
                    namespace,
                    key,
                    revision,
                    value,
                }));
            }
            at.record = last;
        }
        if fitting == rows.len() && rows.len() < limit as usize {
            return Ok(true);
        }
    }
    Ok(false)
}
async fn purges<S: Session>(
    s: &mut S,
    at: &mut Reading,
    lines: &mut Vec<Line>,
    room: &mut Room,
) -> Result<bool> {
    while !room.is_full() {
        let page = Statement::fixed(
            "SELECT document_id FROM ph_store_purges WHERE document_id > $1
             ORDER BY document_id LIMIT $2",
            [at.purge.as_str().into(), SIZES.into()],
        );
        let rows = s.rows(page).await?;
        let done = rows.len() < SIZES as usize;
        for mut row in rows {
            // Names are short, so a few too many do no harm.
            room.take(ROW);
            at.purge = row.name(0)?;
            lines.push(Line::Purged(at.purge.clone()));
        }
        if done {
            return Ok(true);
        }
    }
    Ok(false)
}
/// Copy the changed names again.
async fn changes<S: Session>(
    s: &mut S,
    at: &mut Reading,
    lines: &mut Vec<Line>,
    room: &mut Room,
) -> Result<bool> {
    while let Some(id) = at.purged.pop_first() {
        // The commit with this purge can have failed.
        let purged = Statement::fixed(
            "SELECT 1 FROM ph_store_purges WHERE document_id=$1",
            [id.as_str().into()],
        );
        if s.first(purged).await?.is_some() {
            room.take(ROW);
            lines.push(Line::Purged(id));
        }
    }
    while !at.changed.is_empty() {
        if room.is_full() {
            return Ok(false);
        }
        let Some((namespace, key)) = at.changed.pop_first() else {
            break;
        };
        let statement = Statement::fixed(
            "SELECT revision,payload FROM ph_store_kv WHERE namespace=$1 AND entry_key=$2",
            [namespace.as_str().into(), key.as_str().into()],
        );
        let line = match s.first(statement.payload(1)).await? {
            Some(mut row) => {
                let revision = row.counter(0)?;
                let value = row.raw(1, || Damage::new(&namespace, &key, revision))?;
                Line::Record(StoredRecord {
                    namespace,
                    key,
                    revision,
                    value,
                })
            }
            None => Line::Forgotten { namespace, key },
        };
        room.take(line.size());
        lines.push(line);
    }
    Ok(true)
}

/// Whether an import can fill this store. The caller took the head.
pub(crate) async fn empty<S: Session>(s: &mut S, head: Head) -> Result<()> {
    imports(s, head.version).await?;
    // The start of a program notes the form of a new store.
    let records = Statement::fixed(
        "SELECT namespace FROM ph_store_kv WHERE namespace<>$1 LIMIT 1",
        [layout::NAMESPACE.into()],
    );
    let purges = Statement::new("SELECT document_id FROM ph_store_purges LIMIT 1");
    if head.ordinal != 0 || s.first(records).await?.is_some() || s.first(purges).await?.is_some() {
        return Err(StoreError::Conflict(
            "restore requires an empty store".into(),
        ));
    }
    Ok(())
}

/// Write the lines of an import. The order between the operations and the
/// purges matters, and the last line of each record counts.
pub(crate) async fn import<S: Session>(
    s: &mut S,
    checks: &mut Checks,
    lines: Vec<Line>,
) -> Result<()> {
    let (mut events, mut purges, mut records) = (Vec::new(), Vec::new(), BTreeMap::new());
    for mut line in lines {
        checks.line(&mut line)?;
        match line {
            Line::Event(event) => {
                fence(s, &std::mem::take(&mut purges)).await?;
                events.push(event);
            }
            Line::Purged(id) => {
                append(s, &std::mem::take(&mut events)).await?;
                purges.push(id);
            }
            Line::Record(record) => {
                let name = (record.namespace.clone(), record.key.clone());
                records.insert(name, Some(record));
            }
            Line::Forgotten { namespace, key } => {
                records.insert((namespace, key), None);
            }
        }
    }
    append(s, &events).await?;
    let gone = records.iter().filter(|(_, record)| record.is_none());
    let gone = gone.map(|((namespace, key), _)| (namespace.as_str(), key.as_str()));
    forget(s, &gone.collect::<Vec<_>>()).await?;
    let records = records.into_values().flatten().collect::<Vec<_>>();
    write_rows(s, &records, &[], &[], None).await?;
    fence(s, &purges).await
}
/// Purge documents of an import. Almost none has operations in earlier lines,
/// so one statement looks for the rows of many. If they are more than a page,
/// [`purge_rest`] deletes the others before the end.
async fn fence<S: Session>(s: &mut S, purges: &[String]) -> Result<()> {
    write_rows::<S, Text>(s, &[], &[], purges, None).await?;
    for chunk in purges.chunks(S::DIALECT.rows(2)) {
        let mut q = Statement::new("DELETE FROM ph_store_events WHERE ordinal");
        q.found_by(S::DIALECT, |q| {
            q.push("SELECT ordinal FROM ph_store_events WHERE document_id IN (")
                .separated(chunk, |q, id| {
                    q.bind(id.as_str());
                })
                .push(") LIMIT ")
                .bind(PURGE_PAGE);
        })
        .push(" RETURNING ordinal");
        if s.rows(q).await?.len() == PURGE_PAGE as usize {
            let mut q =
                Statement::new("INSERT INTO ph_store_kv(namespace,entry_key,revision,payload) ");
            q.values(chunk, |id| {
                [
                    "store.purges".into(),
                    id.as_str().into(),
                    1i64.into(),
                    "true".into(),
                ]
            });
            q.push(" ON CONFLICT(namespace,entry_key) DO NOTHING");
            s.rows(q).await?;
        }
    }
    Ok(())
}
/// Write operations of an import, which must continue their streams.
async fn append<S: Session>(s: &mut S, events: &[Event<Text>]) -> Result<()> {
    let mut inputs = validation::Inputs::default();
    for event in events {
        inputs.streams.insert(&event.stream, 0);
    }
    read_inputs(s, &mut inputs, false).await?;
    inputs.none_purged()?;
    for event in events {
        if let Some(next) = inputs.streams.get_mut(&event.stream) {
            if *next != event.index {
                let text = "non-contiguous stream index";
                return Err(StoreError::Invalid(text.into()));
            }
            *next += 1;
        }
    }
    write_rows(s, &[], events, &[], None).await
}
/// Open the store for everybody again, or for the first time. No purge may have
/// rows left.
pub(crate) async fn finish<S: Session>(s: &mut S, checks: &Checks, head: u64) -> Result<()> {
    checks.end(head)?;
    let moves = get(s, moved::NAMESPACE, moved::MOVES).await?.value;
    forget(s, &[(IMPORT, IMPORT), (moved::NAMESPACE, moved::MOVES)]).await?;
    if let Some(id) = Moves::of(moves)?.waits {
        write_mark(s, moved::ARRIVED, 0, id.into()).await?;
    }
    s.rows(Statement::fixed(
        "UPDATE ph_store_clock SET head=$1, version=$2 WHERE singleton=1",
        [
            validation::counter(head)?.into(),
            (S::MIGRATIONS.len() as i64).into(),
        ],
    ))
    .await?;
    // The archive can come from an earlier program, or from a store that was
    // not complete, so each slow change looks at it once.
    match S::MIGRATIONS.len() as i64 > UNNOTED {
        true => note(s, 1).await,
        false => Ok(()),
    }
}

/// Keep the place of an import.
#[cfg(feature = "embedded")]
pub(crate) async fn keep<S: Session>(s: &mut S, place: &Value) -> Result<()> {
    let record = StoredRecord {
        namespace: IMPORT.into(),
        key: IMPORT.into(),
        revision: 1,
        value: Some(place),
    };
    write_rows::<S, &Value>(s, &[record], &[], &[], None).await
}
#[cfg(feature = "embedded")]
pub(crate) async fn kept<S: Session>(s: &mut S) -> Result<Option<Value>> {
    if head_row(s, false).await?.int(1)? != importing::<S>() {
        return Ok(None);
    }
    Ok(get(s, IMPORT, IMPORT).await?.value)
}
/// The moves of a store that waits for an archive. An earlier version of this
/// program can have closed it.
#[cfg(feature = "embedded")]
pub(crate) async fn moves<S: Session>(s: &mut S) -> Result<Option<Moves>> {
    if head_row(s, false).await?.int(1)? >= 0 {
        return Ok(None);
    }
    Moves::of(get(s, moved::NAMESPACE, moved::MOVES).await?.value).map(Some)
}
#[cfg(feature = "embedded")]
pub(crate) async fn set_moves<S: Session>(s: &mut S, moves: &Moves) -> Result<()> {
    let revision = get(s, moved::NAMESPACE, moved::MOVES).await?.revision;
    write_mark(s, moved::MOVES, revision, serde_json::json!(moves)).await
}
async fn write_mark<S: Session>(s: &mut S, key: &str, revision: u64, value: Value) -> Result<()> {
    let record = StoredRecord {
        namespace: moved::NAMESPACE.into(),
        key: key.into(),
        revision: revision + 1,
        value: Some(value),
    };
    write_rows::<S, Value>(s, &[record], &[], &[], None).await
}
/// Close a store that has nothing except records in these namespaces.
#[cfg(feature = "embedded")]
pub(crate) async fn give_up<S: Session>(s: &mut S, namespaces: &[&str]) -> Result<()> {
    let head = locked_head(s).await?;
    imports(s, head.version).await?;
    let mut others = Statement::new("SELECT namespace FROM ph_store_kv WHERE namespace NOT IN (");
    others.separated(namespaces, |q, name| {
        q.bind(*name);
    });
    others.push(") LIMIT 1");
    let purges = Statement::new("SELECT document_id FROM ph_store_purges LIMIT 1");
    if head.ordinal != 0 || s.first(others).await?.is_some() || s.first(purges).await?.is_some() {
        let text = "the store has data of its own";
        return Err(StoreError::Conflict(text.into()));
    }
    version(s, importing::<S>()).await
}

/// Close an empty store for everything but an import, which needs more than one
/// transaction. An import that did not end left it closed already.
#[cfg(feature = "embedded")]
pub(crate) async fn close<S: Session>(s: &mut S) -> Result<()> {
    let found = head_row(s, true).await?.int(1)?;
    if found < 0 {
        return imports(s, -found).await;
    }
    let head = locked_head(s).await?;
    empty(s, head).await?;
    version(s, importing::<S>()).await
}
/// Bring the tables of a closed store up to date, after [`clear`]. An import of
/// an earlier program can have closed it.
#[cfg(feature = "embedded")]
pub(crate) async fn renew<S: Session>(s: &mut S) -> Result<()> {
    let found = head_row(s, true).await?.int(1)?;
    if found == importing::<S>() {
        return Ok(());
    }
    version(s, -found).await?;
    migrate(s).await?;
    version(s, importing::<S>()).await
}
async fn version<S: Session>(s: &mut S, version: i64) -> Result<()> {
    s.rows(Statement::fixed(
        "UPDATE ph_store_clock SET version=$1 WHERE singleton=1",
        [version.into()],
    ))
    .await
    .map(drop)
}
/// Delete some of the rows that such an import left. Returns whether there
/// were any. The moves of the store stay.
#[cfg(feature = "embedded")]
pub(crate) async fn clear<S: Session>(s: &mut S) -> Result<bool> {
    let mut found = false;
    for text in [
        "DELETE FROM ph_store_events WHERE ordinal IN
         (SELECT ordinal FROM ph_store_events LIMIT 500) RETURNING 1",
        "DELETE FROM ph_store_kv WHERE (namespace,entry_key) IN
         (SELECT namespace,entry_key FROM ph_store_kv
          WHERE namespace<>'runtime.moved' OR entry_key<>'new' LIMIT 500) RETURNING 1",
        "DELETE FROM ph_store_purges WHERE document_id IN
         (SELECT document_id FROM ph_store_purges LIMIT 500) RETURNING 1",
    ] {
        found |= !s.rows(Statement::new(text)).await?.is_empty();
    }
    Ok(found)
}

#[cfg(feature = "embedded")]
pub(crate) use old::*;
/// The rows of [`crate::segments`]. Every reader leaves out the documents of a
/// purge that has something left.
#[cfg(feature = "embedded")]
mod old {
    use super::*;
    use crate::segments::{BYTES, Contents, MOST};

    /// A segment whose operations are not in the database any more.
    #[derive(Debug)]
    pub(crate) struct Known {
        pub name: String,
        pub first: u64,
        pub last: u64,
        pub contents: Contents,
    }
    fn known<R: Row>(mut row: R) -> Result<Known> {
        let contents = serde_json::from_str(&row.name(3)?);
        Ok(Known {
            name: row.name(0)?,
            first: row.counter(1)?,
            last: row.counter(2)?,
            contents: contents
                .map_err(|e| StoreError::Backend(format!("invalid segment row: {e}")))?,
        })
    }
    /// Some or all documents.
    pub(crate) type Names<'a> = Option<(&'a [&'a str], &'a str)>;
    fn named<'a, S: Session>(s: &mut Statement<'a>, names: Names<'a>) -> Result<()> {
        if let Some((ids, branch)) = names {
            s.push(" AND branch=")
                .bind(branch)
                .push(" AND document_id")
                .within(S::DIALECT, ids)?;
        }
        Ok(())
    }
    /// The lists of names that fit into one statement each.
    pub(crate) fn lists<'a, S: Session>(names: Names<'a>) -> Vec<Names<'a>> {
        match names {
            None => vec![None],
            Some((ids, branch)) => {
                let lists = S::DIALECT.lists(ids, |id| id.len());
                lists.into_iter().map(|ids| Some((ids, branch))).collect()
            }
        }
    }

    /// The last ordinal in any segment, or 0.
    pub(crate) async fn last_archived<S: Session>(s: &mut S) -> Result<u64> {
        let last = "SELECT COALESCE(MAX(last_ordinal),0) FROM ph_store_segments";
        let row = s.first(Statement::new(last)).await?;
        row.map_or(Ok(0), |mut row| row.counter(0))
    }
    /// Whether a document has at most this many segments.
    pub(crate) async fn has_few_segments<S: Session>(
        s: &mut S,
        id: &str,
        branch: &str,
        most: u32,
    ) -> Result<bool> {
        let next = Statement::fixed(
            "SELECT 1 FROM ph_store_segments INDEXED BY ph_store_segment_document
             WHERE document_id=$1 AND branch=$2 LIMIT 1 OFFSET $3",
            [id.into(), branch.into(), most.into()],
        );
        Ok(s.first(next).await?.is_none())
    }
    /// The segments of one document and branch, in the order of their beginnings.
    pub(crate) async fn segments_of<S: Session>(
        s: &mut S,
        id: &str,
        branch: &str,
    ) -> Result<Vec<Known>> {
        let segments = Statement::fixed(
            "SELECT name,first_ordinal,last_ordinal,contents FROM ph_store_segments
             WHERE document_id=$1 AND branch=$2 AND first_ordinal IS NOT NULL
             AND document_id NOT IN
             (SELECT entry_key FROM ph_store_kv WHERE namespace='store.purges')
             ORDER BY first_ordinal",
            [id.into(), branch.into()],
        );
        s.rows(segments).await?.into_iter().map(known).collect()
    }
    /// The next segments that can have an operation after `after` and up to
    /// `through`, among those that begin after `begin`.
    pub(crate) async fn segments_between<S: Session>(
        s: &mut S,
        names: Names<'_>,
        (after, through): (u64, u64),
        begin: u64,
        limit: u32,
    ) -> Result<Vec<Known>> {
        let index = match names {
            Some(_) => "ph_store_segment_document",
            None => "ph_store_segment_ordinals",
        };
        let mut segments = Statement::new(
            "SELECT name,first_ordinal,last_ordinal,contents FROM ph_store_segments
             INDEXED BY ",
        );
        segments
            .push(index)
            .push(
                " WHERE document_id NOT IN
                 (SELECT entry_key FROM ph_store_kv WHERE namespace='store.purges')
                 AND last_ordinal>",
            )
            .bind(after as i64)
            .push(" AND first_ordinal>")
            .bind(begin as i64)
            .push(" AND first_ordinal<=")
            .bind(validation::counter(through)?);
        named::<S>(&mut segments, names)?;
        segments.push(" ORDER BY first_ordinal LIMIT ").bind(limit);
        s.rows(segments).await?.into_iter().map(known).collect()
    }

    /// The ordinal of the row with this number in this part of the log.
    pub(crate) async fn nth<S: Session>(
        s: &mut S,
        names: Names<'_>,
        range: (u64, u64),
        number: u32,
    ) -> Result<Option<u64>> {
        let part = (number.saturating_sub(1), 1);
        Ok(ordinals(s, names, range, part).await?.pop())
    }
    /// The ordinals of so many rows in this part of the log, after an offset.
    pub(crate) async fn ordinals<S: Session>(
        s: &mut S,
        names: Names<'_>,
        (after, through): (u64, u64),
        (offset, limit): (u32, u32),
    ) -> Result<Vec<u64>> {
        let mut row = Statement::new(
            "SELECT ordinal FROM ph_store_events WHERE document_id NOT IN
             (SELECT entry_key FROM ph_store_kv WHERE namespace='store.purges')
             AND ordinal>",
        );
        row.bind(after as i64)
            .push(" AND ordinal<=")
            .bind(validation::counter(through)?);
        named::<S>(&mut row, names)?;
        row.push(" ORDER BY ordinal LIMIT ")
            .bind(limit)
            .push(" OFFSET ")
            .bind(offset);
        let rows = s.rows(row).await?;
        rows.into_iter().map(|mut row| row.counter(0)).collect()
    }
    /// The rows of this part of the log.
    pub(crate) async fn between<S: Session>(
        s: &mut S,
        names: Names<'_>,
        (after, through): (u64, u64),
        limit: u32,
    ) -> Result<Vec<Event>> {
        let mut rows = Statement::new(events!(" AND ordinal>"));
        rows.bind(after as i64)
            .push(" AND ordinal<=")
            .bind(validation::counter(through)?);
        named::<S>(&mut rows, names)?;
        rows.push(" ORDER BY ordinal LIMIT ").bind(limit);
        events(s, rows).await
    }

    /// The next page of an export, in the part of the log that has segments.
    /// `held` has the operations of the segments up to `through`.
    pub(crate) async fn export_old<S: Session>(
        s: &mut S,
        at: &mut Reading,
        held: &BTreeMap<u64, Event<Text>>,
        through: u64,
        limit: u32,
    ) -> Result<Page> {
        let mut room = Room::new(PAGE);
        let mut found = BTreeMap::new();
        for mut row in sizes(s, at.event, through, limit.into()).await? {
            found.insert(row.counter(0)?, row.int(1)? as usize);
        }
        let old = held.range(at.event + 1..=through);
        found.extend(old.map(|(n, event)| (*n, event.payload.get().len())));
        let mut last = None;
        for (ordinal, size) in &found {
            if !room.take(size + ROW) {
                break;
            }
            last = Some(*ordinal);
        }
        // Without this, an end that a purge removed would repeat forever.
        let end = match found.last_key_value() {
            Some((end, _)) if last != Some(*end) => last.unwrap_or(at.event),
            _ => through,
        };
        let mut events = page(s, at.event, end).await?;
        events.extend(
            held.range(at.event + 1..=end)
                .map(|(_, event)| event.clone()),
        );
        events.sort_unstable_by_key(|event| event.ordinal);
        at.event = end;
        Ok(Page {
            lines: events.into_iter().map(Line::Event).collect(),
            head: None,
        })
    }
    impl Reading {
        pub fn event(&self) -> u64 {
            self.event
        }
    }

    /// The first document and branch after this one that has rows, and whether
    /// at least this number of them are up to this ordinal.
    pub(crate) async fn next_document<S: Session>(
        s: &mut S,
        after: Option<(&str, &str)>,
        through: u64,
        least: u32,
    ) -> Result<Option<(String, String, bool)>> {
        let (id, branch) = after.unwrap_or_default();
        let next = Statement::fixed(
            "SELECT document_id,branch FROM ph_store_events
             WHERE (document_id,branch) > ($1,$2) ORDER BY document_id,branch LIMIT 1",
            [id.into(), branch.into()],
        );
        let Some(mut row) = s.first(next).await? else {
            return Ok(None);
        };
        let (id, branch) = (row.name(0)?, row.name(1)?);
        let old = Statement::fixed(
            "SELECT 1 FROM ph_store_events WHERE document_id=$1 AND branch=$2
             AND ordinal<=$3 ORDER BY ordinal LIMIT 1 OFFSET $4",
            [
                id.as_str().into(),
                branch.as_str().into(),
                validation::counter(through)?.into(),
                least.saturating_sub(1).into(),
            ],
        );
        let enough = s.first(old).await?.is_some();
        Ok(Some((id, branch, enough)))
    }

    /// The oldest operations of a document for one segment. The last one of each
    /// stream stays, because a commit reads the next index from it.
    pub(crate) async fn oldest<S: Session>(
        s: &mut S,
        id: &str,
        branch: &str,
        through: u64,
        least: u32,
    ) -> Result<Vec<Event<Text>>> {
        let mut sizes = Statement::new("SELECT ordinal,scope,stream_index,");
        sizes
            .push(size(S::DIALECT))
            .push(" FROM ph_store_events WHERE document_id=")
            .bind(id)
            .push(" AND branch=")
            .bind(branch)
            .push(" AND ordinal<=")
            .bind(validation::counter(through)?)
            .push(
                " AND document_id NOT IN
                 (SELECT entry_key FROM ph_store_kv WHERE namespace='store.purges')
                 ORDER BY ordinal LIMIT ",
            )
            .bind(MOST as i64);
        let mut lasts = BTreeMap::<String, u64>::new();
        let mut picked = Vec::new();
        for mut row in s.rows(sizes).await? {
            let scope = row.name(1)?;
            let last = match lasts.get(&scope) {
                Some(last) => *last,
                None => {
                    let last = Statement::fixed(
                        "SELECT MAX(stream_index) FROM ph_store_events
                         WHERE document_id=$1 AND branch=$2 AND scope=$3",
                        [id.into(), branch.into(), scope.as_str().into()],
                    );
                    let last = s.first(last).await?;
                    let last = last.map_or(Ok(0), |mut row| row.counter(0))?;
                    lasts.insert(scope, last);
                    last
                }
            };
            if row.counter(2)? != last {
                picked.push((row.counter(0)?, row.int(3)? as usize + ROW));
            }
        }
        if picked.is_empty() || picked.len() < least as usize {
            return Ok(Vec::new());
        }
        let mut room = Room::new(BYTES);
        let picked = picked.into_iter().take_while(|(_, size)| room.take(*size));
        let picked = picked.map(|(ordinal, _)| ordinal).collect::<BTreeSet<_>>();
        let (Some(first), Some(last)) = (picked.first(), picked.last()) else {
            return Ok(Vec::new());
        };
        let rows = Statement::fixed(
            events!(
                " AND document_id=$1 AND branch=$2 AND ordinal BETWEEN $3 AND $4
                 ORDER BY ordinal"
            ),
            [
                id.into(),
                branch.into(),
                (*first as i64).into(),
                (*last as i64).into(),
            ],
        );
        let mut events = texts(s, rows).await?;
        events.retain(|event| picked.contains(&event.ordinal));
        Ok(events)
    }

    /// Note the name of a file before its upload. Returns the ID of the row.
    pub(crate) async fn note_segment<S: Session>(
        s: &mut S,
        name: &str,
        id: &str,
        branch: &str,
        now: u64,
    ) -> Result<i64> {
        let note = Statement::fixed(
            "INSERT INTO ph_store_segments(name,document_id,branch,noted_at)
             SELECT $1,$2,$3,$4 WHERE NOT EXISTS (SELECT 1 FROM ph_store_segments
             WHERE document_id=$2 AND branch=$3 AND name=$1) RETURNING id",
            [
                name.into(),
                id.into(),
                branch.into(),
                validation::counter(now)?.into(),
            ],
        );
        let row = s.first(note).await?;
        // Otherwise the clean-up after the earlier upload could delete this file.
        let twice = "the same operations moved twice in one millisecond";
        row.ok_or_else(|| StoreError::Conflict(twice.into()))?
            .int(0)
    }
    /// The file of this note is safe, so its operations leave the database. This
    /// fails if the database does not have all of them any more.
    pub(crate) async fn close_segment<S: Session>(
        s: &mut S,
        note: i64,
        id: &str,
        ordinals: &[i64],
        contents: &Contents,
    ) -> Result<()> {
        if is_purged(s, id).await? {
            return Err(StoreError::Purged(id.into()));
        }
        // By ordinal. The index of the document would read its whole history.
        let mut rows = Statement::new("DELETE FROM ph_store_events WHERE +document_id=");
        rows.bind(id)
            .push(" AND ordinal")
            .within(S::DIALECT, ordinals)?
            .push(" RETURNING 1");
        let gone = s.rows(rows).await?.len();
        let (Some(first), Some(last)) = (ordinals.first(), ordinals.last()) else {
            return Err(StoreError::Backend("a segment without operations".into()));
        };
        let contents = serde_json::to_string(contents)
            .map_err(|e| StoreError::Backend(format!("a segment row: {e}")))?;
        let row = Statement::fixed(
            "UPDATE ph_store_segments SET first_ordinal=$1,last_ordinal=$2,contents=$3
             WHERE id=$4 AND first_ordinal IS NULL RETURNING 1",
            [
                (*first).into(),
                (*last).into(),
                contents.into(),
                note.into(),
            ],
        );
        if gone != ordinals.len() || s.first(row).await?.is_none() {
            let text = "the operations of a segment changed";
            return Err(StoreError::Conflict(text.into()));
        }
        Ok(())
    }

    /// A file whose move did not end.
    pub(crate) struct Noted {
        pub id: i64,
        pub name: String,
        pub at: u64,
    }
    pub(crate) async fn noted<S: Session>(s: &mut S, limit: u32) -> Result<Vec<Noted>> {
        let notes = Statement::fixed(
            "SELECT id,name,noted_at FROM ph_store_segments
             INDEXED BY ph_store_segment_ordinals
             WHERE first_ordinal IS NULL ORDER BY noted_at LIMIT $1",
            [limit.into()],
        );
        let rows = s.rows(notes).await?.into_iter();
        let note = |mut row: S::Row| {
            Ok(Noted {
                id: row.int(0)?,
                name: row.name(1)?,
                at: row.counter(2)?,
            })
        };
        rows.map(note).collect()
    }
    pub(crate) async fn forget_notes<S: Session>(s: &mut S, notes: &[i64]) -> Result<()> {
        let mut rows =
            Statement::new("DELETE FROM ph_store_segments WHERE first_ordinal IS NULL AND id");
        rows.within(S::DIALECT, notes)?;
        s.rows(rows).await.map(drop)
    }
    /// The files of this purged document are gone, so its rows and the mark of
    /// its purge go too. A note stays, because its upload can still arrive.
    /// False if there are more rows.
    pub(crate) async fn purge_segments<S: Session>(s: &mut S, id: &str) -> Result<bool> {
        let rows = Statement::fixed(
            "DELETE FROM ph_store_segments WHERE id IN (
                 SELECT id FROM ph_store_segments
                 WHERE document_id=$1 AND first_ordinal IS NOT NULL LIMIT $2
             ) RETURNING 1",
            [id.into(), PURGE_PAGE.into()],
        );
        if s.rows(rows).await?.len() == PURGE_PAGE as usize {
            return Ok(false);
        }
        forget(s, &[("store.purges", id)]).await?;
        Ok(true)
    }
}
