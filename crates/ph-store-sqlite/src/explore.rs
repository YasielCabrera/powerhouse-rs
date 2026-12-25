//! Look at the tables of a store, one page at a time. The connection cannot
//! write, and it is not one of those that the Reactor uses.
use ph_store::{Result, StoreError};
use sqlx::{
    ConnectOptions, Connection, QueryBuilder, Row, Sqlite, SqliteConnection,
    sqlite::{SqliteConnectOptions, SqliteRow},
};
use std::{
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering::SeqCst},
    },
    time::Duration,
};

/// The most characters of a value on a page. One document can have megabytes.
pub const CUT: usize = 1_000;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Column {
    pub name: String,
    /// The type in the schema, such as `TEXT`.
    pub kind: String,
    /// It identifies a row, alone or with other columns.
    pub key: bool,
}
impl Column {
    pub fn is_text(&self) -> bool {
        self.kind.eq_ignore_ascii_case("text")
    }
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Table {
    pub name: String,
    pub columns: Vec<Column>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Test {
    Equal,
    NotEqual,
    Greater,
    Less,
    GreaterOrEqual,
    LessOrEqual,
    /// `%` and `_` stand for other characters. It ignores the case of ASCII
    /// letters, as SQLite does.
    Like,
    Null,
    NotNull,
}
impl Test {
    pub const ALL: [Self; 9] = [
        Self::Equal,
        Self::NotEqual,
        Self::Greater,
        Self::Less,
        Self::GreaterOrEqual,
        Self::LessOrEqual,
        Self::Like,
        Self::Null,
        Self::NotNull,
    ];
    pub fn sql(self) -> &'static str {
        match self {
            Self::Equal => "=",
            Self::NotEqual => "!=",
            Self::Greater => ">",
            Self::Less => "<",
            Self::GreaterOrEqual => ">=",
            Self::LessOrEqual => "<=",
            Self::Like => "LIKE",
            Self::Null => "IS NULL",
            Self::NotNull => "IS NOT NULL",
        }
    }
    pub fn has_value(self) -> bool {
        !matches!(self, Self::Null | Self::NotNull)
    }
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Clause {
    pub column: String,
    pub test: Test,
    pub value: String,
    /// It joins the clause before it with OR. AND binds more than OR.
    pub or: bool,
}

/// Which rows of a table, and in which order.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Selection {
    pub clauses: Vec<Clause>,
    /// The column, and true for the largest value first.
    pub sort: Option<(String, bool)>,
}

/// The values of a row in the order of `Table::columns`. None is NULL.
pub type Values = Vec<Option<String>>;

pub struct Explorer {
    connection: SqliteConnection,
    /// Nobody waits for the statement that runs now.
    left: Arc<AtomicBool>,
}
/// A search in a large table takes long, and SQLite does not notice by itself
/// that the caller dropped it.
struct Reading(Arc<AtomicBool>);
impl Drop for Reading {
    fn drop(&mut self) {
        self.0.store(true, SeqCst);
    }
}
/// SQLite asks after this number of steps, which take less than a millisecond.
const STEPS: i32 = 10_000;

/// A name of the schema in an SQL text.
fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}
fn list(table: &Table, value: impl Fn(&str) -> String) -> String {
    let columns = table.columns.iter().map(|c| value(&quoted(&c.name)));
    columns.collect::<Vec<_>>().join(",")
}
/// The size of a value that is no text.
fn whole(name: &str) -> String {
    format!(
        "CASE typeof({name}) WHEN 'blob' THEN '<'||length({name})||' bytes>' ELSE CAST({name} AS TEXT) END"
    )
}
fn values(row: &SqliteRow) -> Result<Values> {
    let values = (0..row.len()).map(|i| row.try_get::<Option<String>, _>(i));
    Ok(values.collect::<sqlx::Result<_>>()?)
}
fn select(table: &Table, columns: &str, selection: &Selection) -> Result<QueryBuilder<Sqlite>> {
    let known = |name: &str| {
        let mut columns = table.columns.iter();
        if columns.any(|column| column.name == name) {
            return Ok(quoted(name));
        }
        let error = format!("{} has no column {name}", table.name);
        Err(StoreError::Invalid(error))
    };
    let from = format!("SELECT {columns} FROM {}", quoted(&table.name));
    let mut sql = QueryBuilder::new(from);
    for (i, clause) in selection.clauses.iter().enumerate() {
        sql.push(match (i, clause.or) {
            (0, _) => " WHERE ",
            (_, true) => " OR ",
            (_, false) => " AND ",
        });
        sql.push(known(&clause.column)?);
        sql.push(" ").push(clause.test.sql());
        if clause.test.has_value() {
            // SQLite reads this text as a number if the column has numbers.
            sql.push(" ").push_bind(clause.value.clone());
        }
    }
    if let Some((column, descending)) = &selection.sort {
        sql.push(" ORDER BY ").push(known(column)?);
        if *descending {
            sql.push(" DESC");
        }
    }
    Ok(sql)
}
/// A line of a CSV file, as Connect writes it.
fn csv<'a>(text: &mut String, values: impl Iterator<Item = &'a str>) {
    for (i, value) in values.enumerate() {
        if i > 0 {
            text.push(',');
        }
        if value.contains([',', '\n', '"']) {
            text.push('"');
            text.push_str(&value.replace('"', "\"\""));
            text.push('"');
        } else {
            text.push_str(value);
        }
    }
}
fn line(text: &mut String, values: &Values) {
    csv(text, values.iter().map(|v| v.as_deref().unwrap_or("NULL")));
}

impl Explorer {
    pub async fn open(path: impl AsRef<Path>) -> Result<Self> {
        let options = SqliteConnectOptions::new()
            .filename(path)
            .read_only(true)
            .pragma("query_only", "ON")
            // Each page is another statement, so none is worth its memory.
            .statement_cache_capacity(0)
            .busy_timeout(Duration::from_secs(15));
        let mut connection = options.connect().await?;
        let left = Arc::<AtomicBool>::default();
        let asked = left.clone();
        let mut handle = connection.lock_handle().await?;
        handle.set_progress_handler(STEPS, move || !asked.load(SeqCst));
        drop(handle);
        Ok(Self { connection, left })
    }
    pub async fn close(self) -> Result<()> {
        Ok(self.connection.close().await?)
    }
    /// Start to read. The statement before has to end first.
    async fn read(&mut self) -> Result<Reading> {
        drop(self.connection.lock_handle().await?);
        self.left.store(false, SeqCst);
        Ok(Reading(self.left.clone()))
    }
    pub async fn tables(&mut self) -> Result<Vec<Table>> {
        let _reading = self.read().await?;
        let rows = sqlx::query(
            "SELECT m.name, c.name, c.type, c.pk FROM sqlite_schema m, pragma_table_info(m.name) c \
             WHERE m.type='table' AND m.name NOT LIKE 'sqlite\\_%' ESCAPE '\\' ORDER BY m.name, c.cid",
        );
        let mut tables: Vec<Table> = vec![];
        for row in rows.fetch_all(&mut self.connection).await? {
            let name: String = row.try_get(0)?;
            let column = Column {
                name: row.try_get(1)?,
                kind: row.try_get(2)?,
                key: row.try_get::<i64, _>(3)? > 0,
            };
            match tables.last_mut().filter(|table| table.name == name) {
                Some(table) => table.columns.push(column),
                None => tables.push(Table {
                    name,
                    columns: vec![column],
                }),
            }
        }
        Ok(tables)
    }
    pub async fn count(&mut self, table: &Table, selection: &Selection) -> Result<u64> {
        let _reading = self.read().await?;
        let selection = Selection {
            sort: None,
            ..selection.clone()
        };
        let mut sql = select(table, "count(*)", &selection)?;
        let count: i64 = sql
            .build_query_scalar()
            .fetch_one(&mut self.connection)
            .await?;
        Ok(count.unsigned_abs())
    }
    /// A page. Each value has at most `CUT` characters and then "…".
    pub async fn rows(
        &mut self,
        table: &Table,
        selection: &Selection,
        offset: u64,
        limit: u32,
    ) -> Result<Vec<Values>> {
        let _reading = self.read().await?;
        let start = |name: &str| {
            format!(
                "CASE typeof({name}) WHEN 'text' THEN substr({name},1,{CUT}+1) ELSE {} END",
                whole(name)
            )
        };
        let mut sql = select(table, &list(table, start), selection)?;
        sql.push(" LIMIT ").push_bind(i64::from(limit));
        let offset = i64::try_from(offset).unwrap_or(i64::MAX);
        sql.push(" OFFSET ").push_bind(offset);
        let mut page = vec![];
        for row in sql.build().fetch_all(&mut self.connection).await? {
            let mut row = values(&row)?;
            for value in row.iter_mut().flatten() {
                if let Some((end, _)) = value.char_indices().nth(CUT) {
                    value.truncate(end);
                    value.push('…');
                    value.shrink_to_fit();
                }
            }
            page.push(row);
        }
        Ok(page)
    }
    /// The complete values of a row of `rows` as a line of CSV. None if the
    /// store does not have the row any more.
    pub async fn row(&mut self, table: &Table, shown: &Values) -> Result<Option<String>> {
        let _reading = self.read().await?;
        let keyed = table.columns.iter().any(|column| column.key);
        let known = table.columns.iter().zip(shown);
        let clauses = known.filter(|(column, _)| column.key || !keyed);
        let clause = |(column, value): (&Column, &Option<String>)| Clause {
            column: column.name.clone(),
            test: match value {
                Some(_) => Test::Equal,
                None => Test::Null,
            },
            value: value.clone().unwrap_or_default(),
            or: false,
        };
        let selection = Selection {
            clauses: clauses.map(clause).collect(),
            sort: None,
        };
        let mut sql = select(table, &list(table, whole), &selection)?;
        let row = sql.build().fetch_optional(&mut self.connection).await?;
        let Some(row) = row else { return Ok(None) };
        let mut text = String::new();
        line(&mut text, &values(&row)?);
        Ok(Some(text))
    }
    /// All rows with their complete values as CSV. An error if they have more
    /// than `limit` bytes, and then it reads no further.
    pub async fn csv(
        &mut self,
        table: &Table,
        selection: &Selection,
        limit: usize,
    ) -> Result<String> {
        use futures::TryStreamExt;
        let _reading = self.read().await?;
        let mut text = String::new();
        csv(&mut text, table.columns.iter().map(|c| c.name.as_str()));
        let mut sql = select(table, &list(table, whole), selection)?;
        let mut rows = sql.build().fetch(&mut self.connection);
        while let Some(row) = rows.try_next().await? {
            text.push('\n');
            line(&mut text, &values(&row)?);
            if text.len() > limit {
                let limit = limit >> 20;
                return Err(StoreError::Invalid(format!(
                    "these rows have more than {limit} MB. Add a filter"
                )));
            }
        }
        Ok(text)
    }
}
