//! A native SQLite that refuses what a Durable Object refuses, and files in
//! memory. Tests of other crates have this file too.
use async_trait::async_trait;
use futures::executor::block_on;
use parking_lot::ReentrantMutex;
use ph_store::{
    Result, StoreError,
    embedded::{Cell, Param, Sql},
    segments::Files,
};
use sqlx::{
    AssertSqlSafe, Column, Connection, Executor, Row, SqliteConnection, TypeInfo, ValueRef,
};
use std::{
    cell::RefCell,
    collections::BTreeMap,
    ops::Range,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
    time::{SystemTime, UNIX_EPOCH},
};

/// All clones have the same database. The thread of sqlx runs the statements,
/// so waiting for them here blocks no executor.
#[derive(Clone)]
pub struct Host(Arc<ReentrantMutex<RefCell<SqliteConnection>>>);

#[allow(dead_code, reason = "each test program uses its own part")]
impl Host {
    pub async fn new() -> Self {
        let db = SqliteConnection::connect("sqlite::memory:").await.unwrap();
        Self(Arc::new(ReentrantMutex::new(RefCell::new(db))))
    }
    pub fn change(&self, text: &'static str) {
        self.run(text, &[]).unwrap();
    }
    pub fn count(&self, table: &str) -> i64 {
        let rows = self.run(&format!("SELECT COUNT(*) FROM {table}"), &[]);
        match rows.unwrap()[0][0] {
            Cell::Int(n) => n,
            _ => panic!("no number"),
        }
    }
}

impl Sql for Host {
    fn run(&self, text: &str, params: &[Param<'_>]) -> Result<Vec<Vec<Cell>>> {
        assert!(text.len() < 100_000, "a statement of {}", text.len());
        assert!(params.len() <= 100, "{} parameters", params.len());
        let db = self.0.lock();
        let mut db = db.borrow_mut();
        let text = AssertSqlSafe(text.to_owned());
        if params.is_empty() {
            // Several statements are possible.
            let rows = block_on(db.fetch_all(sqlx::raw_sql(text))).map_err(backend)?;
            return rows.into_iter().map(cells).collect();
        }
        let mut query = sqlx::query(text);
        for param in params {
            query = match param {
                Param::Int(n) => query.bind(*n),
                Param::Text(text) => {
                    assert!(text.len() < 2_000_000, "a value of {}", text.len());
                    query.bind(text.to_string())
                }
                Param::Null => query.bind(None::<String>),
            };
        }
        let rows = block_on(query.fetch_all(&mut *db)).map_err(backend)?;
        rows.into_iter().map(cells).collect()
    }
    fn transaction(&self, work: &mut dyn FnMut() -> Result<()>) -> Result<()> {
        let _others_wait = self.0.lock();
        self.run("SAVEPOINT work", &[])?;
        let result = work();
        if result.is_err() {
            self.run("ROLLBACK TO work", &[])?;
        }
        self.run("RELEASE work", &[])?;
        result
    }
    fn now_ms(&self) -> u64 {
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        now.as_millis() as u64
    }
}
fn backend(e: sqlx::Error) -> StoreError {
    StoreError::Backend(e.to_string())
}
fn cells(row: sqlx::sqlite::SqliteRow) -> Result<Vec<Cell>> {
    let cell = |column: &sqlx::sqlite::SqliteColumn| {
        let n = column.ordinal();
        let value = row.try_get_raw(n).map_err(backend)?;
        Ok(match value.type_info().name() {
            _ if value.is_null() => Cell::Null,
            "TEXT" => Cell::Text(row.try_get(n).map_err(backend)?),
            _ => Cell::Int(row.try_get(n).map_err(backend)?),
        })
    };
    row.columns().iter().map(cell).collect()
}

/// All clones have the same files.
#[derive(Clone, Default)]
pub struct Folder {
    pub files: Arc<Mutex<BTreeMap<String, Vec<u8>>>>,
    /// The files that somebody read.
    pub reads: Arc<AtomicUsize>,
}
#[allow(dead_code, reason = "each test program uses its own part")]
impl Folder {
    pub fn names(&self) -> Vec<String> {
        self.files.lock().unwrap().keys().cloned().collect()
    }
}
#[async_trait]
impl Files for Folder {
    async fn write(&self, name: &str, bytes: Vec<u8>) -> Result<()> {
        tokio::task::yield_now().await;
        let mut files = self.files.lock().unwrap();
        assert!(files.insert(name.into(), bytes).is_none(), "{name} twice");
        Ok(())
    }
    async fn read(&self, name: &str, part: Range<u64>) -> Result<Option<Vec<u8>>> {
        tokio::task::yield_now().await;
        self.reads.fetch_add(1, SeqCst);
        let files = self.files.lock().unwrap();
        let part = part.start as usize..part.end as usize;
        Ok(files.get(name).map(|file| file[part].to_vec()))
    }
    async fn remove(&self, name: &str) -> Result<()> {
        self.files.lock().unwrap().remove(name);
        Ok(())
    }
    async fn list(&self, prefix: &str) -> Result<Vec<String>> {
        let names = self.names().into_iter();
        let names = names.filter(|name| name.starts_with(prefix));
        // The caller has to ask again.
        Ok(names.take(2).collect())
    }
}
