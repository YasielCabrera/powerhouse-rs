//! The store of a Reactor in the SQLite database of a Cloudflare Durable
//! Object. It exists only in WebAssembly.
//!
//! ```ignore
//! let store = ph_store_object::open(ctx_storage)?;
//! let reactor = Reactor::builder(registry).store(Arc::new(store)).build()?;
//! ```
//!
//! A store belongs to the object that gave its storage, and only code that
//! runs for this object may use it. Objects of one class can share an isolate,
//! so each of them needs its own instance of the module.
#![cfg(target_arch = "wasm32")]
#![warn(missing_docs)]

use js_sys::Array;
use ph_store::{
    Result, Space, StoreError,
    embedded::{Cell, EmbeddedStore, Param, Sql},
};
use send_wrapper::SendWrapper;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use wasm_bindgen::prelude::*;

#[wasm_bindgen]
extern "C" {
    /// `ctx.storage` of a Durable Object whose class has SQLite.
    pub type DurableObjectStorage;
    #[wasm_bindgen(method, getter)]
    fn sql(this: &DurableObjectStorage) -> SqlStorage;
    #[wasm_bindgen(method, catch, js_name = transactionSync)]
    fn transaction_sync(
        this: &DurableObjectStorage,
        work: &mut dyn FnMut() -> std::result::Result<(), JsValue>,
    ) -> std::result::Result<(), JsValue>;

    type SqlStorage;
    #[wasm_bindgen(method, catch, variadic)]
    fn exec(
        this: &SqlStorage,
        text: &str,
        params: &Array,
    ) -> std::result::Result<SqlStorageCursor, JsValue>;
    #[wasm_bindgen(method, getter, js_name = databaseSize)]
    fn database_size(this: &SqlStorage) -> f64;

    type SqlStorageCursor;
    #[wasm_bindgen(method, catch)]
    fn raw(this: &SqlStorageCursor) -> std::result::Result<JsValue, JsValue>;
    #[wasm_bindgen(method, getter, js_name = rowsRead)]
    fn rows_read(this: &SqlStorageCursor) -> f64;
    #[wasm_bindgen(method, getter, js_name = rowsWritten)]
    fn rows_written(this: &SqlStorageCursor) -> f64;

    #[wasm_bindgen(js_namespace = Array, js_name = from, catch)]
    fn collect(rows: &JsValue) -> std::result::Result<Array, JsValue>;
}

/// The store of one Durable Object.
pub type ObjectStore = EmbeddedStore<ObjectDatabase>;

/// Open the store in `ctx.storage`. This creates its tables or converts those
/// of an earlier version, and refuses a store of a later version.
pub fn open(storage: DurableObjectStorage) -> Result<ObjectStore> {
    EmbeddedStore::open(ObjectDatabase::new(storage))
}

/// Rows that the platform counted, and that it charges for. Each index of a
/// table counts as a row of its own.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Rows {
    /// Rows that statements looked at, also if they did not return them.
    pub read: u64,
    /// Rows of tables and indexes that changed.
    pub written: u64,
}

/// The database behind an [`ObjectStore`].
pub struct ObjectDatabase {
    storage: SendWrapper<DurableObjectStorage>,
    sql: SendWrapper<SqlStorage>,
    read: AtomicU64,
    written: AtomicU64,
}
impl ObjectDatabase {
    /// For a type around this one, which sees each statement and transaction.
    /// [`EmbeddedStore::open`] makes a store from it.
    pub fn new(storage: DurableObjectStorage) -> Self {
        Self {
            sql: SendWrapper::new(storage.sql()),
            storage: SendWrapper::new(storage),
            read: AtomicU64::new(0),
            written: AtomicU64::new(0),
        }
    }
    /// The platform refuses to write more into one database.
    pub const LIMIT: u64 = 10_000_000_000;

    /// The bytes of the database, which the platform limits.
    pub fn size(&self) -> u64 {
        self.sql.database_size() as u64
    }
    /// All rows since the store was opened.
    pub fn rows(&self) -> Rows {
        Rows {
            read: self.read.load(Relaxed),
            written: self.written.load(Relaxed),
        }
    }
}

fn failed(e: JsValue) -> StoreError {
    let text = match e.dyn_ref::<js_sys::Error>() {
        Some(e) => String::from(e.message()),
        None => format!("{e:?}"),
    };
    StoreError::Backend(text)
}
/// Numbers of JavaScript are exact up to this one.
const EXACT: i64 = js_sys::Number::MAX_SAFE_INTEGER as i64;

impl Sql for ObjectDatabase {
    fn run(&self, text: &str, params: &[Param<'_>]) -> Result<Vec<Vec<Cell>>> {
        let params = params.iter().map(|param| match param {
            // SQLite turns the text into the exact number when it compares it
            // with a column of numbers. Only the end of a range is so high.
            Param::Int(n) if n.abs() > EXACT => n.to_string().into(),
            Param::Int(n) => JsValue::from_f64(*n as f64),
            Param::Text(text) => JsValue::from_str(text),
            Param::Null => JsValue::NULL,
        });
        let cursor = self.sql.exec(text, &params.collect()).map_err(failed)?;
        // This reads all rows and so ends the cursor.
        let rows = cursor.raw().and_then(|rows| collect(&rows));
        let rows = rows.map_err(failed)?;
        self.read.fetch_add(cursor.rows_read() as u64, Relaxed);
        self.written
            .fetch_add(cursor.rows_written() as u64, Relaxed);
        rows.iter()
            .map(|row| Array::from(&row).iter().map(cell).collect())
            .collect()
    }
    fn transaction(&self, work: &mut dyn FnMut() -> Result<()>) -> Result<()> {
        let mut result = Ok(());
        // An exception makes the platform undo the statements.
        let done = self.storage.transaction_sync(&mut || {
            result = work();
            match result {
                Ok(()) => Ok(()),
                Err(_) => Err(JsValue::NULL),
            }
        });
        result?;
        done.map_err(failed)
    }
    fn space(&self) -> Option<Space> {
        Some(Space {
            used: self.size(),
            limit: Self::LIMIT,
        })
    }
    fn now_ms(&self) -> u64 {
        js_sys::Date::now() as u64
    }
}

fn cell(value: JsValue) -> Result<Cell> {
    if value.is_null() {
        return Ok(Cell::Null);
    }
    if let Some(text) = value.as_string() {
        return Ok(Cell::Text(text));
    }
    match value.as_f64() {
        Some(n) if n.fract() == 0.0 && n.abs() <= EXACT as f64 => Ok(Cell::Int(n as i64)),
        _ => Err(StoreError::Backend(format!(
            "unexpected value in the database: {value:?}"
        ))),
    }
}
