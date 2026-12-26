//! What stays of a connection while the object sleeps.
//!
//! The platform keeps 16 KB with each socket, and this costs no row of the
//! database. What does not fit goes into a table of its own, and not into the
//! store. So nothing that copies or exports the store takes it along. Both have
//! the claims of the client and some of its headers, but never its token.
use anyhow::{Context, Result, anyhow};
use js_sys::Uint8Array;
use ph_store::embedded::{Cell, EmbeddedStore, Param, Sql};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, sync::Arc};
use wasm_bindgen::prelude::*;

use crate::alarm::Armed;

/// The platform takes 16 KB with what it adds itself.
const ROOM: usize = 16 * 1024 - 64;
/// For all parts of one connection. The memory of the object has them too.
pub const MOST: usize = 1024 * 1024;
/// The form of the values. An unknown one ends the connection, and its client
/// connects again.
const VERSION: u32 = 1;
/// The key of the part about the client. The others are the operations.
pub const CLIENT: i64 = -1;

#[wasm_bindgen]
extern "C" {
    /// The end of a WebSocket that the platform holds while the object sleeps.
    #[derive(Clone)]
    pub type Socket;
    #[wasm_bindgen(method, catch)]
    pub fn send(this: &Socket, text: &str) -> Result<(), JsValue>;
    #[wasm_bindgen(method, catch)]
    pub fn close(this: &Socket, code: u16, reason: &str) -> Result<(), JsValue>;
    /// The bytes that did not leave yet. Older versions of the platform do not
    /// tell it.
    #[wasm_bindgen(method, getter, js_name = bufferedAmount)]
    pub fn buffered(this: &Socket) -> Option<f64>;
    #[wasm_bindgen(method, catch, js_name = serializeAttachment)]
    fn attach(this: &Socket, value: &Uint8Array) -> Result<(), JsValue>;
    #[wasm_bindgen(method, catch, js_name = deserializeAttachment)]
    fn attached(this: &Socket) -> Result<JsValue, JsValue>;
}

/// The table for the parts that are too large.
pub struct Table(Arc<EmbeddedStore<Armed>>);
impl Table {
    /// Also removes the parts of sockets that are not open any more, because a
    /// program that ends without a word leaves them.
    pub fn open(store: Arc<EmbeddedStore<Armed>>, sockets: &[&str]) -> Result<Self> {
        let table = Self(store);
        table.run(
            "CREATE TABLE IF NOT EXISTS ph_worker_sockets(
               socket TEXT NOT NULL, part INTEGER NOT NULL, text TEXT NOT NULL,
               PRIMARY KEY(socket, part)) WITHOUT ROWID",
            &[],
        )?;
        let open = serde_json::to_string(sockets)?;
        table.run(
            "DELETE FROM ph_worker_sockets
             WHERE socket NOT IN (SELECT value FROM json_each($1))",
            &[Param::Text(open.as_str().into())],
        )?;
        Ok(table)
    }
    fn run(&self, text: &str, params: &[Param<'_>]) -> Result<Vec<Vec<Cell>>> {
        Ok(self.0.sql().run(text, params)?)
    }
}

#[derive(Default, Serialize, Deserialize)]
struct Attached {
    version: u32,
    parts: BTreeMap<i64, String>,
    /// The table has others.
    more: bool,
}
pub struct Kept {
    pub id: String,
    pub socket: Socket,
    table: Arc<Table>,
    near: Attached,
    /// The sizes of the parts in the table.
    far: BTreeMap<i64, usize>,
}
impl Kept {
    /// Nothing yet.
    pub fn new(id: String, socket: Socket, table: Arc<Table>) -> Self {
        Self {
            id,
            socket,
            table,
            near: Attached {
                version: VERSION,
                ..Default::default()
            },
            far: BTreeMap::new(),
        }
    }
    /// The parts that an earlier run of the program kept, by their keys.
    pub fn read(&mut self) -> Result<BTreeMap<i64, String>> {
        let value = self.socket.attached().map_err(|e| anyhow!("{e:?}"))?;
        let value = value.dyn_ref::<Uint8Array>().map(Uint8Array::to_vec);
        let near: Attached = serde_json::from_slice(&value.context("nothing is kept")?)?;
        anyhow::ensure!(near.version == VERSION, "version {}", near.version);
        let mut parts = near.parts.clone();
        if near.more {
            let rows = self.table.run(
                "SELECT part, text FROM ph_worker_sockets WHERE socket = $1",
                &[Param::Text(self.id.as_str().into())],
            )?;
            for row in rows {
                if let Ok([Cell::Int(part), Cell::Text(text)]) = <[Cell; 2]>::try_from(row) {
                    self.far.insert(part, text.len());
                    parts.insert(part, text);
                }
            }
        }
        self.near = near;
        Ok(parts)
    }
    /// Keep this part. False if there is no place for it.
    pub fn put(&mut self, part: i64, text: String) -> Result<bool> {
        let near: usize = self.near.parts.values().map(String::len).sum();
        if near + self.far.values().sum::<usize>() + text.len() > MOST {
            return Ok(false);
        }
        let kept = self.place(part, text);
        if kept.is_err() {
            // The client hears that this one does not run.
            let _ = self.remove(part);
        }
        kept
    }
    fn place(&mut self, part: i64, text: String) -> Result<bool> {
        self.near.parts.insert(part, text);
        if self.attach()? {
            return Ok(true);
        }
        let text = self.near.parts.remove(&part).unwrap_or_default();
        self.table.run(
            "INSERT INTO ph_worker_sockets(socket, part, text) VALUES ($1, $2, $3)",
            &[
                Param::Text(self.id.as_str().into()),
                Param::Int(part),
                Param::Text(text.as_str().into()),
            ],
        )?;
        self.far.insert(part, text.len());
        self.attach()
    }
    pub fn remove(&mut self, part: i64) -> Result<()> {
        let near = self.near.parts.remove(&part).is_some();
        let far = self.far.remove(&part).is_some();
        if far {
            self.table.run(
                "DELETE FROM ph_worker_sockets WHERE socket = $1 AND part = $2",
                &[Param::Text(self.id.as_str().into()), Param::Int(part)],
            )?;
        }
        if near || far {
            self.attach()?;
        }
        Ok(())
    }
    /// The connection ended.
    pub fn clear(&mut self) -> Result<()> {
        if !std::mem::take(&mut self.far).is_empty() {
            self.table.run(
                "DELETE FROM ph_worker_sockets WHERE socket = $1",
                &[Param::Text(self.id.as_str().into())],
            )?;
        }
        Ok(())
    }
    /// Give the platform what it keeps. False if it is too much.
    fn attach(&mut self) -> Result<bool> {
        self.near.more = !self.far.is_empty();
        let value = serde_json::to_vec(&self.near)?;
        if value.len() > ROOM {
            return Ok(false);
        }
        let value = Uint8Array::from(&value[..]);
        self.socket.attach(&value).map_err(|e| anyhow!("{e:?}"))?;
        Ok(true)
    }
}
