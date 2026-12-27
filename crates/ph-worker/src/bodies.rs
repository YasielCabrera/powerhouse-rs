//! Large request bodies, which the memory of the object cannot hold.
//!
//! Their parts are in a table of its own, and not in the store. So nothing that
//! copies or exports the store takes them along.
use crate::alarm::Armed;
use anyhow::{Context, Result};
use ph_api::{Bodies, StoredBody};
use ph_store::embedded::{Cell, EmbeddedStore, Param, Sql};
use std::sync::{
    Arc,
    atomic::{AtomicI64, Ordering},
};

pub struct Table {
    store: Arc<EmbeddedStore<Armed>>,
    /// How many bodies there were since the start.
    count: AtomicI64,
}
impl Table {
    /// Also removes the parts of all bodies, because no request lives longer
    /// than the program that received it.
    pub fn open(store: Arc<EmbeddedStore<Armed>>) -> Result<Self> {
        store.sql().run(
            "CREATE TABLE IF NOT EXISTS ph_worker_bodies(
               body INTEGER NOT NULL, part INTEGER NOT NULL, text TEXT NOT NULL,
               PRIMARY KEY(body, part)) WITHOUT ROWID;
             DELETE FROM ph_worker_bodies",
            &[],
        )?;
        let count = AtomicI64::new(0);
        Ok(Self { store, count })
    }
}
impl Bodies for Table {
    fn open(&self) -> Result<Box<dyn StoredBody>> {
        Ok(Box::new(Body {
            store: self.store.clone(),
            number: self.count.fetch_add(1, Ordering::Relaxed),
            parts: 0,
        }))
    }
}
struct Body {
    store: Arc<EmbeddedStore<Armed>>,
    number: i64,
    parts: i64,
}
impl StoredBody for Body {
    fn append(&mut self, part: &str) -> Result<()> {
        self.store.sql().run(
            "INSERT INTO ph_worker_bodies(body, part, text) VALUES ($1, $2, $3)",
            &[
                Param::Int(self.number),
                Param::Int(self.parts),
                Param::Text(part.into()),
            ],
        )?;
        self.parts += 1;
        Ok(())
    }
    fn read(&self, part: usize) -> Result<String> {
        let rows = self.store.sql().run(
            "SELECT text FROM ph_worker_bodies WHERE body = $1 AND part = $2",
            &[Param::Int(self.number), Param::Int(i64::try_from(part)?)],
        )?;
        match rows.into_iter().next().and_then(|mut row| row.pop()) {
            Some(Cell::Text(text)) => Some(text),
            _ => None,
        }
        .context("the table has no such part")
    }
}
impl Drop for Body {
    fn drop(&mut self) {
        let removed = self.store.sql().run(
            "DELETE FROM ph_worker_bodies WHERE body = $1",
            &[Param::Int(self.number)],
        );
        if let Err(error) = removed {
            tracing::warn!("the parts of a request body stay until the next start: {error}");
        }
    }
}
