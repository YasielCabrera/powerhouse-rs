//! The permissions of the documents that somebody used last. A host with little
//! memory has these instead of all of them, and reads the others from the store
//! when a decision needs them. This only works under the conditions of
//! [`Reactor::access_cache`].
use super::{
    caller::unavailable,
    stored::{DOCUMENTS, invalid, is_key},
};
use anyhow::{Context, Result};
use ph_identity::{Authorization, DocumentPermissions};
use ph_reactor::{LastUsed, Reactor};
use ph_store::{AtOnce, Store};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, MutexGuard},
};

/// The permissions of one document. `None` for a document without any.
type Row = Option<DocumentPermissions>;

struct State {
    kept: LastUsed<Row>,
    /// What the rows were that a commit changes now. They count until all of
    /// its changes count, so no decision sees only a part of them.
    changing: BTreeMap<String, Row>,
}
pub(super) struct Rows {
    store: Arc<dyn Store>,
    state: Mutex<State>,
}
impl Rows {
    pub fn new(reactor: &Reactor) -> Option<Self> {
        let limit = reactor.access_cache()?;
        Some(Self {
            store: reactor.store().clone(),
            state: Mutex::new(State {
                kept: LastUsed::new(limit),
                changing: BTreeMap::new(),
            }),
        })
    }
    fn state(&self) -> Result<MutexGuard<'_, State>> {
        self.state.lock().map_err(unavailable)
    }
    fn now(&self) -> Result<&dyn AtOnce> {
        let store = self.store.at_once();
        store.context("the store does not answer at once")
    }
    /// The rules with the permissions of these documents. Before the host reads
    /// the store for the first time, `rules` can also have permissions.
    pub fn with(&self, rules: &Authorization, ids: &BTreeSet<&str>) -> Result<Authorization> {
        let mut found = rules.rules();
        // Nobody changes a row between the read and the insertion, because a
        // change comes here before and after its commit.
        let mut state = self.state()?;
        let State { kept, changing } = &mut *state;
        let mut missing = vec![];
        for id in ids {
            if let Some(row) = rules.permissions(id) {
                found.set_permissions(id, Some(row.clone()));
                continue;
            }
            if let Some(row) = changing.get(*id) {
                found.set_permissions(id, row.clone());
                continue;
            }
            match kept.get(id) {
                Some(row) => found.set_permissions(id, row.clone()),
                None if is_key(id) => missing.push(*id),
                None => {}
            }
        }
        for ids in missing.chunks(64) {
            let mut rows = self.now()?.lookup_now(DOCUMENTS, ids)?.into_iter();
            let mut next = rows.next();
            for id in ids {
                let row = next.take_if(|row| row.key == *id);
                if row.is_some() {
                    next = rows.next();
                }
                let row = row.map(|row| serde_json::from_value(row.value)).transpose();
                let row: Row = row.with_context(|| invalid(id))?;
                kept.insert(id, row.clone(), size(row.as_ref()));
                found.set_permissions(id, row);
            }
        }
        Ok(found)
    }
    /// A commit is about to change the rows that were like this. Call `set` or
    /// `clear` after it.
    pub fn begin(&self, rows: BTreeMap<String, Row>) -> Result<()> {
        self.state()?.changing = rows;
        Ok(())
    }
    /// The change of this row alone is in the store.
    pub fn set(&self, id: &str, row: Row) -> Result<()> {
        let size = size(row.as_ref());
        let mut state = self.state()?;
        state.changing.clear();
        state.kept.insert(id, row, size);
        Ok(())
    }
    /// Any row can be different in the store.
    pub fn clear(&self) -> Result<()> {
        let mut state = self.state()?;
        state.changing.clear();
        state.kept.clear();
        Ok(())
    }
    /// Give `each` the stored permissions of all documents, one page at a time.
    /// It stops when `each` returns false.
    pub fn visit(&self, mut each: impl FnMut(&str, DocumentPermissions) -> bool) -> Result<()> {
        const PAGE: u32 = 512;
        let mut after = None;
        loop {
            let page = self
                .now()?
                .scan_now(DOCUMENTS, "", after.as_deref(), PAGE)?;
            let done = page.len() < PAGE as usize;
            after = page.last().map(|row| row.key.clone());
            for row in page {
                let permissions = serde_json::from_value(row.value);
                let permissions = permissions.with_context(|| invalid(&row.key))?;
                if !each(&row.key, permissions) {
                    return Ok(());
                }
            }
            if done {
                return Ok(());
            }
        }
    }
}

/// A document counts once, and each of its grants too.
fn size(row: Option<&DocumentPermissions>) -> usize {
    let Some(row) = row else {
        return 1;
    };
    let operations = row.operations.values().map(BTreeSet::len);
    1 + row.grants.len() + row.parents.len() + operations.sum::<usize>()
}
