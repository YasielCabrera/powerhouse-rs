//! The names of the files in a storage that gives each upload a name of its
//! own. The store knows the current file for each content, and every file that
//! has left and that somebody still has to delete.
//!
//! A store from another server does not know its files here. They have the name
//! of their content then, as in the folder of a native server.
//!
//! A database that goes back to an earlier time knows its earlier names. The
//! bytes of a removed file therefore stay for `kept_days`.
use crate::{Error, HEADER, Header, Service, Status, duty::Page, objects::copied};
use anyhow::{Context, Result};
use ph_attachment_core::names;
use ph_rt::duty::{Budget, Duty, Next};
use ph_store::Commit;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    sync::{Mutex, PoisonError},
    time::Duration,
};

/// `hash/<hash>` has the name of the current file. `name/<name>` has the hash,
/// until the bytes with this name are gone.
const PLACES: &str = "attachments.places";
/// `<hash>/<name>` for each file that has left, with the time of its deletion.
const LEAVING: &str = "attachments.leaving";
/// When somebody last compared the storage with the names.
const COMPARED: &str = "attachments.compared";
/// The deletions of one step. Each one is a request to the storage.
const DELETIONS: u32 = 32;
const DAY: i64 = 24 * 60 * 60 * 1000;
/// An upload writes its name into the store after its bytes. Nobody compares
/// the clocks of the storage and of the store.
const YOUNG: i64 = DAY;

/// The names of a storage with names of its own. A store that moves to another
/// storage does not need them.
pub const NAMES: [&str; 4] = [PLACES, LEAVING, COMPARED, crate::orders::ORDERS];

fn by_hash(hash: &str) -> String {
    format!("hash/{hash}")
}
fn by_name(name: &str) -> String {
    format!("name/{name}")
}

#[derive(Serialize, Deserialize)]
struct Leaving {
    /// In milliseconds, by the clock of the store.
    until: i64,
}

impl Service {
    /// The name of the bytes of an available file.
    pub(crate) async fn place(&self, hash: &str) -> Result<String> {
        self.find_place(hash).await?.ok_or(Error::Missing.into())
    }
    pub(crate) async fn find_place(&self, hash: &str) -> Result<Option<String>> {
        if let Some(name) = self.blobs.place(hash) {
            return Ok(Some(name));
        }
        let store = self.reactor.store();
        if let Some(name) = store.get(PLACES, &by_hash(hash)).await?.value {
            return Ok(Some(serde_json::from_value(name)?));
        }
        for name in copied(hash) {
            // Such a file is unknown until it leaves.
            if !self.is_known(&name).await? && self.blobs.exists(&name).await? {
                return Ok(Some(name));
            }
        }
        Ok(None)
    }
    /// Whether somebody can read the file here.
    pub(crate) async fn is_available(&self, hash: &str) -> Result<bool> {
        let header = self.reactor.store().get(HEADER, hash).await?.value;
        let header = header.map(serde_json::from_value::<Header>).transpose()?;
        match header.filter(|header| header.status == Status::Available) {
            Some(header) => self.is_stored(&header).await,
            None => Ok(false),
        }
    }
    /// False if the store came from another server without this file, or if the
    /// disk lost a part of it.
    pub(crate) async fn is_stored(&self, header: &Header) -> Result<bool> {
        let Some(name) = self.find_place(&header.hash).await? else {
            return Ok(false);
        };
        Ok(self.blobs.size(&name).await? == Some(header.size_bytes))
    }
    /// Whether these bytes are or were a file.
    pub(crate) async fn is_known(&self, name: &str) -> Result<bool> {
        let record = self.reactor.store().get(PLACES, &by_name(name)).await?;
        Ok(record.value.is_some())
    }
    /// The file becomes the current one of its content.
    pub(crate) async fn settle_place(
        &self,
        batch: &mut Commit,
        hash: &str,
        name: &str,
    ) -> Result<()> {
        if !self.own_names {
            return Ok(());
        }
        // A removal that has begun stops when it sees the new file.
        if let Some(old) = self.find_place(hash).await? {
            self.leave_place(batch, hash, &old, false).await?;
            self.due.at_once();
        }
        batch
            .put(PLACES, by_hash(hash), json!(name))
            .put(PLACES, by_name(name), json!(hash));
        Ok(())
    }
    /// The file is no longer the current one of its content. After the commit,
    /// call [`Self::discard`].
    pub(crate) async fn leave_place(
        &self,
        batch: &mut Commit,
        hash: &str,
        name: &str,
        at_once: bool,
    ) -> Result<()> {
        if !self.own_names {
            return Ok(());
        }
        let now = self.reactor.store().now_ms().await? as i64;
        let days = if at_once { 0 } else { self.kept_days };
        let until = now + i64::from(days) * DAY;
        if copied(hash).iter().any(|copy| copy == name) {
            batch.put(PLACES, by_name(name), json!(hash));
        }
        batch.delete(PLACES, by_hash(hash)).put(
            LEAVING,
            format!("{hash}/{name}"),
            json!(Leaving { until }),
        );
        Ok(())
    }
    /// Delete the bytes, unless they have to stay for a while.
    pub(crate) async fn discard(&self, hash: &str, name: &str, at_once: bool) -> Result<()> {
        if !self.own_names {
            return self.blobs.delete(name).await;
        }
        if at_once || self.kept_days == 0 {
            self.blobs.delete(name).await?;
            let mut batch = Commit::default();
            batch
                .delete(PLACES, by_name(name))
                .delete(LEAVING, format!("{hash}/{name}"));
            self.reactor.store().commit(batch).await?;
        }
        Ok(())
    }
    /// Delete the files whose time is over.
    pub(crate) async fn sweep_leaving(
        &self,
        now: i64,
        after: Option<String>,
        rows: u32,
    ) -> Result<Page> {
        let store = self.reactor.store();
        let rows = rows.min(DELETIONS);
        let page = store.scan(LEAVING, "", after.as_deref(), rows).await?;
        let mut result = Page::of(&page, rows);
        for row in page {
            let Leaving { until } = serde_json::from_value(row.value)?;
            if until > now {
                result.soonest = crate::duty::earlier(result.soonest, Some(until));
                continue;
            }
            let (_, name) = row.key.split_once('/').context("invalid name")?;
            self.blobs.delete(name).await?;
            let mut batch = Commit::default();
            batch
                .delete(PLACES, by_name(name))
                .delete(LEAVING, &row.key);
            store.commit(batch).await?;
        }
        Ok(result)
    }
    /// Files that left earlier are part of the erasure too.
    pub(crate) async fn hurry(&self, batch: &mut Commit, hash: &str) -> Result<()> {
        let store = self.reactor.store();
        let mut after = None::<String>;
        loop {
            let prefix = format!("{hash}/");
            let page = store.scan(LEAVING, &prefix, after.as_deref(), 64).await?;
            for row in &page {
                batch.put(LEAVING, &row.key, json!(Leaving { until: 0 }));
            }
            if page.len() < 64 {
                return Ok(());
            }
            after = page.last().map(|row| row.key.clone());
        }
    }
}

/// Files that no row of the store names. A server that ended in the middle of
/// an upload leaves such a file behind, and so does a database that went back.
pub(crate) struct Strays {
    service: Service,
    /// The end of the last page of a comparison on its way.
    place: Mutex<Option<Option<String>>>,
}
impl Strays {
    pub fn new(service: Service) -> Self {
        let place = Mutex::default();
        Self { service, place }
    }
    /// Compare one page, or a part of it after which the budget is spent.
    /// Returns where to go on, or `None` after the last page.
    async fn compare(
        &self,
        now: i64,
        after: Option<String>,
        budget: &Budget,
    ) -> Result<Option<Option<String>>> {
        let service = &self.service;
        let store = service.reactor.store();
        let listed = service.blobs.list(after.clone()).await?;
        let age = (i64::from(service.kept_days) * DAY).max(YOUNG);
        let old: Vec<_> = listed
            .files
            .into_iter()
            .filter(|(_, written)| now.saturating_sub_unsigned(*written) >= age)
            .map(|(name, _)| name)
            .collect();
        for names in old.chunks(256) {
            let known = self.known(names).await?;
            budget.rows(names.len());
            for name in names.iter().filter(|name| !known.contains(*name)) {
                service.blobs.delete(name).await?;
                tracing::info!(name, "removed a file that the server does not know");
                budget.item();
                // The page has one file less now, so the next pass gets further.
                if budget.spent() {
                    return Ok(Some(after));
                }
            }
        }
        if listed.after.is_none() {
            let mut batch = Commit::default();
            batch.put(COMPARED, "at", json!(now));
            store.commit(batch).await?;
            return Ok(None);
        }
        Ok(Some(listed.after))
    }
    async fn known(&self, names: &[String]) -> Result<BTreeSet<String>> {
        let store = self.service.reactor.store();
        let keys: Vec<_> = names.iter().map(|name| by_name(name)).collect();
        let keys: Vec<_> = keys.iter().map(String::as_str).collect();
        let current = store.lookup(PLACES, &keys).await?;
        let mut known: BTreeSet<_> = current
            .iter()
            .filter_map(|row| row.key.strip_prefix("name/"))
            .map(str::to_owned)
            .collect();
        let names: Vec<_> = names.iter().map(String::as_str).collect();
        let arriving = store.lookup(crate::orders::ORDERS, &names).await?;
        known.extend(arriving.into_iter().map(|row| row.key));
        let hashes = names.iter().filter_map(|name| {
            let hash = name.rsplit('/').next()?;
            let is_hash = hash.len() == 64 && hash.is_ascii();
            (is_hash && copied(hash).iter().any(|copy| copy == name)).then_some(hash)
        });
        let hashes: Vec<_> = hashes.collect();
        let headers = store.lookup(HEADER, &hashes).await?;
        known.extend(headers.iter().flat_map(|row| copied(&row.key)));
        Ok(known)
    }
}
#[ph_rt::async_trait]
impl Duty for Strays {
    fn name(&self) -> &str {
        "powerhouse/attachments/strays"
    }
    async fn pass(&self, budget: &Budget) -> Result<Next> {
        let lock = || self.place.lock().unwrap_or_else(PoisonError::into_inner);
        let store = self.service.reactor.store();
        let now = store.now_ms().await? as i64;
        let place = lock().take();
        let mut after = match place {
            Some(after) => after,
            None => {
                let last = store.get(COMPARED, "at").await?.value;
                let last = last.as_ref().and_then(Value::as_i64).unwrap_or(0);
                let rest = last + DAY - now;
                if rest > 0 {
                    return Ok(Next::after(Duration::from_millis(rest.unsigned_abs())));
                }
                None
            }
        };
        loop {
            let Some(rest) = self.compare(now, after, budget).await? else {
                return Ok(Next::after(Duration::from_millis(DAY.unsigned_abs())));
            };
            after = rest;
            budget.item();
            if budget.spent() {
                *lock() = Some(after);
                return Ok(Next::Now);
            }
        }
    }
}

/// Tells the service about each document that somebody erases.
pub(crate) struct Erasures(pub Service);
#[async_trait::async_trait]
impl ph_sdk::reactor::Erasure for Erasures {
    /// The operations are the only ones that know the files of the document,
    /// and they go with this commit.
    async fn erase(&self, id: &str, branches: &[String], batch: &mut Commit) -> Result<()> {
        let store = self.0.reactor.store();
        let mut hashes = BTreeSet::new();
        for branch in branches {
            let mut after = 0;
            loop {
                let page = store.document(id, branch, after, 256).await?;
                for event in &page {
                    hashes.extend(names(&event.payload));
                }
                if page.len() < 256 {
                    break;
                }
                after = page.last().map_or(after, |event| event.ordinal);
            }
        }
        for hash in &hashes {
            self.0.hurry(batch, hash).await?;
            let header = store.get(HEADER, hash).await?.value;
            let available = json!(Status::Available);
            if header.is_some_and(|header| header["status"] == available) {
                self.0.note_erased(batch, hash).await?;
            }
        }
        Ok(())
    }
    fn erased(&self) {
        self.0.due.at_once();
        self.0.erased.notify_one();
    }
}
