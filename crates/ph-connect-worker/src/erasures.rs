//! The attached files of erased documents. The browser keeps the bytes outside
//! of the journal, so an erasure first notes which files the document named.
//! The worker then deletes those that nobody else uses, or the next worker does
//! it if this one ends before.
use super::*;
use ph_attachment_core::{Files, named_by, scan_all};
use ph_reactor::Erasure;
use ph_store::{Commit, Store};
use std::sync::Arc;

const ERASED: &str = "browser.erased-files";

pub(crate) struct Watcher(pub Arc<dyn Store>);
#[async_trait::async_trait]
impl Erasure for Watcher {
    async fn erase(&self, id: &str, branches: &[String], batch: &mut Commit) -> Result<()> {
        for hash in named_by(self.0.as_ref(), id, branches).await? {
            batch.put(ERASED, hash, json!({}));
        }
        Ok(())
    }
    fn erased(&self) {}
}

/// The files of erased documents.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct ErasedFiles {
    /// Nobody uses these.
    pub unused: Vec<String>,
    /// An operation that waits names another one, so ask again later.
    pub waits: bool,
}

impl Service {
    /// Read the next operations of the log, if [`Service::erased_files`] needs
    /// them. Returns whether there can be more. The first search reads the whole
    /// log, and others can store a file between two pages.
    pub async fn index_files(&self) -> Result<bool> {
        let reactor = self.client.reactor();
        let notes = reactor.store().scan(ERASED, "", None, 1).await?;
        if notes.is_empty() {
            return Ok(false);
        }
        Files::new(reactor.clone()).advance(256).await
    }
    /// Delete the unused ones, and then call [`Service::forget_erased`]. Nobody
    /// may store a file between the two.
    pub async fn erased_files(&self) -> Result<ErasedFiles> {
        let reactor = self.client.reactor();
        let store = reactor.store().as_ref();
        let mut notes = vec![];
        scan_all(store, ERASED, |note| notes.push(note)).await?;
        if notes.is_empty() {
            return Ok(ErasedFiles::default());
        }
        let files = Files::new(reactor.clone());
        // An operation goes from the first of these to the second.
        let waiting = files.waiting().await?;
        while files.advance(256).await? {}
        let erased = files.erased().await?;
        let (mut found, mut batch) = (ErasedFiles::default(), Commit::default());
        for note in notes {
            if waiting.contains(&note.key) {
                found.waits = true;
            } else if files.is_used(&note.key, &erased).await? {
                batch
                    .guard(ERASED, &note.key, note.revision)
                    .delete(ERASED, note.key);
            } else {
                found.unused.push(note.key);
            }
        }
        if !batch.changes.is_empty() {
            match store.commit(batch).await {
                Err(error) if error.is_conflict() => found.waits = true,
                result => drop(result?),
            }
        }
        Ok(found)
    }
    /// The bytes of these files are gone, or somebody attaches them again.
    pub async fn forget_erased(&self, hashes: &[String]) -> Result<()> {
        let store = self.client.reactor().store();
        let names: Vec<_> = hashes.iter().map(String::as_str).collect();
        let mut batch = Commit::default();
        for note in store.lookup(ERASED, &names).await? {
            batch.delete(ERASED, note.key);
        }
        if !batch.changes.is_empty() {
            store.commit(batch).await?;
        }
        Ok(())
    }
}
