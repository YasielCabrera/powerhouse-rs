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

impl Service {
    /// The files of erased documents that nobody uses. Delete them, and then
    /// call [`Service::forget_erased`].
    pub async fn erased_files(&self) -> Result<Vec<String>> {
        let reactor = self.client.reactor();
        let store = reactor.store().as_ref();
        let mut notes = vec![];
        scan_all(store, ERASED, |note| notes.push(note)).await?;
        if notes.is_empty() {
            return Ok(vec![]);
        }
        let files = Files::new(reactor.clone());
        // An operation goes from the first of these to the second.
        let waiting = files.waiting().await?;
        while files.advance(256).await? {}
        let erased = files.erased().await?;
        let (mut unused, mut batch) = (vec![], Commit::default());
        for note in notes {
            if waiting.contains(&note.key) {
                // The next call decides.
                continue;
            }
            if files.is_used(&note.key, &erased).await? {
                batch
                    .guard(ERASED, &note.key, note.revision)
                    .delete(ERASED, note.key);
            } else {
                unused.push(note.key);
            }
        }
        if !batch.changes.is_empty() {
            match store.commit(batch).await {
                Err(error) if error.is_conflict() => {}
                result => drop(result?),
            }
        }
        Ok(unused)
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
