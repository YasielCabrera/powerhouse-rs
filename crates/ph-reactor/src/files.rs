//! The records about the files that documents name. `ph-attachment-core` writes
//! them. This crate only removes them together with a document.
use crate::Reactor;
use anyhow::Result;
use ph_store::Commit;

/// `<document>/<hash>` with the operations that name the file, and
/// `<document>/` with how far somebody read that document.
pub const BY_DOCUMENT: &str = "attachments.references";
/// `<hash>/<document>` for each record above, to find the documents of a file.
pub const BY_FILE: &str = "attachments.names";
/// How far the records have the log.
pub const POSITION: &str = "attachments.names.position";
/// The key of `POSITION` for the reader of the whole log.
pub const FEED: &str = "feed";
/// Whoever adds to the records guards this key of `POSITION`, and whoever does
/// not follow the log changes it.
pub const TURN: &str = "turn";

const PAGE: u32 = 512;

pub fn by_document(id: &str, hash: &str) -> String {
    format!("{id}/{hash}")
}
pub fn by_file(hash: &str, id: &str) -> String {
    format!("{hash}/{id}")
}

impl Reactor {
    /// Remove the records of a document.
    pub(crate) async fn forget_files(&self, id: &str, batch: &mut Commit) -> Result<()> {
        let prefix = by_document(id, "");
        let mut after = None::<String>;
        loop {
            let store = self.store();
            let page = store.scan(BY_DOCUMENT, &prefix, after.as_deref(), PAGE);
            let page = page.await?;
            after = page.last().map(|row| row.key.clone());
            let is_last = page.len() < PAGE as usize;
            for row in page {
                // The ID of another document can begin with the one of this.
                let hash = &row.key[prefix.len()..];
                if hash.contains('/') {
                    continue;
                }
                if !hash.is_empty() {
                    batch.delete(BY_FILE, by_file(hash, id));
                }
                batch.delete(BY_DOCUMENT, row.key);
            }
            if is_last {
                return Ok(());
            }
        }
    }
}
