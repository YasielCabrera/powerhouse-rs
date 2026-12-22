//! Remove stored records that nothing needs any more. The operation log and
//! the results of the documents stay the same. Every commit leaves a complete
//! store, so the work can stop at any point and start again later.
use crate::{DocumentKey, HEAD, MAX_TRIES, Reactor, execution::Head, over_limit};
use anyhow::Result;
use ph_store::Commit;
use serde::Serialize;
use serde_json::json;

/// What `Reactor::compact` changed. All zero means that nothing was left to do.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Compaction {
    /// Documents whose record of an earlier version was made smaller.
    pub documents: usize,
    pub keyframes_rewritten: usize,
    /// Keyframes of an earlier version that no read could use.
    pub keyframes_removed: usize,
}

impl Reactor {
    /// Convert the records of earlier versions.
    pub async fn compact(&self, stop: impl Fn() -> bool) -> Result<Compaction> {
        let mut total = Compaction::default();
        let mut after = None;
        loop {
            let page = self.store().scan(HEAD, "", after.as_deref(), 64).await?;
            if page.is_empty() {
                break;
            }
            after = page.last().map(|row| row.key.clone());
            for row in page {
                if stop() {
                    return Ok(total);
                }
                let head: Head = serde_json::from_value(row.value)?;
                let key = head.document.key();
                if !head.bindings.is_empty() {
                    total.documents += usize::from(self.shrink_head(&key).await?);
                }
                let frames = self.rewrite_keyframes(&key, &stop).await?;
                total.keyframes_rewritten += frames.rewritten;
                total.keyframes_removed += frames.removed;
            }
        }
        Ok(total)
    }

    async fn shrink_head(&self, key: &DocumentKey) -> Result<bool> {
        for _ in 0..MAX_TRIES {
            let (revision, head) = self.head(key).await?;
            let Some(mut head) = head.filter(|head| !head.bindings.is_empty()) else {
                return Ok(false);
            };
            let slot = key.storage_key();
            let mut batch = Commit::default();
            self.move_accounts(&head, &mut batch).await?;
            head.bindings.clear();
            batch
                .guard(HEAD, &slot, revision)
                .put(HEAD, &slot, json!(head));
            match self.commit_heads(batch).await {
                Err(e) if e.is_conflict() => continue,
                result => result?,
            };
            return Ok(true);
        }
        Err(over_limit())
    }
}
