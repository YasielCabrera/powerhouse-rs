//! The permissions of documents that move to another object of this server.
use super::{Host, stored::DOCUMENTS, stored::parse};
use anyhow::Result;
use ph_store::Commit;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

/// The rows of one step.
const STEP: usize = 256;

impl Host {
    /// Whether every one of these documents has its owner already.
    pub fn have_owners(&self, ids: &BTreeSet<String>) -> bool {
        ids.iter().all(|id| self.permissions.ready(id))
    }
    /// The stored permissions of these documents.
    pub async fn permissions_to_move(
        &self,
        ids: &BTreeSet<String>,
    ) -> Result<BTreeMap<String, Value>> {
        let ids: Vec<_> = ids.iter().map(String::as_str).collect();
        let mut found = BTreeMap::new();
        for ids in ids.chunks(STEP) {
            let rows = self.reactor.store().lookup(DOCUMENTS, ids).await?;
            found.extend(rows.into_iter().map(|row| (row.key, row.value)));
        }
        Ok(found)
    }
    /// Store the permissions of documents that nobody sees here, or remove
    /// them. Only the move of a drive may do this, because nobody is asked.
    pub async fn set_moved_permissions(&self, rows: BTreeMap<String, Option<Value>>) -> Result<()> {
        let _lock = self.policy_lock.lock().await;
        let rows: Vec<_> = rows.into_iter().collect();
        for rows in rows.chunks(STEP) {
            let mut batch = Commit::default();
            let mut parsed = vec![];
            for (id, row) in rows {
                parsed.push((id, row.clone().map(|row| parse(id, row)).transpose()?));
                match row {
                    Some(row) => batch.put(DOCUMENTS, id, row.clone()),
                    None => batch.delete(DOCUMENTS, id),
                };
            }
            self.reactor.store().commit(batch).await?;
            for (id, row) in parsed {
                self.permissions.set(id, row)?;
            }
        }
        Ok(())
    }
}
