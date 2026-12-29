//! Per-document materialized views. Each entry is replaced as a unit using
//! the current committed document, including after edits to earlier history.

use crate::{Commit, Delivery, Processor, Result, Value};
use anyhow::ensure;
use ph_rt::async_trait;
use ph_sdk::{Document, DocumentKey, Reactor};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::sync::Arc;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectionRecord {
    pub key: DocumentKey,
    /// Compare before exposing derived rows to a caller. Permissions may
    /// have changed since the processor last ran.
    pub revisions: std::collections::BTreeMap<String, u32>,
    pub data: Value,
}

type Map = dyn Fn(&Document) -> Result<Option<Value>> + Send + Sync;
#[derive(Clone)]
pub struct Projection {
    reactor: Reactor,
    name: String,
    revision: String,
    table: String,
    map: Arc<Map>,
}

fn digest(s: &str) -> String {
    hex::encode(Sha256::digest(s.as_bytes()))
}
fn prefix(id: &str) -> String {
    format!("{}/", digest(id))
}
fn slot(key: &DocumentKey) -> String {
    prefix(&key.document_id) + &digest(&key.branch)
}

impl Projection {
    pub fn new(
        reactor: Reactor,
        name: impl Into<String>,
        revision: impl Into<String>,
        map: impl Fn(&Document) -> Result<Option<Value>> + Send + Sync + 'static,
    ) -> Self {
        let name = name.into();
        Self {
            reactor,
            table: format!("projection.{}", digest(&name)),
            name,
            revision: revision.into(),
            map: Arc::new(map),
        }
    }
    pub fn reactor(&self) -> &Reactor {
        &self.reactor
    }
    pub async fn get(&self, key: &DocumentKey) -> Result<Option<ProjectionRecord>> {
        if self.reactor.store().is_purged(&key.document_id).await? {
            return Ok(None);
        }
        self.reactor
            .store()
            .get(&self.table, &slot(key))
            .await?
            .value
            .map(serde_json::from_value)
            .transpose()
            .map_err(Into::into)
    }
    /// Host-side scan, ordered by opaque cursor. Use an authorized view
    /// before returning any data outside the host.
    pub async fn page(
        &self,
        after: Option<&str>,
        limit: u32,
    ) -> Result<(Vec<ProjectionRecord>, Option<String>)> {
        let page = self
            .reactor
            .store()
            .scan(&self.table, "", after, limit)
            .await?;
        let next = if page.len() == limit as usize {
            page.last().map(|v| v.key.clone())
        } else {
            None
        };
        let mut rows = Vec::with_capacity(page.len());
        for row in page {
            let value: ProjectionRecord = serde_json::from_value(row.value)?;
            ensure!(row.key == slot(&value.key), "projection key mismatch");
            if !self
                .reactor
                .store()
                .is_purged(&value.key.document_id)
                .await?
            {
                rows.push(value)
            }
        }
        Ok((rows, next))
    }
    async fn delete_prefix(&self, batch: &mut Commit, prefix: &str) -> Result<()> {
        let mut after = None;
        loop {
            let entries = self
                .reactor
                .store()
                .scan(&self.table, prefix, after.as_deref(), 256)
                .await?;
            let last = entries.len() < 256;
            for entry in entries {
                batch.delete(&self.table, &entry.key);
                after = Some(entry.key);
            }
            if last {
                break;
            }
        }
        Ok(())
    }
}
#[async_trait]
impl Processor for Projection {
    fn name(&self) -> &str {
        &self.name
    }
    fn revision(&self) -> &str {
        &self.revision
    }
    async fn clear(&self, batch: &mut Commit) -> Result<()> {
        self.delete_prefix(batch, "").await
    }
    /// An entry has the document of its time, and with it all events before.
    /// The last event writes the entry in any case. So a replay corrects it, and
    /// so does an event that follows a new decision about earlier operations.
    async fn has(&self, delivery: &Delivery) -> Result<bool> {
        let Some(event) = &delivery.event else {
            return Ok(false);
        };
        let slot = slot(&delivery.key);
        let entry = self.reactor.store().get(&self.table, &slot).await?.value;
        let next = entry.and_then(|entry| entry["revisions"][&event.stream.scope].as_u64());
        Ok(next.is_some_and(|next| event.index < next) && self.reactor.has_later(event).await?)
    }
    async fn process(&self, delivery: &Delivery, _: &mut Value, batch: &mut Commit) -> Result<()> {
        let key = &delivery.key;
        let Some(event) = &delivery.event else {
            return self.delete_prefix(batch, &prefix(&key.document_id)).await;
        };
        let slot = slot(key);
        let doc = self.reactor.projection_input(event, batch).await?;
        if let Some(doc) = doc
            && let Some(data) = (self.map)(&doc)?
        {
            let entry = ProjectionRecord {
                key: key.clone(),
                revisions: doc.revisions,
                data,
            };
            batch.put(&self.table, slot, serde_json::to_value(entry)?);
        } else if self
            .reactor
            .store()
            .get(&self.table, &slot)
            .await?
            .value
            .is_some()
        {
            batch.delete(&self.table, slot);
        }
        Ok(())
    }
}
