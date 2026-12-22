//! Single-writer storage with a durable journal and a memory mirror. The durable
//! journal publishes incremental writes before the Rust read model. A lost
//! acknowledgement forces reopen, preventing reads of uncertain local state.
use crate::{
    Commit, Entry, Event, MemoryStore, Prepared, Receipt, Record, Result, Snapshot, Store,
    StoreError, StoredRecord, Stream,
};
use async_trait::async_trait;
use futures::lock::Mutex;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
pub const VERSION: u32 = 1;

/// Preserve signed data as UTF-8. A JS round-trip must never reformat nested
/// numbers or conflate a missing metadata value with a live JSON null.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct Delta {
    pub head: String,
    pub records: Vec<(String, String, String)>,
    pub events: Vec<(String, String, String)>,
    pub purged: Vec<String>,
    pub valid_until: Option<String>,
}
fn backend(e: impl std::fmt::Display) -> StoreError {
    StoreError::Backend(e.to_string())
}
impl Delta {
    fn encode(
        head: u64,
        records: impl Iterator<Item = StoredRecord>,
        events: impl Iterator<Item = Event>,
        purged: Vec<String>,
    ) -> Result<Self> {
        Ok(Self {
            head: head.to_string(),
            records: records
                .map(|r| {
                    let body = serde_json::to_string(&r).map_err(backend)?;
                    Ok((r.namespace, r.key, body))
                })
                .collect::<Result<_>>()?,
            events: events
                .map(|e| {
                    let body = serde_json::to_string(&e).map_err(backend)?;
                    Ok((e.ordinal.to_string(), e.stream.document_id, body))
                })
                .collect::<Result<_>>()?,
            purged,
            valid_until: None,
        })
    }
    pub fn from_snapshot(snapshot: Snapshot) -> Result<Self> {
        snapshot.validate()?;
        Self::encode(
            snapshot.head,
            snapshot.records.into_iter(),
            snapshot.events.into_iter(),
            snapshot.purged,
        )
    }
    fn from_decision(prepared: &Prepared) -> Result<Self> {
        let mut batch = Self::encode(
            prepared.receipt().head,
            prepared.records(),
            prepared.events(),
            prepared.purged().to_vec(),
        )?;
        batch.valid_until = prepared.valid_until().map(|t| t.to_string());
        Ok(batch)
    }
    pub fn decode(self) -> Result<Snapshot> {
        let snapshot = Snapshot {
            version: crate::SNAPSHOT_VERSION,
            head: self.head.parse().map_err(backend)?,
            records: self
                .records
                .into_iter()
                .map(|(ns, k, body)| {
                    let row: StoredRecord = serde_json::from_str(&body).map_err(backend)?;
                    if row.namespace != ns || row.key != k {
                        return Err(backend("metadata identity mismatch"));
                    }
                    Ok(row)
                })
                .collect::<Result<_>>()?,
            events: self
                .events
                .into_iter()
                .map(|(ordinal, doc, body)| {
                    let event: Event = serde_json::from_str(&body).map_err(backend)?;
                    if event.ordinal.to_string() != ordinal || event.stream.document_id != doc {
                        return Err(backend("event identity mismatch"));
                    }
                    Ok(event)
                })
                .collect::<Result<_>>()?,
            purged: self.purged,
        };
        snapshot.validate()?;
        Ok(snapshot)
    }
}
#[derive(Serialize, Deserialize)]
pub struct Loaded {
    pub version: u32,
    pub position: String,
    pub data: Delta,
}
#[async_trait]
pub trait Journal: Send + Sync + 'static {
    async fn close(&self) -> Result<()> {
        Ok(())
    }
    async fn load(&self) -> Result<Loaded>;
    /// Compare and advance the generation, fence and write all rows in a
    /// single transaction. Return the new position only after commit.
    async fn persist(&self, expected: &str, changes: Delta) -> Result<String>;
}
struct Inner {
    mirror: MemoryStore,
    position: String,
    healthy: bool,
}
pub struct JournalStore {
    journal: Arc<dyn Journal>,
    inner: Mutex<Inner>,
}
impl JournalStore {
    pub async fn open(journal: Arc<dyn Journal>) -> Result<Self> {
        let Loaded {
            position,
            version,
            data,
        } = journal.load().await?;
        if version != VERSION {
            return Err(StoreError::Schema(version.into()));
        }
        let mirror = MemoryStore::resume(data.decode()?)?;
        Ok(Self {
            journal,
            inner: Mutex::new(Inner {
                mirror,
                position,
                healthy: true,
            }),
        })
    }
    async fn acquire(&self) -> Result<futures::lock::MutexGuard<'_, Inner>> {
        let inner = self.inner.lock().await;
        if !inner.healthy {
            return Err(backend("storage outcome unknown; reopen the store"));
        }
        Ok(inner)
    }
    pub async fn healthy(&self) -> bool {
        self.inner.lock().await.healthy
    }
}
#[async_trait]
impl Store for JournalStore {
    async fn close(&self) -> Result<()> {
        let mut inner = self.inner.lock().await;
        inner.healthy = false;
        self.journal.close().await
    }
    async fn get(&self, namespace: &str, key: &str) -> Result<Record> {
        self.acquire().await?.mirror.get(namespace, key).await
    }
    async fn lookup(&self, ns: &str, keys: &[&str]) -> Result<Vec<Entry>> {
        self.acquire().await?.mirror.lookup(ns, keys).await
    }
    async fn scan(
        &self,
        namespace: &str,
        prefix: &str,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<Entry>> {
        self.acquire()
            .await?
            .mirror
            .scan(namespace, prefix, after, limit)
            .await
    }
    async fn stream(&self, s: &Stream, from: u64, limit: u32) -> Result<Vec<Event>> {
        self.acquire().await?.mirror.stream(s, from, limit).await
    }
    async fn has_operations(&self, id: &str, branch: &str, ids: &[String]) -> Result<bool> {
        self.acquire()
            .await?
            .mirror
            .has_operations(id, branch, ids)
            .await
    }
    async fn document(&self, id: &str, branch: &str, after: u64, limit: u32) -> Result<Vec<Event>> {
        self.acquire()
            .await?
            .mirror
            .document(id, branch, after, limit)
            .await
    }
    async fn feed(&self, after: u64, limit: u32) -> Result<Vec<Event>> {
        self.acquire().await?.mirror.feed(after, limit).await
    }
    async fn collection(
        &self,
        ids: &[&str],
        branch: &str,
        after: u64,
        through: u64,
        limit: u32,
    ) -> Result<Vec<Event>> {
        self.acquire()
            .await?
            .mirror
            .collection(ids, branch, after, through, limit)
            .await
    }
    async fn events_at(&self, ordinals: &[u64]) -> Result<Vec<Event>> {
        self.acquire().await?.mirror.events_at(ordinals).await
    }
    async fn head(&self) -> Result<u64> {
        self.acquire().await?.mirror.head().await
    }
    async fn now_ms(&self) -> Result<u64> {
        self.acquire().await?.mirror.now_ms().await
    }
    async fn is_purged(&self, id: &str) -> Result<bool> {
        self.acquire().await?.mirror.is_purged(id).await
    }
    async fn commit(&self, batch: Commit) -> Result<Receipt> {
        let mut inner = self.acquire().await?;
        let prepared = inner.mirror.prepare(batch)?;
        let delta = Delta::from_decision(&prepared)?;
        inner.healthy = false;
        inner.position = self.journal.persist(&inner.position, delta).await?;
        let receipt = prepared.publish()?;
        inner.healthy = true;
        Ok(receipt)
    }
    async fn export(&self) -> Result<Snapshot> {
        self.acquire().await?.mirror.export().await
    }
    async fn restore(&self, snapshot: Snapshot) -> Result<()> {
        let mut inner = self.acquire().await?;
        let present = inner.mirror.export().await?;
        if present.head != 0 || !present.records.is_empty() || !present.purged.is_empty() {
            return Err(StoreError::Conflict(
                "restore requires an empty store".into(),
            ));
        }
        let candidate = MemoryStore::default();
        candidate.restore(snapshot).await?;
        let delta = Delta::from_snapshot(candidate.export().await?)?;
        inner.healthy = false;
        inner.position = self.journal.persist(&inner.position, delta).await?;
        inner.mirror = candidate;
        inner.healthy = true;
        Ok(())
    }
}
