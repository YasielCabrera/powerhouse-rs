//! A store whose clock a test can move, so that no test waits.
use ph_store::{
    Commit, Entry, Event, Keys, MemoryStore, Receipt, Record, Result, Store, Stream, Visitor,
};
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};

#[derive(Default)]
pub struct Clock {
    inner: MemoryStore,
    ahead: AtomicU64,
}
impl Clock {
    pub fn pass_minutes(&self, minutes: u64) {
        self.ahead.fetch_add(minutes * 60 * 1000, SeqCst);
    }
}
#[async_trait::async_trait]
impl Store for Clock {
    async fn get(&self, namespace: &str, key: &str) -> Result<Record> {
        self.inner.get(namespace, key).await
    }
    async fn scan(
        &self,
        namespace: &str,
        prefix: &str,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<Entry>> {
        self.inner.scan(namespace, prefix, after, limit).await
    }
    async fn visit(&self, ranges: &[Keys<'_>], each: Visitor<'_>) -> Result<()> {
        self.inner.visit(ranges, each).await
    }
    async fn stream(&self, stream: &Stream, from: u64, limit: u32) -> Result<Vec<Event>> {
        self.inner.stream(stream, from, limit).await
    }
    async fn document(&self, id: &str, branch: &str, after: u64, limit: u32) -> Result<Vec<Event>> {
        self.inner.document(id, branch, after, limit).await
    }
    async fn feed(&self, after: u64, limit: u32) -> Result<Vec<Event>> {
        self.inner.feed(after, limit).await
    }
    async fn head(&self) -> Result<u64> {
        self.inner.head().await
    }
    async fn is_purged(&self, document_id: &str) -> Result<bool> {
        self.inner.is_purged(document_id).await
    }
    async fn commit(&self, batch: Commit) -> Result<Receipt> {
        self.inner.commit(batch).await
    }
    async fn now_ms(&self) -> Result<u64> {
        Ok(self.inner.now_ms().await? + self.ahead.load(SeqCst))
    }
}
