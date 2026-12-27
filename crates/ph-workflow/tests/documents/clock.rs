//! A store whose clock a test can move, so that no test waits for the end of
//! a token. It can also have an outage.
use ph_store::{
    Commit, Entry, Event, MemoryStore, Receipt, Record, Snapshot, Store, StoreError, Stream,
};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};

type Answer<T> = ph_store::Result<T>;
#[derive(Default)]
pub struct Clock {
    inner: MemoryStore,
    ahead: AtomicU64,
    outage: AtomicBool,
}
impl Clock {
    pub fn pass(&self, seconds: u64) {
        self.ahead.fetch_add(seconds * 1000, SeqCst);
    }
    /// Whether nobody can read the log.
    pub fn outage(&self, now: bool) {
        self.outage.store(now, SeqCst);
    }
}
#[ph_workflow::async_trait]
impl Store for Clock {
    async fn get(&self, namespace: &str, key: &str) -> Answer<Record> {
        self.inner.get(namespace, key).await
    }
    async fn scan(
        &self,
        namespace: &str,
        prefix: &str,
        after: Option<&str>,
        limit: u32,
    ) -> Answer<Vec<Entry>> {
        self.inner.scan(namespace, prefix, after, limit).await
    }
    async fn visit(
        &self,
        ranges: &[ph_store::Keys<'_>],
        each: ph_store::Visitor<'_>,
    ) -> Answer<()> {
        self.inner.visit(ranges, each).await
    }
    async fn stream(&self, stream: &Stream, from: u64, limit: u32) -> Answer<Vec<Event>> {
        self.inner.stream(stream, from, limit).await
    }
    async fn document(&self, id: &str, branch: &str, after: u64, limit: u32) -> Answer<Vec<Event>> {
        self.inner.document(id, branch, after, limit).await
    }
    async fn feed(&self, after: u64, limit: u32) -> Answer<Vec<Event>> {
        if self.outage.load(SeqCst) {
            return Err(StoreError::Backend("an outage".into()));
        }
        self.inner.feed(after, limit).await
    }
    async fn head(&self) -> Answer<u64> {
        self.inner.head().await
    }
    async fn is_purged(&self, document_id: &str) -> Answer<bool> {
        self.inner.is_purged(document_id).await
    }
    async fn commit(&self, batch: Commit) -> Answer<Receipt> {
        self.inner.commit(batch).await
    }
    async fn export(&self) -> Answer<Snapshot> {
        self.inner.export().await
    }
    async fn restore(&self, snapshot: Snapshot) -> Answer<()> {
        self.inner.restore(snapshot).await
    }
    async fn now_ms(&self) -> Answer<u64> {
        Ok(self.inner.now_ms().await? + self.ahead.load(SeqCst))
    }
}
