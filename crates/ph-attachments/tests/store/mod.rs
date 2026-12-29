use ph_store::*;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU64, AtomicUsize, Ordering},
};
use tokio::sync::Barrier;

/// A store in memory that a test can look into.
#[derive(Default)]
pub struct TestStore {
    inner: MemoryStore,
    rows: AtomicUsize,
    ahead: AtomicU64,
    stop: Mutex<Option<(Changes, Arc<Barrier>)>>,
}
type Changes = fn(&Commit) -> bool;
#[allow(dead_code)]
impl TestStore {
    /// The rows that were read since the last call.
    pub fn take(&self) -> usize {
        self.rows.swap(0, Ordering::Relaxed)
    }
    /// Set the clock forward.
    pub fn pass_days(&self, days: u64) {
        self.pass_seconds(days * 24 * 60 * 60);
    }
    pub fn pass_seconds(&self, seconds: u64) {
        self.ahead.fetch_add(seconds * 1000, Ordering::Relaxed);
    }
    /// The same store after the leases of its servers ended.
    pub async fn restart(&self) -> Stored<Arc<Self>> {
        let mut snapshot = self.export().await?;
        snapshot.records.retain(|row| row.namespace != "$ph/lease");
        let store = Self::default();
        store.restore(snapshot).await?;
        store
            .ahead
            .store(self.ahead.load(Ordering::Relaxed), Ordering::Relaxed);
        Ok(Arc::new(store))
    }
    /// The next commit like this waits at the barrier twice after it is done.
    pub fn stop_after(&self, changes: Changes) -> Arc<Barrier> {
        let barrier = Arc::new(Barrier::new(2));
        *self.stop.lock().unwrap() = Some((changes, barrier.clone()));
        barrier
    }
}
type Stored<T> = ph_store::Result<T>;
#[async_trait::async_trait]
impl Store for TestStore {
    async fn get(&self, namespace: &str, key: &str) -> Stored<Record> {
        self.rows.fetch_add(1, Ordering::Relaxed);
        self.inner.get(namespace, key).await
    }
    async fn deleted(&self, ns: &str, after: Option<&str>, limit: u32) -> Stored<Deleted> {
        self.inner.deleted(ns, after, limit).await
    }
    async fn scan(
        &self,
        namespace: &str,
        prefix: &str,
        after: Option<&str>,
        limit: u32,
    ) -> Stored<Vec<Entry>> {
        let rows = self.inner.scan(namespace, prefix, after, limit).await?;
        self.rows.fetch_add(rows.len() + 1, Ordering::Relaxed);
        Ok(rows)
    }
    async fn visit(
        &self,
        ranges: &[ph_store::Keys<'_>],
        each: ph_store::Visitor<'_>,
    ) -> Stored<()> {
        self.inner.visit(ranges, each).await
    }
    async fn stream(&self, stream: &Stream, from: u64, limit: u32) -> Stored<Vec<Event>> {
        self.inner.stream(stream, from, limit).await
    }
    async fn document(&self, id: &str, branch: &str, after: u64, n: u32) -> Stored<Vec<Event>> {
        self.inner.document(id, branch, after, n).await
    }
    async fn feed(&self, after: u64, limit: u32) -> Stored<Vec<Event>> {
        self.inner.feed(after, limit).await
    }
    async fn head(&self) -> Stored<u64> {
        self.inner.head().await
    }
    async fn is_purged(&self, id: &str) -> Stored<bool> {
        self.inner.is_purged(id).await
    }
    async fn commit(&self, batch: Commit) -> Stored<Receipt> {
        let stop = self.stop.lock().unwrap().take_if(|(like, _)| like(&batch));
        let receipt = self.inner.commit(batch).await;
        if let Some((_, barrier)) = stop {
            barrier.wait().await;
            barrier.wait().await;
        }
        receipt
    }
    async fn export(&self) -> Stored<Snapshot> {
        self.inner.export().await
    }
    async fn restore(&self, snapshot: Snapshot) -> Stored<()> {
        self.inner.restore(snapshot).await
    }
    async fn now_ms(&self) -> Stored<u64> {
        let ahead = self.ahead.load(Ordering::Relaxed);
        Ok(self.inner.now_ms().await? + ahead)
    }
}

/// A form of the storage.
#[derive(Clone, Copy, Debug)]
#[allow(dead_code)]
pub enum Form {
    /// Each file has a name of its own, as in a Worker.
    Names,
    /// Files are found by their content, as in a folder or a bucket.
    Contents,
}
#[allow(dead_code)]
impl Form {
    pub fn open(self, reactor: ph_sdk::Reactor) -> ph_attachments::Service {
        use ph_attachments::{Service, object_store::memory::InMemory};
        match self {
            Self::Names => Service::memory(reactor),
            Self::Contents => Service::new(reactor, Arc::new(InMemory::new())),
        }
    }
}
/// Run each of these tests over all forms.
#[allow(unused_macros)]
macro_rules! over_all_forms {
    ($($test:ident),* $(,)?) => {
        mod names {
            $(#[tokio::test]
            async fn $test() -> anyhow::Result<()> {
                super::$test($crate::store::Form::Names).await
            })*
        }
        mod contents {
            $(#[tokio::test]
            async fn $test() -> anyhow::Result<()> {
                super::$test($crate::store::Form::Contents).await
            })*
        }
    };
}
pub(crate) use over_all_forms;
