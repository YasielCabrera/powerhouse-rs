//! The writer fence is applied at the store boundary so it covers all
//! Reactor, channel and processor transactions, including recovery work.
use async_trait::async_trait;
use ph_sdk::CancellationToken;
use ph_store::{
    Commit, Entry, Event, Lease, Receipt, Record, Result, Snapshot, Store, StoreError, Stream,
};
use std::{sync::Arc, time::Duration};
use tokio::{sync::RwLock, task::JoinHandle};

const NAME: &str = "runtime/writer";

struct GuardedStore {
    backend: Arc<dyn Store>,
    lease: RwLock<Option<Lease>>,
}
pub(crate) struct Owner {
    store: Arc<GuardedStore>,
    cancel: CancellationToken,
    renewal: Option<JoinHandle<()>>,
}
impl Owner {
    pub(crate) async fn acquire(backend: Arc<dyn Store>, ttl_ms: u64) -> Result<Self> {
        if !(1000..=3_600_000).contains(&ttl_ms) {
            return Err(StoreError::Invalid(
                "lease duration must be 1 second to 1 hour".into(),
            ));
        }
        let lease = backend
            .acquire_lease(NAME, &uuid::Uuid::new_v4().to_string(), ttl_ms)
            .await?;
        let store = Arc::new(GuardedStore {
            backend,
            lease: RwLock::new(Some(lease)),
        });
        let cancel = CancellationToken::new();
        let token = cancel.clone();
        let handle = store.clone();
        let renewal = tokio::spawn(async move {
            loop {
                tokio::select! {_=token.cancelled()=>return,_=tokio::time::sleep(Duration::from_millis(ttl_ms/3))=>{}}
                let mut lock = handle.lease.write().await;
                let Some(lease) = lock.as_ref() else { return };
                match tokio::time::timeout(
                    Duration::from_millis(ttl_ms / 2),
                    handle.backend.renew_lease(lease, ttl_ms),
                )
                .await
                {
                    Ok(Ok(renewed)) => *lock = Some(renewed),
                    _ => {
                        tracing::error!("lost runtime writer lease");
                        *lock = None;
                        token.cancel();
                        return;
                    }
                }
            }
        });
        Ok(Self {
            store,
            cancel,
            renewal: Some(renewal),
        })
    }
    pub(crate) fn store(&self) -> Arc<dyn Store> {
        self.store.clone()
    }
    pub(crate) fn lost(&self) -> CancellationToken {
        self.cancel.clone()
    }
    pub(crate) async fn close(mut self) -> Result<()> {
        self.cancel.cancel();
        if let Some(renewal) = self.renewal.take() {
            let _ = renewal.await;
        }
        let lease = self
            .store
            .lease
            .write()
            .await
            .take()
            .ok_or_else(|| StoreError::LeaseLost(NAME.into()))?;
        let release = self.store.backend.release_lease(&lease).await;
        let close = self.store.backend.close().await;
        release.and(close)
    }
}
impl Drop for Owner {
    fn drop(&mut self) {
        self.cancel.cancel();
        if let Some(task) = self.renewal.take() {
            task.abort();
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                let store = self.store.clone();
                handle.spawn(async move {
                    if let Some(lease) = store.lease.write().await.take() {
                        let _ = store.backend.release_lease(&lease).await;
                    }
                });
            }
        }
    }
}
#[async_trait]
impl Store for GuardedStore {
    fn pool_stats(&self) -> Option<ph_store::PoolStats> {
        self.backend.pool_stats()
    }
    fn observe_pool(&self, observer: std::sync::Weak<dyn ph_store::PoolObserver>) {
        self.backend.observe_pool(observer)
    }
    async fn reclaim(&self, budget_ms: u64) -> Result<ph_store::Reclaim> {
        let now = self.backend.now_ms().await?;
        let expiry = self
            .lease
            .read()
            .await
            .as_ref()
            .ok_or_else(|| StoreError::LeaseLost(NAME.into()))?
            .expires_at_ms;
        // Never schedule an exclusive statement close to the renewal deadline.
        let budget = budget_ms.min(expiry.saturating_sub(now) / 3);
        if budget < 500 {
            return Ok(ph_store::Reclaim::Busy);
        }
        self.backend.reclaim(budget).await
    }
    async fn get(&self, ns: &str, key: &str) -> Result<Record> {
        self.backend.get(ns, key).await
    }
    async fn lookup(&self, ns: &str, keys: &[&str]) -> Result<Vec<Entry>> {
        self.backend.lookup(ns, keys).await
    }
    async fn scan(
        &self,
        ns: &str,
        prefix: &str,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<Entry>> {
        self.backend.scan(ns, prefix, after, limit).await
    }
    async fn stream(&self, stream: &Stream, from: u64, limit: u32) -> Result<Vec<Event>> {
        self.backend.stream(stream, from, limit).await
    }
    async fn has_operations(&self, id: &str, branch: &str, ids: &[String]) -> Result<bool> {
        self.backend.has_operations(id, branch, ids).await
    }
    async fn document(&self, id: &str, branch: &str, after: u64, limit: u32) -> Result<Vec<Event>> {
        self.backend.document(id, branch, after, limit).await
    }
    async fn feed(&self, after: u64, limit: u32) -> Result<Vec<Event>> {
        self.backend.feed(after, limit).await
    }
    async fn collection(
        &self,
        ids: &[&str],
        branch: &str,
        after: u64,
        through: u64,
        limit: u32,
    ) -> Result<Vec<Event>> {
        self.backend
            .collection(ids, branch, after, through, limit)
            .await
    }
    async fn events_at(&self, ordinals: &[u64]) -> Result<Vec<Event>> {
        self.backend.events_at(ordinals).await
    }
    async fn head(&self) -> Result<u64> {
        self.backend.head().await
    }
    async fn is_purged(&self, id: &str) -> Result<bool> {
        self.backend.is_purged(id).await
    }
    async fn now_ms(&self) -> Result<u64> {
        self.backend.now_ms().await
    }
    async fn export(&self) -> Result<Snapshot> {
        self.backend.export().await
    }
    async fn restore(&self, _: Snapshot) -> Result<()> {
        Err(StoreError::Invalid(
            "restore requires an empty, offline database".into(),
        ))
    }
    async fn commit(&self, mut batch: Commit) -> Result<Receipt> {
        let lease = self.lease.read().await;
        let current = lease
            .as_ref()
            .ok_or_else(|| StoreError::LeaseLost(NAME.into()))?;
        batch.fence(current);
        self.backend.commit(batch).await
    }
}
