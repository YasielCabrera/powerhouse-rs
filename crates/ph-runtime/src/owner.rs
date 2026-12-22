//! The writer fence is applied at the store boundary so it covers all
//! Reactor, channel and processor transactions, including recovery work.
use anyhow::{Context, bail, ensure};
use async_trait::async_trait;
use ph_sdk::CancellationToken;
use ph_store::{
    Commit, Entry, Event, Lease, Receipt, Record, Result, Snapshot, Store, StoreError, Stream,
};
use std::{sync::Arc, time::Duration};
use tokio::{
    sync::RwLock,
    task::JoinHandle,
    time::{Instant, sleep},
};

const NAME: &str = "runtime/writer";
/// The pause between two attempts to get a lease.
const RETRY: Duration = Duration::from_millis(500);

/// Who has the lease. Another process shows this to its operator.
fn label() -> String {
    let named = |name| std::env::var(name).ok();
    let host = named("HOSTNAME")
        .or_else(|| named("COMPUTERNAME"))
        .or_else(|| std::fs::read_to_string("/proc/sys/kernel/hostname").ok())
        .map(|host| host.trim().chars().take(255).collect::<String>())
        .filter(|host| !host.is_empty());
    let on = host.map(|host| format!(" on {host}")).unwrap_or_default();
    let id = uuid::Uuid::new_v4();
    format!("Process {}{on} ({id})", std::process::id())
}

struct GuardedStore {
    backend: Arc<dyn Store>,
    lease: RwLock<Option<Lease>>,
}
/// How long a start waits for another process, and what it does meanwhile.
#[derive(Default)]
pub(crate) struct Wait {
    pub time: Duration,
    pub started: Option<Box<dyn FnOnce() + Send>>,
}

pub(crate) struct Owner {
    store: Arc<GuardedStore>,
    cancel: CancellationToken,
    renewal: Option<JoinHandle<()>>,
}
impl Owner {
    /// `name` describes the store to an operator.
    pub(crate) async fn acquire(
        backend: Arc<dyn Store>,
        name: String,
        ttl_ms: u64,
        mut wait: Wait,
    ) -> anyhow::Result<Self> {
        ensure!(
            (1000..=3_600_000).contains(&ttl_ms),
            "lease duration must be 1 second to 1 hour"
        );
        let owner = label();
        let start = Instant::now();
        let mut seen = None;
        let lease = loop {
            match backend.acquire_lease(NAME, &owner, ttl_ms).await {
                Ok(lease) => break lease,
                Err(StoreError::Conflict(_)) => {}
                Err(error) => return Err(error).context("could not acquire the writer lease"),
            }
            let Some(held) = backend.lease(NAME).await? else {
                continue;
            };
            let left = held.expires_at_ms.saturating_sub(backend.now_ms().await?);
            if left == 0 {
                continue;
            }
            let left = left.div_ceil(1000);
            let waited = start.elapsed();
            if waited >= wait.time {
                let after = match waited.as_secs() {
                    0 => String::new(),
                    n => format!(" after {n} seconds"),
                };
                bail!(
                    "could not acquire the writer lease of {name}{after}. {} has it. The lease ends in {left} seconds if that process does not renew it",
                    held.owner
                );
            }
            if seen.as_ref() != Some(&held.owner) {
                tracing::warn!(
                    "waiting up to {} seconds for the writer lease of {name}. {} has it. The lease ends in {left} seconds if that process does not renew it",
                    (wait.time - waited).as_secs_f32().ceil(),
                    held.owner
                );
                seen = Some(held.owner);
            }
            if let Some(started) = wait.started.take() {
                started();
            }
            sleep(RETRY.min(wait.time - waited)).await;
        };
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
