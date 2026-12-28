//! Replicate bytes only after the signed operation stream is acknowledged.
//! Transfer receipts never count as channel acknowledgements. Missing bytes
//! remain retryable across restarts, even after the operations have settled.
use crate::{Error, Fetch, Remote, Service, Status};
use anyhow::Result;
use ph_attachment_sync::{Outcome, Rest, Transport};
pub use ph_attachment_sync::{TransferMode, TransferReport};
use ph_sdk::DocumentKey;
use ph_sync::Channel;
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

#[derive(Clone)]
pub struct Replica {
    service: Service,
    remote: Remote,
    mode: TransferMode,
    budget: usize,
    rest: Arc<Rest>,
}

impl Service {
    /// The boolean marks a reference signed by this particular application.
    /// A remote action containing a known hash cannot prompt this app to
    /// upload bytes from its cache to another peer.
    pub async fn applied_references(
        &self,
        key: &DocumentKey,
        scopes: Option<&BTreeSet<String>>,
    ) -> Result<BTreeMap<String, bool>> {
        crate::applied_references(&self.reactor, key, scopes).await
    }
}

impl Replica {
    pub fn new(service: Service, remote: Remote, mode: TransferMode) -> Self {
        Self {
            service,
            remote,
            mode,
            budget: 32,
            rest: Default::default(),
        }
    }
    pub fn with_budget(mut self, max_requests: usize) -> Self {
        self.budget = max_requests.clamp(1, 1024);
        self
    }
    pub async fn reconcile(&self, channel: &Channel) -> Result<TransferReport> {
        let report = ph_attachment_sync::reconcile(
            &self.service.reactor,
            channel,
            self,
            self.mode,
            self.budget,
        )
        .await?;
        let mut map = self
            .service
            .replication
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if map.len() >= 4096 && !map.contains_key(&channel.id) {
            map.pop_first();
        }
        map.insert(channel.id.clone(), report.clone());
        Ok(report)
    }
}
#[ph_rt::async_trait]
impl Transport for Replica {
    fn origin(&self) -> &str {
        self.remote.origin()
    }
    fn authenticated(&self) -> bool {
        self.remote.authenticated()
    }
    async fn cached(&self, digest: &str) -> Result<bool> {
        match self.service.stat(digest).await {
            Ok(h) => Ok(h.status == Status::Available),
            Err(e) if matches!(e.downcast_ref::<Error>(), Some(Error::Missing)) => Ok(false),
            Err(e) => Err(e),
        }
    }
    async fn cached_of(&self, digests: &BTreeSet<&str>) -> Result<BTreeSet<String>> {
        let digests = digests.iter().map(|digest| (*digest).to_owned());
        let store = self.service.reactor.store().as_ref();
        let headers = ph_attachment_core::records(store, crate::HEADER, digests).await?;
        let mut cached = BTreeSet::new();
        for (digest, (_, header)) in headers {
            let header: crate::Header = serde_json::from_value(header)?;
            if header.status == Status::Available {
                cached.insert(digest);
            }
        }
        Ok(cached)
    }
    fn rest(&self) -> Option<(&Rest, u64)> {
        Some((&self.rest, self.service.changes.load(Ordering::SeqCst)))
    }
    async fn exchange(&self, document_id: &str, digest: &str, upload: bool) -> Result<Outcome> {
        let _active = Active::new(&self.service.fetching);
        if upload {
            self.remote
                .push_for(&self.service, digest, Some(document_id))
                .await?;
            return Ok(Outcome::Uploaded);
        }
        Ok(
            match self
                .remote
                .pull(
                    &self.service,
                    &self.service.reactor.subject(),
                    document_id,
                    digest,
                )
                .await?
            {
                Fetch::Stored(_) | Fetch::Cached(_) => Outcome::Downloaded,
                Fetch::Pending { retry_after, .. } => Outcome::Pending(retry_after),
            },
        )
    }
}

struct Active<'a>(&'a AtomicUsize);
impl<'a> Active<'a> {
    fn new(counter: &'a AtomicUsize) -> Self {
        counter.fetch_add(1, Ordering::Relaxed);
        Self(counter)
    }
}
impl Drop for Active<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}
impl Service {
    /// The storage keys of the channels with a failed transfer.
    pub fn failing_channels(&self) -> Vec<String> {
        let reports = self.replication.lock().unwrap_or_else(|e| e.into_inner());
        let failing = reports.iter().filter(|(_, r)| !r.failures.is_empty());
        let keys = failing.map(|(id, _)| ph_sync::Role::Request.key(id));
        keys.collect()
    }
    /// The transfers of these channels whose last attempt failed, the latest
    /// one first. Only for an administrator, because a file name can be private.
    pub async fn failed_transfers(&self, channels: &[Channel]) -> Result<Vec<serde_json::Value>> {
        let mut failed: Vec<_> = {
            let reports = self.replication.lock().unwrap_or_else(|e| e.into_inner());
            channels
                .iter()
                .filter(|channel| channel.role == ph_sync::Role::Request)
                .filter_map(|channel| Some((&channel.name, reports.get(&channel.id)?)))
                .flat_map(|(name, report)| report.failures.iter().map(move |f| (name, f.clone())))
                .collect()
        };
        failed.sort_by_key(|(_, transfer)| std::cmp::Reverse(transfer.failed_at));
        let mut rows = vec![];
        for (name, transfer) in failed {
            let header = self.stat(&transfer.hash).await.ok();
            rows.push(json!({"id":transfer.id,"remoteName":name,
                "documentId":transfer.document_id,"hash":transfer.hash,
                "fileName":header.map(|h| h.file_name),
                "direction":if transfer.upload {"upload"} else {"download"},
                "reason":transfer.reason,"attempts":transfer.attempts,
                "failedAtUtcMs":transfer.failed_at,"nextAttemptUtcMs":transfer.next_attempt_at}));
        }
        Ok(rows)
    }
    /// Aggregate only. No filenames, digests or credentials reach the inspector.
    pub async fn inspection(
        &self,
        kind: &str,
        replicator: bool,
        running: bool,
        failures: &[serde_json::Value],
    ) -> Result<serde_json::Value> {
        let mut after = None;
        let mut count = 0_u64;
        let mut bytes = 0_u64;
        let mut missed = 0_u64;
        loop {
            let page = self
                .reactor
                .store()
                .scan(crate::HEADER, "", after.as_deref(), 500)
                .await?;
            if page.is_empty() {
                break;
            }
            for row in &page {
                let h: crate::Header = serde_json::from_value(row.value.clone())?;
                match h.status {
                    Status::Available => {
                        count += 1;
                        bytes = bytes.saturating_add(h.size_bytes)
                    }
                    Status::Evicted => missed += 1,
                    Status::Pending => (),
                }
            }
            after = page.last().map(|r| r.key.clone());
            if page.len() < 500 {
                break;
            }
        }
        let stats = self.replication.lock().unwrap_or_else(|e| e.into_inner());
        let pending = stats.values().map(|r| r.pending).sum::<usize>();
        let seen = stats
            .values()
            .map(|r| r.cached + r.downloaded + r.uploaded + r.pending + r.failed)
            .sum::<usize>();
        Ok(
            json!({"present":true,"storeKind":kind,"hasReplicator":replicator,
            "replicatorRunning":running,"backlogScanned":!stats.is_empty(),"refsSeen":seen,"held":count,"bytesHeld":bytes,
            "fetching":self.fetching.load(Ordering::Relaxed),"queued":pending,"pendingFetches":pending,
            "waiting":pending,"notFound":missed,"failed":failures.len(),
            "lastError":failures.first().map(|f| &f["reason"])}),
        )
    }
}
