use crate::{CancellationToken, Value, async_trait, json};
use crate::{
    Priority,
    timing::{Measurement, Timing},
};
use anyhow::{Context, Result, ensure};
use ph_sdk::{DocumentKey, Reactor};
use ph_store::{Commit, Event, Lease};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::sync::atomic::{AtomicBool, Ordering};
use std::{collections::BTreeSet, sync::Arc, time::Duration};
use web_time::Instant;

const CHECKPOINTS: &str = "processor.checkpoint";
const ACKS: &str = "processor.purge-acks";

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Delivery {
    pub key: DocumentKey,
    pub idempotency_key: String,
    /// None is an explicit erasure. No historical payload is retained.
    pub event: Option<Event>,
    /// Rewinds, retractions and upgrades require replacing derived state
    /// from the effective document, not incrementing a previous aggregate.
    pub correction: bool,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct Checkpoint {
    pub revision: String,
    pub ordinal: u64,
    pub state: Value,
    pub processed: u64,
    pub purged: u64,
}
/// A processor is host code. Keep effects idempotent under the supplied
/// delivery key. A failed effect does not move the checkpoint. State changes
/// and the cursor are persisted in one fenced transaction.
#[cfg_attr(target_arch="wasm32",async_trait(?Send))]
#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
pub trait Processor: Send + Sync + 'static {
    fn name(&self) -> &str;
    fn revision(&self) -> &str {
        "1"
    }
    fn accepts(&self, _document_type: &str, _scope: &str) -> bool {
        true
    }
    fn initial(&self) -> Value {
        json!({})
    }
    /// Reconnect existing projections even when there is no log backlog.
    /// Called under the writer fence before the first delivery or reset.
    async fn prepare(&self) -> Result<()> {
        Ok(())
    }
    /// Append derived rows to this batch to commit them atomically with the
    /// fenced cursor. Host code must not commit this batch directly.
    async fn process(
        &self,
        delivery: &Delivery,
        state: &mut Value,
        batch: &mut Commit,
    ) -> Result<()>;
    async fn clear(&self, _batch: &mut Commit) -> Result<()> {
        Ok(())
    }
}

#[derive(Clone)]
pub struct Runner {
    reactor: Reactor,
    processor: Arc<dyn Processor>,
    timing: Timing,
    exclusive: Arc<tokio::sync::Mutex<()>>,
    prepared: Arc<tokio::sync::OnceCell<()>>,
    // Wakeups are hints. Preserve a reset even when a live event already
    // selected the next page and is waiting on the maintenance fence.
    replay_requested: Arc<AtomicBool>,
    wake: Arc<tokio::sync::Notify>,
    priority: Option<Priority>,
    pub timeout: Duration,
    pub page_size: u32,
}
impl Runner {
    pub fn new(reactor: Reactor, processor: impl Processor) -> Result<Self> {
        Self::shared(reactor, Arc::new(processor))
    }
    pub fn shared(reactor: Reactor, processor: Arc<dyn Processor>) -> Result<Self> {
        ensure!(
            !processor.name().trim().is_empty()
                && processor.name().len() <= 255
                && !processor.revision().is_empty(),
            "invalid processor identity"
        );
        Ok(Self {
            reactor,
            processor,
            timing: Timing::default(),
            exclusive: Default::default(),
            prepared: Default::default(),
            replay_requested: Default::default(),
            wake: Default::default(),
            priority: None,
            timeout: Duration::from_secs(20),
            page_size: 128,
        })
    }
    pub fn name(&self) -> &str {
        self.processor.name()
    }
    pub fn controlled_by(mut self, priority: Priority) -> Self {
        self.priority = Some(priority);
        self
    }
    pub fn timing(&self, ordinal: u64, head: u64) -> Value {
        self.timing.snapshot(self.name(), ordinal, head)
    }
    pub fn wake(&self) {
        self.wake.notify_one();
    }
    /// Re-deliver events after a previous ordinal. This retains the existing
    /// materialized state for idempotent processors. Use reset for a clean rebuild.
    pub async fn rewind(&self, from: u64) -> Result<()> {
        let _exclusive = self.exclusive.lock().await;
        let mut lease = self.acquire().await?;
        let result = async {
            let (mut revision, mut cursor, _) = self.load().await?;
            ensure!(
                from <= cursor.ordinal,
                "BAD_USER_INPUT: rewind cannot advance a checkpoint"
            );
            cursor.ordinal = from;
            self.persist(&mut lease, &mut revision, &cursor, Commit::default())
                .await
        }
        .await;
        let release = self.reactor.store().release_lease(&lease).await;
        result?;
        release?;
        self.timing.restart(from);
        self.replay_requested.store(true, Ordering::Release);
        self.wake();
        Ok(())
    }
    pub async fn checkpoint(&self) -> Result<Checkpoint> {
        Ok(self.load().await?.1)
    }
    /// A processor can publish the last ordinal inside a still-running page.
    /// A completed rerun also requires that page's timing and lease release.
    /// Timing out cancels just this read-only observer.
    pub async fn wait_through(&self, target: u64, timeout: Duration) -> Result<bool> {
        let wait = async {
            loop {
                {
                    let _complete = self.exclusive.lock().await;
                    if self.checkpoint().await?.ordinal >= target {
                        return Ok(true);
                    }
                }
                crate::pause(Duration::from_millis(20)).await;
            }
        };
        crate::deadline(timeout, wait).await.unwrap_or(Ok(false))
    }
    async fn load(&self) -> Result<(u64, Checkpoint, bool)> {
        let record = self.reactor.store().get(CHECKPOINTS, self.name()).await?;
        let installed = record.value.is_some();
        let checkpoint: Checkpoint = if let Some(v) = record.value {
            serde_json::from_value(v)?
        } else {
            Checkpoint {
                revision: self.processor.revision().into(),
                state: self.processor.initial(),
                ..Default::default()
            }
        };
        ensure!(
            checkpoint.revision == self.processor.revision(),
            "processor revision changed, rebuild or migrate the checkpoint explicitly"
        );
        Ok((record.revision, checkpoint, installed))
    }
    async fn prepare(&self) -> Result<()> {
        crate::deadline(
            self.timeout,
            self.prepared.get_or_try_init(|| self.processor.prepare()),
        )
        .await
        .context("processor initialization deadline exceeded")??;
        Ok(())
    }
    /// Rewind derived state for deterministic reconstruction. Effect keys
    /// stay stable across rebuilds of the same processor revision.
    pub async fn reset(&self) -> Result<()> {
        let _exclusive = self.exclusive.lock().await;
        let lease = self.acquire().await?;
        let result = async {
            let saved = self.reactor.store().get(CHECKPOINTS, self.name()).await?;
            let mut batch = Commit::default();
            self.prepare().await?;
            crate::deadline(self.timeout, self.processor.clear(&mut batch))
                .await
                .context("processor clear deadline exceeded")??;
            batch
                .guard(CHECKPOINTS, self.name(), saved.revision)
                .delete(CHECKPOINTS, self.name())
                .fence(&lease);
            self.reactor.store().commit(batch).await?;
            Ok::<_, anyhow::Error>(())
        }
        .await;
        let release = self.reactor.store().release_lease(&lease).await;
        result?;
        release?;
        self.timing.restart(0);
        self.replay_requested.store(true, Ordering::Release);
        self.wake();
        Ok(())
    }
    pub async fn lag(&self) -> Result<u64> {
        Ok(self
            .reactor
            .store()
            .head()
            .await?
            .saturating_sub(self.checkpoint().await?.ordinal))
    }
    fn ttl(&self) -> u64 {
        (self.timeout.as_millis().min(86_400_000) as u64) + 10_000
    }
    async fn acquire(&self) -> Result<Lease> {
        Ok(self
            .reactor
            .store()
            .acquire_lease(
                &format!("processor/{}", self.name()),
                &uuid::Uuid::new_v4().to_string(),
                self.ttl(),
            )
            .await?)
    }
    fn effect_key(&self, id: &str, ordinal: u64) -> String {
        hex::encode(Sha256::digest(
            json!([self.name(), self.processor.revision(), id, ordinal]).to_string(),
        ))
    }
    async fn removed(&self) -> Result<BTreeSet<String>> {
        let mut ids = BTreeSet::new();
        let mut after = None;
        loop {
            let entries = self
                .reactor
                .store()
                .scan(ph_sdk::reactor::PURGED, "", after.as_deref(), 256)
                .await?;
            let done = entries.len() < 256;
            for entry in entries {
                after = Some(entry.key.clone());
                ids.insert(entry.key);
            }
            if done {
                return Ok(ids);
            }
        }
    }
    async fn persist(
        &self,
        lease: &mut Lease,
        revision: &mut u64,
        checkpoint: &Checkpoint,
        mut batch: Commit,
    ) -> Result<()> {
        if lease
            .expires_at_ms
            .saturating_sub(self.reactor.store().now_ms().await?)
            <= self.ttl() - 5000
        {
            *lease = self.reactor.store().renew_lease(lease, self.ttl()).await?;
        }
        batch
            .fence(lease)
            .guard(CHECKPOINTS, self.name(), *revision)
            .put(CHECKPOINTS, self.name(), json!(checkpoint));
        let receipt = self.reactor.store().commit(batch).await?;
        *revision = *receipt
            .revisions
            .last()
            .context("missing checkpoint revision")?;
        Ok(())
    }
    async fn dispatch(
        &self,
        d: &Delivery,
        cp: &mut Checkpoint,
        measurement: &mut Measurement,
    ) -> Result<Commit> {
        let mut batch = Commit::default();
        let start = Instant::now();
        let result = crate::deadline(
            self.timeout,
            self.processor.process(d, &mut cp.state, &mut batch),
        )
        .await
        .context("processor deadline exceeded")
        .and_then(|r| r);
        let ty = d
            .event
            .as_ref()
            .and_then(|e| e.payload["documentType"].as_str())
            .unwrap_or("purge");
        measurement.processed(ty, start, result.is_ok());
        result?;
        cp.processed += 1;
        Ok(batch)
    }
    async fn drain(&self, lease: &mut Lease, measurement: &mut Measurement) -> Result<usize> {
        ensure!(
            (1..=10000).contains(&self.page_size),
            "invalid processor page size"
        );
        let (mut revision, mut cp, installed) = self.load().await?;
        // The installation boundary belongs to the first run, even if
        // there is nothing to deliver or the first external effect fails.
        if !installed {
            self.persist(lease, &mut revision, &cp, Commit::default())
                .await?;
        }
        self.prepare().await?;
        measurement.from = cp.ordinal;
        measurement.to = cp.ordinal;
        let store = self.reactor.store();
        let mut count = 0;
        for id in self.removed().await? {
            let key = self.effect_key(&id, 0);
            let prior = store.get(ACKS, &key).await?;
            if prior.value.is_some() {
                continue;
            }
            let d = Delivery {
                key: DocumentKey::main(&id),
                idempotency_key: key.clone(),
                event: None,
                correction: true,
            };
            let mut batch = self.dispatch(&d, &mut cp, measurement).await?;
            cp.purged += 1;
            batch
                .guard(ACKS, &key, prior.revision)
                .put(ACKS, &key, json!(true));
            self.persist(lease, &mut revision, &cp, batch).await?;
            count += 1;
        }
        let high = store.head().await?;
        let mut advanced = false;
        let read = Instant::now();
        let page = store.feed(cp.ordinal, self.page_size).await?;
        measurement.read(read, page.len());
        let done = page.len() < self.page_size as usize;
        for event in page {
            let stream = &event.stream;
            cp.ordinal = event.ordinal;
            advanced = true;
            if !self.processor.accepts(
                event.payload["documentType"].as_str().unwrap_or(""),
                &stream.scope,
            ) || store.is_purged(&stream.document_id).await?
            {
                continue;
            }
            let op = &event.payload["operation"];
            let correction = op["skip"].as_u64().unwrap_or_default() > 0
                || matches!(
                    op["action"]["type"].as_str(),
                    Some("RETRACT" | "UPGRADE_DOCUMENT" | "DELETE_DOCUMENT")
                );
            let d = Delivery {
                key: DocumentKey::new(&stream.document_id, &stream.branch),
                idempotency_key: self.effect_key(&stream.document_id, event.ordinal),
                event: Some(event),
                correction,
            };
            let batch = self.dispatch(&d, &mut cp, measurement).await?;
            self.persist(lease, &mut revision, &cp, batch).await?;
            measurement.to = cp.ordinal;
            advanced = false;
            count += 1;
        }
        if done && cp.ordinal < high {
            cp.ordinal = high;
            advanced = true;
        }
        if advanced {
            self.persist(lease, &mut revision, &cp, Commit::default())
                .await?;
            measurement.to = cp.ordinal;
        }
        Ok(count)
    }
    pub async fn step(&self) -> Result<usize> {
        self.timed_step(true, 0.).await
    }
    async fn timed_step(&self, replay: bool, wait: f64) -> Result<usize> {
        let _exclusive = self.exclusive.lock().await;
        if !replay && self.replay_requested.load(Ordering::Acquire) {
            // Re-enter through the priority controller. An operator may
            // have parked replay while continuing to accept live edits.
            return Ok(0);
        }
        let mut lease = self.acquire().await?;
        let mut conflicts = 0;
        let mut m = Measurement::new(replay, wait);
        let result = loop {
            match self.drain(&mut lease, &mut m).await {
                Err(error)
                    if conflicts < 12
                        && error
                            .downcast_ref::<ph_store::StoreError>()
                            .is_some_and(ph_store::StoreError::is_conflict) =>
                {
                    conflicts += 1;
                    tokio::task::yield_now().await;
                }
                result => break result,
            }
        };
        let release = self.reactor.store().release_lease(&lease).await;
        self.reactor
            .observe(ph_sdk::reactor::Observation::Processor {
                duration: m.elapsed(),
                operations: result.as_ref().copied().unwrap_or_default(),
                success: result.is_ok() && release.is_ok(),
                replay: m.replay,
            });
        self.timing.record(m, result.is_ok() && release.is_ok());
        let count = result?;
        release?;
        if replay {
            self.replay_requested.store(false, Ordering::Release);
        }
        Ok(count)
    }
    pub async fn catch_up(&self) -> Result<Checkpoint> {
        let head = self.reactor.store().head().await?;
        loop {
            self.step().await?;
            let cp = self.checkpoint().await?;
            if cp.ordinal >= head {
                return Ok(cp);
            }
        }
    }
    pub async fn run(&self, cancel: CancellationToken) -> Result<()> {
        let mut events = self.reactor.subscribe();
        let mut backfill = self.lag().await? > 0;
        loop {
            backfill |= self.replay_requested.load(Ordering::Acquire);
            if cancel.is_cancelled() {
                return Ok(());
            }
            if let Some(controller) = &self.priority
                && backfill
            {
                let start = Instant::now();
                let slot = tokio::select! {
                    _=cancel.cancelled()=>return Ok(()),
                    slot=controller.acquire()=>slot
                };
                let settings = slot.settings;
                let mut page = self.clone();
                page.page_size = settings.page_size;
                page.timed_step(true, start.elapsed().as_secs_f64() * 1000.0)
                    .await?;
                drop(slot);
                match settings.give_way {
                    "pause" => crate::pause(Duration::from_millis(settings.pause_ms)).await,
                    "yield" => tokio::task::yield_now().await,
                    _ => (),
                }
            } else {
                self.timed_step(backfill, 0.).await?;
            }
            if cancel.is_cancelled() {
                return Ok(());
            }
            backfill = self.replay_requested.load(Ordering::Acquire) || self.lag().await? > 0;
            if backfill {
                continue;
            }
            tokio::select! {
                _=events.recv()=>{},
                _=self.wake.notified()=>{backfill=self.lag().await?>0;},
                _=crate::pause(Duration::from_secs(2))=>{},
                _=cancel.cancelled()=>return Ok(()),
            }
        }
    }
}
#[cfg_attr(target_arch="wasm32",async_trait(?Send))]
#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
impl crate::Task for Runner {
    fn name(&self) -> &str {
        self.processor.name()
    }
    async fn run(&self, stop: CancellationToken) -> Result<()> {
        Runner::run(self, stop).await
    }
}
