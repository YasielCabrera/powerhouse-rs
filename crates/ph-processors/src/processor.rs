use crate::{
    CancellationToken, FactoryHost, Priority, Value, async_trait,
    drives::{Pass, Sessions, known},
    json,
    records::{Drive, prefix, put_drive},
    timing::{Measurement, Timing},
};
use anyhow::{Context, Result, ensure};
use ph_sdk::{DocumentKey, Reactor, reactor::PurgeRecord};
use ph_store::{Commit, Event, Lease};
use ph_wire::Fault;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use web_time::Instant;

pub(crate) const CHECKPOINTS: &str = "processor.checkpoint";
/// Versions without `Checkpoint::purges_through` noted each purge here.
const ACKS: &str = "processor.purge-acks";
/// How often a processor without events looks for work.
const IDLE: Duration = Duration::from_secs(2);
/// The form of the rows that belong to a checkpoint.
pub(crate) const LAYOUT: u32 = 2;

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
    /// The processor received every purge up to here, or owes it to a record.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub purges_through: Option<u64>,
    /// Zero for the rows of an earlier version, see `earlier`.
    pub layout: u32,
}
/// What `Runner::new_purges` found.
#[derive(Default)]
pub(crate) struct Purges {
    /// The purges are complete up to here. None if nothing had to be read.
    pub through: Option<u64>,
    pub markers: Vec<PurgeRecord>,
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
    /// A factory has its own processors per drive. The runner then delivers
    /// to each of them, instead of calling `process`.
    fn factory(&self) -> Result<Option<Box<dyn FactoryHost + '_>>> {
        Ok(None)
    }
}

#[derive(Clone)]
pub struct Runner {
    pub(crate) reactor: Reactor,
    pub(crate) processor: Arc<dyn Processor>,
    pub(crate) timing: Timing,
    timings: Arc<Mutex<BTreeMap<String, Timing>>>,
    pub(crate) sessions: Arc<Mutex<Sessions>>,
    pub(crate) exclusive: Arc<tokio::sync::Mutex<()>>,
    prepared: Arc<tokio::sync::OnceCell<()>>,
    // Wakeups are hints. Preserve a reset even when a live event already
    // selected the next page and is waiting on the maintenance fence.
    pub(crate) replay_requested: Arc<AtomicBool>,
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
            timings: Default::default(),
            sessions: Default::default(),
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
    /// The timing of one processor of a factory.
    pub(crate) fn record_timing(&self, id: &str) -> Timing {
        let mut timings = self.timings.lock().unwrap_or_else(|e| e.into_inner());
        timings.entry(id.to_owned()).or_default().clone()
    }
    /// The same for a reader, who adds nothing.
    pub(crate) fn known_timing(&self, id: &str) -> Timing {
        let timings = self.timings.lock().unwrap_or_else(|e| e.into_inner());
        timings.get(id).cloned().unwrap_or_default()
    }
    fn sweep_timings(&self) {
        let timings = self.timings.lock().unwrap_or_else(|e| e.into_inner());
        timings
            .values()
            .chain([&self.timing])
            .for_each(Timing::sweep);
    }
    /// A processor ended, so nobody asks for its timing any more.
    pub(crate) fn forget_timing(&self, id: &str) {
        let mut timings = self.timings.lock().unwrap_or_else(|e| e.into_inner());
        timings.remove(id);
    }
    /// What the last failed step reported. A parked processor has its own.
    pub fn last_error(&self) -> Option<String> {
        self.timing.failure().map(|f| f.message)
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
                Fault::BAD_USER_INPUT.because("rewind cannot advance a checkpoint")
            );
            let mut batch = Commit::default();
            let (mut drives, mut markers) = Default::default();
            if self.processor.factory()?.is_some() {
                drives = self
                    .converted_drives(&mut lease, &mut revision, &mut cursor)
                    .await?;
                markers = known(&self.reactor.markers().await?, &cursor);
            }
            cursor.ordinal = from;
            for (key, drive) in &mut drives {
                drive.rewind(from, &markers);
                if drive.removal.is_some() || drive.failure.is_some() {
                    self.reopen(key);
                }
                put_drive(&mut batch, &prefix(self.name()), key, drive);
            }
            self.persist(&mut lease, &mut revision, &cursor, batch)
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
    pub(crate) async fn load(&self) -> Result<(u64, Checkpoint, bool)> {
        let record = self.reactor.store().get(CHECKPOINTS, self.name()).await?;
        let installed = record.value.is_some();
        let checkpoint: Checkpoint = if let Some(v) = record.value {
            serde_json::from_value(v)?
        } else {
            Checkpoint {
                revision: self.processor.revision().into(),
                state: self.processor.initial(),
                layout: LAYOUT,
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
        let mut lease = self.acquire().await?;
        let result = async {
            let mut batch = Commit::default();
            if let Some(host) = self.processor.factory()? {
                self.open_drives(host.as_ref(), &mut lease).await?;
                self.ensure_clearable()?;
                let cp = self.checkpoint().await?;
                let markers = known(&self.reactor.markers().await?, &cp);
                for (key, mut drive) in self.drives(&cp).await?.drives {
                    self.reopen(&key);
                    // A deletion that is still owed survives the rebuild.
                    if drive.removal.is_none() {
                        let earlier = drive.earlier;
                        drive = Drive::new(&drive.key(), &drive.document_type, drive.created);
                        drive.earlier = earlier;
                        markers.iter().for_each(|marker| drive.owe(marker));
                    }
                    put_drive(&mut batch, &prefix(self.name()), &key, &mut drive);
                }
            } else {
                self.prepare().await?;
            }
            let saved = self.reactor.store().get(CHECKPOINTS, self.name()).await?;
            crate::deadline(self.timeout, self.processor.clear(&mut batch))
                .await
                .context("processor clear deadline exceeded")??;
            // The purges stay known, because a purge has no second delivery.
            if let Some(value) = saved.value {
                let old: Checkpoint = serde_json::from_value(value)?;
                let mut state = self.processor.initial();
                // The factory was installed once, not at each start.
                if self.processor.factory()?.is_some()
                    && let Some(at) = old.state.get("installedAt")
                {
                    state["installedAt"] = at.clone();
                }
                let fresh = Checkpoint {
                    revision: self.processor.revision().into(),
                    state,
                    purges_through: old.purges_through,
                    layout: LAYOUT,
                    ..Default::default()
                };
                batch.put(CHECKPOINTS, self.name(), json!(fresh));
            }
            batch
                .guard(CHECKPOINTS, self.name(), saved.revision)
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
            .saturating_sub(self.lowest().await?))
    }
    /// Whether another step would deliver something. A parked processor
    /// waits for a retry, so it does not count.
    async fn backlog(&self) -> Result<bool> {
        let head = self.reactor.store().head().await?;
        let waiting = self
            .sessions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .waiting;
        Ok(waiting || self.checkpoint().await?.ordinal < head)
    }
    /// The same after some time without an event. Another process can have
    /// moved the checkpoint, and then its work can be left for this one.
    async fn due(&self) -> Result<bool> {
        if self.backlog().await? {
            return Ok(true);
        }
        if self.processor.factory()?.is_none() {
            return Ok(false);
        }
        let (revision, ..) = self.load().await?;
        let sessions = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        Ok(sessions.outdated(revision))
    }
    async fn follows_live(&self) -> Result<bool> {
        let head = self.reactor.store().head().await?;
        Ok(!self.replay_requested.load(Ordering::Acquire)
            && self.checkpoint().await?.ordinal >= head)
    }
    pub(crate) fn ttl(&self) -> u64 {
        (self.timeout.as_millis().min(86_400_000) as u64) + 10_000
    }
    pub(crate) async fn acquire(&self) -> Result<Lease> {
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
    pub(crate) fn effect_key(&self, id: &str, part: impl Serialize) -> String {
        hex::encode(Sha256::digest(
            json!([self.name(), self.processor.revision(), id, part]).to_string(),
        ))
    }
    /// Purges that this processor has not received yet, in their order. A purge
    /// takes a position in the log but adds no event. So only a gap in a page
    /// of the feed can hide one, and only then this looks at the purges.
    pub(crate) async fn new_purges(
        &self,
        cp: &Checkpoint,
        page: &[Event],
        end: u64,
        part: impl Serialize,
    ) -> Result<Purges> {
        if let Some(known) = cp.purges_through {
            let mut last = known.max(cp.ordinal);
            let places = page.iter().map(|event| event.ordinal).chain([end + 1]);
            let gap = places.filter(|at| *at > known.max(cp.ordinal)).any(|at| {
                let gap = at > last + 1;
                last = at;
                gap
            });
            if !gap {
                return Ok(Purges::default());
            }
        }
        let through = self.reactor.store().head().await?;
        let mut markers = self.reactor.markers().await?;
        // A purge from this moment on comes with the next step.
        markers.retain(|marker| marker.ordinal <= through);
        markers.sort_by_key(|marker| marker.ordinal);
        if let Some(known) = cp.purges_through {
            markers.retain(|marker| marker.ordinal > known);
        } else {
            let mut new = Vec::new();
            for marker in markers {
                let key = self.effect_key(marker.document_id(), &part);
                if self.reactor.store().get(ACKS, &key).await?.value.is_none() {
                    new.push(marker);
                }
            }
            markers = new;
        }
        Ok(Purges {
            through: Some(through),
            markers,
        })
    }
    pub(crate) async fn persist(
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
        measurement.processed(&[ty], start, result.is_ok());
        result?;
        cp.processed += 1;
        Ok(batch)
    }
    async fn drain(&self, lease: &mut Lease, measurement: &mut Measurement) -> Result<usize> {
        ensure!(
            (1..=10000).contains(&self.page_size),
            "invalid processor page size"
        );
        if let Some(host) = self.processor.factory()? {
            let mut pass = Pass::open(self, host.as_ref(), lease, measurement).await?;
            pass.run().await?;
            return Ok(pass.count);
        }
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
        let high = store.head().await?;
        let read = Instant::now();
        let page = store.feed(cp.ordinal, self.page_size).await?;
        measurement.read(read, page.len());
        let done = page.len() < self.page_size as usize;
        let end = match page.last() {
            Some(last) if !done => last.ordinal,
            last => high.max(last.map_or(0, |event| event.ordinal)),
        };
        let purges = self.new_purges(&cp, &page, end, 0).await?;
        for marker in purges.markers {
            let id = marker.document_id();
            let key = self.effect_key(id, 0);
            let d = Delivery {
                key: DocumentKey::main(id),
                idempotency_key: key.clone(),
                event: None,
                correction: true,
            };
            let mut batch = self.dispatch(&d, &mut cp, measurement).await?;
            cp.purged += 1;
            if cp.purges_through.is_some() {
                cp.purges_through = Some(marker.ordinal);
            } else {
                // The purges that an earlier version noted are not all before
                // this one, so note it in the same way until all are done.
                batch.put(ACKS, &key, json!(true));
            }
            self.persist(lease, &mut revision, &cp, batch).await?;
            count += 1;
        }
        let mut advanced = purges.through.is_some();
        cp.purges_through = purges.through.or(cp.purges_through);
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
        if cp.ordinal < end {
            cp.ordinal = end;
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
                name: self.name(),
                duration: m.elapsed(),
                operations: result.as_ref().copied().unwrap_or_default(),
                success: result.is_ok() && release.is_ok(),
                replay: m.replay,
            });
        self.timing.record(m, result.is_ok() && release.is_ok());
        if let Err(error) = &result
            && self.timing.fail(format!("{error:#}"))
        {
            tracing::error!(processor = self.name(), error = %format!("{error:#}"), "a processor failed");
        }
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
            if cp.ordinal >= head && !self.backlog().await? {
                return Ok(cp);
            }
        }
    }
    pub async fn run(&self, cancel: CancellationToken) -> Result<()> {
        let mut events = self.reactor.subscribe();
        let mut backfill = self.backlog().await?;
        let mut swept = Instant::now();
        loop {
            // A factory can be busy while some of its processors are not.
            if swept.elapsed() >= IDLE {
                self.sweep_timings();
                swept = Instant::now();
            }
            backfill |= self.replay_requested.load(Ordering::Acquire);
            if cancel.is_cancelled() {
                return Ok(());
            }
            if let Some(controller) = &self.priority
                && backfill
            {
                let start = Instant::now();
                // New edits do not wait for a slot if only some processors
                // of the factory still have to catch up.
                let live = self.follows_live().await?;
                let slot = controller.acquire();
                tokio::pin!(slot);
                let slot = loop {
                    tokio::select! {
                        biased;
                        _=cancel.cancelled()=>return Ok(()),
                        slot=&mut slot=>break slot,
                        _=events.recv(), if live=>{self.timed_step(false, 0.).await?;}
                    }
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
            backfill = self.replay_requested.load(Ordering::Acquire) || self.backlog().await?;
            if backfill {
                continue;
            }
            let tick = crate::pause(IDLE);
            tokio::pin!(tick);
            loop {
                tokio::select! {
                    _=events.recv()=>{
                        // One write sends several events, and the last step can
                        // have delivered them all. A step takes the lease in the
                        // store, so take it only for something to deliver.
                        events = events.resubscribe();
                        if self.backlog().await? {
                            break;
                        }
                    },
                    _=self.wake.notified()=>{backfill=self.backlog().await?;break;},
                    // An idle processor writes nothing, not even its lease.
                    _=&mut tick=>{
                        self.sweep_timings();
                        if self.due().await? {
                            break;
                        }
                        tick.set(crate::pause(IDLE));
                    },
                    _=cancel.cancelled()=>return Ok(()),
                }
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::every::{Log, client, delete, goal, runner};
    use ph_sdk::{reactor::MemoryStore, system_models::DRIVE};

    #[tokio::test]
    async fn the_timing_of_a_processor_ends_with_its_drive() -> Result<()> {
        let client = client(Arc::new(MemoryStore::default()))?;
        let one = client.create_named(DRIVE, "One").await?.key();
        client.create_named(DRIVE, "Two").await?;
        let runner = runner("every", client.reactor(), &Log::default())?;
        runner.catch_up().await?;
        let timed = || runner.timings.lock().unwrap().len();
        assert_eq!(timed(), 2);
        delete(&client, &one).await?;
        runner.catch_up().await?;
        assert_eq!(timed(), 1);
        let runners = [runner.clone()];
        let seen = crate::inspect_processors("processorTiming", "host", 9, &runners, |_| false);
        assert_eq!(seen.await?["processors"].as_array().unwrap().len(), 1);
        // A processor that did nothing yet gets no entry from a reader.
        runner.timings.lock().unwrap().clear();
        crate::inspect_processors("processorTiming", "host", 9, &runners, |_| false).await?;
        assert_eq!(timed(), 0);
        let file = client.create_named(ph_examples::SPRINT, "File").await?;
        client.apply(&file.key(), goal("one")).await?;
        runner.catch_up().await?;
        assert_eq!(timed(), 1);
        Ok(())
    }
}
