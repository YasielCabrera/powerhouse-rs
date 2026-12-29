use crate::{
    CancellationToken, FactoryHost, Installation, Priority, Succession, Value,
    air::{Air, PATIENCE},
    drives::{Pass, RUN, Sessions, known, lock},
    hold::{Hold, Rest},
    json,
    records::{Drive, Drives, new_run, prefix, put_drive},
    timing::{Measurement, Timing},
};
use anyhow::{Context, Result, ensure};
use ph_rt::{
    async_trait,
    duty::{Budget, Duty, Next},
    time::{Instant, SystemTime},
};
use ph_sdk::{
    DocumentKey, Reactor,
    reactor::{PurgeRecord, StateReader},
};
use ph_store::{Commit, Event, StoreError};
use ph_wire::Fault;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::sync::{OwnedMutexGuard, watch};

pub(crate) const CHECKPOINTS: &str = "processor.checkpoint";
/// Versions without `Checkpoint::purges_through` noted each purge here.
const ACKS: &str = "processor.purge-acks";
/// When to look again for a drive that could not be read.
const UNREAD: Duration = Duration::from_secs(2);
/// The pause after an error while calls of the pass are still open.
const RETRY: Duration = Duration::from_secs(1);
/// How often a busy runner drops the timing that left the last minute. A factory
/// can be busy while some of its processors are not.
const SWEEP: Duration = Duration::from_secs(2);
/// After this time without work, all of that timing goes away. It is only in
/// memory, so a host that sleeps does not wake up for it.
const QUIET: Option<Duration> = match cfg!(target_arch = "wasm32") {
    true => None,
    false => Some(Duration::from_secs(61)),
};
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
    /// The revision of the processor that delivers.
    pub revision: String,
    /// The build of its code, see [`Installation`].
    #[serde(skip_serializing_if = "Option::is_none")]
    pub build: Option<String>,
    /// The revision in the idempotency keys, if a later one went on with them.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub keys: Option<String>,
    /// A rebuild has begun, and nothing is cleared yet.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub clear: bool,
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
#[async_trait]
pub trait Processor: Send + Sync + 'static {
    fn name(&self) -> &str;
    fn revision(&self) -> &str {
        "1"
    }
    /// What happens if the stored position is from another revision.
    fn succession(&self) -> Succession {
        Succession::Refuse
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
    /// Whether an earlier delivery did everything for this event, or a later
    /// one certainly will. Then it needs no call and no commit of its own.
    /// Without this, a document that changes all the time costs one commit for
    /// each edit. A replay must still correct everything.
    async fn has(&self, _delivery: &Delivery) -> Result<bool> {
        Ok(false)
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

/// When a runner last did something. None if its timing is all gone.
#[derive(Default)]
struct Quiet {
    step: Option<Instant>,
    sweep: Option<Instant>,
}
/// What a processor knows while it waits for its turn to catch up.
struct Wait {
    since: Instant,
    /// Only some processors of the factory still have to catch up, so new
    /// edits do not wait.
    live: bool,
    turn: watch::Receiver<()>,
}
/// A command waits as long as this lives.
struct Command(Arc<watch::Sender<usize>>);
impl Drop for Command {
    fn drop(&mut self) {
        self.0.send_modify(|waiting| *waiting -= 1);
    }
}

#[derive(Clone)]
pub struct Runner {
    pub(crate) reactor: Reactor,
    pub(crate) processor: Arc<dyn Processor>,
    pub(crate) timing: Timing,
    timings: Arc<Mutex<BTreeMap<String, Timing>>>,
    pub(crate) sessions: Arc<Mutex<Sessions>>,
    /// Held as long as a handler can run. A command takes it with `stopped`.
    pub(crate) exclusive: Arc<tokio::sync::Mutex<Hold>>,
    pub(crate) rest: Arc<Mutex<Rest>>,
    /// Held for one page. Nobody waits for a slow handler here.
    pub(crate) round: Arc<tokio::sync::Mutex<()>>,
    /// How many commands wait for `exclusive`.
    commands: Arc<watch::Sender<usize>>,
    prepared: Arc<tokio::sync::OnceCell<()>>,
    // Wakeups are hints. Preserve a reset even when a live event already
    // selected the next page and is waiting on the maintenance fence.
    pub(crate) replay_requested: Arc<AtomicBool>,
    wake: Arc<tokio::sync::Notify>,
    /// The next pass looks for work that no event told about, and does it as
    /// far as `priority` allows.
    behind: Arc<AtomicBool>,
    waits: Arc<Mutex<Option<Wait>>>,
    quiet: Arc<Mutex<Quiet>>,
    /// Between two passes while more is left to deliver.
    states: Arc<Mutex<Option<StateReader>>>,
    priority: Option<Priority>,
    pub(crate) installation: Option<Arc<dyn Installation>>,
    /// Another build has taken the place of this one in this process.
    pub(crate) retired: Arc<AtomicBool>,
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
            rest: Default::default(),
            round: Default::default(),
            commands: Default::default(),
            prepared: Default::default(),
            replay_requested: Default::default(),
            wake: Default::default(),
            behind: Arc::new(true.into()),
            waits: Default::default(),
            quiet: Default::default(),
            states: Default::default(),
            priority: None,
            installation: None,
            retired: Default::default(),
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
    /// The code of this processor can change while other servers run.
    pub fn installed_by(mut self, installation: Arc<dyn Installation>) -> Self {
        self.installation = Some(installation);
        self
    }
    pub(crate) fn build(&self) -> Option<&str> {
        self.installation.as_ref().map(|i| i.build())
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
        self.behind.store(true, Ordering::Release);
        self.wake.notify_one();
    }
    /// Wait until no handler runs. The pass that is under way begins no other
    /// one then. The lease is free after this, and the store has the position.
    pub(crate) async fn stopped(&self) -> OwnedMutexGuard<Hold> {
        self.commands.send_modify(|waiting| *waiting += 1);
        let _command = Command(self.commands.clone());
        self.give_all_back().await
    }
    /// Whether a command waits for the end of the pass.
    pub(crate) fn is_called(&self) -> bool {
        *self.commands.borrow() > 0
    }
    async fn called(&self) {
        let mut commands = self.commands.subscribe();
        // It never fails, because this runner has the other end.
        let _ = commands.wait_for(|waiting| *waiting > 0).await;
    }
    /// Re-deliver events after a previous ordinal. This retains the existing
    /// materialized state for idempotent processors. Use reset for a clean rebuild.
    pub async fn rewind(&self, from: u64) -> Result<()> {
        let _exclusive = self.stopped().await;
        let mut lease = self.command().await?;
        let result = async {
            let (mut revision, mut cursor, _) = self.enter(&mut lease).await?;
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
        let release = self.release(lease).await;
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
    /// A completed rerun also requires that page's timing.
    /// A slow processor has its own position, and counts too.
    /// Timing out cancels just this read-only observer.
    pub async fn wait_through(&self, target: u64, timeout: Duration) -> Result<bool> {
        let wait = async {
            loop {
                {
                    let _complete = self.round.lock().await;
                    if self.checkpoint().await?.ordinal >= target && !self.is_slow(target) {
                        return Ok(true);
                    }
                }
                ph_rt::time::sleep(Duration::from_millis(20)).await;
            }
        };
        crate::deadline(timeout, wait).await.unwrap_or(Ok(false))
    }
    /// Whether a slow processor has not reached this position yet.
    fn is_slow(&self, target: u64) -> bool {
        let sessions = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        sessions.slow.values().any(|slow| slow.ordinal < target)
    }
    pub(crate) async fn load(&self) -> Result<(u64, Checkpoint, bool)> {
        let record = self.reactor.store().get(CHECKPOINTS, self.name()).await?;
        let installed = record.value.is_some();
        let mut checkpoint: Checkpoint = if let Some(v) = record.value {
            serde_json::from_value(v)?
        } else {
            Checkpoint {
                revision: self.processor.revision().into(),
                build: self.build().map(str::to_owned),
                state: self.processor.initial(),
                layout: LAYOUT,
                ..Default::default()
            }
        };
        ensure!(
            checkpoint.revision == self.processor.revision()
                || self.processor.succession() != Succession::Refuse,
            "processor revision changed, rebuild or migrate the checkpoint explicitly"
        );
        self.add_place(record.revision, &mut checkpoint);
        Ok((record.revision, checkpoint, installed))
    }
    /// Whether this code can go on with the checkpoint as it is.
    fn fits(&self, checkpoint: &Checkpoint) -> bool {
        checkpoint.revision == self.processor.revision()
            && self
                .build()
                .is_none_or(|build| checkpoint.build.as_deref() == Some(build))
    }
    /// Load the checkpoint to change it. If other code left it, this code takes
    /// over. It fails if another build has taken its place.
    pub(crate) async fn enter(&self, lease: &mut Hold) -> Result<(u64, Checkpoint, bool)> {
        let (mut revision, mut cp, installed) = self.load().await?;
        let mut batch = Commit::default();
        let current = match &self.installation {
            _ if self.retired.load(Ordering::Acquire) => false,
            Some(installation) => installation.is_current(&mut batch).await?,
            None => true,
        };
        ensure!(
            current,
            Fault::SERVER_BUSY.because(format!(
                "the processor {} does not run with these files of its package, because others are installed. The server takes them over by itself. If it cannot, its log says why",
                self.name()
            ))
        );
        if !installed || self.fits(&cp) {
            return Ok((revision, cp, installed));
        }
        let changed = cp.revision != self.processor.revision();
        let rebuild = changed && self.processor.succession() == Succession::Rebuild;
        if rebuild {
            if self.processor.factory()?.is_some() {
                let drives = self.converted_drives(lease, &mut revision, &mut cp);
                let drives = Box::pin(drives).await?;
                self.restart_drives(drives, &cp, &mut batch).await?;
            }
            cp = self.restarted(&cp)?;
            cp.keys = None;
            cp.clear = true;
        } else if changed {
            cp.keys.get_or_insert_with(|| cp.revision.clone());
            cp.revision = self.processor.revision().into();
        }
        cp.build = self.build().map(str::to_owned).or(cp.build);
        self.persist(lease, &mut revision, &cp, batch).await?;
        *self.sessions.lock().unwrap_or_else(|e| e.into_inner()) = Sessions::default();
        if rebuild {
            self.timing.restart(0);
            tracing::info!(
                processor = self.name(),
                "the revision changed, so a rebuild begins"
            );
        }
        Ok((revision, cp, installed))
    }
    /// The processors of these drives get everything again.
    async fn restart_drives(
        &self,
        drives: Drives,
        cp: &Checkpoint,
        batch: &mut Commit,
    ) -> Result<()> {
        let markers = known(&self.reactor.markers().await?, cp);
        for (key, mut drive) in drives {
            self.reopen(&key);
            // A deletion that is still owed survives the rebuild.
            if drive.removal.is_none() {
                let earlier = drive.earlier;
                drive = Drive::new(&drive.key(), &drive.document_type, drive.created);
                drive.earlier = earlier;
                markers.iter().for_each(|marker| drive.owe(marker));
            }
            put_drive(batch, &prefix(self.name()), &key, &mut drive);
        }
        Ok(())
    }
    /// The checkpoint before the first operation. The purges stay known,
    /// because a purge has no second delivery.
    fn restarted(&self, old: &Checkpoint) -> Result<Checkpoint> {
        let mut state = self.processor.initial();
        // The factory was installed once, not at each start.
        if self.processor.factory()?.is_some()
            && let Some(at) = old.state.get("installedAt")
        {
            state["installedAt"] = at.clone();
            state[RUN] = json!(new_run());
        }
        Ok(Checkpoint {
            revision: self.processor.revision().into(),
            build: old.build.clone(),
            keys: old.keys.clone(),
            state,
            purges_through: old.purges_through,
            layout: LAYOUT,
            ..Default::default()
        })
    }
    pub(crate) async fn clear(&self, batch: &mut Commit) -> Result<()> {
        crate::deadline(self.timeout, self.processor.clear(batch))
            .await
            .context("processor clear deadline exceeded")?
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
        let _exclusive = self.stopped().await;
        let mut lease = self.command().await?;
        let result = async {
            let mut batch = Commit::default();
            if let Some(host) = self.processor.factory()? {
                self.open_drives(host.as_ref(), &mut lease).await?;
                self.ensure_clearable()?;
                let cp = self.checkpoint().await?;
                let drives = self.drives(&cp).await?.drives;
                self.restart_drives(drives, &cp, &mut batch).await?;
            } else {
                // For the others, the reset is how a new revision begins.
                if self.processor.succession() != Succession::Refuse {
                    self.enter(&mut lease).await?;
                }
                self.prepare().await?;
            }
            let saved = self.reactor.store().get(CHECKPOINTS, self.name()).await?;
            self.clear(&mut batch).await?;
            if let Some(value) = saved.value {
                let fresh = self.restarted(&serde_json::from_value(value)?)?;
                batch.put(CHECKPOINTS, self.name(), json!(fresh));
            }
            batch.guard(CHECKPOINTS, self.name(), saved.revision);
            lease.fence(&mut batch)?;
            self.reactor.store().commit(batch).await?;
            Ok::<_, anyhow::Error>(())
        }
        .await;
        let release = self.release(lease).await;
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
        Ok(self.look().await?.0)
    }
    /// The backlog, and whether this process should look at the store without
    /// one: another process can have moved the checkpoint, and then its work
    /// can be left for this one.
    async fn look(&self) -> Result<(bool, bool)> {
        let head = self.reactor.store().head().await?;
        let (revision, checkpoint, _) = self.load().await?;
        let factory = self.processor.factory()?.is_some();
        let sessions = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        let backlog = sessions.waiting || checkpoint.ordinal < head;
        let owes = checkpoint.clear || !self.fits(&checkpoint);
        Ok((backlog, owes || factory && sessions.outdated(revision)))
    }
    /// Whether a pass can get a turn for a replay now.
    pub(crate) fn can_replay(&self) -> bool {
        self.priority.as_ref().is_none_or(Priority::has_slot)
    }
    async fn follows_live(&self) -> Result<bool> {
        let head = self.reactor.store().head().await?;
        Ok(!self.replay_requested.load(Ordering::Acquire)
            && self.checkpoint().await?.ordinal >= head)
    }
    pub(crate) fn ttl(&self) -> u64 {
        (self.timeout.as_millis().min(86_400_000) as u64) + 10_000
    }
    fn effect_key(&self, cp: &Checkpoint, id: &str, part: impl Serialize) -> String {
        let revision = cp.keys.as_ref().unwrap_or(&cp.revision);
        hex::encode(Sha256::digest(
            json!([self.name(), revision, id, part]).to_string(),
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
                let key = self.effect_key(cp, marker.document_id(), &part);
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
    async fn drain(
        &self,
        lease: &mut Hold,
        measurement: &mut Measurement,
        budget: &Budget,
        air: &mut Air,
    ) -> Result<usize> {
        ensure!(
            (1..=10000).contains(&self.page_size),
            "invalid processor page size"
        );
        if let Some(host) = self.processor.factory()? {
            let pass = Pass::open(self, host.as_ref(), lease, measurement, budget, air);
            let mut pass = pass.await?;
            pass.run().await?;
            return Ok(pass.count);
        }
        let (mut revision, mut cp, installed) = self.enter(lease).await?;
        // The installation boundary belongs to the first run, even if
        // there is nothing to deliver or the first external effect fails.
        if !installed {
            self.persist(lease, &mut revision, &cp, Commit::default())
                .await?;
        }
        if cp.clear || !self.prepared.initialized() {
            self.claim(lease, revision).await?;
        }
        self.prepare().await?;
        if cp.clear {
            let mut batch = Commit::default();
            self.clear(&mut batch).await?;
            cp.clear = false;
            self.persist(lease, &mut revision, &cp, batch).await?;
        }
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
            let key = self.effect_key(&cp, id, 0);
            let d = Delivery {
                key: DocumentKey::main(id),
                idempotency_key: key.clone(),
                event: None,
                correction: true,
            };
            self.claim(lease, revision).await?;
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
                idempotency_key: self.effect_key(&cp, &stream.document_id, event.ordinal),
                event: Some(event),
                correction,
            };
            if self.processor.has(&d).await? {
                continue;
            }
            self.claim(lease, revision).await?;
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
            self.move_on(lease, &mut revision, &cp).await?;
            measurement.to = cp.ordinal;
        }
        Ok(count)
    }
    pub async fn step(&self) -> Result<usize> {
        let (mut air, calls) = Air::new(None);
        let budget = Budget::unlimited();
        let work = async {
            let result = self.timed_step(true, 0., &budget, &mut air).await;
            let finished = self.finish(&mut air).await;
            let count = result?;
            finished?;
            Ok::<_, anyhow::Error>(count)
        };
        calls.during(Box::pin(work)).await
    }
    /// One page. Calls that take longer stay in `air`, and with them the lease
    /// and the right to run handlers.
    async fn timed_step(
        &self,
        replay: bool,
        wait: f64,
        budget: &Budget,
        air: &mut Air,
    ) -> Result<usize> {
        if air.exclusive.is_none() {
            air.exclusive = Some(match air.patience {
                Some(_) => self.exclusive.clone().lock_owned().await,
                None => self.stopped().await,
            });
        }
        let _round = self.round.lock().await;
        if !replay && self.replay_requested.load(Ordering::Acquire) && air.count() == 0 {
            // Re-enter through the priority controller. An operator may
            // have parked replay while continuing to accept live edits.
            air.exclusive = None;
            return Ok(0);
        }
        let held = air.exclusive.as_deref_mut();
        let mut lease = held.map(std::mem::take).unwrap_or_default();
        // The computer can have slept since the last pass.
        let mut kept = !lease.is_empty() && air.count() == 0;
        // Another server can install a new build or run a command until this
        // one has the lease, so it takes it before it reads the checkpoint.
        if lease.is_empty() && self.reactor.store().shared().is_some() {
            lease = self.acquire().await?;
        }
        let mut conflicts = 0;
        let mut m = Measurement::new(replay, wait);
        let result = loop {
            match self.drain(&mut lease, &mut m, budget, air).await {
                Err(error)
                    if conflicts < 12
                        && self.waits_for_other(&error).is_none()
                        && error
                            .downcast_ref::<StoreError>()
                            .is_some_and(StoreError::is_conflict) =>
                {
                    conflicts += 1;
                    ph_rt::yield_now().await;
                }
                Err(error)
                    if kept && matches!(error.downcast_ref(), Some(StoreError::LeaseLost(_))) =>
                {
                    kept = false;
                    lease.lose();
                }
                result => break result,
            }
        };
        let done = air.count() == 0 || result.is_err() && air.open() == 0;
        let release = if !done {
            Ok(())
        } else if result.is_ok() && air.patience.is_some() {
            self.put_down(&mut lease).await
        } else {
            self.give_back(&mut lease).await
        };
        if let Some(held) = air.exclusive.as_deref_mut() {
            *held = lease;
        }
        // A running program tries again later, and nothing failed.
        if let Err(error) = &result
            && air.patience.is_some()
            && self.waits_for_other(error).is_some()
        {
            if done {
                air.exclusive = None;
            }
            return result;
        }
        self.reactor
            .observe(ph_sdk::reactor::Observation::Processor {
                name: self.name(),
                duration: m.elapsed(),
                operations: result.as_ref().copied().unwrap_or_default(),
                success: result.is_ok() && release.is_ok(),
                replay: m.replay,
            });
        self.timing.record(m, result.is_ok() && release.is_ok());
        // Every update has a moment in which the other servers have the old code.
        if let Err(error) = &result
            && self.timing.fail(format!("{error:#}"))
            && !Fault::SERVER_BUSY.caused(error)
        {
            tracing::error!(processor = self.name(), error = %format!("{error:#}"), "a processor failed");
        }
        if done {
            air.exclusive = None;
        }
        let count = result?;
        release?;
        if replay {
            self.replay_requested.store(false, Ordering::Release);
        }
        Ok(count)
    }
    /// Wait for the calls that are still open, and store what each of them
    /// reached. This begins no other call.
    async fn finish(&self, air: &mut Air) -> Result<()> {
        let stop = CancellationToken::new();
        stop.cancel();
        let budget = Budget::unlimited().stopped_by(stop);
        let mut failed = false;
        while air.count() > 0 {
            if air.open() > 0 && (failed || !air.has_landed()) {
                self.hold(air, None).await;
                continue;
            }
            let result = self.timed_step(false, 0., &budget, air).await;
            failed = result.is_err();
            if failed && air.open() == 0 {
                result?;
            }
        }
        Ok(())
    }
    /// Wait for an answer, but not for longer than `most`, and keep the lease
    /// fresh. The next page takes a new one if it is lost.
    async fn hold(&self, air: &mut Air, most: Option<Duration>) {
        let part = Duration::from_millis(self.ttl() / 3);
        let wait = most.map_or(part, |most| most.min(part));
        tokio::select! {
            biased;
            () = air.landing() => {}
            () = ph_rt::time::sleep(wait) => {}
        }
        self.keep(air).await;
    }
    async fn keep(&self, air: &mut Air) {
        if let Some(hold) = air.exclusive.as_deref_mut() {
            self.refresh(hold).await;
        }
    }
    /// Fail if this processor cannot run at all: its checkpoint is from another
    /// revision of it, or it cannot prepare itself. This delivers nothing.
    pub async fn check(&self) -> Result<()> {
        self.load().await?;
        self.prepare().await
    }
    pub async fn catch_up(&self) -> Result<Checkpoint> {
        let _states = self.reactor.keep_states();
        let head = self.reactor.store().head().await?;
        loop {
            self.step().await?;
            let cp = self.checkpoint().await?;
            if cp.ordinal >= head && !self.backlog().await? {
                return Ok(cp);
            }
        }
    }
    /// Deliver until `cancel`. Each pass is one page.
    pub async fn run(&self, cancel: CancellationToken) -> Result<()> {
        let ended = ph_rt::duty::run(self, self.reactor.growth(), &cancel).await;
        if ended.is_err() {
            // The caller can also stop instead of another run.
            self.close().await?;
        }
        ended
    }
    fn waits(&self) -> MutexGuard<'_, Option<Wait>> {
        self.waits.lock().unwrap_or_else(|e| e.into_inner())
    }
    /// The same runner with pages that fit into the budget.
    fn paged(&self, size: u32, budget: &Budget) -> Self {
        let mut runner = self.clone();
        runner.page_size = budget.page(size);
        budget.rows(runner.page_size as usize);
        budget.item();
        runner
    }
    /// Pages until all is delivered or only slow calls are left. Those stay open
    /// in `air`, and the pass goes on when one of them ends or something else
    /// happens. So a slow handler holds up no other one.
    async fn rounds(&self, budget: &Budget, air: &mut Air) -> Result<Next> {
        let growth = self.reactor.growth();
        let mut news = growth.listen();
        loop {
            news.mark_unchanged();
            let next = self.advance(budget, air).await;
            if next.is_err() {
                self.behind.store(true, Ordering::Release);
            }
            if air.count() == 0 {
                return next;
            }
            let failed = next.is_err() && air.open() == 0;
            if failed || budget.spent() || self.is_called() || growth.holds(self) {
                let finished = self.finish(air).await;
                next?;
                finished?;
                return Ok(Next::Now);
            }
            if let Ok(next) = &next
                && (*next == Next::Now || air.has_landed())
            {
                ph_rt::yield_now().await;
                continue;
            }
            let wait = match &next {
                Ok(next) => next.at().map(|at| {
                    let left = at.duration_since(SystemTime::now());
                    left.unwrap_or_default()
                }),
                Err(_) => Some(RETRY),
            };
            tokio::select! {
                biased;
                () = budget.stop().cancelled() => {}
                () = self.called() => {}
                () = self.woken(), if next.is_ok() => {}
                Ok(()) = news.changed(), if matches!(next, Ok(Next::Change(_))) => {}
                () = self.hold(air, wait) => {}
            }
            self.keep(air).await;
        }
    }
    async fn advance(&self, budget: &Budget, air: &mut Air) -> Result<Next> {
        let behind = self.behind.swap(false, Ordering::AcqRel);
        let replay = self.replay_requested.load(Ordering::Acquire);
        // One write sends several events, and the last step can have delivered
        // them all. A step takes the lease in the store, so take it only for
        // something to deliver. An idle processor writes nothing.
        let (waiting, outdated) = self.look().await?;
        // Only a pass without a slot waits for one again.
        let wait = self.waits().take();
        let landed = air.has_landed();
        if !(behind || replay || waiting || outdated || landed) {
            return self.quiet_down().await;
        }
        let controller = self.priority.as_ref();
        let Some(controller) = controller.filter(|_| replay || behind && waiting) else {
            let runner = self.paged(self.page_size, budget);
            runner
                .timed_step(replay || behind && waiting, 0., budget, air)
                .await?;
            return self.after(Next::Now).await;
        };
        // Before the look at the slots, so that no change is missed.
        let turn = controller.changes();
        let Some(slot) = controller.slot() else {
            self.behind.store(true, Ordering::Release);
            let known = wait.as_ref().map(|wait| wait.live);
            let live = match known {
                Some(live) => live && !replay,
                None => self.follows_live().await?,
            };
            let since = wait.map_or_else(Instant::now, |wait| wait.since);
            *self.waits() = Some(Wait { since, live, turn });
            // New edits do not wait for a slot if only some processors of the
            // factory still have to catch up.
            let news = live && known.is_some() && !self.follows_live().await?;
            // Or a place is empty for one of these, and another one can use it.
            let left = self.sessions.lock().unwrap_or_else(|e| e.into_inner()).left;
            if news || landed || left {
                let runner = self.paged(self.page_size, budget);
                runner.timed_step(false, 0., budget, air).await?;
                if !self.follows_live().await? {
                    return Ok(Next::Now);
                }
            }
            return Ok(Next::Change(None));
        };
        let waited = wait.map_or(0., |wait| wait.since.elapsed().as_secs_f64() * 1000.0);
        let settings = slot.settings;
        let runner = self.paged(settings.page_size, budget);
        runner.timed_step(true, waited, budget, air).await?;
        drop(slot);
        self.after(match settings.give_way {
            "pause" => Next::after(Duration::from_millis(settings.pause_ms)),
            _ => Next::Now,
        })
        .await
    }
    /// After a step: `more` if something is left.
    async fn after(&self, more: Next) -> Result<Next> {
        {
            let mut quiet = self.quiet();
            quiet.step = Some(Instant::now());
            if quiet.sweep.is_none_or(|last| last.elapsed() >= SWEEP) {
                quiet.sweep = quiet.step;
                self.sweep_timings();
            }
        }
        if self.replay_requested.load(Ordering::Acquire) || self.backlog().await? {
            self.behind.store(true, Ordering::Release);
            return Ok(more);
        }
        self.quiet_down().await
    }
    /// Nothing is left to deliver. What the last pass kept goes back later.
    async fn quiet_down(&self) -> Result<Next> {
        match self.keeps_for() {
            Some(left) if !left.is_zero() => return Ok(self.idle().or(Next::change_within(left))),
            Some(_) => self.end_rest().await?,
            None => {}
        }
        Ok(self.idle())
    }
    fn quiet(&self) -> MutexGuard<'_, Quiet> {
        self.quiet.lock().unwrap_or_else(|e| e.into_inner())
    }
    /// Nothing is left to deliver.
    fn idle(&self) -> Next {
        let mut next = Next::Change(None);
        let mut quiet = self.quiet();
        if let Some((step, time)) = quiet.step.zip(QUIET) {
            let left = time.saturating_sub(step.elapsed());
            if left.is_zero() {
                self.sweep_timings();
                *quiet = Quiet::default();
            } else {
                next = Next::change_within(left);
            }
        }
        let sessions = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        match sessions.unread() {
            true => next.or(Next::change_within(UNREAD)),
            false => next,
        }
    }
}
/// One pass is one page, or the look for one. It goes on with the next pages as
/// long as slow handlers run.
#[async_trait]
impl Duty for Runner {
    fn name(&self) -> &str {
        self.processor.name()
    }
    async fn pass(&self, budget: &Budget) -> Result<Next> {
        let states = lock(&self.states).take();
        let states = states.unwrap_or_else(|| self.reactor.keep_states());
        let (mut air, calls) = Air::new(Some(PATIENCE));
        let rounds = Box::pin(self.rounds(budget, &mut air));
        let next = calls.during(rounds).await;
        // Without a budget, nobody knows when this server gets the next pass.
        if matches!(next, Ok(Next::Now | Next::At(_))) && !budget.spent() {
            *lock(&self.states) = Some(states);
        }
        match &next {
            Err(error) => self
                .waits_for_other(error)
                .map(Next::after)
                .map_or(next, Ok),
            Ok(_) => next,
        }
    }
    async fn close(&self) -> Result<()> {
        *lock(&self.states) = None;
        // The lease ends by itself if the store is closed already.
        if let Err(error) = self.end_rest().await {
            tracing::debug!(processor = self.name(), %error, "the lease ends later");
        }
        Ok(())
    }
    async fn woken(&self) {
        let turn = self.waits().as_ref().map(|wait| wait.turn.clone());
        let turn = async {
            if let Some((mut turn, controller)) = turn.zip(self.priority.as_ref()) {
                while turn.changed().await.is_ok() {
                    if controller.has_slot() {
                        return;
                    }
                }
            }
            std::future::pending().await
        };
        tokio::select! {
            () = self.wake.notified() => {}
            () = turn => {}
        }
    }
}
#[async_trait]
impl crate::Task for Runner {
    fn name(&self) -> &str {
        self.processor.name()
    }
    async fn run(&self, stop: CancellationToken) -> Result<()> {
        Runner::run(self, stop).await
    }
    fn duties(&self) -> Vec<Arc<dyn Duty>> {
        vec![Arc::new(self.clone())]
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::every::{Log, client, delete, goal, runner};
    use ph_sdk::{reactor::MemoryStore, system_models::DRIVE};

    #[tokio::test]
    async fn a_processor_that_needs_no_turn_does_not_wait_for_one() -> Result<()> {
        let client = client(Arc::new(MemoryStore::default()))?;
        client.create_named(DRIVE, "One").await?;
        let priority = Priority::default();
        let runner = runner("every", client.reactor(), &Log::default())?;
        let runner = runner.controlled_by(priority.clone());
        let mut slots = vec![];
        while let Some(slot) = priority.slot() {
            slots.push(slot);
        }
        let budget = Budget::unlimited();
        runner.wake();
        while runner.pass(&budget).await? != Next::Change(None) {}
        // Somebody else brings it up to date, and then there are free slots.
        runner.catch_up().await?;
        drop(slots);
        let moment = Duration::from_secs(5);
        ph_rt::time::timeout(moment, runner.woken()).await?;
        assert_ne!(runner.pass(&budget).await?, Next::Now);
        // The first one can be the wake of the command.
        let quiet = async {
            loop {
                runner.woken().await;
            }
        };
        let quiet = ph_rt::time::timeout(Duration::from_millis(50), quiet);
        assert!(quiet.await.is_err());
        assert!(runner.waits().is_none());
        Ok(())
    }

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
