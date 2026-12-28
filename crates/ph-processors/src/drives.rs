//! Delivery for a processor factory. The factory's checkpoint follows the
//! feed for all drives. A record that throws is parked with its own position,
//! so the other records and drives go on.
use crate::{
    DriveFactory, FactoryHost, HandlerFailed, Result, Runner, TablesConflict, Value,
    earlier::{self, is_link},
    json,
    processor::{Checkpoint, LAYOUT},
    records::{
        Descriptor, Drive, Drives, Failure, Record, applied, erased_header, marker_row, prefix,
        put_drive,
    },
    timing::{Measurement, now},
};
use anyhow::Context;
use ph_rt::{duty::Budget, time::Instant};
use ph_sdk::{
    DocumentKey, Filter,
    reactor::{PurgeRecord, Row, event_row},
};
use ph_store::{Commit, Event, Lease};
use ph_wire::Fault;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, MutexGuard, atomic::Ordering},
    time::Duration,
};

/// TypeScript merges waiting operations into batches of this size.
const BATCH_ROWS: usize = 500;
const BATCH_BYTES: usize = 4 * 1024 * 1024;
/// A handler gets its time per operation, up to this limit per batch.
const MAX_BATCH_TIME: Duration = Duration::from_secs(300);
const SAVE_INTERVAL: Duration = Duration::from_secs(1);

/// A document that can be older than the upgrade from a version that delivered
/// only the documents of a drive. Known until the pass ends.
struct Old {
    /// Its first operation.
    first: u64,
    /// How far each processor has it since the upgrade.
    done: Option<BTreeMap<String, u64>>,
    changed: bool,
    /// Its deletion, if it has one.
    deleted: Option<Option<u64>>,
}
/// The most of them that stay in memory.
const OLD: usize = 4096;

/// The processors that this process made for one drive.
struct Opened {
    records: Vec<Descriptor>,
    /// The drive as the factory got it. A guest that starts again needs it.
    header: Value,
}

/// In the state of the checkpoint: the code that made the processors, if its
/// host runs on demand.
const OPENED_BY: &str = "openedBy";
/// In the same state: a new number for each time that an operator cleared the
/// factory.
pub(crate) const RUN: &str = "run";

/// The processors that this process made, by drive. None is a drive whose
/// factory threw or whose processors are closed. Only a retry opens it again.
#[derive(Default)]
pub(crate) struct Sessions {
    started: bool,
    drives: BTreeMap<String, Option<Arc<Opened>>>,
    /// More is waiting than the feed after the checkpoint.
    pub waiting: bool,
    /// A drive could not be read yet, so look again after a moment.
    unread: bool,
    /// What the last pass knew, so that an event reads no other drive.
    kept: Option<Kept>,
    /// The positions outside of this store that the last answer confirmed.
    confirmed: BTreeSet<String>,
}
/// The guest keeps these two apart, because a purge has no place in the order
/// of the operations.
#[derive(Clone, Copy)]
enum Track {
    Operations,
    Purges,
}
/// Everything here is stored too. It is read again when another writer moved
/// the checkpoint, and after a pass that failed.
struct Kept {
    revision: u64,
    drives: Drives,
    active: BTreeSet<String>,
    earlier: BTreeMap<String, earlier::Drive>,
}
impl Sessions {
    fn opened(&self, drive: &str) -> Option<Arc<Opened>> {
        self.drives.get(drive)?.clone()
    }
    pub fn descriptor(&self, drive: &str, slot: &str) -> Option<Descriptor> {
        self.drives.get(drive)?.as_ref()?.find(slot).cloned()
    }
    /// The stored place of this drive is another one now.
    pub fn reopen(&mut self, drive: &str) {
        self.drives.remove(drive);
        self.kept = None;
    }
    /// A drive could not be read yet. No event tells when it can.
    pub fn unread(&self) -> bool {
        self.unread
    }
    /// Whether this process should look at a store without new events: a drive
    /// waits, or another process moved the checkpoint.
    pub fn outdated(&self, revision: u64) -> bool {
        self.unread
            || self
                .kept
                .as_ref()
                .is_none_or(|kept| kept.revision != revision)
    }
}
impl Opened {
    fn find(&self, slot: &str) -> Option<&Descriptor> {
        self.records.iter().find(|d| d.slot == slot)
    }
}
pub(crate) fn lock(sessions: &Mutex<Sessions>) -> MutexGuard<'_, Sessions> {
    sessions.lock().unwrap_or_else(|e| e.into_inner())
}

#[derive(Clone)]
struct Item {
    feed: u64,
    row: Arc<Row>,
    replay: bool,
}

pub(crate) struct Pass<'a> {
    runner: &'a Runner,
    host: &'a dyn FactoryHost,
    lease: &'a mut Lease,
    measurement: &'a mut Measurement,
    budget: &'a Budget,
    revision: u64,
    cp: Checkpoint,
    saved: (u64, Option<u64>),
    saved_at: Instant,
    drives: Drives,
    dirty: BTreeSet<String>,
    /// Drives with a record that is ahead of the checkpoint until the page
    /// ends. Only a write in between has to know it.
    ahead: BTreeSet<String>,
    /// Drives that were written before the page ended.
    early: BTreeSet<String>,
    /// The drives that can need work without a new event.
    active: BTreeSet<String>,
    /// Whether every existing drive has been looked up.
    listed: bool,
    /// Rows of earlier versions that a record had to look at.
    earlier: BTreeMap<String, earlier::Drive>,
    /// Rows of earlier versions that nobody needs any more.
    ended: BTreeSet<String>,
    /// Purged documents that such rows can still name.
    erased: Vec<String>,
    /// By `progress_key`.
    old: BTreeMap<String, Old>,
    /// When the lease was last known to be fresh.
    renewed: Instant,
    pub count: usize,
}
impl<'a> Pass<'a> {
    pub async fn open(
        runner: &'a Runner,
        host: &'a dyn FactoryHost,
        lease: &'a mut Lease,
        measurement: &'a mut Measurement,
        budget: &'a Budget,
    ) -> Result<Self> {
        let (mut revision, mut cp, installed) = runner.enter(lease).await?;
        // The installation boundary belongs to the first run, even if there
        // is nothing to deliver or the first handler fails.
        if !installed {
            cp.purges_through = Some(runner.reactor.store().head().await?);
            runner
                .persist(lease, &mut revision, &cp, Commit::default())
                .await?;
        }
        let kept = lock(&runner.sessions).kept.take();
        let kept = kept.filter(|kept| kept.revision == revision && cp.layout >= LAYOUT);
        let listed = kept.is_some();
        let kept = match kept {
            Some(kept) => kept,
            None => {
                let drives = runner.converted_drives(lease, &mut revision, &mut cp);
                let drives = Box::pin(drives).await?;
                if !drives.values().any(|drive| drive.earlier) {
                    let ended = runner.forget_progress(lease, &mut revision, &cp);
                    Box::pin(ended).await?;
                }
                Kept {
                    revision,
                    active: drives.keys().cloned().collect(),
                    drives,
                    earlier: BTreeMap::new(),
                }
            }
        };
        Ok(Self {
            drives: kept.drives,
            active: kept.active,
            earlier: kept.earlier,
            listed,
            saved: (cp.ordinal, cp.purges_through),
            saved_at: Instant::now(),
            runner,
            host,
            lease,
            measurement,
            budget,
            revision,
            cp,
            dirty: BTreeSet::new(),
            ahead: BTreeSet::new(),
            early: BTreeSet::new(),
            ended: BTreeSet::new(),
            erased: Vec::new(),
            old: BTreeMap::new(),
            renewed: Instant::now(),
            count: 0,
        })
    }
    fn factory(&self) -> &'a DriveFactory {
        self.host.factory()
    }
    fn sessions(&self) -> MutexGuard<'_, Sessions> {
        lock(&self.runner.sessions)
    }

    /// Handle one page of the feed, then what single records still wait for.
    pub async fn run(&mut self) -> Result<()> {
        let first = !self.sessions().started;
        let result = self.advance().await;
        // Also when the host closes inside a page: keep which records got it.
        let saved = self.save().await;
        let waiting = self.waiting();
        self.sessions().waiting = waiting;
        self.measurement.to = self.cp.ordinal;
        let opened = result?;
        saved?;
        if first && opened {
            self.sessions().started = true;
        }
        let mut active = std::mem::take(&mut self.active);
        active.retain(|key| self.drives.contains_key(key) && !self.at_rest(key));
        let kept = Kept {
            revision: self.revision,
            drives: std::mem::take(&mut self.drives),
            active,
            earlier: std::mem::take(&mut self.earlier),
        };
        self.sessions().kept = Some(kept);
        Ok(())
    }
    /// Whether only a new event can give this drive something to do.
    fn at_rest(&self, key: &str) -> bool {
        let drive = &self.drives[key];
        let sessions = self.sessions();
        drive.removal.is_none()
            && drive.joined.is_none()
            && drive.failure.is_none()
            && drive.owed.is_empty()
            && sessions.drives.get(key).is_some_and(Option::is_some)
            && drive.records.iter().all(|(slot, record)| {
                record.cursor.is_none()
                    && record.error.is_none()
                    && record.owed.is_empty()
                    && sessions.descriptor(key, slot).is_some()
            })
    }
    /// Whether only a new event can give this drive something to do, as far
    /// as the store tells. A new process tries an owed deletion and a factory
    /// that threw again, so these are work.
    fn settled(&self, key: &str) -> bool {
        let drive = &self.drives[key];
        drive.removal.is_none()
            && drive.failure.is_none()
            && drive.joined.is_none()
            && drive.owed.is_empty()
            && drive.records.values().all(|record| {
                record.error.is_some() || (record.cursor.is_none() && record.owed.is_empty())
            })
    }
    /// False if the guest was left alone, so no drive is open yet.
    async fn advance(&mut self) -> Result<bool> {
        let store = self.runner.reactor.store();
        let high = store.head().await?;
        let read = Instant::now();
        let page = store.feed(self.cp.ordinal, self.runner.page_size).await?;
        self.measurement.read(read, page.len());
        let end = match page.last() {
            Some(last) if page.len() == self.runner.page_size as usize => last.ordinal,
            last => high.max(last.map_or(0, |e| e.ordinal)),
        };
        let purges = self
            .runner
            .new_purges(&self.cp, &page, end, "purge-operation")
            .await?;
        let through = purges.through.or(self.cp.purges_through);
        let requested = self.runner.replay_requested.load(Ordering::Acquire);
        let told = {
            let mut sessions = self.sessions();
            sessions.unread = false;
            std::mem::take(&mut sessions.waiting)
        };
        let idle = self.sessions().started && !requested && !told && !self.waiting();
        let quiet = page.is_empty() && purges.markers.is_empty();
        if quiet && idle && self.unopened().is_empty() {
            self.cp.ordinal = self.cp.ordinal.max(end);
            self.cp.purges_through = through;
            return Ok(true);
        }
        // The feed is ahead of the documents until they are projected.
        if self.runner.reactor.projections_enabled() {
            self.runner.reactor.project_pending().await?;
        }
        let items = self.items(page, false).await?;
        self.find_drives(&items, through.unwrap_or_default())
            .await?;
        self.owe(&purges.markers);
        self.cp.purges_through = through;
        let code = self.host.on_demand();
        // Other code can make other processors for a drive.
        let same = code.as_deref() == self.cp.state[OPENED_BY].as_str();
        let rest = quiet && !requested && !told && !self.cp.clear && code.is_some() && same;
        if rest && self.active.iter().all(|key| self.settled(key)) {
            self.cp.ordinal = self.cp.ordinal.max(end);
            return Ok(false);
        }
        if self.cp.clear {
            // The guest may have forgotten what this process still knows.
            self.sessions().drives.clear();
            self.active = self.drives.keys().cloned().collect();
        }
        self.bind().await?;
        if !same && self.unopened().is_empty() {
            self.cp.state[OPENED_BY] = json!(code);
            self.write().await?;
        }
        if self.cp.clear {
            self.ensure_open()?;
            // The clear is a commit of its own, and a purge comes only once.
            self.save().await?;
            let mut batch = Commit::default();
            self.runner.clear(&mut batch).await?;
            self.cp.clear = false;
            self.runner
                .persist(self.lease, &mut self.revision, &self.cp, batch)
                .await?;
        }
        self.settle().await?;
        self.deliver_page(&items, end).await?;
        self.remove_drives().await?;
        // A live page does not wait for the records that are behind.
        if self.measurement.replay {
            self.catch_up().await?;
        }
        Ok(true)
    }
    /// A clear has to reach the processors of every drive. A later one could
    /// remove what the others derived again.
    fn ensure_open(&self) -> Result<()> {
        let sessions = self.sessions();
        for (key, drive) in &self.drives {
            let open = matches!(sessions.drives.get(key), Some(Some(_)));
            let reason = drive.failure.as_ref().map(|failure| &*failure.message);
            anyhow::ensure!(
                open || drive.removal.is_some(),
                "the rebuild of {} waits for drive {}: {}",
                self.runner.name(),
                drive.id,
                reason.unwrap_or("it cannot be read yet")
            );
        }
        Ok(())
    }
    fn unopened(&self) -> Vec<String> {
        let sessions = self.sessions();
        let all = self.active.iter();
        all.filter(|key| !sessions.drives.contains_key(*key))
            .cloned()
            .collect()
    }

    /// Whether a record can receive something apart from the feed.
    fn waiting(&self) -> bool {
        let sessions = self.sessions();
        self.active.iter().any(|key| {
            let Some(drive) = self.drives.get(key) else {
                return false;
            };
            drive.records.iter().any(|(slot, record)| {
                record.error.is_none()
                    && (drive.removal.is_some()
                        || !record.owed.is_empty()
                        || record.ordinal(self.cp.ordinal) < self.cp.ordinal)
                    && sessions.descriptor(key, slot).is_some()
            })
        })
    }

    /// Parse a page once for all drives, without the purged documents.
    async fn items(&self, page: Vec<Event>, replay: bool) -> Result<Vec<Item>> {
        let mut purged = BTreeMap::new();
        let mut items = Vec::with_capacity(page.len());
        for event in &page {
            let id = &event.stream.document_id;
            if !purged.contains_key(id) {
                let gone = self.runner.reactor.store().is_purged(id).await?;
                purged.insert(id.clone(), gone);
            }
            if purged[id] {
                continue;
            }
            items.push(Item {
                feed: event.ordinal,
                row: Arc::new(event_row(event)?),
                // Only what was already there when this process started is
                // rebuilt with the replay mode of the record.
                replay: replay || event.ordinal <= self.factory().opened,
            });
        }
        Ok(items)
    }

    /// Learn about new drives, from their creation. A process that starts looks
    /// at all of them once. `through` is the last purge that the drives get
    /// from their history. Later ones come with the feed.
    async fn find_drives(&mut self, items: &[Item], through: u64) -> Result<()> {
        let types = &self.host.factory().types;
        // The processors of a server belong to the server itself, so no
        // permission hides a drive from them.
        let view = self.runner.reactor.local().unrestricted();
        let mut found = Vec::new();
        if !self.listed {
            for kind in types {
                let filter = Filter {
                    document_type: Some(kind.clone()),
                    ..Default::default()
                };
                let add = |doc: ph_sdk::Document| found.push((doc.key(), kind.clone()));
                view.each(&filter, add).await?;
            }
        }
        for item in items {
            let context = &item.row.context;
            if item.row.operation.action.kind != "CREATE_DOCUMENT"
                || !types.contains(&context.document_type)
                || self.drives.contains_key(&context.document_id)
            {
                continue;
            }
            // A document that a paused projection does not have yet counts.
            let doc = view.outline(&context.key(), true).await?;
            if doc.is_none_or(|doc| !doc.deleted()) {
                found.push((context.key(), context.document_type.clone()));
            }
        }
        let mut markers = None;
        for (key, kind) in found {
            if self.drives.contains_key(&key.document_id) {
                continue;
            }
            let store = self.runner.reactor.store();
            let first = store.document(&key.document_id, &key.branch, 0, 1).await?;
            let created = first.first().map_or(0, |event| event.ordinal);
            let mut drive = Drive::new(&key, &kind, created);
            if markers.is_none() {
                markers = Some(self.runner.reactor.markers().await?);
            }
            for marker in markers.iter().flatten().filter(|m| m.ordinal <= through) {
                drive.owe(marker);
            }
            self.touch(&key.document_id);
            self.drives.insert(key.document_id, drive);
        }
        self.listed = true;
        Ok(())
    }
    /// Store this drive, and look at it again in the next pass.
    fn touch(&mut self, key: &str) {
        self.dirty.insert(key.to_owned());
        self.active.insert(key.to_owned());
    }

    /// Record a purge for every record before the first delivery, so that no
    /// failure or restart can lose it.
    fn owe(&mut self, markers: &[PurgeRecord]) {
        for marker in markers {
            let id = marker.document_id();
            for (key, drive) in &mut self.drives {
                if drive.id == id {
                    drive.remove_at(marker.ordinal);
                    let header = erased_header(drive);
                    let mut sessions = lock(&self.runner.sessions);
                    if let Some(Some(opened)) = sessions.drives.get_mut(key) {
                        let records = opened.records.clone();
                        *opened = Arc::new(Opened { records, header });
                    }
                } else {
                    drive.owe(marker);
                }
                self.dirty.insert(key.clone());
            }
            self.erased.push(id.to_owned());
            self.cp.purged += 1;
        }
        if !markers.is_empty() {
            self.active.extend(self.drives.keys().cloned());
        }
    }

    /// Run the factory for each drive that has no processors in this process.
    async fn bind(&mut self) -> Result<()> {
        let first = !self.sessions().started;
        for key in self.active.clone() {
            let open = self.sessions().drives.get(&key).cloned();
            let drive = self.drives.get_mut(&key).expect("listed drive");
            if first && open.is_none() && drive.removal.is_some() {
                // A new process tries an owed deletion again, as TypeScript
                // does when a factory registers.
                for record in drive.records.values_mut() {
                    if record.error.take().is_some() {
                        self.dirty.insert(key.clone());
                    }
                }
            }
            match open {
                Some(Some(opened)) => self.adopt(&key, &opened.records),
                Some(None) => {}
                None => self.open_drive(&key).await?,
            }
        }
        Ok(())
    }
    async fn open_drive(&mut self, key: &str) -> Result<()> {
        let drive = &self.drives[key];
        let view = self.runner.reactor.local().unrestricted();
        let header = match view.outline(&drive.key(), true).await? {
            Some(doc) => doc.header_snapshot(),
            None if drive.removal.is_some() => erased_header(drive),
            None => {
                self.sessions().unread = true;
                return Ok(());
            }
        };
        let request = json!({"method":"openDrive","app":self.factory().app,
            "host":self.host.describe()?,"drive":&header});
        let (answer, error) = self.call(request, 1).await?;
        let made = match error {
            Some(message) => Err(message),
            None => serde_json::from_value::<Vec<Descriptor>>(answer["records"].clone())
                .map_err(|e| format!("invalid processor record: {e}")),
        };
        let records = match made {
            Err(message) => {
                let drive = self.drives.get_mut(key).expect("opened drive");
                tracing::error!(factory=self.runner.name(), drive=drive.id, error=%message,
                    "the processor factory failed for a drive");
                drive.failure = Some(Failure {
                    message,
                    at_ms: now(),
                });
                self.touch(key);
                None
            }
            Ok(records) => {
                self.adopt(key, &records);
                Some(Arc::new(Opened { records, header }))
            }
        };
        self.sessions().drives.insert(key.to_owned(), records);
        Ok(())
    }
    /// Match the stored records of a drive with the ones the factory made.
    fn adopt(&mut self, key: &str, made: &[Descriptor]) {
        let installed = self.cp.state["installedAt"].as_u64().unwrap_or_default();
        let at = self.cp.ordinal;
        let on_demand = self.host.on_demand().is_some();
        let drive = self.drives.get_mut(key).expect("opened drive");
        let mut changed = drive.failure.take().is_some() || drive.joined.is_some();
        if drive.removal.is_none() && !made.is_empty() {
            let old = std::mem::take(&mut drive.records);
            for (slot, record) in old {
                if made.iter().any(|d| d.slot == slot) {
                    drive.records.insert(slot, record);
                } else {
                    let id = drive.processor_id(self.runner.name(), &slot);
                    self.runner.forget_timing(&id);
                    changed = true;
                }
            }
        }
        // A drive that is going gets no new records, except when the version
        // that knew it stored none.
        let add = drive.removal.is_none() || drive.joined.is_some();
        let joined = drive.joined.take().unwrap_or_default();
        let before = drive.before.take();
        let owed = std::mem::take(&mut drive.owed);
        changed |= !owed.is_empty();
        for record in made {
            if !drive.records.contains_key(&record.slot) {
                if !add {
                    continue;
                }
                // "current" begins with the creation of the drive, or with the
                // installation if the drive is older.
                let floor = if record.current {
                    installed.max(drive.created.saturating_sub(1))
                } else {
                    0
                };
                let start = joined.max(floor.min(at));
                drive.records.insert(
                    record.slot.clone(),
                    Record {
                        floor,
                        run_from: start,
                        cursor: (start != at).then_some(start),
                        owed: owed.clone(),
                        before,
                        born: at,
                        ..Default::default()
                    },
                );
                changed = true;
            }
            let stored = drive.records.get_mut(&record.slot).expect("adopted");
            let clearable = on_demand && record.clearable;
            if stored.index != record.index
                || stored.name != record.name
                || stored.clearable != clearable
            {
                stored.clearable = clearable;
                stored.index = record.index;
                stored.name.clone_from(&record.name);
                changed = true;
            }
        }
        if changed {
            self.touch(key);
        }
    }

    /// One page for every record that follows the checkpoint. Each drive has its
    /// own processors, and each of them gets all operations that its filter
    /// selects, also of other drives and of documents in no drive.
    async fn deliver_page(&mut self, items: &[Item], end: u64) -> Result<()> {
        let start = self.cp.ordinal;
        let mut removals = Vec::new();
        let all: Vec<_> = if items.is_empty() {
            Vec::new()
        } else {
            self.drives.keys().cloned().collect()
        };
        for key in all {
            let drive = &self.drives[&key];
            if drive.removal.is_some() {
                continue;
            }
            // The deletion of the drive itself is delivered last.
            let deletion = items.iter().position(|item| deletes(drive, &item.row));
            if let Some(n) = deletion {
                // Its factory can still fail, but the deletion is owed.
                removals.push((key.clone(), items[n].feed));
            }
            let items = &items[..deletion.unwrap_or(items.len())];
            let opened = self.sessions().opened(&key);
            for slot in self.slots(&key) {
                let record = &self.drives[&key].records[&slot];
                let from = record.cursor;
                if record.error.is_some() || from.is_some_and(|n| n < start) {
                    continue;
                }
                let Some(bound) = opened.as_ref().and_then(|opened| opened.find(&slot)) else {
                    // Nobody can receive this page. Keep the place.
                    if from.is_none() {
                        self.record(&key, &slot).cursor = Some(start);
                        self.touch(&key);
                    }
                    continue;
                };
                let first = from.unwrap_or(start);
                let sent = self.deliver(&key, bound, items, first).await?;
                if sent.is_some_and(|sent| sent > 0 || from.is_some()) {
                    // Ahead of the checkpoint until the whole page is done.
                    self.record(&key, &slot).cursor = Some(end.max(first));
                    self.ahead.insert(key.clone());
                    if from.is_some() {
                        self.touch(&key);
                    }
                    self.save_if_due().await?;
                }
            }
        }
        self.cp.ordinal = end;
        for (key, ordinal) in removals {
            let drive = self.drives.get_mut(&key).expect("delivered drive");
            drive.remove_at(ordinal);
            self.touch(&key);
        }
        for key in self.active.union(&self.ahead) {
            let records = self.drives.get_mut(key).map(|drive| &mut drive.records);
            for record in records.into_iter().flat_map(BTreeMap::values_mut) {
                if record.error.is_none() && record.cursor.is_some_and(|at| at == end) {
                    record.cursor = None;
                    // A stored place would be behind after the next page.
                    if self.early.contains(key) || !self.ahead.contains(key) {
                        self.dirty.insert(key.clone());
                    }
                }
            }
        }
        self.ahead.clear();
        self.early.clear();
        Ok(())
    }

    /// One page for each record that is behind the checkpoint.
    async fn catch_up(&mut self) -> Result<()> {
        let end = self.cp.ordinal;
        // The records of new drives begin together, so they can share a page.
        let mut last: Option<(u64, u64, Vec<Item>)> = None;
        for key in self.active.clone() {
            if self.drives[&key].removal.is_some() {
                continue;
            }
            let Some(opened) = self.sessions().opened(&key) else {
                continue;
            };
            for slot in self.slots(&key) {
                let Some(bound) = opened.find(&slot) else {
                    continue;
                };
                let record = &self.drives[&key].records[&slot];
                let Some(from) = record.cursor.filter(|at| *at < end) else {
                    continue;
                };
                if record.error.is_some() {
                    continue;
                }
                if last.as_ref().is_none_or(|(at, ..)| *at != from) {
                    let size = self.runner.page_size;
                    let store = self.runner.reactor.store();
                    let mut page = store.feed(from, size).await?;
                    let full = page.len() == size as usize;
                    page.retain(|event| event.ordinal <= end);
                    let to = match page.last() {
                        Some(last) if full => last.ordinal,
                        _ => end,
                    };
                    last = Some((from, to, self.items(page, true).await?));
                }
                let (_, to, items) = last.as_ref().expect("this page");
                let to = *to;
                if self.deliver(&key, bound, items, from).await?.is_some() {
                    self.record(&key, &slot).cursor = (to < end).then_some(to);
                }
                self.touch(&key);
                self.save_if_due().await?;
                self.budget.item();
                if self.budget.spent() {
                    // The rest is still behind, so another pass follows.
                    return Ok(());
                }
            }
        }
        Ok(())
    }

    /// A record of an earlier version got only the documents of its drive.
    /// Before the first new operation or link of another document it gets what
    /// that version left out, so that no document begins in the middle. Returns
    /// the number of operations, or None if a handler threw.
    async fn complete(
        &mut self,
        key: &str,
        bound: &Descriptor,
        items: &[Item],
        from: u64,
    ) -> Result<Option<usize>> {
        let Some(before) = self.drives[key].records[&bound.slot].before else {
            return Ok(Some(0));
        };
        let mut seen = BTreeSet::new();
        let mut sent = 0;
        for item in items {
            let context = &item.row.context;
            let own = bound.filter.matches(context).then(|| context.key());
            let linked = is_link(&item.row).map(|id| DocumentKey::new(id, &context.branch));
            for doc in own.into_iter().chain(linked) {
                if !seen.insert(doc.storage_key()) {
                    continue;
                }
                match self.complete_document(key, bound, &doc, before).await? {
                    Ok(count) => sent += count,
                    Err(message) => {
                        self.park(key, &bound.slot, message, from);
                        return Ok(None);
                    }
                }
            }
        }
        Ok(Some(sent))
    }
    /// The history can be long, so it goes page by page, and each page that was
    /// delivered counts.
    async fn complete_document(
        &mut self,
        key: &str,
        bound: &Descriptor,
        doc: &DocumentKey,
        before: u64,
    ) -> Result<std::result::Result<usize, String>> {
        let store = self.runner.reactor.store().clone();
        let (id, branch, name) = (&doc.document_id, &doc.branch, earlier::progress_key(doc));
        if !self.old.contains_key(&name) {
            if self.old.len() >= OLD {
                self.save().await?;
                self.old.clear();
            }
            let first = store.document(id, branch, 0, 1).await?;
            let old = Old {
                first: first.first().map_or(u64::MAX, |event| event.ordinal),
                done: None,
                changed: false,
                deleted: None,
            };
            self.old.insert(name.clone(), old);
        }
        let old = self.old.get_mut(&name).expect("known document");
        // Most documents are newer than the upgrade.
        if old.first > before {
            return Ok(Ok(0));
        }
        if old.done.is_none() {
            let place = format!("{}{name}", prefix(self.runner.name()));
            let saved = store.get(earlier::PROGRESS, &place).await?.value;
            old.done = Some(saved.map_or_else(|| Ok(BTreeMap::new()), serde_json::from_value)?);
        }
        let place = earlier::processor_key(key, &bound.slot);
        let mut after = match old.done.as_ref().and_then(|done| done.get(&place)) {
            Some(at) => *at,
            None => {
                let row = self.earlier_row(key).await?;
                row.map_or(0, |row| row.delivered(&bound.slot, doc))
            }
        };
        let mut sent = 0;
        while after < before {
            let deleted = self.old[&name].deleted;
            let deleted = match deleted {
                Some(known) => known,
                None => self.runner.deleted_at(doc).await?,
            };
            let events = store.document(id, branch, after, BATCH_ROWS as u32).await?;
            let next = match events.last() {
                Some(last) if events.len() == BATCH_ROWS => last.ordinal.min(before),
                _ => before,
            };
            let mut items = Vec::new();
            // The earlier version forgot a document with its deletion.
            let gone = deleted.is_some_and(|at| at <= before);
            for event in events.iter().filter(|e| !gone && e.ordinal <= before) {
                items.push(Item {
                    feed: event.ordinal,
                    row: Arc::new(event_row(event)?),
                    replay: true,
                });
            }
            let (count, failed) = self.send(key, bound, &items, false).await?;
            sent += count;
            after = match &failed {
                Some((0, _)) => after,
                Some((n, _)) => items[n - 1].feed,
                None if gone => before,
                None => next,
            };
            let old = self.old.get_mut(&name).expect("known document");
            old.deleted = Some(deleted);
            old.changed = true;
            old.done
                .get_or_insert_default()
                .insert(place.clone(), after);
            if let Some((_, message)) = failed {
                return Ok(Err(message));
            }
            self.save_if_due().await?;
        }
        Ok(Ok(sent))
    }
    async fn earlier_row(&mut self, key: &str) -> Result<Option<&mut earlier::Drive>> {
        if !self.earlier.contains_key(key) {
            let name = self.drives[key].earlier_key();
            let name = format!("{}{name}", prefix(self.runner.name()));
            let store = self.runner.reactor.store();
            if let Some(value) = store.get(earlier::DRIVES, &name).await?.value {
                self.earlier
                    .insert(key.to_owned(), serde_json::from_value(value)?);
            }
        }
        Ok(self.earlier.get_mut(key))
    }

    /// Deliver the items after `from` that the record selects. Returns their
    /// number, or None if a handler threw. The record is then parked in front
    /// of the batch, and a retry delivers all of that batch again.
    async fn deliver(
        &mut self,
        key: &str,
        bound: &Descriptor,
        items: &[Item],
        from: u64,
    ) -> Result<Option<usize>> {
        let items = &items[items.partition_point(|item| item.feed <= from)..];
        let Some(late) = Box::pin(self.complete(key, bound, items, from)).await? else {
            return Ok(None);
        };
        let (sent, failed) = self.send(key, bound, items, true).await?;
        if let Some((first, message)) = failed {
            self.park(key, &bound.slot, message, items[first].feed - 1);
            return Ok(None);
        }
        Ok(Some(late + sent))
    }
    /// Hand over the items that the record selects, in batches. Returns their
    /// number. If the handler threw, also the first item of that batch and why.
    /// `ordered` is false for old operations that come after newer ones.
    async fn send(
        &mut self,
        key: &str,
        bound: &Descriptor,
        items: &[Item],
        ordered: bool,
    ) -> Result<(usize, Option<(usize, String)>)> {
        let floor = self.record(key, &bound.slot).floor;
        let mut wanted = items
            .iter()
            .enumerate()
            .filter(|(_, item)| {
                let context = &item.row.context;
                context.ordinal > floor
                    && bound.filter.matches(context)
                    && self
                        .runner
                        .processor
                        .accepts(&context.document_type, &context.scope)
            })
            .map(|(n, _)| n)
            .collect::<Vec<_>>()
            .into_iter()
            .peekable();
        let limit = BATCH_BYTES.min(self.host.batch_bytes());
        let mut sent = 0;
        while let Some(first) = wanted.peek().copied() {
            let mut rows = Vec::new();
            let mut bytes = 0;
            while let Some(n) = wanted.peek().copied() {
                let row = payload(&items[n].row, items[n].replay)?;
                let size = row.to_string().len();
                if !rows.is_empty() && (rows.len() == BATCH_ROWS || bytes + size > limit) {
                    break;
                }
                bytes += size;
                rows.push(row);
                wanted.next();
            }
            let count = rows.len();
            let last = rows.last().map(|row| row["context"]["ordinal"].clone());
            let mut request = self.delivery(key, &bound.slot, rows)?;
            if let Some(last) = last.and_then(|n| n.as_u64()).filter(|_| ordered) {
                self.place(&mut request, key, &bound.slot, Track::Operations, last);
            }
            if let Some(message) = self.hand_over(key, &bound.slot, request, count).await? {
                return Ok((sent, Some((first, message))));
            }
            sent += count;
        }
        Ok((sent, None))
    }

    /// Deliver the purges that records owe.
    async fn settle(&mut self) -> Result<()> {
        for key in self.active.clone() {
            for slot in self.slots(&key) {
                self.settle_record(&key, &slot).await?;
            }
        }
        Ok(())
    }
    /// True if the record owes nothing more.
    async fn settle_record(&mut self, key: &str, slot: &str) -> Result<bool> {
        let record = self.record(key, slot);
        if record.owed.is_empty() {
            return Ok(true);
        }
        if record.error.is_some() {
            return Ok(false);
        }
        let (owed, floor) = (record.owed.clone(), record.floor);
        let Some(bound) = self.sessions().descriptor(key, slot) else {
            return Ok(false);
        };
        for (ordinal, id) in owed {
            if let Some(marker) = self.runner.reactor.marker(&id).await? {
                let row = marker_row(&marker);
                let selected = ordinal > floor && bound.filter.matches(&row.context);
                if selected || bound.on_purge {
                    let rows = if selected {
                        vec![payload(&row, false)?]
                    } else {
                        vec![]
                    };
                    let mut request = self.delivery(key, slot, rows)?;
                    request["purged"] = json!(id);
                    self.place(&mut request, key, slot, Track::Purges, ordinal);
                    if let Some(message) = self.hand_over(key, slot, request, 1).await? {
                        let cursor = self.drives[key].records[slot].ordinal(self.cp.ordinal);
                        self.park(key, slot, message, cursor);
                        return Ok(false);
                    }
                }
            }
            self.record(key, slot).owed.remove(&ordinal);
            self.dirty.insert(key.to_owned());
        }
        Ok(true)
    }

    /// The last delivery of a deleted or purged drive, whatever the filter
    /// of a record and whatever it still missed. Then its processors close.
    async fn remove_drives(&mut self) -> Result<()> {
        for key in self.active.clone() {
            let drive = &self.drives[&key];
            let Some(ordinal) = drive.removal else {
                continue;
            };
            let Some(opened) = self.sessions().opened(&key) else {
                continue;
            };
            let row = self.removal_row(drive, ordinal).await?;
            for slot in self.slots(&key) {
                if self.record(&key, &slot).error.is_some() {
                    continue;
                }
                if opened.find(&slot).is_none() {
                    tracing::warn!(
                        factory = self.runner.name(),
                        drive = self.drives[&key].id,
                        slot,
                        "the factory made no such processor for a deleted drive, its deletion stays owed"
                    );
                    continue;
                }
                if !self.settle_record(&key, &slot).await? {
                    continue;
                }
                let mut request = self.delivery(&key, &slot, vec![payload(&row, false)?])?;
                self.place(&mut request, &key, &slot, Track::Operations, ordinal);
                match self.hand_over(&key, &slot, request, 1).await? {
                    Some(message) => {
                        self.park(&key, &slot, message, ordinal - 1);
                    }
                    None => {
                        let drive = self.drives.get_mut(&key).expect("deleted drive");
                        drive.records.remove(&slot);
                        let id = drive.processor_id(self.runner.name(), &slot);
                        self.runner.forget_timing(&id);
                    }
                }
                self.dirty.insert(key.clone());
            }
            let request = json!({"method":"closeDrive","drive":self.header(&key)});
            if let (_, Some(message)) = self.call(request, 1).await? {
                tracing::warn!(factory=self.runner.name(), error=%message, "a processor did not close");
            }
            // A row without records is kept in case the factory failed.
            if self.drives[&key].records.is_empty() {
                let drive = self.drives.remove(&key).expect("deleted drive");
                if drive.earlier {
                    self.ended.insert(drive.earlier_key());
                }
                self.active.remove(&key);
                self.dirty.insert(key.clone());
                self.sessions().drives.remove(&key);
            } else {
                self.sessions().drives.insert(key.clone(), None);
            }
        }
        Ok(())
    }
    async fn removal_row(&self, drive: &Drive, ordinal: u64) -> Result<Row> {
        if let Some(marker) = self.runner.reactor.marker(&drive.id).await? {
            return Ok(marker_row(&marker));
        }
        let store = self.runner.reactor.store();
        let events = store
            .document(&drive.id, &drive.branch, ordinal - 1, 1)
            .await?;
        event_row(events.first().context("missing drive deletion")?)
    }

    fn slots(&self, key: &str) -> Vec<String> {
        self.drives[key].records.keys().cloned().collect()
    }
    fn record(&mut self, key: &str, slot: &str) -> &mut Record {
        let drive = self.drives.get_mut(key).expect("loaded drive");
        drive.records.get_mut(slot).expect("listed record")
    }
    fn park(&mut self, key: &str, slot: &str, message: String, cursor: u64) {
        tracing::error!(
            processor = self.drives[key].processor_id(self.runner.name(), slot),
            error = %message,
            "a processor failed and is parked until it is retried"
        );
        self.record(key, slot).park(message, now(), cursor);
        self.touch(key);
    }
    fn header(&self, key: &str) -> Value {
        self.sessions().opened(key).map_or_else(
            || erased_header(&self.drives[key]),
            |opened| opened.header.clone(),
        )
    }
    fn delivery(&self, key: &str, slot: &str, rows: Vec<Value>) -> Result<Value> {
        Ok(
            json!({"method":"deliver","app":self.factory().app,"host":self.host.describe()?,
            "drive":self.header(key),"slot":slot,"rows":rows}),
        )
    }
    /// Name the position that the rows of a delivery reach.
    fn place(&self, request: &mut Value, key: &str, slot: &str, track: Track, last: u64) {
        if !self.host.positions() {
            return;
        }
        let drive = &self.drives[key];
        let Record { born, run, .. } = &drive.records[slot];
        let cleared = self.cp.state[RUN].as_u64().unwrap_or_default();
        let id = drive.processor_id(self.runner.name(), slot);
        let name = match track {
            Track::Operations => id,
            Track::Purges => format!("{id} purges"),
        };
        request["position"] =
            json!({"key":name,"run":format!("{cleared}.{born}.{run}"),"last":last});
    }
    /// Run a handler and record its time. Returns what it threw.
    async fn hand_over(
        &mut self,
        key: &str,
        slot: &str,
        mut request: Value,
        count: usize,
    ) -> Result<Option<String>> {
        let types = request["rows"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|row| row["context"]["documentType"].as_str())
            .map(str::to_owned)
            .collect::<Vec<_>>();
        let replay = request["rows"][0]["replay"] == true;
        let ordinal = |row: Option<&Value>| {
            row.and_then(|row| row["context"]["ordinal"].as_u64())
                .unwrap_or(self.cp.ordinal)
        };
        let rows = request["rows"].as_array();
        let mut own = Measurement::new(replay, 0.);
        own.from = ordinal(rows.and_then(|r| r.first())).saturating_sub(1);
        own.to = ordinal(rows.and_then(|r| r.last()));
        let place = request["position"]["key"].as_str().map(str::to_owned);
        if let Some(place) = &place
            && !self.sessions().confirmed.remove(place)
        {
            request["position"]["check"] = json!(true);
            request["position"]["head"] = json!(self.runner.reactor.store().head().await?);
        }
        let start = Instant::now();
        let (_, error) = self.call(request, count).await?;
        if let Some(place) = place.filter(|_| error.is_none()) {
            self.sessions().confirmed.insert(place);
        }
        own.processed(&types, start, error.is_none());
        self.measurement.processed(&types, start, error.is_none());
        let id = self.drives[key].processor_id(self.runner.name(), slot);
        self.runner.record_timing(&id).record(own, error.is_none());
        if error.is_none() {
            self.cp.processed += count as u64;
            self.count += count;
        }
        Ok(error)
    }
    /// Ask the guest. The lease is renewed while a long batch runs.
    async fn call(&mut self, request: Value, count: usize) -> Result<(Value, Option<String>)> {
        let limit = self
            .runner
            .timeout
            .min(self.host.timeout())
            .saturating_mul(count.max(1) as u32)
            .min(MAX_BATCH_TIME.max(self.runner.timeout));
        // Many short calls can also take longer than the lease.
        let store = self.runner.reactor.store();
        if self.renewed.elapsed() >= Duration::from_millis(self.runner.ttl() / 3) {
            *self.lease = store.renew_lease(self.lease, self.runner.ttl()).await?;
            self.renewed = Instant::now();
        }
        let host = self.host;
        host.ready().await?;
        let answer = crate::deadline(limit, host.request(request, limit));
        tokio::pin!(answer);
        let answer = loop {
            tokio::select! {
                biased;
                answer=&mut answer=>break answer,
                _=ph_rt::time::sleep(Duration::from_millis(self.runner.ttl() / 3))=>{
                    *self.lease = store.renew_lease(self.lease, self.runner.ttl()).await?;
                    self.renewed = Instant::now();
                }
            }
        };
        let failure = match answer {
            None => Ok((
                Value::Null,
                Some(format!("processor deadline of {limit:?} exceeded")),
            )),
            Some(Err(error)) if error.downcast_ref::<HandlerFailed>().is_some() => {
                Ok((Value::Null, Some(error.to_string())))
            }
            Some(Err(error)) => Err(error),
            Some(Ok(answer)) => {
                let error = answer["error"].as_str().map(str::to_owned);
                match error {
                    Some(error) if answer["conflict"] == true => Err(TablesConflict(error).into()),
                    error => Ok((answer, error)),
                }
            }
        };
        match failure {
            // It can be a write that a drive refused on its way to another
            // object. The handler gets the same operations again.
            Ok((_, Some(error))) if self.runner.reactor.refuses_writes() => {
                Err(Fault::DRIVE_MOVING.because(error).into())
            }
            failure => failure,
        }
    }

    async fn save_if_due(&mut self) -> Result<()> {
        if self.saved_at.elapsed() >= SAVE_INTERVAL {
            self.save().await?;
        }
        Ok(())
    }
    async fn save(&mut self) -> Result<()> {
        if self.dirty.is_empty()
            && self.ahead.is_empty()
            && self.erased.is_empty()
            && !self.old.values().any(|old| old.changed)
            && self.saved == (self.cp.ordinal, self.cp.purges_through)
        {
            return Ok(());
        }
        self.write().await
    }
    async fn write(&mut self) -> Result<()> {
        let mut batch = Commit::default();
        let prefix = prefix(self.runner.name());
        for id in std::mem::take(&mut self.erased) {
            let old = self.drives.iter().filter(|(_, drive)| drive.earlier);
            let old: Vec<_> = old.map(|(key, _)| key.clone()).collect();
            if !old.is_empty() {
                // On every branch of the document.
                let name = earlier::progress_prefix(&id);
                self.old.retain(|key, _| !key.starts_with(&name));
                for key in self.runner.progress(&name).await? {
                    batch.delete(earlier::PROGRESS, key);
                }
            }
            for key in old {
                let name = self.drives[&key].earlier_key();
                if let Some(row) = self.earlier_row(&key).await?
                    && row.forget(&id)
                {
                    batch.put(earlier::DRIVES, format!("{prefix}{name}"), json!(row));
                }
            }
        }
        for (name, old) in self.old.iter_mut().filter(|(_, old)| old.changed) {
            batch.put(
                earlier::PROGRESS,
                format!("{prefix}{name}"),
                json!(old.done),
            );
            old.changed = false;
        }
        // From now on a stored place is ahead, so its end has to be stored too.
        self.dirty.append(&mut self.ahead);
        for key in &self.dirty {
            match self.drives.get_mut(key) {
                Some(drive) => put_drive(&mut batch, &prefix, key, drive),
                None => {
                    batch.delete(crate::records::DRIVES, format!("{prefix}{key}"));
                }
            }
        }
        for name in std::mem::take(&mut self.ended) {
            batch.delete(earlier::DRIVES, format!("{prefix}{name}"));
        }
        self.runner
            .persist(self.lease, &mut self.revision, &self.cp, batch)
            .await?;
        self.early.append(&mut self.dirty);
        self.saved = (self.cp.ordinal, self.cp.purges_through);
        self.saved_at = Instant::now();
        Ok(())
    }
}

/// Whether this operation deletes the drive.
fn deletes(drive: &Drive, row: &Row) -> bool {
    let context = &row.context;
    row.operation.action.kind == "DELETE_DOCUMENT"
        && context.document_id == drive.id
        && context.branch == drive.branch
        && applied(&row.operation)
}
fn payload(row: &Row, replay: bool) -> Result<Value> {
    let mut value = json!(row);
    ph_wire::expand_signatures(&mut value["operation"]["action"])?;
    value["replay"] = json!(replay);
    Ok(value)
}

/// The state of one processor, for inspection and metrics.
#[derive(Clone, Debug)]
pub struct RecordStatus {
    pub processor_id: String,
    pub name: String,
    pub drive_id: String,
    pub index: usize,
    pub ordinal: u64,
    pub error: Option<String>,
    pub error_at_ms: Option<u64>,
    pub floor: u64,
    pub run_from: u64,
    pub clearable: bool,
}
impl RecordStatus {
    pub fn status(&self) -> &'static str {
        if self.error.is_some() {
            "errored"
        } else {
            "active"
        }
    }
    pub fn phase(&self, head: u64) -> &'static str {
        match self.error {
            Some(_) => "errored",
            None if self.ordinal < head => "catching-up",
            None => "live",
        }
    }
}

/// Operator controls for the records of a factory.
impl Runner {
    /// Each processor with its position. A factory without processors, or a
    /// processor that is not a factory, has one entry under its own name.
    pub async fn records(&self) -> Result<Vec<RecordStatus>> {
        let checkpoint = self.checkpoint().await?;
        let drives = self.drives(&checkpoint).await?.drives;
        let sessions = lock(&self.sessions);
        let mut result = Vec::new();
        for (key, drive) in &drives {
            for (slot, record) in &drive.records {
                let bound = sessions.descriptor(key, slot);
                let failure = record.error.as_ref().or(drive.failure.as_ref());
                result.push(RecordStatus {
                    processor_id: drive.processor_id(self.name(), slot),
                    name: record.name.clone().unwrap_or_else(|| slot.clone()),
                    drive_id: drive.id.clone(),
                    index: record.index,
                    ordinal: record.ordinal(checkpoint.ordinal),
                    error: failure.map(|f| f.message.clone()),
                    error_at_ms: failure.map(|f| f.at_ms),
                    floor: record.floor,
                    run_from: record.run_from,
                    clearable: bound.map_or(record.clearable, |bound| bound.clearable),
                });
            }
            if let (Some(failure), true) = (&drive.failure, drive.records.is_empty()) {
                result.push(RecordStatus {
                    processor_id: drive.processor_id(self.name(), "0"),
                    name: self.name().to_owned(),
                    drive_id: drive.id.clone(),
                    index: 0,
                    ordinal: drive.joined.unwrap_or(checkpoint.ordinal),
                    error: Some(failure.message.clone()),
                    error_at_ms: Some(failure.at_ms),
                    floor: 0,
                    run_from: 0,
                    clearable: false,
                });
            }
        }
        if result.is_empty() {
            let failure = self.timing.failure();
            result.push(RecordStatus {
                processor_id: self.name().to_owned(),
                name: self.name().to_owned(),
                drive_id: String::new(),
                index: 0,
                ordinal: checkpoint.ordinal,
                error_at_ms: failure.as_ref().map(|f| f.at_ms),
                error: failure.map(|f| f.message),
                floor: 0,
                run_from: self.timing.run_from(),
                clearable: true,
            });
        }
        Ok(result)
    }
    /// The position of the processor that is furthest behind.
    pub async fn lowest(&self) -> Result<u64> {
        let records = self.records().await?;
        Ok(records.iter().map(|r| r.ordinal).min().unwrap_or_default())
    }
    /// The runner of a processor, by its id or the name of its factory.
    pub async fn owner_of(runners: &[Runner], processor_id: &str) -> Result<Runner> {
        for runner in runners {
            if runner.name() == processor_id
                || runner
                    .records()
                    .await?
                    .iter()
                    .any(|r| r.processor_id == processor_id)
            {
                return Ok(runner.clone());
            }
        }
        anyhow::bail!("ProcessorNotFoundError")
    }
    /// The earliest position that a processor can replay from.
    pub async fn first_ordinal(&self, processor_id: &str) -> Result<u64> {
        let records = self.records().await?;
        let record = records.iter().find(|r| r.processor_id == processor_id);
        Ok(record.map_or(0, |r| r.floor))
    }
    /// Deliver again from an earlier position, or from the start after a
    /// clear. The name of a factory selects all its processors.
    pub async fn rerun(&self, processor_id: &str, from: u64, clear: bool) -> Result<()> {
        match (processor_id == self.name(), clear) {
            (true, true) => self.reset().await,
            (true, false) => self.rewind(from).await,
            (false, true) => self.reset_record(processor_id).await,
            (false, false) => self.rewind_record(processor_id, from).await,
        }
    }

    /// Run the factory of a drive again, in the next step.
    pub(crate) fn reopen(&self, key: &str) {
        let mut sessions = lock(&self.sessions);
        sessions.drives.remove(key);
        sessions.kept = None;
    }
    /// A clear of the whole factory must reach everything it derived.
    pub(crate) fn ensure_clearable(&self) -> Result<()> {
        for (key, records) in &lock(&self.sessions).drives {
            let mut all = records.iter().flat_map(|opened| &opened.records);
            anyhow::ensure!(
                records.is_some() && all.all(|record| record.clearable),
                Fault::BAD_USER_INPUT.because(format!(
                    "cannot clear {}: a processor of drive {} has no clear() or is not running",
                    self.name(),
                    key
                ))
            );
        }
        Ok(())
    }
    async fn edit(
        &self,
        change: impl FnOnce(&mut Drives, &Checkpoint) -> Result<BTreeSet<String>>,
    ) -> Result<()> {
        let mut lease = self.acquire().await?;
        let result = async {
            let (mut revision, mut cp, _) = self.enter(&mut lease).await?;
            let mut drives = self
                .converted_drives(&mut lease, &mut revision, &mut cp)
                .await?;
            let mut batch = Commit::default();
            let prefix = prefix(self.name());
            for key in change(&mut drives, &cp)? {
                let drive = drives.get_mut(&key).context("unknown drive")?;
                put_drive(&mut batch, &prefix, &key, drive);
            }
            self.persist(&mut lease, &mut revision, &cp, batch).await
        }
        .await;
        let release = self.reactor.store().release_lease(&lease).await;
        result?;
        release?;
        lock(&self.sessions).waiting = true;
        self.wake();
        Ok(())
    }

    /// Clear an error, or all errors of the factory if its name is given. The
    /// failed batch and everything after it is delivered again, in order.
    pub async fn retry(&self, processor_id: &str) -> Result<()> {
        let _exclusive = self.exclusive.lock().await;
        if self.processor.factory()?.is_none() {
            self.wake();
            return Ok(());
        }
        self.edit(|drives, cp| {
            let mut changed = BTreeSet::new();
            for (key, drive) in drives {
                let removed = drive.removal.is_some();
                let names: BTreeSet<_> = drive
                    .records
                    .keys()
                    .map(String::as_str)
                    .chain(["0"])
                    .filter(|slot| {
                        processor_id == self.name()
                            || drive.processor_id(self.name(), slot) == processor_id
                    })
                    .map(str::to_owned)
                    .collect();
                let failed = drive.failure.is_some();
                for (slot, record) in &mut drive.records {
                    if names.contains(slot) && record.error.take().is_some() {
                        record.run_from = record.ordinal(cp.ordinal);
                        changed.insert(key.clone());
                    }
                }
                if !names.is_empty() && (failed || removed) {
                    // The factory runs again. Its failure stays until it does.
                    lock(&self.sessions).drives.remove(key);
                    changed.insert(key.clone());
                }
            }
            Ok(changed)
        })
        .await
    }

    /// Move one processor back to an earlier position, within its floor.
    async fn rewind_record(&self, processor_id: &str, from: u64) -> Result<()> {
        let _exclusive = self.exclusive.lock().await;
        let markers = self.reactor.markers().await?;
        self.edit(|drives, cp| {
            let (key, slot) = find(drives, self.name(), processor_id)?;
            let drive = drives.get_mut(&key).context("ProcessorNotFoundError")?;
            let owing = drive.removal.is_some() || drive.failure.is_some();
            let record = drive
                .records
                .get_mut(&slot)
                .context("ProcessorNotFoundError")?;
            let last = record.ordinal(cp.ordinal);
            anyhow::ensure!(
                (record.floor..=last).contains(&from),
                Fault::BAD_USER_INPUT.because(format!(
                    "processor can replay from ordinal {} to {last}, not {from}",
                    record.floor
                ))
            );
            record.rewind(from, &known(&markers, cp));
            if owing {
                self.reopen(&key);
            }
            Ok(BTreeSet::from([key]))
        })
        .await
    }

    /// Clear what one processor derived, together with the processors that
    /// share it, and replay them from their floors.
    async fn reset_record(&self, processor_id: &str) -> Result<()> {
        let _exclusive = self.exclusive.lock().await;
        let host = self
            .processor
            .factory()?
            .context("ProcessorNotFoundError")?;
        if host.on_demand().is_some() {
            let mut lease = self.acquire().await?;
            let opened = self.open_drives(host.as_ref(), &mut lease).await;
            let release = self.reactor.store().release_lease(&lease).await;
            opened?;
            release?;
        }
        let drives = self.drives(&self.checkpoint().await?).await?.drives;
        let (key, slot) = find(&drives, self.name(), processor_id)?;
        let bound = lock(&self.sessions)
            .descriptor(&key, &slot)
            .context("the processor is not running")?;
        anyhow::ensure!(
            bound.clearable,
            Fault::BAD_USER_INPUT.because(format!(
                "cannot clear processor {processor_id}: it has no clear()"
            ))
        );
        let drive = &drives[&key];
        let request = json!({"method":"clearProcessor","slots":bound.shares,
            "drive":{"id":drive.id,"branch":drive.branch}});
        let limit = self.timeout.min(host.timeout());
        let answer = crate::deadline(limit, host.request(request, limit))
            .await
            .context("processor clear deadline exceeded")??;
        if let Some(message) = answer["error"].as_str() {
            anyhow::bail!("processor clear failed: {message}");
        }
        self.edit(|drives, _| {
            let drive = drives.get_mut(&key).context("ProcessorNotFoundError")?;
            for slot in &bound.shares {
                if let Some(record) = drive.records.get_mut(slot) {
                    record.rewind(record.floor, &[]);
                }
            }
            Ok(BTreeSet::from([key]))
        })
        .await
    }

    /// Wait until a processor passed `target` or stopped with an error.
    pub async fn wait_for(&self, processor_id: &str, target: u64, limit: Duration) -> Result<()> {
        if processor_id == self.name() {
            self.wait_through(target, limit).await?;
            return Ok(());
        }
        let wait = async {
            loop {
                {
                    let _complete = self.exclusive.lock().await;
                    let done = self
                        .records()
                        .await?
                        .iter()
                        .filter(|r| r.processor_id == processor_id)
                        .all(|r| r.error.is_some() || r.ordinal >= target);
                    if done {
                        return Ok(());
                    }
                }
                ph_rt::time::sleep(Duration::from_millis(20)).await;
            }
        };
        crate::deadline(limit, wait).await.unwrap_or(Ok(()))
    }

    /// Open the processors of every drive, so that a clear reaches them all.
    pub(crate) async fn open_drives(
        &self,
        host: &dyn FactoryHost,
        lease: &mut Lease,
    ) -> Result<()> {
        let mut measurement = Measurement::new(true, 0.);
        let budget = Budget::unlimited();
        let mut pass = Pass::open(self, host, lease, &mut measurement, &budget).await?;
        let through = pass.cp.purges_through.unwrap_or_default();
        pass.find_drives(&[], through).await?;
        if host.on_demand().is_some() {
            // The guest may have forgotten what this process still knows.
            lock(&self.sessions).drives.clear();
            pass.active = pass.drives.keys().cloned().collect();
        }
        pass.bind().await?;
        pass.save().await
    }
}
/// The purges that the processors already know. A later one comes with the feed.
pub(crate) fn known(markers: &[PurgeRecord], cp: &Checkpoint) -> Vec<PurgeRecord> {
    let through = cp.purges_through.unwrap_or(u64::MAX);
    let markers = markers.iter().filter(|m| m.ordinal <= through);
    markers.cloned().collect()
}
fn find(drives: &Drives, factory: &str, processor_id: &str) -> Result<(String, String)> {
    drives
        .iter()
        .find_map(|(key, drive)| {
            let mut slots = drive.records.keys();
            slots
                .find(|slot| drive.processor_id(factory, slot) == processor_id)
                .map(|slot| (key.clone(), slot.clone()))
        })
        .context("ProcessorNotFoundError")
}
