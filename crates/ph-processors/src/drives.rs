//! Delivery for a processor factory. The factory's checkpoint follows the
//! feed for all drives. A record that throws is parked with its own position,
//! so the other records and drives go on.
use crate::{
    DriveFactory, FactoryHost, HandlerFailed, Result, Runner, Value, json,
    members::{Branch, Change, Members},
    processor::{ACKS, Checkpoint},
    records::{
        Cursor, DRIVES, Descriptor, Drive, Drives, Failure, Positions, Record, advance, applied,
        erased_header, load, marker_row, prefix,
    },
    timing::{Measurement, now},
};
use anyhow::Context;
use ph_drive::CHILD;
use ph_sdk::{
    Document, DocumentKey, Filter, OperationFilter,
    reactor::{PurgeRecord, Row, event_row},
};
use ph_store::{Commit, Event, Lease};
use ph_wire::Fault;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, MutexGuard, atomic::Ordering},
    time::Duration,
};
use web_time::Instant;

/// TypeScript merges waiting operations into batches of this size.
const BATCH_ROWS: usize = 500;
const BATCH_BYTES: usize = 4 * 1024 * 1024;
/// A handler gets its time per operation, up to this limit per batch.
const MAX_BATCH_TIME: Duration = Duration::from_secs(300);
const SAVE_INTERVAL: Duration = Duration::from_secs(1);

/// The processors that this process made, by drive. None is a drive whose
/// factory threw or whose processors are closed. Only a retry opens it again.
#[derive(Default)]
pub(crate) struct Sessions {
    started: bool,
    drives: BTreeMap<String, Option<Arc<Vec<Descriptor>>>>,
    /// More is waiting than the feed after the checkpoint.
    pub waiting: bool,
    /// What the last pass knew, so that an event reads only its own drives.
    kept: Option<Kept>,
}
/// Everything here is stored too. It is read again when another writer moved
/// the checkpoint, and after a pass that failed.
struct Kept {
    revision: u64,
    drives: Drives,
    active: BTreeSet<String>,
    members: Members,
}
impl Sessions {
    pub fn descriptor(&self, drive: &str, slot: &str) -> Option<Descriptor> {
        let records = self.drives.get(drive)?.as_ref()?;
        records.iter().find(|d| d.slot == slot).cloned()
    }
}
fn lock(sessions: &Mutex<Sessions>) -> MutexGuard<'_, Sessions> {
    sessions.lock().unwrap_or_else(|e| e.into_inner())
}

#[derive(Clone)]
struct Item {
    /// The feed position that produced this row. A late link also delivers
    /// the older operations of the linked document.
    feed: u64,
    row: Arc<Row>,
    replay: bool,
}

pub(crate) struct Pass<'a> {
    runner: &'a Runner,
    host: &'a dyn FactoryHost,
    lease: &'a mut Lease,
    measurement: &'a mut Measurement,
    revision: u64,
    cp: Checkpoint,
    saved: u64,
    saved_at: Instant,
    drives: Drives,
    dirty: BTreeSet<String>,
    acks: Vec<(String, u64)>,
    /// The drives that can need work without a new event.
    active: BTreeSet<String>,
    members: Members,
    pub count: usize,
}
impl<'a> Pass<'a> {
    pub async fn open(
        runner: &'a Runner,
        host: &'a dyn FactoryHost,
        lease: &'a mut Lease,
        measurement: &'a mut Measurement,
    ) -> Result<Self> {
        let (revision, cp, installed) = runner.load().await?;
        let kept = lock(&runner.sessions).kept.take();
        let kept = match kept.filter(|kept| kept.revision == revision) {
            Some(kept) => kept,
            None => {
                let drives = load(runner.reactor.store().as_ref(), runner.name()).await?;
                Kept {
                    revision,
                    active: drives.keys().cloned().collect(),
                    drives,
                    members: Members::default(),
                }
            }
        };
        let mut pass = Self {
            drives: kept.drives,
            active: kept.active,
            members: kept.members,
            saved: cp.ordinal,
            saved_at: Instant::now(),
            runner,
            host,
            lease,
            measurement,
            revision,
            cp,
            dirty: BTreeSet::new(),
            acks: Vec::new(),
            count: 0,
        };
        // The installation boundary belongs to the first run, even if there
        // is nothing to deliver or the first handler fails.
        if !installed {
            pass.write().await?;
        }
        if pass.cp.state.get("positions").is_some() {
            pass.migrate().await?;
        }
        Ok(pass)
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
        result?;
        saved?;
        if first {
            self.sessions().started = true;
        }
        let mut active = std::mem::take(&mut self.active);
        active.retain(|key| self.drives.contains_key(key) && !self.at_rest(key));
        let kept = Kept {
            revision: self.revision,
            drives: std::mem::take(&mut self.drives),
            active,
            members: std::mem::take(&mut self.members),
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
    async fn advance(&mut self) -> Result<()> {
        let store = self.runner.reactor.store();
        let high = store.head().await?;
        let read = Instant::now();
        let page = store.feed(self.cp.ordinal, self.runner.page_size).await?;
        self.measurement.read(read, page.len());
        let end = match page.last() {
            Some(last) if page.len() == self.runner.page_size as usize => last.ordinal,
            last => high.max(last.map_or(0, |e| e.ordinal)),
        };
        let markers = self.unacknowledged().await?;
        let requested = self.runner.replay_requested.load(Ordering::Acquire);
        let told = std::mem::take(&mut self.sessions().waiting);
        let idle = self.sessions().started && !requested && !told && !self.waiting();
        if page.is_empty() && markers.is_empty() && idle {
            self.cp.ordinal = self.cp.ordinal.max(end);
            return Ok(());
        }
        // The feed is ahead of the documents until they are projected, and
        // the documents say which drive a row belongs to.
        if self.runner.reactor.projections_enabled() {
            self.runner.reactor.project_pending().await?;
        }
        let rows = self.rows(page).await?;
        self.read_drives(&rows, !markers.is_empty()).await?;
        self.owe(&markers);
        self.bind().await?;
        self.settle().await?;
        self.deliver_page(&rows, end).await?;
        self.remove_drives().await?;
        // A live page does not wait for the records that are behind.
        if self.measurement.replay {
            self.catch_up().await?;
        }
        Ok(())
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

    /// Versions before this layout kept one state for all drives. Their
    /// records continue where that state stopped, with the same positions.
    async fn migrate(&mut self) -> Result<()> {
        let at = self.cp.ordinal;
        let old: BTreeMap<String, Positions> =
            serde_json::from_value(self.cp.state["positions"].clone())?;
        let mut drives = Drives::new();
        for (storage_key, positions) in old {
            let key = DocumentKey::from_storage_key(&storage_key)?;
            let cursor = Cursor {
                ordinal: at,
                positions,
            };
            let mut drive = Drive::new(&key, "", cursor);
            // The old version skipped a deletion that no filter selected.
            if self.host.get(&key).await?.is_none() {
                drive.removal = self.deleted_at(&key).await?.filter(|n| *n <= at);
            }
            drives.insert(storage_key, drive);
        }
        for marker in self.runner.reactor.markers().await? {
            if self.factory().types.contains(marker.document_type()) {
                let key = DocumentKey::main(marker.document_id());
                let cursor = Cursor {
                    ordinal: at,
                    ..Default::default()
                };
                drives
                    .entry(key.storage_key())
                    .or_insert_with(|| Drive::new(&key, marker.document_type(), cursor));
            }
        }
        self.dirty.extend(drives.keys().cloned());
        self.active.extend(drives.keys().cloned());
        self.drives.extend(drives);
        self.cp.state = json!({"installedAt":self.cp.state["installedAt"]});
        Ok(())
    }

    async fn deleted_at(&self, key: &DocumentKey) -> Result<Option<u64>> {
        let store = self.runner.reactor.store();
        let mut after = 0;
        let mut found = None;
        loop {
            let page = store
                .document(&key.document_id, &key.branch, after, 1024)
                .await?;
            let Some(last) = page.last() else {
                return Ok(found);
            };
            after = last.ordinal;
            for event in &page {
                let row = event_row(event)?;
                if row.operation.action.kind == "DELETE_DOCUMENT" && applied(&row.operation) {
                    found = Some(event.ordinal);
                }
            }
        }
    }

    /// Parse a page once for all drives, without the purged documents.
    async fn rows(&self, page: Vec<Event>) -> Result<Vec<Arc<Row>>> {
        let mut purged = BTreeMap::new();
        let mut rows = Vec::with_capacity(page.len());
        for event in &page {
            let id = &event.stream.document_id;
            if !purged.contains_key(id) {
                let gone = self.runner.reactor.store().is_purged(id).await?;
                purged.insert(id.clone(), gone);
            }
            if purged[id] {
                continue;
            }
            rows.push(Arc::new(event_row(event)?));
        }
        Ok(rows)
    }

    /// Learn what changed since the last pass, from the rows after it.
    async fn read_drives(&mut self, rows: &[Arc<Row>], purged: bool) -> Result<()> {
        let mut branches = BTreeSet::from(["main".to_owned()]);
        branches.extend(rows.iter().map(|row| row.context.branch.clone()));
        let reactor = &self.runner.reactor;
        let rebuilds = reactor.rebuilds().await?;
        // A process without projections can read a document of before a row.
        if purged || rebuilds != self.members.rebuilds || !reactor.projections_enabled() {
            self.members = Members {
                rebuilds,
                ..Default::default()
            };
        }
        if self.members.branches.is_empty() {
            branches.extend(self.drives.values().map(|drive| drive.branch.clone()));
        }
        let mut found = Vec::new();
        for branch in branches {
            if self.members.branches.contains_key(&branch) {
                continue;
            }
            let mut drives = Vec::new();
            for kind in &self.factory().types {
                let filter = Filter {
                    document_type: Some(kind.clone()),
                    branch: Some(branch.clone()),
                    include_deleted: true,
                    ..Default::default()
                };
                drives.extend(self.host.find(&filter).await?);
            }
            found.extend(drives.iter().map(Document::without_links));
            self.members.branches.insert(branch, Branch::new(drives));
        }
        let types = &self.host.factory().types;
        let changed = rows
            .iter()
            .filter(|row| types.contains(&row.context.document_type));
        let mut changes = BTreeMap::<DocumentKey, Change>::new();
        for row in changed {
            let context = &row.context;
            let key = DocumentKey::new(&context.document_id, &context.branch);
            changes.entry(key).or_default().add(row);
        }
        for (key, change) in changes {
            found.extend(self.members.refresh(reactor, &key, change).await?);
        }
        for doc in found {
            let key = doc.key();
            let name = key.storage_key();
            let kind = &doc.header.document_type;
            if let Some(drive) = self.drives.get_mut(&name) {
                drive.document_type.clone_from(kind);
            } else if !doc.deleted() {
                let cursor = Cursor {
                    ordinal: self.cp.ordinal,
                    ..Default::default()
                };
                self.dirty.insert(name.clone());
                self.active.insert(name.clone());
                self.drives.insert(name, Drive::new(&key, kind, cursor));
            }
        }
        Ok(())
    }

    /// Purges that this version has not recorded for its records yet.
    async fn unacknowledged(&self) -> Result<Vec<(PurgeRecord, String, u64)>> {
        let mut result = Vec::new();
        for id in self.runner.removed().await? {
            // Its own key, because older versions acknowledged a purge
            // without the operation that a TypeScript processor expects.
            let key = self.runner.effect_key(&id, "purge-operation");
            let prior = self.runner.reactor.store().get(ACKS, &key).await?;
            if prior.value.is_none()
                && let Some(marker) = self.runner.reactor.marker(&id).await?
            {
                result.push((marker, key, prior.revision));
            }
        }
        result.sort_by_key(|(marker, ..)| marker.ordinal);
        Ok(result)
    }
    /// Record a purge for every record before the first delivery, so that no
    /// failure or restart can lose it.
    fn owe(&mut self, markers: &[(PurgeRecord, String, u64)]) {
        for (marker, key, revision) in markers {
            let id = marker.document_id();
            for (key, drive) in &mut self.drives {
                drive.forget(id);
                if drive.id == id {
                    drive.remove_at(marker.ordinal);
                } else if drive.records.is_empty() {
                    drive.owed.insert(marker.ordinal, id.to_owned());
                } else {
                    for record in drive.records.values_mut() {
                        record.owed.insert(marker.ordinal, id.to_owned());
                    }
                }
                self.dirty.insert(key.clone());
            }
            self.acks.push((key.clone(), *revision));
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
                Some(Some(records)) => self.adopt(&key, &records),
                Some(None) => {}
                None => self.open_drive(&key).await?,
            }
        }
        Ok(())
    }
    async fn open_drive(&mut self, key: &str) -> Result<()> {
        let drive = &self.drives[key];
        let doc = self.members.document(&drive.key());
        let header = match doc {
            Some(doc) => doc.as_ph_document()["header"].clone(),
            None if drive.removal.is_some() => erased_header(drive),
            None => return Ok(()),
        };
        let request = json!({"method":"openDrive","app":self.factory().app,
            "host":self.host.describe()?,"drive":header});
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
                self.dirty.insert(key.to_owned());
                None
            }
            Ok(records) => {
                self.adopt(key, &records);
                Some(Arc::new(records))
            }
        };
        self.sessions().drives.insert(key.to_owned(), records);
        Ok(())
    }
    /// Match the stored records of a drive with the ones the factory made.
    fn adopt(&mut self, key: &str, made: &[Descriptor]) {
        let installed = self.cp.state["installedAt"].as_u64().unwrap_or_default();
        let at = self.cp.ordinal;
        let drive = self.drives.get_mut(key).expect("opened drive");
        if drive.failure.take().is_some() || drive.joined.is_some() {
            self.dirty.insert(key.to_owned());
        }
        if drive.removal.is_none() && !made.is_empty() {
            let count = drive.records.len();
            drive
                .records
                .retain(|slot, _| made.iter().any(|d| d.slot == *slot));
            if drive.records.len() != count {
                self.dirty.insert(key.to_owned());
            }
        }
        // A drive that is going gets no new records, except when the version
        // that knew it stored none.
        let add = drive.removal.is_none() || drive.joined.is_some();
        let joined = drive.joined.take().unwrap_or_default();
        let owed = std::mem::take(&mut drive.owed);
        if !owed.is_empty() {
            self.dirty.insert(key.to_owned());
        }
        for record in made {
            if !drive.records.contains_key(&record.slot) {
                if !add {
                    continue;
                }
                let floor = if record.current { installed } else { 0 };
                let mut cursor = joined.clone();
                cursor.ordinal = cursor.ordinal.max(floor.min(at));
                drive.records.insert(
                    record.slot.clone(),
                    Record {
                        floor,
                        run_from: cursor.ordinal,
                        cursor: (cursor.ordinal != at).then_some(cursor),
                        owed: owed.clone(),
                        ..Default::default()
                    },
                );
                self.dirty.insert(key.to_owned());
            }
            let stored = drive.records.get_mut(&record.slot).expect("adopted");
            if stored.index != record.index || stored.name != record.name {
                stored.index = record.index;
                stored.name.clone_from(&record.name);
                self.dirty.insert(key.to_owned());
            }
        }
    }

    /// The rows of a page that belong to one drive. Stops at the deletion of
    /// the drive itself, which is delivered last and to every record.
    async fn collect(
        &self,
        key: &DocumentKey,
        rows: &[Arc<Row>],
        positions: &mut Positions,
        replay: bool,
    ) -> Result<(Vec<Item>, Option<u64>)> {
        let mut items = Vec::new();
        let Some(members) = self
            .members
            .branches
            .get(&key.branch)
            .and_then(|branch| branch.members.get(&key.document_id))
        else {
            return Ok((items, None));
        };
        for row in rows {
            let context = &row.context;
            let action = &row.operation.action;
            let deletion = action.kind == "DELETE_DOCUMENT";
            // A delete may have removed the link before its command reaches
            // the feed. A document that was delivered still owes its end.
            if context.branch != key.branch
                || !(members.contains(&context.document_id)
                    || deletion && positions.contains_key(&context.document_id))
            {
                continue;
            }
            let at = context.ordinal;
            if deletion_of(key, row).is_some() {
                return Ok((items, Some(at)));
            }
            if action.kind == "ADD_RELATIONSHIP"
                && matches!(
                    action.input["relationshipType"].as_str(),
                    Some("child" | CHILD)
                )
                && applied(&row.operation)
                && let Some(id) = action.input["targetId"].as_str()
            {
                let child = DocumentKey::new(id, &key.branch);
                let after = positions.get(id).copied().unwrap_or_default();
                if self.host.get(&child).await?.is_some() {
                    let mut history = self
                        .host
                        .operations(&child, &OperationFilter::default())
                        .await?;
                    history.sort_by_key(|row| row.context.ordinal);
                    for old in history
                        .into_iter()
                        .filter(|r| r.context.ordinal > after && r.context.ordinal < at)
                    {
                        advance(positions, &old);
                        items.push(Item {
                            feed: at,
                            row: Arc::new(old),
                            replay: true,
                        });
                    }
                }
            }
            advance(positions, row);
            items.push(Item {
                feed: at,
                row: row.clone(),
                // Only what was already there when this process started is
                // rebuilt with the replay mode of the record.
                replay: replay || at <= self.factory().opened,
            });
        }
        Ok((items, None))
    }

    /// The drives that contain a document of these rows, and the ones that can
    /// need work without a new event.
    fn receivers(&self, rows: &[Arc<Row>]) -> BTreeSet<String> {
        let mut keys = self.active.clone();
        for row in rows {
            let context = &row.context;
            let owners = self
                .members
                .branches
                .get(&context.branch)
                .and_then(|branch| branch.owners.get(&context.document_id));
            for id in owners.into_iter().flatten() {
                keys.insert(DocumentKey::new(id, &context.branch).storage_key());
            }
            if row.operation.action.kind == "DELETE_DOCUMENT" {
                let had = self.drives.iter().filter(|(_, drive)| {
                    drive.branch == context.branch
                        && (drive.id == context.document_id
                            || drive.positions.contains_key(&context.document_id))
                });
                keys.extend(had.map(|(key, _)| key.clone()));
            }
        }
        keys.retain(|key| self.drives.contains_key(key));
        keys
    }

    /// One page for every record that follows the checkpoint.
    async fn deliver_page(&mut self, rows: &[Arc<Row>], end: u64) -> Result<()> {
        let start = self.cp.ordinal;
        let mut finished = Vec::new();
        for key in self.receivers(rows) {
            self.active.insert(key.clone());
            let drive = &self.drives[&key];
            if drive.removal.is_some() {
                continue;
            }
            if drive.records.is_empty() {
                // Its factory can still fail, but the deletion is owed.
                if let Some(at) = rows.iter().find_map(|row| deletion_of(&drive.key(), row)) {
                    finished.push((key.clone(), drive.positions.clone(), Some(at)));
                }
                continue;
            }
            let base = drive.positions.clone();
            let mut positions = base.clone();
            let (items, removal) = self
                .collect(&drive.key(), rows, &mut positions, false)
                .await?;
            for slot in self.slots(&key) {
                let bound = self.sessions().descriptor(&key, &slot);
                let record = self.record(&key, &slot);
                let from = record.cursor.as_ref().map(|c| c.ordinal);
                if record.error.is_some() || from.is_some_and(|n| n < start) {
                    continue;
                }
                let Some(bound) = bound else {
                    // Nobody can receive this page. Keep the place.
                    if from.is_none() {
                        record.cursor = Some(Cursor {
                            ordinal: start,
                            positions: base.clone(),
                        });
                        self.dirty.insert(key.clone());
                    }
                    continue;
                };
                let ahead = from.is_some();
                let from = from.unwrap_or(start);
                if self
                    .deliver(&key, &bound, &items, from, &base)
                    .await?
                    .is_some_and(|sent| sent > 0 || ahead)
                {
                    // Ahead of the checkpoint until the whole page is done.
                    self.record(&key, &slot).cursor = Some(Cursor {
                        ordinal: end.max(from),
                        positions: positions.clone(),
                    });
                    self.dirty.insert(key.clone());
                    self.save_if_due().await?;
                }
            }
            if positions != base || removal.is_some() {
                finished.push((key, positions, removal));
            }
        }
        self.cp.ordinal = end;
        for (key, positions, removal) in finished {
            let drive = self.drives.get_mut(&key).expect("delivered drive");
            drive.positions = positions;
            if let Some(ordinal) = removal {
                drive.remove_at(ordinal);
            }
            self.dirty.insert(key);
        }
        for key in &self.active {
            let records = self.drives.get_mut(key).map(|drive| &mut drive.records);
            for record in records.into_iter().flat_map(BTreeMap::values_mut) {
                if record.error.is_none()
                    && record.cursor.as_ref().is_some_and(|c| c.ordinal == end)
                {
                    record.cursor = None;
                }
            }
        }
        Ok(())
    }

    /// One page for each record that is behind the checkpoint.
    async fn catch_up(&mut self) -> Result<()> {
        let end = self.cp.ordinal;
        for key in self.active.clone() {
            if self.drives[&key].removal.is_some() {
                continue;
            }
            for slot in self.slots(&key) {
                let Some(bound) = self.sessions().descriptor(&key, &slot) else {
                    continue;
                };
                let record = self.record(&key, &slot);
                let Some(cursor) = record.cursor.clone().filter(|c| c.ordinal < end) else {
                    continue;
                };
                if record.error.is_some() {
                    continue;
                }
                let size = self.runner.page_size;
                let store = self.runner.reactor.store();
                let mut page = store.feed(cursor.ordinal, size).await?;
                let full = page.len() == size as usize;
                page.retain(|event| event.ordinal <= end);
                let to = match page.last() {
                    Some(last) if full => last.ordinal,
                    _ => end,
                };
                let rows = self.rows(page).await?;
                let mut positions = cursor.positions.clone();
                let drive = self.drives[&key].key();
                let (items, _) = self.collect(&drive, &rows, &mut positions, true).await?;
                if self
                    .deliver(&key, &bound, &items, cursor.ordinal, &cursor.positions)
                    .await?
                    .is_some()
                {
                    self.record(&key, &slot).cursor = (to < end).then_some(Cursor {
                        ordinal: to,
                        positions,
                    });
                }
                self.dirty.insert(key.clone());
                self.save_if_due().await?;
            }
        }
        Ok(())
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
        base: &Positions,
    ) -> Result<Option<usize>> {
        let floor = self.record(key, &bound.slot).floor;
        let mut wanted = items
            .iter()
            .enumerate()
            .filter(|(_, item)| {
                let context = &item.row.context;
                item.feed > from
                    && context.ordinal > floor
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
            let request = self.delivery(key, &bound.slot, rows)?;
            if let Some(message) = self.hand_over(key, &bound.slot, request, count).await? {
                let mut positions = base.clone();
                for item in &items[..first] {
                    advance(&mut positions, &item.row);
                }
                let cursor = Cursor {
                    ordinal: items[first].feed - 1,
                    positions,
                };
                self.park(key, &bound.slot, message, cursor);
                return Ok(None);
            }
            sent += count;
        }
        Ok(Some(sent))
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
                    if let Some(message) = self.hand_over(key, slot, request, 1).await? {
                        let drive = &self.drives[key];
                        let cursor = drive.records[slot].cursor.clone().unwrap_or(Cursor {
                            ordinal: self.cp.ordinal,
                            positions: drive.positions.clone(),
                        });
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
            let bound = self.sessions().drives.get(&key).cloned().flatten();
            let Some(bound) = bound else { continue };
            let row = self.removal_row(drive, ordinal).await?;
            for slot in self.slots(&key) {
                if self.record(&key, &slot).error.is_some() {
                    continue;
                }
                if !bound.iter().any(|d| d.slot == slot) {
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
                let request = self.delivery(&key, &slot, vec![payload(&row, false)?])?;
                match self.hand_over(&key, &slot, request, 1).await? {
                    Some(message) => {
                        let cursor = Cursor {
                            ordinal: ordinal - 1,
                            ..Default::default()
                        };
                        self.park(&key, &slot, message, cursor);
                    }
                    None => {
                        let drive = self.drives.get_mut(&key).expect("deleted drive");
                        drive.records.remove(&slot);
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
                self.drives.remove(&key);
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
    fn park(&mut self, key: &str, slot: &str, message: String, cursor: Cursor) {
        tracing::error!(
            processor = self.drives[key].processor_id(self.runner.name(), slot),
            error = %message,
            "a processor failed and is parked until it is retried"
        );
        self.record(key, slot).park(message, now(), cursor);
        self.dirty.insert(key.to_owned());
    }
    fn header(&self, key: &str) -> Value {
        let drive = &self.drives[key];
        self.members.document(&drive.key()).map_or_else(
            || erased_header(drive),
            |doc| doc.as_ph_document()["header"].clone(),
        )
    }
    fn delivery(&self, key: &str, slot: &str, rows: Vec<Value>) -> Result<Value> {
        Ok(
            json!({"method":"deliver","app":self.factory().app,"host":self.host.describe()?,
            "drive":self.header(key),"slot":slot,"rows":rows}),
        )
    }
    /// Run a handler and record its time. Returns what it threw.
    async fn hand_over(
        &mut self,
        key: &str,
        slot: &str,
        request: Value,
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
        let start = Instant::now();
        let (_, error) = self.call(request, count).await?;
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
        let host = self.host;
        host.ready().await?;
        let answer = crate::deadline(limit, host.request(request, limit));
        tokio::pin!(answer);
        let answer = loop {
            tokio::select! {
                biased;
                answer=&mut answer=>break answer,
                _=crate::pause(Duration::from_millis(self.runner.ttl() / 3))=>{
                    let store = self.runner.reactor.store();
                    *self.lease = store.renew_lease(self.lease, self.runner.ttl()).await?;
                }
            }
        };
        match answer {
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
                Ok((answer, error))
            }
        }
    }

    async fn save_if_due(&mut self) -> Result<()> {
        if self.saved_at.elapsed() >= SAVE_INTERVAL {
            self.save().await?;
        }
        Ok(())
    }
    async fn save(&mut self) -> Result<()> {
        if self.dirty.is_empty() && self.acks.is_empty() && self.cp.ordinal == self.saved {
            return Ok(());
        }
        self.write().await
    }
    async fn write(&mut self) -> Result<()> {
        let mut batch = Commit::default();
        let prefix = prefix(self.runner.name());
        for key in &self.dirty {
            let stored = format!("{prefix}{key}");
            match self.drives.get(key) {
                Some(drive) => batch.put(DRIVES, stored, json!(drive)),
                None => batch.delete(DRIVES, stored),
            };
        }
        for (key, revision) in &self.acks {
            batch
                .guard(ACKS, key, *revision)
                .put(ACKS, key, json!(true));
        }
        self.runner
            .persist(self.lease, &mut self.revision, &self.cp, batch)
            .await?;
        self.dirty.clear();
        self.acks.clear();
        self.saved = self.cp.ordinal;
        self.saved_at = Instant::now();
        Ok(())
    }
}

/// The position of the operation that deletes this drive.
fn deletion_of(drive: &DocumentKey, row: &Row) -> Option<u64> {
    let context = &row.context;
    (row.operation.action.kind == "DELETE_DOCUMENT"
        && context.document_id == drive.document_id
        && context.branch == drive.branch
        && applied(&row.operation))
    .then_some(context.ordinal)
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
        let drives = load(self.reactor.store().as_ref(), self.name()).await?;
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
                    clearable: bound.is_some_and(|b| b.clearable),
                });
            }
            if let (Some(failure), true) = (&drive.failure, drive.records.is_empty()) {
                result.push(RecordStatus {
                    processor_id: drive.processor_id(self.name(), "0"),
                    name: self.name().to_owned(),
                    drive_id: drive.id.clone(),
                    index: 0,
                    ordinal: drive
                        .joined
                        .as_ref()
                        .map_or(checkpoint.ordinal, |c| c.ordinal),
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
            let all = records.iter().flat_map(|r| r.iter()).all(|r| r.clearable);
            anyhow::ensure!(
                records.is_some() && all,
                Fault::BAD_USER_INPUT.because(format!(
                    "cannot clear {}: a processor of drive {} has no clear() or is not running",
                    self.name(),
                    DocumentKey::from_storage_key(key)?.document_id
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
            let (mut revision, cp, _) = self.load().await?;
            let mut drives = load(self.reactor.store().as_ref(), self.name()).await?;
            let mut batch = Commit::default();
            let prefix = prefix(self.name());
            for key in change(&mut drives, &cp)? {
                batch.put(DRIVES, format!("{prefix}{key}"), json!(drives[&key]));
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
                        record.run_from = record.cursor.as_ref().map_or(cp.ordinal, |c| c.ordinal);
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
            let base = drive.positions.clone();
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
            record.rewind(from, base, &markers);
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
        let drives = load(self.reactor.store().as_ref(), self.name()).await?;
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
            let base = drive.positions.clone();
            for slot in &bound.shares {
                if let Some(record) = drive.records.get_mut(slot) {
                    record.rewind(record.floor, base.clone(), &[]);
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
                crate::pause(Duration::from_millis(20)).await;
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
        let mut pass = Pass::open(self, host, lease, &mut measurement).await?;
        pass.read_drives(&[], false).await?;
        pass.bind().await?;
        pass.save().await
    }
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
