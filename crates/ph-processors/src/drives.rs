//! Delivery for a processor factory. The factory's checkpoint follows the
//! feed for all drives. A record that throws is parked with its own position,
//! so the other records and drives go on. One that is slow gets its own position
//! too, and the checkpoint goes on without it.
use crate::{
    DriveFactory, FactoryHost, Result, Runner, TablesConflict, Value,
    air::{Air, Answer, Flight, Id, Work},
    earlier::{self, is_link},
    hold::Hold,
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
use ph_store::{Commit, Event};
use ph_wire::Fault;
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::{Arc, Mutex, MutexGuard, atomic::Ordering},
    time::Duration,
};

/// TypeScript merges waiting operations into batches of this size.
const BATCH_ROWS: usize = 500;
const BATCH_BYTES: usize = 4 * 1024 * 1024;
/// A handler gets its time per operation, up to this limit per batch.
const MAX_BATCH_TIME: Duration = Duration::from_secs(300);
const SAVE_INTERVAL: Duration = Duration::from_secs(1);
/// How long a call of a replay keeps the turn for its factory.
const REPLAY: Duration = Duration::from_secs(2);
/// The pause of one record that the host cannot run now. It is also the time in
/// which a host ends a guest that keeps a call after its deadline.
const RETRY: Duration = Duration::from_secs(1);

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
#[derive(Clone)]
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
    /// The last pass left a place empty for a record that needs a turn for a
    /// replay.
    pub left: bool,
    /// The processors that go on by themselves, without a turn for a replay.
    pub slow: BTreeMap<Id, Slow>,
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
    fn object(&self, drive: &str, slot: &str) -> Option<&str> {
        let bound = self.drives.get(drive)?.as_ref()?.find(slot)?;
        bound.object.as_deref()
    }
    /// Both names are for one processor object. The guest started again between
    /// the drives that have the one and those that have the other.
    fn rename(&mut self, old: &str, new: &str) {
        let has = |bound: &Descriptor| bound.object.as_deref() == Some(old);
        for opened in self.drives.values_mut().flatten() {
            if opened.records.iter().any(has) {
                let records = Arc::make_mut(opened).records.iter_mut();
                for bound in records.filter(|bound| has(bound)) {
                    bound.object = Some(new.to_owned());
                }
            }
        }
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
    /// The position went into the store, and nothing else changed.
    pub fn stored(&mut self, before: u64, revision: u64) {
        if let Some(kept) = self.kept.as_mut().filter(|kept| kept.revision == before) {
            kept.revision = revision;
        }
    }
}
impl Opened {
    fn find(&self, slot: &str) -> Option<&Descriptor> {
        self.records.iter().find(|d| d.slot == slot)
    }
}
pub(crate) fn lock<T>(sessions: &Mutex<T>) -> MutexGuard<'_, T> {
    sessions.lock().unwrap_or_else(|e| e.into_inner())
}

#[derive(Clone)]
struct Item {
    feed: u64,
    row: Arc<Row>,
    replay: bool,
}

/// A part of the log for all processors that need it, without the purged
/// documents.
struct Page {
    /// Everything after `from` up to `to`.
    from: u64,
    to: u64,
    replay: bool,
    items: Vec<Item>,
}
/// The first operations of a page that a processor selects.
struct Batch {
    rows: Vec<Value>,
    first: usize,
    last: usize,
    /// It selects others after them.
    more: bool,
}
/// What some processors have to do before the pass goes on.
enum Goal {
    Open,
    Purges,
    Page(Page),
    /// One page for a processor that is behind the checkpoint.
    Behind,
    Removal,
    Close,
}
/// A processor whose call took longer than the page. It catches up by itself.
#[derive(Default)]
pub(crate) struct Slow {
    pub processor: String,
    pub ordinal: u64,
}

pub(crate) struct Pass<'a> {
    runner: &'a Runner,
    host: &'a dyn FactoryHost,
    lease: &'a mut Hold,
    measurement: &'a mut Measurement,
    budget: &'a Budget,
    air: &'a mut Air,
    /// How many calls can be open at once.
    places: usize,
    revision: u64,
    cp: Checkpoint,
    saved: (u64, Option<u64>),
    saved_at: Instant,
    /// The deliveries that the store knows of.
    saved_count: usize,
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
    /// The page of the feed is under way. A record without a place of its own
    /// gets it, so no other record may give its place up now.
    paging: bool,
    /// The last page before the checkpoint. The records of new drives begin
    /// together, so they can share it.
    behind: Option<Arc<Page>>,
    /// How far each record that is behind goes in this pass.
    reach: BTreeMap<Id, u64>,
    ready: bool,
    /// Why a call could not run. Its record keeps its place.
    refused: Option<anyhow::Error>,
    /// The reason counts for every call, so this pass begins no other one.
    away: bool,
    pub count: usize,
}
impl<'a> Pass<'a> {
    pub async fn open(
        runner: &'a Runner,
        host: &'a dyn FactoryHost,
        lease: &'a mut Hold,
        measurement: &'a mut Measurement,
        budget: &'a Budget,
        air: &'a mut Air,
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
            saved_count: 0,
            places: host.places().max(1),
            runner,
            host,
            lease,
            measurement,
            budget,
            air,
            revision,
            cp,
            dirty: BTreeSet::new(),
            ahead: BTreeSet::new(),
            early: BTreeSet::new(),
            ended: BTreeSet::new(),
            erased: Vec::new(),
            old: BTreeMap::new(),
            paging: false,
            behind: None,
            reach: BTreeMap::new(),
            ready: false,
            refused: None,
            away: false,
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
        // Such a record needs work without a new event if the page did not end.
        self.active.extend(self.early.iter().cloned());
        self.note_slow();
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
        self.refused.take().map_or(Ok(()), Err)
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
    /// False if the guest was left alone or the pass had to end, so maybe not
    /// every drive is open yet.
    async fn advance(&mut self) -> Result<bool> {
        if self.cp.clear {
            self.quiet().await?;
        }
        while let Some((id, flight, answer)) = self.air.take() {
            self.apply(id, flight, answer).await?;
        }
        if self.closing() {
            return Ok(false);
        }
        // The checkpoint can move now, and these calls belong to the old one.
        for id in self.air.ids() {
            self.leave(&id);
        }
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
            sessions.left = false;
            std::mem::take(&mut sessions.waiting)
        };
        let idle = self.sessions().started && !requested && !told && !self.waiting();
        let quiet = page.is_empty() && purges.markers.is_empty();
        if quiet && idle && self.unopened().is_empty() && self.late().is_empty() {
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
        if !self.bind().await? {
            return Ok(false);
        }
        if !same && self.unopened().is_empty() {
            self.cp.state[OPENED_BY] = json!(code);
            self.write().await?;
        }
        if self.cp.clear {
            self.ensure_open()?;
            // The clear is a commit of its own, and a purge comes only once.
            self.save().await?;
            self.renew().await?;
            let mut batch = Commit::default();
            self.runner.clear(&mut batch).await?;
            self.cp.clear = false;
            self.runner
                .persist(self.lease, &mut self.revision, &self.cp, batch)
                .await?;
        }
        Ok(self.settle().await?
            && self.deliver_page(items, end).await?
            && self.remove_drives().await?
            && self.resume().await?)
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
        let (quiet, room) = (self.air.count() == 0, self.has_room(1));
        self.active.iter().any(|key| {
            let Some(drive) = self.drives.get(key) else {
                return false;
            };
            let mut records = drive.records.iter();
            self.closable(&sessions, key)
                || records.any(|(slot, record)| {
                    let id = (key.clone(), slot.clone());
                    record.error.is_none()
                    && (drive.removal.is_some()
                        || !record.owed.is_empty()
                        || record.ordinal(self.cp.ordinal) < self.cp.ordinal)
                    && sessions.descriptor(key, slot).is_some()
                    // The next answer brings the pass back to these.
                    && room
                    && !self.air.flies(&id)
                    && !self.is_engaged(&sessions, &id)
                    && (quiet || !sessions.slow.contains_key(&id))
                })
        })
    }
    /// Whether every processor of a deleted drive has its last delivery, and
    /// only the end of them is left. One that failed does not count.
    fn closable(&self, sessions: &Sessions, key: &str) -> bool {
        let (drive, opened) = (&self.drives[key], sessions.opened(key));
        let mut records = drive.records.iter();
        drive.removal.is_some()
            && opened.is_some_and(|opened| {
                records.all(|(slot, record)| record.error.is_some() || opened.find(slot).is_none())
            })
            && !self.air.flies(&(key.to_owned(), String::new()))
    }
    /// The records that are behind and can go on now. The one whose last call is
    /// the longest ago comes first, so that no other ones can keep all places.
    /// After a start nobody knows the calls, and the lowest position is first.
    fn late(&self) -> Vec<Id> {
        let sessions = self.sessions();
        let mut late = Vec::new();
        for key in &self.active {
            let records = self.drives.get(key).map(|drive| &drive.records);
            for (slot, record) in records.into_iter().flatten() {
                let id = (key.clone(), slot.clone());
                if self.is_late(&sessions, &id) {
                    late.push((record.turn, record.ordinal(self.cp.ordinal), id));
                }
            }
        }
        late.sort();
        late.into_iter().map(|(.., id)| id).collect()
    }
    fn is_late(&self, sessions: &Sessions, id: &Id) -> bool {
        let (key, slot) = id;
        let Some(drive) = self.drives.get(key) else {
            return false;
        };
        drive.records.get(slot).is_some_and(|record| {
            let behind = record.ordinal(self.cp.ordinal) < self.cp.ordinal;
            let gone = drive.removal.is_some();
            let due = match sessions.slow.contains_key(id) {
                true => (behind || gone || !record.owed.is_empty()) && !self.air.is_paused(id),
                // The pass itself brings the rest to these.
                false => behind && !gone,
            };
            due && record.error.is_none()
                && sessions.descriptor(key, slot).is_some()
                && !self.air.flies(id)
                && !self.is_engaged(sessions, id)
        })
    }
    /// Keep for the waits where the slow records are, and forget the others.
    fn note_slow(&self) {
        let mut sessions = self.sessions();
        let mut slow = std::mem::take(&mut sessions.slow);
        slow.retain(|id, place| {
            let (key, slot) = id;
            let flies = self.air.flies(id);
            let Some(drive) = self.drives.get(key).filter(|_| !slot.is_empty()) else {
                *place = Slow {
                    processor: self.runner.name().to_owned(),
                    ordinal: 0,
                };
                return flies;
            };
            let Some(record) = drive.records.get(slot) else {
                return false;
            };
            let owed = record.owed.keys().next().copied();
            let next = [owed, drive.removal].into_iter().flatten().min();
            let at = record.ordinal(self.cp.ordinal);
            *place = Slow {
                processor: drive.processor_id(self.runner.name(), slot),
                ordinal: next.map_or(at, |next| at.min(next.saturating_sub(1))),
            };
            record.error.is_none() && (flies || record.cursor.is_some() || next.is_some())
        });
        sessions.slow = slow;
    }

    /// Whether this pass has to end, so that it begins no other call.
    fn closing(&self) -> bool {
        self.away
            || self.budget.stop().is_cancelled()
            || self.air.patience.is_some() && self.runner.is_called()
    }
    /// Whether there is a place for another call and so many more. A host with a
    /// single place has none to leave free.
    fn has_room(&self, free: usize) -> bool {
        let free = free.min(self.places - 1);
        self.air.count() + free < self.places && !self.air.is_alone()
    }
    /// Whether another call can begin and leave so many places free.
    fn has_place(&self, free: usize) -> bool {
        self.has_room(free) && !self.closing()
    }
    /// Whether the object of this processor works for another drive.
    fn is_engaged(&self, sessions: &Sessions, (key, slot): &Id) -> bool {
        let object = sessions.object(key, slot);
        object.is_some_and(|object| self.air.uses(object))
    }
    /// Wait for one more answer, but not for longer than `end`. The lease stays
    /// fresh meanwhile.
    async fn listen(&mut self, end: Option<Instant>) -> Result<()> {
        let mut wait = Duration::from_millis(self.runner.ttl() / 3);
        if let Some(end) = end {
            wait = wait.min(end.saturating_duration_since(Instant::now()));
        }
        tokio::select! {
            biased;
            () = self.air.landing() => {}
            () = ph_rt::time::sleep(wait) => {}
        }
        self.renew().await
    }
    /// Many short calls can also take longer than the lease.
    async fn renew(&mut self) -> Result<()> {
        self.runner.claim(self.lease, self.revision).await
    }
    /// Wait until no call is open. Nobody has looked at their answers then.
    pub async fn quiet(&mut self) -> Result<()> {
        while self.air.open() > 0 {
            self.listen(None).await?;
        }
        Ok(())
    }

    /// Let these records make their calls for one goal, and take turns. It ends
    /// without a call that takes too long, and the record of that call catches
    /// up by itself. False if the pass has to end.
    async fn work(&mut self, goal: &Goal, todo: Vec<Id>) -> Result<bool> {
        let mut todo = VecDeque::from(todo);
        let mut own = BTreeSet::new();
        let mut last = Instant::now();
        let behind = matches!(goal, Goal::Behind);
        loop {
            while self.has_place(0) {
                let next = {
                    let sessions = self.sessions();
                    let mut ids = todo.iter();
                    ids.position(|id| !self.is_engaged(&sessions, id))
                };
                let Some(id) = next.and_then(|n| todo.remove(n)) else {
                    break;
                };
                if self.begin(&id, goal).await? {
                    own.insert(id);
                    last = Instant::now();
                }
                self.save_if_due().await?;
            }
            let closing = self.closing();
            if own.is_empty() && (closing || todo.is_empty()) {
                return Ok(!closing);
            }
            if behind && own.is_empty() {
                // A call has to end first, and new edits do not wait for that.
                return Ok(true);
            }
            let Some((id, flight, answer)) = self.air.take() else {
                if closing {
                    return Ok(false);
                }
                // Others can still wait for a place, and a clear for every drive.
                let begun = {
                    let sessions = self.sessions();
                    todo.iter().all(|id| self.is_engaged(&sessions, id))
                };
                let end = match self.air.patience {
                    Some(_) if behind => Some(last + REPLAY),
                    Some(time) if begun && !self.cp.clear => Some(last + time),
                    _ => None,
                };
                if end.is_some_and(|end| Instant::now() >= end) {
                    for id in own.iter().chain(&todo) {
                        self.leave(id);
                    }
                    return Ok(true);
                }
                self.listen(end).await?;
                continue;
            };
            let done = self.apply(id.clone(), flight, answer).await?;
            if own.remove(&id) && !done {
                if self.air.flies(&id) {
                    own.insert(id);
                } else {
                    todo.push_back(id);
                }
            }
            self.save_if_due().await?;
        }
    }
    /// Begin the next call of a record. False if it has nothing left to do.
    async fn begin(&mut self, id: &Id, goal: &Goal) -> Result<bool> {
        let (key, slot) = id;
        match goal {
            Goal::Open => return self.begin_open(key).await,
            Goal::Close => {
                let request = json!({"method":"closeDrive","drive":self.header(key)});
                self.fly(id, request, 1, Work::Close).await?;
                return Ok(true);
            }
            _ => {}
        }
        let drive = self.drives.get(key);
        let record = drive.and_then(|drive| drive.records.get(slot));
        if record.is_none_or(|record| record.error.is_some()) {
            return Ok(false);
        }
        match goal {
            Goal::Page(page) => self.begin_batch(id, page).await,
            Goal::Behind => {
                let from = self.position(id);
                let to = self.reach.get(id).copied();
                if from >= to.unwrap_or(self.cp.ordinal) {
                    return Ok(false);
                }
                let page = self.page_behind(from, true).await?;
                self.reach.entry(id.clone()).or_insert(page.to);
                self.begin_batch(id, &page).await
            }
            Goal::Removal => Ok(self.begin_purge(id).await? || self.begin_removal(id).await?),
            _ => self.begin_purge(id).await,
        }
    }
    /// The pass goes on without the call of this record. If the record was not
    /// behind before, it catches up by itself.
    fn leave(&mut self, id: &Id) {
        let (key, slot) = id;
        let at = self.cp.ordinal;
        if !slot.is_empty() {
            let drive = self.drives.get_mut(key);
            let Some(record) = drive.and_then(|drive| drive.records.get_mut(slot)) else {
                return;
            };
            if record.cursor.is_some_and(|cursor| cursor < at) {
                return;
            }
            let kept = record.cursor.is_some();
            record.cursor.get_or_insert(at);
            if kept && self.sessions().slow.contains_key(id) {
                return;
            }
            self.touch(key);
        }
        self.sessions().slow.entry(id.clone()).or_default();
    }
    /// The records that are behind go on, each with its own calls. They leave one
    /// place free for the others. A slow one needs no turn for a replay.
    async fn resume(&mut self) -> Result<bool> {
        let replay = self.measurement.replay;
        // A call of this replay takes longer than its turn.
        let mut open = false;
        loop {
            for id in self.late() {
                if !self.has_place(1) {
                    break;
                }
                let slow = {
                    let sessions = self.sessions();
                    // The answer for another one can have changed it.
                    if !self.is_late(&sessions, &id) {
                        continue;
                    }
                    sessions.slow.contains_key(&id)
                };
                if slow {
                    self.begin_slow(&id).await?;
                } else if !replay {
                    if self.runner.can_replay() {
                        // This place is for it. The next pass is a replay.
                        self.sessions().left = true;
                        break;
                    }
                    continue;
                } else if open || self.reach.contains_key(&id) {
                    continue;
                } else if self.work(&Goal::Behind, vec![id.clone()]).await? {
                    open = self.air.flies(&id);
                } else {
                    return Ok(false);
                }
                self.budget.item();
                if self.budget.spent() {
                    break;
                }
            }
            if self.closing() {
                return Ok(false);
            }
            if self.air.patience.is_some() || self.air.count() == 0 {
                return Ok(true);
            }
            match self.air.take() {
                Some((id, flight, answer)) => {
                    self.apply(id, flight, answer).await?;
                }
                None => self.listen(None).await?,
            }
            self.save_if_due().await?;
        }
    }
    async fn begin_slow(&mut self, id: &Id) -> Result<bool> {
        if self.begin_purge(id).await? {
            return Ok(true);
        }
        let removal = self.drives[&id.0].removal;
        let end = removal.map_or(self.cp.ordinal, |at| {
            at.saturating_sub(1).min(self.cp.ordinal)
        });
        while self.position(id) < end {
            let page = self.page_behind(self.position(id), false).await?;
            if self.begin_batch(id, &page).await? {
                return Ok(true);
            }
            self.renew().await?;
        }
        Ok(removal.is_some() && self.begin_removal(id).await?)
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
    /// A page after `from`, which is before the checkpoint.
    async fn page_behind(&mut self, from: u64, replay: bool) -> Result<Arc<Page>> {
        let has = |page: &&Arc<Page>| page.replay == replay && (page.from..page.to).contains(&from);
        if let Some(page) = self.behind.as_ref().filter(has) {
            return Ok(page.clone());
        }
        // Only one of them stays in memory.
        self.behind = None;
        let end = self.cp.ordinal;
        let size = self.runner.page_size;
        let mut page = self.runner.reactor.store().feed(from, size).await?;
        let full = page.len() == size as usize;
        page.retain(|event| event.ordinal <= end);
        let to = match page.last() {
            Some(last) if full => last.ordinal,
            _ => end,
        };
        let items = self.items(page, replay).await?;
        let page = Arc::new(Page {
            from,
            to,
            replay,
            items,
        });
        self.behind = Some(page.clone());
        Ok(page)
    }

    /// Learn about new drives, from their creation. A process that starts looks
    /// at all of them once. `through` is the last purge that the drives get
    /// from their history. Later ones come with the feed.
    async fn find_drives(&mut self, items: &[Item], through: u64) -> Result<()> {
        let types = &self.host.factory().types;
        // The processors of a server belong to the server itself, so no
        // permission hides a drive from them. None may be missing.
        let view = self.runner.reactor.local().unrestricted().complete();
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
    /// False if the pass has to end.
    async fn bind(&mut self) -> Result<bool> {
        let first = !self.sessions().started;
        let mut todo = Vec::new();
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
                None => {
                    let id = (key, String::new());
                    if !self.air.flies(&id) && !self.air.is_paused(&id) {
                        todo.push(id);
                    }
                }
            }
        }
        self.work(&Goal::Open, todo).await
    }
    async fn begin_open(&mut self, key: &str) -> Result<bool> {
        let drive = &self.drives[key];
        let view = self.runner.reactor.local().unrestricted();
        let header = match view.outline(&drive.key(), true).await? {
            Some(doc) => doc.header_snapshot(),
            None if drive.removal.is_some() => erased_header(drive),
            None => {
                self.sessions().unread = true;
                return Ok(false);
            }
        };
        let request = json!({"method":"openDrive","app":self.factory().app,
            "host":self.host.describe()?,"drive":&header});
        let id = (key.to_owned(), String::new());
        self.fly(&id, request, 1, Work::Open { header }).await?;
        Ok(true)
    }
    fn opened(&mut self, key: &str, header: Value, made: std::result::Result<Value, String>) {
        let made = made.and_then(|answer| {
            serde_json::from_value::<Vec<Descriptor>>(answer["records"].clone())
                .map_err(|e| format!("invalid processor record: {e}"))
        });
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
    }
    /// Match the stored records of a drive with the ones the factory made.
    fn adopt(&mut self, key: &str, made: &[Descriptor]) {
        let installed = self.cp.state["installedAt"].as_u64().unwrap_or_default();
        let at = self.cp.ordinal;
        let on_demand = self.host.on_demand().is_some();
        let mut late = Vec::new();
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
                // The page that is under way began without it.
                if self.paging && start == at {
                    late.push((key.to_owned(), record.slot.clone()));
                }
                drive.records.insert(
                    record.slot.clone(),
                    Record {
                        floor,
                        run_from: start,
                        cursor: (self.paging || start != at).then_some(start),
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
        let mut sessions = self.sessions();
        for id in late {
            sessions.slow.entry(id).or_default();
        }
    }

    /// One page for every record that follows the checkpoint. Each drive has its
    /// own processors, and each of them gets all operations that its filter
    /// selects, also of other drives and of documents in no drive. False if the
    /// pass has to end before every record has the page.
    async fn deliver_page(&mut self, items: Vec<Item>, end: u64) -> Result<bool> {
        let start = self.cp.ordinal;
        let (mut todo, mut removals) = (Vec::new(), Vec::new());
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
            // The deletion of the drive itself is delivered last. Its factory
            // can still fail, but the deletion is owed.
            if let Some(item) = items.iter().find(|item| deletes(drive, &item.row)) {
                removals.push((key.clone(), item.feed));
            }
            let opened = self.sessions().opened(&key);
            for slot in self.slots(&key) {
                let record = &self.drives[&key].records[&slot];
                let from = record.cursor;
                let id = (key.clone(), slot);
                if record.error.is_some()
                    || from.is_some_and(|n| n < start)
                    || self.air.flies(&id)
                    || self.air.is_paused(&id)
                {
                    continue;
                }
                if opened.as_ref().is_some_and(|o| o.find(&id.1).is_some()) {
                    // The place that is stored ends with this page.
                    if from.is_some() {
                        self.touch(&key);
                    }
                    todo.push(id);
                    continue;
                }
                // Nobody can receive this page. Keep the place.
                if from.is_none() {
                    self.record(&key, &id.1).cursor = Some(start);
                    self.touch(&key);
                    if self.air.flies(&(key.clone(), String::new())) {
                        self.sessions().slow.entry(id).or_default();
                    }
                }
            }
        }
        let page = Goal::Page(Page {
            from: start,
            to: end,
            replay: false,
            items,
        });
        self.paging = true;
        let done = self.work(&page, todo).await;
        self.paging = false;
        if !done? {
            return Ok(false);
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
        Ok(true)
    }

    /// Begin the next batch of a page. If the record needs nothing of the rest,
    /// it reaches the end of the page.
    async fn begin_batch(&mut self, id: &Id, page: &Page) -> Result<bool> {
        let (key, slot) = id;
        let Some(bound) = self.sessions().descriptor(key, slot) else {
            return Ok(false);
        };
        let from = self.position(id);
        let items = &page.items[page.items.partition_point(|item| item.feed <= from)..];
        // The deletion of the drive itself is delivered last.
        let drive = &self.drives[key];
        let removal = items.iter().position(|item| {
            drive.removal.is_some_and(|at| item.feed >= at) || deletes(drive, &item.row)
        });
        let items = &items[..removal.unwrap_or(items.len())];
        if Box::pin(self.begin_earlier(id, &bound, items)).await? {
            return Ok(true);
        }
        let to = page.to.max(from);
        let Some(batch) = self.batch(id, &bound, items)? else {
            if self.record(key, slot).cursor.is_some() {
                self.advance_to(id, to);
            }
            return Ok(false);
        };
        let through = if batch.more {
            items[batch.last].feed
        } else {
            to
        };
        let from = items[batch.first].feed - 1;
        let last = items[batch.last].row.context.ordinal;
        let count = batch.rows.len();
        let mut request = self.delivery(key, slot, batch.rows)?;
        self.place(&mut request, key, slot, Track::Operations, last);
        self.fly(id, request, count, Work::Batch { from, through })
            .await?;
        Ok(true)
    }
    /// The record has everything up to here.
    fn advance_to(&mut self, id: &Id, through: u64) {
        let (key, slot) = id;
        let (paging, at) = (self.paging, self.cp.ordinal);
        // While a page is under way, a record at the checkpoint does not have
        // that page.
        self.record(key, slot).cursor = (paging || through != at).then_some(through);
        if paging && through > at {
            // Ahead of the checkpoint until the whole page is done.
            self.ahead.insert(key.clone());
        } else {
            self.touch(key);
        }
    }
    /// The first operations that the record selects, as many as fit into a call.
    fn batch(&self, id: &Id, bound: &Descriptor, items: &[Item]) -> Result<Option<Batch>> {
        let floor = self.drives[&id.0].records[&id.1].floor;
        let limit = BATCH_BYTES.min(self.host.batch_bytes());
        let mut bytes = 0;
        let mut batch: Option<Batch> = None;
        for (n, item) in items.iter().enumerate() {
            let context = &item.row.context;
            let processor = &self.runner.processor;
            if context.ordinal <= floor
                || !bound.filter.matches(context)
                || !processor.accepts(&context.document_type, &context.scope)
            {
                continue;
            }
            let row = payload(&item.row, item.replay)?;
            let size = row.to_string().len();
            if let Some(batch) = &mut batch
                && (batch.rows.len() == BATCH_ROWS || bytes + size > limit)
            {
                batch.more = true;
                break;
            }
            bytes += size;
            let batch = batch.get_or_insert_with(|| Batch {
                rows: Vec::new(),
                first: n,
                last: n,
                more: false,
            });
            batch.last = n;
            batch.rows.push(row);
        }
        Ok(batch)
    }

    /// A record of an earlier version got only the documents of its drive.
    /// Before the first new operation or link of another document it gets what
    /// that version left out, so that no document begins in the middle. The
    /// history can be long, so it goes page by page, and each page that was
    /// delivered counts. False if nothing is left out.
    async fn begin_earlier(&mut self, id: &Id, bound: &Descriptor, items: &[Item]) -> Result<bool> {
        let (key, slot) = id;
        let Some(before) = self.drives[key].records[slot].before else {
            return Ok(false);
        };
        let place = earlier::processor_key(key, slot);
        let mut seen = BTreeSet::new();
        for item in items {
            let context = &item.row.context;
            let own = bound.filter.matches(context).then(|| context.key());
            let linked = is_link(&item.row).map(|id| DocumentKey::new(id, &context.branch));
            for doc in own.into_iter().chain(linked) {
                if !seen.insert(doc.storage_key()) {
                    continue;
                }
                let old = self.old(&doc).await?;
                // Most documents are newer than the upgrade.
                if old.first > before {
                    continue;
                }
                let known = self.done(&doc).await?.get(&place).copied();
                let mut after = match known {
                    Some(at) => at,
                    None => {
                        let row = self.earlier_row(key).await?;
                        row.map_or(0, |row| row.delivered(slot, &doc))
                    }
                };
                while after < before {
                    let (items, next) = self.old_items(&doc, after, before).await?;
                    let Some(batch) = self.batch(id, bound, &items)? else {
                        self.note_done(&doc, &place, next).await?;
                        after = next;
                        continue;
                    };
                    let through = if batch.more {
                        items[batch.last].feed
                    } else {
                        next
                    };
                    let count = batch.rows.len();
                    let request = self.delivery(key, slot, batch.rows)?;
                    let document = doc.clone();
                    let work = Work::Earlier { document, through };
                    self.fly(id, request, count, work).await?;
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }
    /// What this pass knows about a document from before the upgrade.
    async fn old(&mut self, doc: &DocumentKey) -> Result<&mut Old> {
        let name = earlier::progress_key(doc);
        if !self.old.contains_key(&name) {
            if self.old.len() >= OLD {
                self.save().await?;
                self.old.clear();
            }
            let store = self.runner.reactor.store();
            let first = store.document(&doc.document_id, &doc.branch, 0, 1).await?;
            let old = Old {
                first: first.first().map_or(u64::MAX, |event| event.ordinal),
                done: None,
                changed: false,
                deleted: None,
            };
            self.old.insert(name.clone(), old);
        }
        Ok(self.old.get_mut(&name).expect("known document"))
    }
    /// How far each processor has this document.
    async fn done(&mut self, doc: &DocumentKey) -> Result<&mut BTreeMap<String, u64>> {
        if self.old(doc).await?.done.is_none() {
            let name = earlier::progress_key(doc);
            let place = format!("{}{name}", prefix(self.runner.name()));
            let store = self.runner.reactor.store();
            let saved = store.get(earlier::PROGRESS, &place).await?.value;
            let done = saved.map_or_else(|| Ok(BTreeMap::new()), serde_json::from_value)?;
            self.old(doc).await?.done = Some(done);
        }
        Ok(self.old(doc).await?.done.get_or_insert_default())
    }
    async fn note_done(&mut self, doc: &DocumentKey, place: &str, through: u64) -> Result<()> {
        let done = self.done(doc).await?;
        done.insert(place.to_owned(), through);
        self.old(doc).await?.changed = true;
        Ok(())
    }
    /// The next operations of an old document, and where they end.
    async fn old_items(
        &mut self,
        doc: &DocumentKey,
        after: u64,
        before: u64,
    ) -> Result<(Vec<Item>, u64)> {
        let deleted = match self.old(doc).await?.deleted {
            Some(known) => known,
            None => self.runner.deleted_at(doc).await?,
        };
        self.old(doc).await?.deleted = Some(deleted);
        // The earlier version forgot a document with its deletion.
        if deleted.is_some_and(|at| at <= before) {
            return Ok((Vec::new(), before));
        }
        let store = self.runner.reactor.store();
        let (id, branch) = (&doc.document_id, &doc.branch);
        let events = store.document(id, branch, after, BATCH_ROWS as u32).await?;
        let next = match events.last() {
            Some(last) if events.len() == BATCH_ROWS => last.ordinal.min(before),
            _ => before,
        };
        let mut items = Vec::new();
        for event in events.iter().filter(|event| event.ordinal <= before) {
            items.push(Item {
                feed: event.ordinal,
                row: Arc::new(event_row(event)?),
                replay: true,
            });
        }
        Ok((items, next))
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

    /// Deliver the purges that records owe.
    async fn settle(&mut self) -> Result<bool> {
        let mut todo = Vec::new();
        for key in &self.active {
            let sessions = self.sessions();
            for (slot, record) in &self.drives[key].records {
                let id = (key.clone(), slot.clone());
                if record.error.is_none()
                    && !record.owed.is_empty()
                    && sessions.descriptor(key, slot).is_some()
                    && !self.air.flies(&id)
                {
                    todo.push(id);
                }
            }
        }
        self.work(&Goal::Purges, todo).await
    }
    /// Begin the delivery of the next purge. False if the record owes none that
    /// it can get.
    async fn begin_purge(&mut self, id: &Id) -> Result<bool> {
        let (key, slot) = id;
        let record = self.record(key, slot);
        if record.owed.is_empty() {
            return Ok(false);
        }
        let (owed, floor) = (record.owed.clone(), record.floor);
        let Some(bound) = self.sessions().descriptor(key, slot) else {
            return Ok(false);
        };
        for (ordinal, purged) in owed {
            if let Some(marker) = self.runner.reactor.marker(&purged).await? {
                let row = marker_row(&marker);
                let selected = ordinal > floor && bound.filter.matches(&row.context);
                if selected || bound.on_purge {
                    let rows = if selected {
                        vec![payload(&row, false)?]
                    } else {
                        vec![]
                    };
                    let mut request = self.delivery(key, slot, rows)?;
                    request["purged"] = json!(purged);
                    self.place(&mut request, key, slot, Track::Purges, ordinal);
                    self.fly(id, request, 1, Work::Purge(ordinal)).await?;
                    return Ok(true);
                }
            }
            self.record(key, slot).owed.remove(&ordinal);
            self.dirty.insert(key.clone());
        }
        Ok(false)
    }

    /// The last delivery of a deleted or purged drive, whatever the filter
    /// of a record and whatever it still missed. Then its processors close. A
    /// slow record gets what came before the deletion first, see `begin_slow`.
    async fn remove_drives(&mut self) -> Result<bool> {
        let mut todo = Vec::new();
        for key in &self.active {
            let drive = &self.drives[key];
            let sessions = self.sessions();
            let Some((removal, opened)) = drive.removal.zip(sessions.opened(key)) else {
                continue;
            };
            for (slot, record) in &drive.records {
                let id = (key.clone(), slot.clone());
                let late = sessions.slow.contains_key(&id)
                    && record.ordinal(self.cp.ordinal) < removal.saturating_sub(1);
                if record.error.is_none()
                    && opened.find(slot).is_some()
                    && !late
                    && !self.air.flies(&id)
                {
                    todo.push(id);
                }
            }
        }
        if !self.work(&Goal::Removal, todo).await? {
            return Ok(false);
        }
        let mut todo = Vec::new();
        for key in &self.active {
            if self.closable(&self.sessions(), key) {
                todo.push((key.clone(), String::new()));
            }
        }
        self.work(&Goal::Close, todo).await
    }
    async fn begin_removal(&mut self, id: &Id) -> Result<bool> {
        let (key, slot) = id;
        let drive = &self.drives[key];
        let Some(ordinal) = drive.removal else {
            return Ok(false);
        };
        let row = self.removal_row(drive, ordinal).await?;
        let mut request = self.delivery(key, slot, vec![payload(&row, false)?])?;
        self.place(&mut request, key, slot, Track::Operations, ordinal);
        self.fly(id, request, 1, Work::Removal(ordinal)).await?;
        Ok(true)
    }
    /// The processors of a deleted drive are closed.
    fn closed(&mut self, key: &str) {
        let drive = &self.drives[key];
        for (slot, _) in drive.records.iter().filter(|(_, r)| r.error.is_none()) {
            tracing::warn!(
                factory = self.runner.name(),
                drive = drive.id,
                slot,
                "the factory made no such processor for a deleted drive, its deletion stays owed"
            );
        }
        // A row without records is kept in case the factory failed.
        if !drive.records.is_empty() {
            self.sessions().drives.insert(key.to_owned(), None);
            return;
        }
        let drive = self.drives.remove(key).expect("deleted drive");
        if drive.earlier {
            self.ended.insert(drive.earlier_key());
        }
        self.active.remove(key);
        self.dirty.insert(key.to_owned());
        self.sessions().drives.remove(key);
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
    fn position(&self, (key, slot): &Id) -> u64 {
        self.drives[key].records[slot].ordinal(self.cp.ordinal)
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
        let object = self.sessions().object(key, slot).map(str::to_owned);
        Ok(
            json!({"method":"deliver","app":self.factory().app,"host":self.host.describe()?,
            "drive":self.header(key),"slot":slot,"object":object,"rows":rows}),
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
    /// Begin a call of the guest. `count` is the number of its operations.
    async fn fly(&mut self, id: &Id, mut request: Value, count: usize, work: Work) -> Result<()> {
        // A guest that still starts is not a slow processor.
        if !self.ready {
            self.host.ready().await?;
            self.ready = true;
        }
        self.renew().await?;
        let place = request["position"]["key"].as_str();
        if let Some(place) = place
            && !self.sessions().confirmed.remove(place)
        {
            self.check(&mut request).await?;
        }
        let limit = self
            .runner
            .timeout
            .min(self.host.timeout())
            .saturating_mul(count.max(1) as u32)
            .min(MAX_BATCH_TIME.max(self.runner.timeout));
        let drive = self.drives.get_mut(&id.0);
        let mut record = drive.and_then(|drive| drive.records.get_mut(&id.1));
        if let Some(record) = &mut record {
            record.turn = Some(Instant::now());
        }
        let flight = Flight {
            work,
            object: request["object"].as_str().map(str::to_owned),
            request: Arc::new(request),
            count,
            limit,
            began: Instant::now(),
            at: record
                .as_ref()
                .map_or(0, |record| record.ordinal(self.cp.ordinal)),
            run: record.map_or((0, 0), |record| (record.born, record.run)),
            second: false,
            again: false,
            shared: false,
        };
        self.air.begin(&self.runner.processor, id.clone(), flight);
        Ok(())
    }
    /// The tables of the guest can have the rows already.
    async fn check(&self, request: &mut Value) -> Result<()> {
        let head = self.runner.reactor.store().head().await?;
        request["position"]["check"] = json!(true);
        request["position"]["head"] = json!(head);
        Ok(())
    }

    /// Whether the record of a call is still where it was at its begin.
    fn is_current(&self, (key, slot): &Id, flight: &Flight) -> bool {
        let Some(drive) = self.drives.get(key) else {
            return false;
        };
        if let Work::Open { .. } = flight.work {
            return !self.sessions().drives.contains_key(key);
        }
        if let Work::Close = flight.work {
            return drive.removal.is_some();
        }
        drive.records.get(slot).is_some_and(|record| {
            let owes = match flight.work {
                Work::Purge(ordinal) => record.owed.contains_key(&ordinal),
                _ => true,
            };
            owes && record.error.is_none()
                && record.ordinal(self.cp.ordinal) == flight.at
                && (record.born, record.run) == flight.run
        })
    }
    /// Take the answer of a call. False if the record goes on with this goal.
    async fn apply(&mut self, id: Id, mut flight: Flight, answer: Answer) -> Result<bool> {
        if !self.is_current(&id, &flight) {
            return Ok(true);
        }
        let closing = self.closing();
        let overdue = matches!(answer, Answer::Overdue { .. });
        // It ended together with another one that is parked for it.
        let explained = self.air.blamed.is_some_and(|at| flight.began < at);
        // Whether it is surely the reason, and whether the guest suffered.
        let (message, sure, guest) = match answer {
            Answer::Value(value) => {
                self.measure(&id, &flight, true);
                return self.succeed(&id, flight.work, value).await;
            }
            Answer::Refused(error) => {
                self.away = true;
                self.refused.get_or_insert(error);
                return Ok(true);
            }
            // The next pass sends it again.
            Answer::Conflict(_) | Answer::Busy { .. } if closing => return Ok(true),
            Answer::Conflict(_) if !flight.again => {
                flight.again = true;
                self.fly_again(id, flight).await?;
                return Ok(false);
            }
            Answer::Conflict(message) => {
                self.pause(&id, TablesConflict(message).into());
                return Ok(true);
            }
            // Now it has the same name, and waits for its turn.
            Answer::Busy { object, .. }
                if flight.object.as_ref().is_some_and(|own| *own != object) =>
            {
                let own = flight.object.unwrap_or_default();
                self.sessions().rename(&own, &object);
                return Ok(false);
            }
            // The handler of an earlier call still runs after its deadline. The
            // host may be about to end it.
            Answer::Busy { .. } if !flight.again => {
                flight.again = true;
                self.rest().await?;
                self.fly_again(id, flight).await?;
                return Ok(false);
            }
            Answer::Busy { message, .. } => (message, true, false),
            Answer::Failed(message) => (message, true, false),
            Answer::Ended(message) => (message, false, true),
            Answer::Overdue { message, answers } => {
                (message, !explained && (answers || !flight.shared), true)
            }
        };
        // It can be a write that a drive refused on its way to another object.
        // The handler gets the same operations again.
        if self.runner.reactor.refuses_writes() {
            self.pause(&id, Fault::DRIVE_MOVING.because(message).into());
            return Ok(true);
        }
        if !sure && !flight.second {
            if closing {
                return Ok(true);
            }
            // It can take the others with it again, so this time it is alone.
            flight.second = !explained;
            if overdue {
                self.rest().await?;
            }
            self.fly_again(id, flight).await?;
            return Ok(false);
        }
        if guest {
            self.air.blamed = Some(Instant::now());
        }
        self.measure(&id, &flight, false);
        let (key, slot) = &id;
        let at = match flight.work {
            Work::Open { header } => {
                self.opened(key, header, Err(message));
                return Ok(true);
            }
            Work::Close => {
                tracing::warn!(factory=self.runner.name(), error=%message, "a processor did not close");
                self.closed(key);
                return Ok(true);
            }
            Work::Batch { from, .. } => from,
            Work::Removal(ordinal) => ordinal - 1,
            Work::Purge(_) | Work::Earlier { .. } => flight.at,
        };
        self.park(key, slot, message, at);
        Ok(true)
    }
    /// Give the host the time in which it ends a call after its deadline.
    async fn rest(&mut self) -> Result<()> {
        let end = Instant::now() + RETRY;
        while Instant::now() < end {
            self.listen(Some(end)).await?;
        }
        Ok(())
    }
    async fn fly_again(&mut self, id: Id, mut flight: Flight) -> Result<()> {
        if flight.second || self.air.is_alone() {
            self.quiet().await?;
        }
        if flight.request["position"].is_object() {
            self.check(Arc::make_mut(&mut flight.request)).await?;
        }
        self.renew().await?;
        self.air.begin(&self.runner.processor, id, flight);
        Ok(())
    }
    /// The host cannot run this record now, but the others can go on.
    fn pause(&mut self, id: &Id, error: anyhow::Error) {
        self.air.paused.insert(id.clone(), Instant::now() + RETRY);
        self.leave(id);
        self.refused.get_or_insert(error);
    }
    /// The guest did what a call asked for.
    async fn succeed(&mut self, id: &Id, work: Work, answer: Value) -> Result<bool> {
        let (key, slot) = id;
        match work {
            Work::Open { header } => self.opened(key, header, Ok(answer)),
            Work::Close => self.closed(key),
            Work::Purge(ordinal) => {
                self.record(key, slot).owed.remove(&ordinal);
                self.dirty.insert(key.clone());
                return Ok(false);
            }
            Work::Earlier { document, through } => {
                let place = earlier::processor_key(key, slot);
                self.note_done(&document, &place, through).await?;
                return Ok(false);
            }
            Work::Batch { through, .. } => {
                self.advance_to(id, through);
                return Ok(false);
            }
            Work::Removal(_) => {
                let drive = self.drives.get_mut(key).expect("deleted drive");
                drive.records.remove(slot);
                let id = drive.processor_id(self.runner.name(), slot);
                self.runner.forget_timing(&id);
                self.dirty.insert(key.clone());
            }
        }
        Ok(true)
    }
    /// Record the time of a handler.
    fn measure(&mut self, (key, slot): &Id, flight: &Flight, ok: bool) {
        if matches!(flight.work, Work::Open { .. } | Work::Close) {
            return;
        }
        let request = &flight.request;
        let rows = request["rows"].as_array().map_or(&[][..], Vec::as_slice);
        let types = rows
            .iter()
            .filter_map(|row| row["context"]["documentType"].as_str())
            .collect::<Vec<_>>();
        let ordinal = |row: Option<&Value>| {
            row.and_then(|row| row["context"]["ordinal"].as_u64())
                .unwrap_or(self.cp.ordinal)
        };
        let mut own = Measurement::new(request["rows"][0]["replay"] == true, 0.);
        own.from = ordinal(rows.first()).saturating_sub(1);
        own.to = ordinal(rows.last());
        own.processed(&types, flight.began, ok);
        self.measurement.processed(&types, flight.began, ok);
        let id = self.drives[key].processor_id(self.runner.name(), slot);
        self.runner.record_timing(&id).record(own, ok);
        if ok {
            if let Some(place) = request["position"]["key"].as_str() {
                self.sessions().confirmed.insert(place.to_owned());
            }
            self.cp.processed += flight.count as u64;
            self.count += flight.count;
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
            && self.saved_count == self.count
        {
            if self.saved != (self.cp.ordinal, self.cp.purges_through) {
                let moved = self
                    .runner
                    .move_on(self.lease, &mut self.revision, &self.cp);
                moved.await?;
                self.saved = (self.cp.ordinal, self.cp.purges_through);
            }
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
        self.saved_count = self.count;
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
        let mut lease = self.command().await?;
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
        let release = self.release(lease).await;
        result?;
        release?;
        lock(&self.sessions).waiting = true;
        self.wake();
        Ok(())
    }

    /// Clear an error, or all errors of the factory if its name is given. The
    /// failed batch and everything after it is delivered again, in order.
    pub async fn retry(&self, processor_id: &str) -> Result<()> {
        let _exclusive = self.stopped().await;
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
        let _exclusive = self.stopped().await;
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
        let _exclusive = self.stopped().await;
        let host = self
            .processor
            .factory()?
            .context("ProcessorNotFoundError")?;
        if host.on_demand().is_some() {
            let mut lease = self.command().await?;
            let opened = self.open_drives(host.as_ref(), &mut lease).await;
            let release = self.release(lease).await;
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
                    let _complete = self.round.lock().await;
                    let done = self
                        .records()
                        .await?
                        .iter()
                        .filter(|r| r.processor_id == processor_id)
                        .all(|r| r.error.is_some() || r.ordinal >= target);
                    // It can still owe a purge from before this position.
                    let owes = lock(&self.sessions)
                        .slow
                        .values()
                        .any(|slow| slow.processor == processor_id && slow.ordinal < target);
                    if done && !owes {
                        return Ok(());
                    }
                }
                ph_rt::time::sleep(Duration::from_millis(20)).await;
            }
        };
        crate::deadline(limit, wait).await.unwrap_or(Ok(()))
    }

    /// Open the processors of every drive, so that a clear reaches them all.
    pub(crate) async fn open_drives(&self, host: &dyn FactoryHost, lease: &mut Hold) -> Result<()> {
        let mut measurement = Measurement::new(true, 0.);
        let budget = Budget::unlimited();
        let (mut air, calls) = Air::new(None);
        let work = async {
            let pass = Pass::open(self, host, lease, &mut measurement, &budget, &mut air);
            let mut pass = pass.await?;
            let through = pass.cp.purges_through.unwrap_or_default();
            pass.find_drives(&[], through).await?;
            if host.on_demand().is_some() {
                // The guest may have forgotten what this process still knows.
                lock(&self.sessions).drives.clear();
                pass.active = pass.drives.keys().cloned().collect();
            }
            pass.bind().await?;
            pass.quiet().await?;
            pass.refused.take().map_or(Ok(()), Err)?;
            pass.save().await
        };
        calls.during(Box::pin(work)).await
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
