//! Single-writer storage with a durable journal and a memory mirror. The durable
//! journal publishes incremental writes before the Rust read model. A lost
//! acknowledgement forces reopen, preventing reads of uncertain local state.
//!
//! Commits that wait while the journal writes go into its next write together.
//! Every read gives the last durable state, and no commit returns before its
//! write. Only `Store::ahead` shows the state with the waiting commits.
use crate::{
    Commit, Deleted, Entry, Event, Export, Import, Keys, MemoryStore, Receipt, Record, Result,
    Scan, Snapshot, Store, StoreError, StoredRecord, Stream, TextVisitor, Visitor,
    memory::{self, Change},
    transfer::Line,
};
use async_trait::async_trait;
use futures::lock::{Mutex, MutexGuard as Position};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex as Lock, MutexGuard},
};
pub const VERSION: u32 = 1;

/// Preserve signed data as UTF-8. A JS round-trip must never reformat nested
/// numbers or conflate a missing metadata value with a live JSON null.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct Delta {
    pub head: String,
    pub records: Vec<(String, String, String)>,
    /// The namespace and the key of each record that goes away. None of them is
    /// in `records`.
    #[serde(default)]
    pub forgotten: Vec<(String, String)>,
    pub events: Vec<(String, String, String)>,
    pub purged: Vec<String>,
    pub valid_until: Option<String>,
}
fn backend(e: impl std::fmt::Display) -> StoreError {
    StoreError::Backend(e.to_string())
}
fn event_row(row: &impl Serialize, ordinal: u64, at: &Stream) -> Result<(String, String, String)> {
    let body = serde_json::to_string(row).map_err(backend)?;
    Ok((ordinal.to_string(), at.document_id.clone(), body))
}
impl Delta {
    pub fn from_snapshot(snapshot: Snapshot) -> Result<Self> {
        snapshot.validate()?;
        let records = snapshot.records.into_iter().map(|r| {
            let body = serde_json::to_string(&r).map_err(backend)?;
            Ok((r.namespace, r.key, body))
        });
        let events = snapshot.events.iter();
        let events = events.map(|row| event_row(row, row.ordinal, &row.stream));
        Ok(Self {
            head: snapshot.head.to_string(),
            records: records.collect::<Result<_>>()?,
            forgotten: Vec::new(),
            events: events.collect::<Result<_>>()?,
            purged: snapshot.purged,
            valid_until: None,
        })
    }
    /// One write for all these commits, with the last value of each record.
    fn from_changes(changes: &[Change]) -> Result<Self> {
        // One commit never writes a record that it also forgets.
        let mut last = HashMap::new();
        for (n, change) in changes.iter().enumerate() {
            for (i, (ns, key, _)) in change.records.iter().enumerate() {
                last.insert((ns, key), (n, Some(i)));
            }
            for (ns, key) in &change.forgotten {
                last.insert((ns, key), (n, None));
            }
        }
        let mut delta = Self::default();
        for (n, change) in changes.iter().enumerate() {
            for (i, (ns, key, record)) in change.records.iter().enumerate() {
                if last[&(ns, key)] == (n, Some(i)) {
                    let body = serde_json::to_string(&StoredRow {
                        namespace: ns,
                        key,
                        revision: record.revision,
                        value: record.value.as_deref(),
                    });
                    let row = (ns.clone(), key.clone(), body.map_err(backend)?);
                    delta.records.push(row);
                }
            }
            for (ns, key) in &change.forgotten {
                // Twice in one commit is once here.
                if last.get(&(ns, key)) == Some(&(n, None)) {
                    last.remove(&(ns, key));
                    delta.forgotten.push((ns.clone(), key.clone()));
                }
            }
            for row in &change.events {
                let event = event_row(row.as_ref(), row.ordinal, &row.stream)?;
                delta.events.push(event);
            }
            if !change.removed.is_empty() {
                return Err(backend("no document can leave a store in a browser"));
            }
            delta.purged.extend(change.purged.iter().cloned());
            delta.head = change.head.to_string();
        }
        let deadlines = changes.iter().filter_map(|change| change.valid_until);
        delta.valid_until = deadlines.min().map(|time| time.to_string());
        Ok(delta)
    }
    /// The contents of a journal that gives all of its rows at once.
    pub fn decode(self) -> Result<Contents> {
        let mut contents = Contents::new(&self.head, self.purged)?;
        for row in self.records {
            contents.record(row)?;
        }
        for row in self.events {
            contents.event(row)?;
        }
        Ok(contents)
    }
}
/// What a journal has. A journal with a long history adds a few rows at a time
/// and drops their text, so that the text of all rows is never in memory.
pub struct Contents {
    head: u64,
    pub purged: Vec<String>,
    rows: memory::Resuming,
}
impl Contents {
    pub fn new(head: &str, purged: Vec<String>) -> Result<Self> {
        Ok(Self {
            head: head.parse().map_err(backend)?,
            purged,
            rows: memory::Resuming::default(),
        })
    }
    /// The namespace, the key and the text of a record.
    pub fn record(&mut self, (namespace, key, body): (String, String, String)) -> Result<()> {
        let row: StoredRecord = serde_json::from_str(&body).map_err(backend)?;
        if row.namespace != namespace || row.key != key {
            return Err(backend("metadata identity mismatch"));
        }
        self.rows.record(row)
    }
    /// The ordinal, the document and the text of an event, in the order of the
    /// ordinals.
    pub fn event(&mut self, (ordinal, document, body): (String, String, String)) -> Result<()> {
        let event: Event = serde_json::from_str(&body).map_err(backend)?;
        if event.ordinal.to_string() != ordinal || event.stream.document_id != document {
            return Err(backend("event identity mismatch"));
        }
        self.rows.event(event)
    }
    fn store(self) -> Result<MemoryStore> {
        self.rows.finish(self.head, self.purged)
    }
}
pub struct Loaded {
    pub version: u32,
    pub position: String,
    pub data: Contents,
}
#[async_trait]
pub trait Journal: Send + Sync + 'static {
    async fn close(&self) -> Result<()> {
        Ok(())
    }
    async fn load(&self) -> Result<Loaded>;
    /// Whether one write may contain several commits of the same document.
    /// The Reactor then does not wait for each of them.
    fn groups(&self) -> bool {
        false
    }
    /// The most bytes that a [`Delta`] can have as JSON. The store refuses a
    /// larger commit and goes on.
    fn most_bytes(&self) -> Option<u64> {
        None
    }
    /// Compare and advance the generation, fence and write all rows in a
    /// single transaction. Return the new position only after commit.
    async fn persist(&self, expected: &str, changes: Delta) -> Result<String>;
}
/// Refuse a commit that the journal cannot take. An attempt would fail there,
/// and nobody could use the store after it.
fn fits(change: &Change, most: u64) -> Result<()> {
    let records = change.records.iter();
    let values = records.filter_map(|(.., cell)| cell.value.as_ref());
    let texts = values.chain(change.events.iter().map(|row| &row.payload));
    let rows = change.records.len() + change.events.len();
    // Each row is a text in the JSON of the delta, which can double its length.
    let about = rows * 1024 + texts.map(|text| text.get().len() * 2).sum::<usize>();
    if about as u64 <= most {
        return Ok(());
    }
    let delta = Delta::from_changes(std::slice::from_ref(change))?;
    let size = serde_json::to_vec(&delta).map_err(backend)?.len() as u64;
    if size <= most {
        return Ok(());
    }
    Err(StoreError::Invalid(format!(
        "one commit to this store can have {most} bytes, a fixed limit, and this one has {size}"
    )))
}
/// `StoredRecord` without a copy of its value.
#[derive(Serialize)]
struct StoredRow<'a> {
    namespace: &'a str,
    key: &'a str,
    revision: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    value: Option<&'a serde_json::value::RawValue>,
}

#[derive(Default)]
struct Progress {
    /// Commits that are in `ahead` and not in `durable`, in order.
    waiting: Vec<Change>,
    /// How many commits this session decided and how many of them are durable.
    decided: u64,
    durable: u64,
    /// A write has an unknown outcome. Only a new session knows the store.
    lost: Option<String>,
    /// An import holds the writer. It would replace a commit that waits for it.
    importing: bool,
}
impl Progress {
    fn check(&self) -> Result<()> {
        match &self.lost {
            Some(reason) => Err(backend(format!(
                "storage outcome unknown; reopen the store{reason}"
            ))),
            None => Ok(()),
        }
    }
}
struct Shared {
    journal: Arc<dyn Journal>,
    durable: MemoryStore,
    ahead: MemoryStore,
    progress: Lock<Progress>,
    /// The position of the journal. Its holder is the only writer.
    writer: Mutex<String>,
}
impl Shared {
    fn progress(&self) -> Result<MutexGuard<'_, Progress>> {
        self.progress
            .lock()
            .map_err(|_| backend("journal lock poisoned"))
    }
    fn decide(&self, batch: Commit) -> Result<Receipt> {
        let mut progress = self.progress()?;
        progress.check()?;
        if progress.importing {
            return Err(StoreError::Conflict("an import fills this store".into()));
        }
        let most = self.journal.most_bytes();
        let check = |change: &Change| most.map_or(Ok(()), |most| fits(change, most));
        let (receipt, change) = self.ahead.decide(batch, check)?;
        progress.waiting.push(change);
        progress.decided += 1;
        Ok(receipt)
    }
    /// Write the commits that wait. The first caller writes them for all.
    async fn settle(&self) -> Result<()> {
        let target = self.progress()?.decided;
        let settled = || -> Result<bool> {
            let progress = self.progress()?;
            progress.check()?;
            Ok(progress.durable >= target)
        };
        if settled()? {
            return Ok(());
        }
        let mut position = self.writer.lock().await;
        if settled()? {
            return Ok(());
        }
        let changes = std::mem::take(&mut self.progress()?.waiting);
        let mut outcome = Outcome::unknown(self);
        let write = async {
            let delta = Delta::from_changes(&changes)?;
            self.journal.persist(&position, delta).await
        };
        match write.await {
            Ok(next) => *position = next,
            Err(error) => {
                outcome.0 = Some((self, format!(": {error}")));
                return Err(error);
            }
        }
        for change in &changes {
            self.durable.apply(change)?;
        }
        self.progress()?.durable += changes.len() as u64;
        outcome.0 = None;
        Ok(())
    }
}
/// Closes the store if a write fails, or if its caller goes away before the end.
struct Outcome<'a>(Option<(&'a Shared, String)>);
impl<'a> Outcome<'a> {
    fn unknown(shared: &'a Shared) -> Self {
        Self(Some((shared, String::new())))
    }
}
impl Drop for Outcome<'_> {
    fn drop(&mut self) {
        if let Some((shared, reason)) = self.0.take()
            && let Ok(mut progress) = shared.progress()
        {
            progress.lost.get_or_insert(reason);
        }
    }
}

pub struct JournalStore {
    shared: Arc<Shared>,
    /// Shows the commits that wait, and does not wait for its own.
    ahead: bool,
}
impl JournalStore {
    pub async fn open(journal: Arc<dyn Journal>) -> Result<Self> {
        let Loaded {
            position,
            version,
            data,
        } = journal.load().await?;
        if version != VERSION {
            return Err(StoreError::Schema(version.into()));
        }
        let durable = data.store()?;
        let shared = Arc::new(Shared {
            journal,
            ahead: durable.fork()?,
            durable,
            progress: Lock::default(),
            writer: Mutex::new(position),
        });
        Ok(Self {
            shared,
            ahead: false,
        })
    }
    /// The state for a read, if this session still knows it.
    fn state(&self) -> Result<&MemoryStore> {
        self.shared.progress()?.check()?;
        Ok(if self.ahead {
            &self.shared.ahead
        } else {
            &self.shared.durable
        })
    }
}
#[async_trait]
impl Store for JournalStore {
    fn ahead(&self) -> Option<Arc<dyn Store>> {
        self.shared.journal.groups().then(|| {
            Arc::new(Self {
                shared: self.shared.clone(),
                ahead: true,
            }) as _
        })
    }
    async fn settle(&self) -> Result<()> {
        self.shared.settle().await
    }
    fn moved_to(&self) -> Option<Arc<str>> {
        self.shared.durable.moved_to()
    }
    fn writable(&self) -> bool {
        self.shared.progress().is_ok_and(|p| p.lost.is_none())
    }
    async fn healthy(&self) -> bool {
        self.shared.progress().is_ok_and(|p| p.lost.is_none())
    }
    async fn close(&self) -> Result<()> {
        // A write that runs ends first.
        let _writer = self.shared.writer.lock().await;
        self.shared.progress()?.lost.get_or_insert_default();
        self.shared.journal.close().await
    }
    async fn get(&self, namespace: &str, key: &str) -> Result<Record> {
        self.state()?.get(namespace, key).await
    }
    async fn lookup(&self, ns: &str, keys: &[&str]) -> Result<Vec<Entry>> {
        self.state()?.lookup(ns, keys).await
    }
    async fn lookup_text(&self, ns: &str, keys: &[&str], each: TextVisitor<'_>) -> Result<()> {
        self.state()?.lookup_text(ns, keys, each).await
    }
    async fn scan(
        &self,
        namespace: &str,
        prefix: &str,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<Entry>> {
        self.state()?.scan(namespace, prefix, after, limit).await
    }
    async fn scans(&self, scans: &[Scan<'_>], limit: u32) -> Result<Vec<Vec<Entry>>> {
        self.state()?.scans(scans, limit).await
    }
    async fn deleted(&self, ns: &str, after: Option<&str>, limit: u32) -> Result<Deleted> {
        self.state()?.deleted(ns, after, limit).await
    }
    async fn visit(&self, ranges: &[Keys<'_>], each: Visitor<'_>) -> Result<()> {
        self.state()?.visit(ranges, each).await
    }
    async fn visit_short(&self, ranges: &[Keys<'_>], each: Visitor<'_>) -> Result<()> {
        self.state()?.visit_short(ranges, each).await
    }
    async fn stream(&self, s: &Stream, from: u64, limit: u32) -> Result<Vec<Event>> {
        self.state()?.stream(s, from, limit).await
    }
    async fn has_operations(&self, id: &str, branch: &str, ids: &[String]) -> Result<bool> {
        self.state()?.has_operations(id, branch, ids).await
    }
    async fn document(&self, id: &str, branch: &str, after: u64, limit: u32) -> Result<Vec<Event>> {
        self.state()?.document(id, branch, after, limit).await
    }
    async fn feed(&self, after: u64, limit: u32) -> Result<Vec<Event>> {
        self.state()?.feed(after, limit).await
    }
    async fn collection(
        &self,
        ids: &[&str],
        branch: &str,
        after: u64,
        through: u64,
        limit: u32,
    ) -> Result<Vec<Event>> {
        self.state()?
            .collection(ids, branch, after, through, limit)
            .await
    }
    async fn events_at(&self, ordinals: &[u64]) -> Result<Vec<Event>> {
        self.state()?.events_at(ordinals).await
    }
    async fn head(&self) -> Result<u64> {
        self.state()?.head().await
    }
    async fn now_ms(&self) -> Result<u64> {
        self.state()?.now_ms().await
    }
    async fn is_purged(&self, id: &str) -> Result<bool> {
        self.state()?.is_purged(id).await
    }
    async fn commit(&self, batch: Commit) -> Result<Receipt> {
        let decided = self.shared.decide(batch);
        let wait = match &decided {
            // The caller read the durable state. After a conflict with a
            // commit that waits, it must see that commit to do better.
            Ok(_) | Err(StoreError::Conflict(_)) => !self.ahead,
            Err(_) => false,
        };
        if wait {
            self.settle().await?;
        }
        decided
    }
    async fn begin_export(&self) -> Result<Box<dyn Export + '_>> {
        self.state()?.begin_export().await
    }
    /// The journal takes one write, so everything waits in memory for it. This
    /// store holds all of its rows there in any case.
    async fn begin_import(&self) -> Result<Box<dyn Import + '_>> {
        let position = self.shared.writer.lock().await;
        let mut progress = self.shared.progress()?;
        progress.check()?;
        // It fails if the store is not empty.
        self.shared.ahead.importing()?;
        if !progress.waiting.is_empty() {
            let text = "restore requires an empty store";
            return Err(StoreError::Conflict(text.into()));
        }
        progress.importing = true;
        let only = Only(&self.shared);
        drop(progress);
        let filled = MemoryStore::default();
        Ok(Box::new(Importing {
            shared: &self.shared,
            only,
            position,
            lines: filled.importing()?,
            filled,
        }))
    }
}
/// Keeps commits out until the import ends or goes away.
struct Only<'a>(&'a Shared);
impl Drop for Only<'_> {
    fn drop(&mut self) {
        if let Ok(mut progress) = self.0.progress() {
            progress.importing = false;
        }
    }
}
struct Importing<'a> {
    shared: &'a Shared,
    only: Only<'a>,
    position: Position<'a, String>,
    filled: MemoryStore,
    lines: memory::Importing,
}
#[async_trait]
impl Import for Importing<'_> {
    async fn add(&mut self, lines: Vec<Line>) -> Result<()> {
        self.lines.add(lines).await
    }
    async fn finish(self: Box<Self>, head: u64) -> Result<()> {
        let Self {
            shared,
            only: _only,
            mut position,
            filled,
            lines,
        } = *self;
        Box::new(lines).finish(head).await?;
        let delta = Delta::from_snapshot(filled.export().await?)?;
        let mut outcome = Outcome::unknown(shared);
        *position = shared.journal.persist(&position, delta).await?;
        shared.durable.adopt(&filled)?;
        shared.ahead.adopt(&filled)?;
        outcome.0 = None;
        Ok(())
    }
}
