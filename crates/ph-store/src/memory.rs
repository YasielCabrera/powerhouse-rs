use super::*;
use crate::transfer::{Checks, Line, Text, parts};
use serde_json::value::to_raw_value;
use std::{
    collections::{BTreeMap, BTreeSet},
    ops::Bound::{Excluded, Unbounded},
    sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard},
};
use web_time::{SystemTime, UNIX_EPOCH};

type EventLog = BTreeMap<u64, Arc<Row>>;

/// A record with its value as JSON text. As trees of values, the records and
/// the history need more than three times the memory.
pub(crate) struct Cell {
    pub revision: u64,
    pub value: Option<Text>,
}
impl Cell {
    fn new(revision: u64, value: Option<Value>) -> Result<Self> {
        let value = value.map(|value| to_raw_value(&value)).transpose();
        Ok(Self {
            revision,
            value: value.map_err(text)?,
        })
    }
    fn value(&self) -> Result<Option<Value>> {
        let value = self.value.as_ref();
        let value = value.map(|value| serde_json::from_str(value.get()));
        value.transpose().map_err(text)
    }
}
/// Read the live records without the lock of the store.
fn entries(cells: Vec<(String, Arc<Cell>)>) -> Result<Vec<Entry>> {
    let mut entries = Vec::with_capacity(cells.len());
    for (key, cell) in cells {
        let revision = cell.revision;
        entries.extend(cell.value()?.map(|value| Entry {
            key,
            revision,
            value,
        }));
    }
    Ok(entries)
}
/// An event with its payload as JSON text, see `Cell`.
pub(crate) type Row = Event<Text>;
impl Row {
    fn new(event: Event) -> Result<Self> {
        let payload = to_raw_value(&event.payload).map_err(text)?;
        Ok(event.with(payload))
    }
    fn event(&self) -> Result<Event> {
        Ok(Event {
            ordinal: self.ordinal,
            stream: self.stream.clone(),
            index: self.index,
            operation_id: self.operation_id.clone(),
            payload: serde_json::from_str(self.payload.get()).map_err(text)?,
            source_peer: self.source_peer.clone(),
        })
    }
}
fn text(error: serde_json::Error) -> StoreError {
    StoreError::Backend(format!("invalid stored JSON: {error}"))
}

#[derive(Clone, Default)]
struct Data {
    head: u64,
    records: BTreeMap<String, BTreeMap<String, Arc<Cell>>>,
    events: EventLog,
    operations: BTreeMap<String, BTreeMap<String, BTreeSet<String>>>,
    streams: BTreeMap<Stream, Vec<Arc<Row>>>,
    documents: BTreeMap<String, BTreeMap<String, EventLog>>,
    purged: BTreeSet<String>,
}

impl Data {
    fn record(&self, ns: &str, k: &str) -> Option<&Arc<Cell>> {
        self.records.get(ns)?.get(k)
    }

    fn append(&mut self, row: Arc<Row>) {
        self.operations
            .entry(row.stream.document_id.clone())
            .or_default()
            .entry(row.stream.branch.clone())
            .or_default()
            .insert(row.operation_id.clone());
        self.streams
            .entry(row.stream.clone())
            .or_default()
            .push(row.clone());
        self.documents
            .entry(row.stream.document_id.clone())
            .or_default()
            .entry(row.stream.branch.clone())
            .or_default()
            .insert(row.ordinal, row.clone());
        self.events.insert(row.ordinal, row);
    }

    fn forget(&mut self, ns: &str, key: &str) {
        if let Some(keys) = self.records.get_mut(ns) {
            keys.remove(key);
            // A store without records counts as empty.
            if keys.is_empty() {
                self.records.remove(ns);
            }
        }
    }

    fn remove(&mut self, id: &str) {
        self.operations.remove(id);
        if let Some(branches) = self.documents.remove(id) {
            for events in branches.into_values() {
                for (ordinal, event) in events {
                    if event.index == 0 {
                        self.streams.remove(&event.stream);
                    }
                    self.events.remove(&ordinal);
                }
            }
        }
    }
    fn purge(&mut self, id: String) {
        self.remove(&id);
        self.purged.insert(id);
    }
}

/// Shared in-process store. Clones observe the same committed data.
#[derive(Clone, Default)]
pub struct MemoryStore(Arc<RwLock<Data>>);

impl MemoryStore {
    fn read(&self) -> Result<RwLockReadGuard<'_, Data>> {
        self.0
            .read()
            .map_err(|_| StoreError::Backend("memory store lock poisoned".into()))
    }
    fn cells(&self, ns: &str, keys: &[&str]) -> Result<Vec<(String, Arc<Cell>)>> {
        let selected = validation::live_keys(ns, keys)?;
        let data = self.read()?;
        let cells = selected
            .into_iter()
            .filter_map(|key| Some((key.to_owned(), data.record(ns, key)?.clone())));
        Ok(cells.collect())
    }
    fn write(&self) -> Result<RwLockWriteGuard<'_, Data>> {
        self.0
            .write()
            .map_err(|_| StoreError::Backend("memory store lock poisoned".into()))
    }
}

fn now() -> Result<u64> {
    let ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|e| StoreError::Backend(e.to_string()))?
        .as_millis();
    ms.try_into()
        .map_err(|_| StoreError::Backend("clock overflow".into()))
}

fn page(events: &EventLog, after: u64, limit: u32) -> Vec<Arc<Row>> {
    events
        .range((Excluded(after), Unbounded))
        .take(limit as usize)
        .map(|(_, row)| row.clone())
        .collect()
}
/// Read the rows without the lock of the store.
fn events(rows: Vec<Arc<Row>>) -> Result<Vec<Event>> {
    rows.iter().map(|row| row.event()).collect()
}

impl AtOnce for MemoryStore {
    fn lookup_now(&self, namespace: &str, keys: &[&str]) -> Result<Vec<Entry>> {
        at_once(self.lookup(namespace, keys))
    }
    fn scan_now(
        &self,
        namespace: &str,
        prefix: &str,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<Entry>> {
        at_once(self.scan(namespace, prefix, after, limit))
    }
}

#[async_trait]
impl Store for MemoryStore {
    fn at_once(&self) -> Option<&dyn AtOnce> {
        Some(self)
    }
    async fn get(&self, namespace: &str, key: &str) -> Result<Record> {
        validation::key(namespace, key)?;
        let cell = self.read()?.record(namespace, key).cloned();
        let Some(cell) = cell else {
            return Ok(Record::default());
        };
        Ok(Record {
            revision: cell.revision,
            value: cell.value()?,
        })
    }

    async fn lookup(&self, ns: &str, keys: &[&str]) -> Result<Vec<Entry>> {
        entries(self.cells(ns, keys)?)
    }
    async fn lookup_text(&self, ns: &str, keys: &[&str], each: TextVisitor<'_>) -> Result<()> {
        for (key, cell) in self.cells(ns, keys)? {
            if let Some(value) = &cell.value {
                each(&key, cell.revision, value.get());
            }
        }
        Ok(())
    }
    async fn scan(
        &self,
        namespace: &str,
        prefix: &str,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<Entry>> {
        validation::scan(namespace, prefix, after, limit)?;
        let data = self.read()?;
        let Some(keys) = data.records.get(namespace) else {
            return Ok(Vec::new());
        };
        let lower = std::cmp::max(prefix, after.unwrap_or(""));
        let found = keys
            .range(lower.to_owned()..)
            .take_while(|(key, _)| key.starts_with(prefix))
            .filter(|(key, cell)| cell.value.is_some() && Some(key.as_str()) != after)
            .take(limit as usize)
            .map(|(key, cell)| (key.clone(), cell.clone()))
            .collect();
        drop(data);
        entries(found)
    }

    async fn deleted(&self, ns: &str, after: Option<&str>, limit: u32) -> Result<Deleted> {
        validation::scan(ns, "", after, limit)?;
        let data = self.read()?;
        let mut found = Deleted::default();
        let Some(keys) = data.records.get(ns) else {
            return Ok(found);
        };
        let range = (Excluded(after.unwrap_or("")), Unbounded);
        let mut rows = keys.range::<str, _>(range);
        for (key, cell) in rows.by_ref().take(limit as usize) {
            if cell.value.is_none() {
                found.keys.push((key.clone(), cell.revision));
            }
            found.next = Some(key.clone());
        }
        found.next = found.next.filter(|_| rows.next().is_some());
        Ok(found)
    }
    async fn visit(&self, ranges: &[Keys<'_>], each: Visitor<'_>) -> Result<()> {
        validation::ranges(ranges)?;
        let mut found = Vec::new();
        {
            let data = self.read()?;
            for (index, range) in ranges.iter().enumerate() {
                let Some(keys) = data.records.get(range.namespace) else {
                    continue;
                };
                if range.start < range.end {
                    let rows = keys.range(range.start.clone()..range.end.clone());
                    let live = rows.filter(|(_, record)| record.value.is_some());
                    found.extend(live.map(|(key, record)| (index, key.clone(), record.clone())));
                }
            }
        }
        for (index, key, record) in found {
            if let Some(value) = record.value()? {
                let revision = record.revision;
                each(
                    index,
                    Entry {
                        key,
                        revision,
                        value,
                    },
                );
            }
        }
        Ok(())
    }

    async fn stream(&self, stream: &Stream, from_index: u64, limit: u32) -> Result<Vec<Event>> {
        validation::page(from_index, limit)?;
        stream.validate()?;
        let start = usize::try_from(from_index).unwrap_or(usize::MAX);
        let rows = self
            .read()?
            .streams
            .get(stream)
            .and_then(|rows| rows.get(start..))
            .unwrap_or_default()
            .iter()
            .take(limit as usize)
            .cloned()
            .collect();
        events(rows)
    }

    async fn has_operations(&self, id: &str, branch: &str, ids: &[String]) -> Result<bool> {
        validation::document(id)?;
        validation::branch(branch)?;
        Ok(self
            .read()?
            .operations
            .get(id)
            .and_then(|b| b.get(branch))
            .is_some_and(|ops| ids.iter().any(|s| ops.contains(s))))
    }
    async fn document(
        &self,
        document_id: &str,
        branch: &str,
        after_ordinal: u64,
        limit: u32,
    ) -> Result<Vec<Event>> {
        validation::document(document_id)?;
        validation::branch(branch)?;
        validation::page(after_ordinal, limit)?;
        let rows = self
            .read()?
            .documents
            .get(document_id)
            .and_then(|branches| branches.get(branch))
            .map(|m| page(m, after_ordinal, limit))
            .unwrap_or_default();
        events(rows)
    }

    async fn feed(&self, after_ordinal: u64, limit: u32) -> Result<Vec<Event>> {
        validation::page(after_ordinal, limit)?;
        let rows = page(&self.read()?.events, after_ordinal, limit);
        events(rows)
    }

    async fn collection(
        &self,
        ids: &[&str],
        branch: &str,
        after: u64,
        through: u64,
        limit: u32,
    ) -> Result<Vec<Event>> {
        let ids = validation::selected(ids, branch, after, through, limit)?;
        if after >= through || ids.is_empty() {
            return Ok(vec![]);
        }
        let data = self.read()?;
        let range = after + 1..=through;
        // For a short tail, checking membership beats opening one iterator
        // per document. For a sparse subscription merge the document indexes.
        if through - after <= ids.len() as u64 {
            let rows = data
                .events
                .range(range)
                .filter(|(_, e)| {
                    e.stream.branch == branch && ids.contains(e.stream.document_id.as_str())
                })
                .take(limit as usize)
                .map(|(_, row)| row.clone())
                .collect();
            drop(data);
            return events(rows);
        }
        let mut heads = BTreeMap::new();
        for id in ids {
            let Some(log) = data.documents.get(id).and_then(|rows| rows.get(branch)) else {
                continue;
            };
            let mut tail = log.range(range.clone());
            if let Some((key, row)) = tail.next() {
                heads.insert(key, (row, tail));
            }
        }
        let mut rows = Vec::new();
        while let Some((_, (item, mut tail))) = heads.pop_first() {
            rows.push(item.clone());
            if rows.len() == limit as usize {
                break;
            }
            if let Some((key, row)) = tail.next() {
                heads.insert(key, (row, tail));
            }
        }
        drop(heads);
        drop(data);
        events(rows)
    }
    async fn events_at(&self, ordinals: &[u64]) -> Result<Vec<Event>> {
        let keys = validation::positions(ordinals)?;
        let data = self.read()?;
        let rows = keys.iter().filter_map(|key| data.events.get(key).cloned());
        let rows = rows.collect();
        drop(data);
        events(rows)
    }

    async fn head(&self) -> Result<u64> {
        Ok(self.read()?.head)
    }
    fn moved_to(&self) -> Option<Arc<str>> {
        let mark = mark(&*self.read().ok()?).ok().flatten();
        mark.map(|mark| mark.to.into())
    }
    async fn now_ms(&self) -> Result<u64> {
        now()
    }

    async fn is_purged(&self, document_id: &str) -> Result<bool> {
        validation::document(document_id)?;
        Ok(self.read()?.purged.contains(document_id))
    }

    async fn commit(&self, batch: Commit) -> Result<Receipt> {
        Ok(self.decide(batch, |_| Ok(()))?.0)
    }
    /// The rows of this moment. The export shares them with the store.
    async fn begin_export(&self) -> Result<Box<dyn Export + '_>> {
        let data = self.read()?;
        let mut lines = Vec::new();
        lines.extend(data.events.values().cloned().map(Shared::Event));
        let records = data.records.iter();
        for (namespace, keys) in records.filter(|(ns, _)| !crate::moved::stays(ns)) {
            lines.extend(
                keys.iter().map(|(key, cell)| {
                    Shared::Record(namespace.clone(), key.clone(), cell.clone())
                }),
            );
        }
        lines.extend(data.purged.iter().cloned().map(Shared::Purged));
        let (store, purged) = (self.clone(), data.purged.len());
        let changed = move || Ok(store.read()?.purged.len() != purged);
        Ok(Box::new(parts(lines, data.head, changed)))
    }
    async fn begin_import(&self) -> Result<Box<dyn Import + '_>> {
        Ok(Box::new(self.importing()?))
    }
}

/// A line of an export.
enum Shared {
    Event(Arc<Row>),
    Record(String, String, Arc<Cell>),
    Purged(String),
}
impl From<Shared> for Line {
    fn from(line: Shared) -> Self {
        match line {
            Shared::Event(row) => Self::Event(Row::clone(&row)),
            Shared::Record(namespace, key, cell) => Self::Record(StoredRecord {
                namespace,
                key,
                revision: cell.revision,
                value: cell.value.clone(),
            }),
            Shared::Purged(id) => Self::Purged(id),
        }
    }
}

/// The contents of a store that opens again, row by row.
#[derive(Default)]
pub(crate) struct Resuming {
    data: Data,
    last: u64,
    gap: bool,
}
impl Resuming {
    pub fn record(&mut self, record: StoredRecord) -> Result<()> {
        validation::record(&record)?;
        let cell = Arc::new(Cell::new(record.revision, record.value)?);
        let keys = self.data.records.entry(record.namespace).or_default();
        if keys.insert(record.key, cell).is_some() {
            return Err(StoreError::Invalid("duplicate metadata record".into()));
        }
        Ok(())
    }
    /// The events come in the order of their ordinals.
    pub fn event(&mut self, event: Event) -> Result<()> {
        validation::json(&event.payload, MAX_JSON_DEPTH)?;
        event.validate()?;
        if event.ordinal <= self.last {
            return Err(StoreError::Invalid("inconsistent event ordinal".into()));
        }
        self.gap |= event.ordinal != self.last + 1;
        self.last = event.ordinal;
        let next = self.data.streams.get(&event.stream).map_or(0, Vec::len);
        if event.index != next as u64 {
            return Err(StoreError::Invalid("non-contiguous stream index".into()));
        }
        self.data.append(Arc::new(Row::new(event)?));
        Ok(())
    }
    pub fn finish(self, head: u64, purged: Vec<String>) -> Result<MemoryStore> {
        let Self {
            mut data,
            last,
            gap,
        } = self;
        validation::counter(head)?;
        for id in purged {
            validation::document(&id)?;
            if data.documents.contains_key(&id) {
                return Err(StoreError::Invalid("purged document in history".into()));
            }
            if !data.purged.insert(id) {
                return Err(StoreError::Invalid("duplicate purge fence".into()));
            }
        }
        // Only a purge removes ordinals.
        if last > head || (data.purged.is_empty() && (gap || last != head)) {
            let text = "the head does not match the event history";
            return Err(StoreError::Invalid(text.into()));
        }
        data.head = head;
        Ok(MemoryStore(Arc::new(RwLock::new(data))))
    }
}

/// Nobody sees the data before the end.
pub(crate) struct Importing {
    target: MemoryStore,
    data: Data,
    checks: Checks,
}
#[async_trait]
impl Import for Importing {
    async fn add(&mut self, lines: Vec<Line>) -> Result<()> {
        let data = &mut self.data;
        for mut line in lines {
            self.checks.line(&mut line)?;
            match line {
                Line::Event(event) => {
                    if data.purged.contains(&event.stream.document_id) {
                        return Err(StoreError::Purged(event.stream.document_id));
                    }
                    let next = data.streams.get(&event.stream).map_or(0, Vec::len);
                    if event.index != next as u64 {
                        let text = "non-contiguous stream index";
                        return Err(StoreError::Invalid(text.into()));
                    }
                    data.append(Arc::new(event));
                }
                Line::Record(StoredRecord {
                    namespace,
                    key,
                    revision,
                    value,
                }) => {
                    let keys = data.records.entry(namespace).or_default();
                    keys.insert(key, Arc::new(Cell { revision, value }));
                }
                Line::Forgotten { namespace, key } => data.forget(&namespace, &key),
                Line::Purged(id) => data.purge(id),
            }
        }
        Ok(())
    }
    async fn finish(mut self: Box<Self>, head: u64) -> Result<()> {
        self.checks.end(head)?;
        self.data.head = head;
        let mut data = self.target.write()?;
        MemoryStore::empty(&data)?;
        *data = self.data;
        Ok(())
    }
}
impl MemoryStore {
    /// Re-open a journal without clearing live fences. Importing a backup
    /// uses Store::restore instead, which invalidates previous owners.
    pub fn resume(snapshot: Snapshot) -> Result<Self> {
        if snapshot.version != SNAPSHOT_VERSION {
            return Err(StoreError::Schema(snapshot.version.into()));
        }
        let mut store = Resuming::default();
        for record in snapshot.records {
            store.record(record)?;
        }
        for event in snapshot.events {
            store.event(event)?;
        }
        store.finish(snapshot.head, snapshot.purged)
    }
    pub(crate) fn importing(&self) -> Result<Importing> {
        Self::empty(&*self.read()?)?;
        Ok(Importing {
            target: self.clone(),
            data: Data::default(),
            checks: Checks::default(),
        })
    }
    fn empty(data: &Data) -> Result<()> {
        if data.head != 0 || !data.records.is_empty() || !data.purged.is_empty() {
            return Err(StoreError::Conflict(
                "restore requires an empty store".into(),
            ));
        }
        Ok(())
    }
}

fn mark(data: &Data) -> Result<Option<Moved>> {
    let (namespace, key) = crate::moved::RECORD;
    let cell = data.record(namespace, key);
    Moved::of(cell.map(|cell| cell.value()).transpose()?.flatten())
}
fn decide(data: &Data, batch: &Commit) -> Result<Receipt> {
    let mark = mark(data)?;
    batch
        .admitted(mark.is_some())
        .map_err(|refused| match (refused, mark) {
            (StoreError::Moved(_), Some(mark)) => StoreError::Moved(mark.to),
            (refused, _) => refused,
        })?;
    let mut inputs = batch.inputs()?;
    for (&(ns, key), record) in &mut inputs.records {
        if let Some(current) = data.record(ns, key) {
            record.revision = current.revision;
            if ns == lease::NAMESPACE {
                record.value = current.value()?;
            }
        }
    }
    for (stream, next) in &mut inputs.streams {
        if data.purged.contains(&stream.document_id) {
            return Err(StoreError::Purged(stream.document_id.clone()));
        }
        if let Some(events) = data.streams.get(*stream) {
            *next = events.len() as u64;
        }
    }
    let time = if batch.requires_time() { now()? } else { 0 };
    let receipt = batch.decide(inputs, data.head, time)?;

    Ok(receipt)
}
fn apply(data: &mut Data, change: &Change) {
    for (ns, key, record) in &change.records {
        data.records
            .entry(ns.clone())
            .or_default()
            .insert(key.clone(), record.clone());
    }
    for (ns, key) in &change.forgotten {
        data.forget(ns, key);
    }
    for row in &change.events {
        data.append(row.clone());
    }
    for id in &change.purged {
        data.purge(id.clone())
    }
    for id in &change.removed {
        data.remove(id);
    }
    data.head = change.head;
}

/// What one commit does. Two stores that apply it share its rows.
pub(crate) struct Change {
    pub head: u64,
    pub records: Vec<(String, String, Arc<Cell>)>,
    pub forgotten: Vec<(String, String)>,
    pub events: Vec<Arc<Row>>,
    /// With the name that a removal leaves.
    pub purged: Vec<String>,
    pub removed: Vec<String>,
    /// Deadline of the earliest lease used by the decision. A durable
    /// journal checks this deadline again inside its own transaction.
    #[cfg_attr(not(feature = "journal"), allow(dead_code))]
    pub valid_until: Option<u64>,
}
impl Change {
    fn new(batch: Commit, receipt: &Receipt) -> Result<Self> {
        let valid_until = batch
            .fences
            .iter()
            .map(|l| l.expires_at_ms)
            .chain(
                batch
                    .changes
                    .iter()
                    .filter(|(ns, _, _)| ns == lease::NAMESPACE)
                    .filter_map(|(_, _, v)| v.as_ref()?.get("expiresAtMs")?.as_u64()),
            )
            .min();
        let purged = batch.fenced();
        let records = batch.changes.into_iter().zip(&receipt.revisions);
        let events = batch.appends.into_iter().zip(&receipt.ordinals);
        Ok(Self {
            head: receipt.head,
            records: records
                .map(|((ns, key, value), &revision)| {
                    Ok((ns, key, Arc::new(Cell::new(revision, value)?)))
                })
                .collect::<Result<_>>()?,
            events: events
                .map(|(row, &ordinal)| Ok(Arc::new(Row::new(row.at(ordinal))?)))
                .collect::<Result<_>>()?,
            forgotten: batch.forgotten,
            purged,
            removed: batch.removals,
            valid_until,
        })
    }
}

impl MemoryStore {
    /// Commit, and say what the commit did, so that `apply` can repeat it.
    /// Nothing changes if `check` refuses that.
    pub(crate) fn decide(
        &self,
        batch: Commit,
        check: impl FnOnce(&Change) -> Result<()>,
    ) -> Result<(Receipt, Change)> {
        let mut data = self.write()?;
        let receipt = decide(&data, &batch)?;
        let change = Change::new(batch, &receipt)?;
        check(&change)?;
        apply(&mut data, &change);
        Ok((receipt, change))
    }
}
/// For a journal, which keeps one store ahead of the other.
#[cfg(feature = "journal")]
impl MemoryStore {
    /// Repeat a commit of a store that had the same contents.
    pub(crate) fn apply(&self, change: &Change) -> Result<()> {
        apply(&mut *self.write()?, change);
        Ok(())
    }
    /// A second store with the same contents. The two share their rows.
    pub(crate) fn fork(&self) -> Result<Self> {
        Ok(Self(Arc::new(RwLock::new(self.read()?.clone()))))
    }
    /// Take the contents of another store, and share its rows.
    pub(crate) fn adopt(&self, other: &Self) -> Result<()> {
        let data = other.read()?.clone();
        *self.write()? = data;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Stream;
    use serde_json::json;

    fn event(ordinal: u64, document: &str, index: u64) -> Event {
        Event {
            ordinal,
            stream: Stream::new(document, "main", "global"),
            index,
            operation_id: format!("operation-{ordinal}"),
            source_peer: None,
            payload: json!({ "ordinal": ordinal }),
        }
    }
    fn record(key: &str) -> StoredRecord {
        StoredRecord {
            namespace: "jobs".into(),
            key: key.into(),
            revision: 1,
            value: Some(json!(1)),
        }
    }
    fn resumed(events: Vec<Event>, head: u64, purged: &[&str]) -> Result<MemoryStore> {
        let mut resuming = Resuming::default();
        for event in events {
            resuming.event(event)?;
        }
        resuming.finish(head, purged.iter().map(|id| id.to_string()).collect())
    }
    fn refused<T>(result: Result<T>, reason: &str) {
        match result {
            Err(StoreError::Invalid(text)) => assert_eq!(text, reason),
            Err(error) => panic!("{error}"),
            Ok(_) => panic!("accepted: {reason}"),
        }
    }

    #[test]
    fn a_store_opens_again_only_with_a_complete_history() {
        const HEAD: &str = "the head does not match the event history";
        let history = || vec![event(1, "a", 0), event(2, "b", 0), event(3, "a", 1)];
        assert!(resumed(history(), 3, &[]).is_ok());
        assert!(resumed(vec![], 0, &[]).is_ok());

        let order = vec![event(2, "a", 0), event(1, "b", 0)];
        refused(resumed(order, 2, &[]), "inconsistent event ordinal");
        let twice = vec![event(1, "a", 0), event(1, "b", 0)];
        refused(resumed(twice, 1, &[]), "inconsistent event ordinal");
        let index = vec![event(1, "a", 0), event(2, "a", 2)];
        refused(resumed(index, 2, &[]), "non-contiguous stream index");

        // Only the purge of a document leaves a gap, also at the end.
        let gap = || vec![event(1, "a", 0), event(3, "a", 1)];
        refused(resumed(gap(), 3, &[]), HEAD);
        assert!(resumed(gap(), 3, &["b"]).is_ok());
        refused(resumed(history(), 4, &[]), HEAD);
        assert!(resumed(history(), 4, &["c"]).is_ok());
        for purged in [&[][..], &["c"]] {
            refused(resumed(history(), 2, purged), HEAD);
        }

        let present = resumed(history(), 3, &["b"]);
        refused(present, "purged document in history");
        let fences = resumed(history(), 3, &["c", "c"]);
        refused(fences, "duplicate purge fence");
    }

    #[test]
    fn a_store_opens_again_with_one_record_for_each_key() {
        let mut resuming = Resuming::default();
        resuming.record(record("a")).unwrap();
        resuming.record(record("b")).unwrap();
        refused(resuming.record(record("a")), "duplicate metadata record");
    }
}
