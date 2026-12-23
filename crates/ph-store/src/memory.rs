use super::*;
use std::{
    collections::{BTreeMap, BTreeSet},
    ops::Bound::{Excluded, Unbounded},
    sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard},
};
use web_time::{SystemTime, UNIX_EPOCH};

type EventLog = BTreeMap<u64, Arc<Event>>;

#[derive(Clone, Default)]
struct Data {
    head: u64,
    records: BTreeMap<String, BTreeMap<String, Arc<Record>>>,
    events: EventLog,
    operations: BTreeMap<String, BTreeMap<String, BTreeSet<String>>>,
    streams: BTreeMap<Stream, Vec<Arc<Event>>>,
    documents: BTreeMap<String, BTreeMap<String, EventLog>>,
    purged: BTreeSet<String>,
}

impl Data {
    fn record(&self, ns: &str, k: &str) -> Option<&Record> {
        self.records.get(ns)?.get(k).map(Arc::as_ref)
    }

    fn append(&mut self, row: Arc<Event>) {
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

    fn purge(&mut self, id: String) {
        self.operations.remove(&id);
        if let Some(branches) = self.documents.remove(&id) {
            for events in branches.into_values() {
                for (ordinal, event) in events {
                    if event.index == 0 {
                        self.streams.remove(&event.stream);
                    }
                    self.events.remove(&ordinal);
                }
            }
        }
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

fn page(events: &EventLog, after: u64, limit: u32) -> Vec<Event> {
    events
        .range((Excluded(after), Unbounded))
        .take(limit as usize)
        .map(|(_, e)| (**e).clone())
        .collect()
}

#[async_trait]
impl Store for MemoryStore {
    async fn get(&self, namespace: &str, key: &str) -> Result<Record> {
        validation::key(namespace, key)?;
        Ok(self
            .read()?
            .record(namespace, key)
            .cloned()
            .unwrap_or_default())
    }

    async fn lookup(&self, ns: &str, keys: &[&str]) -> Result<Vec<Entry>> {
        let selected = validation::live_keys(ns, keys)?;
        let data = self.read()?;
        Ok(selected
            .into_iter()
            .filter_map(|key| {
                let record = data.record(ns, key)?;
                Some(Entry {
                    key: key.to_owned(),
                    revision: record.revision,
                    value: record.value.clone()?,
                })
            })
            .collect())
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
        Ok(keys
            .range(lower.to_owned()..)
            .take_while(|(key, _)| key.starts_with(prefix))
            .filter(|(key, _)| Some(key.as_str()) != after)
            .filter_map(|(key, record)| {
                Some(Entry {
                    key: key.clone(),
                    revision: record.revision,
                    value: record.value.clone()?,
                })
            })
            .take(limit as usize)
            .collect())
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
            if let Some(value) = record.value.clone() {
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
        let data = self.read()?;
        let start = usize::try_from(from_index).unwrap_or(usize::MAX);
        Ok(data
            .streams
            .get(stream)
            .and_then(|events| events.get(start..))
            .unwrap_or_default()
            .iter()
            .take(limit as usize)
            .map(|e| (**e).clone())
            .collect())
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
        Ok(self
            .read()?
            .documents
            .get(document_id)
            .and_then(|branches| branches.get(branch))
            .map(|m| page(m, after_ordinal, limit))
            .unwrap_or_default())
    }

    async fn feed(&self, after_ordinal: u64, limit: u32) -> Result<Vec<Event>> {
        validation::page(after_ordinal, limit)?;
        Ok(page(&self.read()?.events, after_ordinal, limit))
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
            return Ok(data
                .events
                .range(range)
                .filter(|(_, e)| {
                    e.stream.branch == branch && ids.contains(e.stream.document_id.as_str())
                })
                .take(limit as usize)
                .map(|(_, e)| e.as_ref().clone())
                .collect());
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
        let mut events = Vec::new();
        while let Some((_, (item, mut tail))) = heads.pop_first() {
            events.push(item.as_ref().clone());
            if events.len() == limit as usize {
                break;
            }
            if let Some((key, row)) = tail.next() {
                heads.insert(key, (row, tail));
            }
        }
        Ok(events)
    }
    async fn events_at(&self, ordinals: &[u64]) -> Result<Vec<Event>> {
        let keys = validation::positions(ordinals)?;
        let data = self.read()?;
        Ok(keys
            .iter()
            .filter_map(|key| data.events.get(key).map(|row| row.as_ref().clone()))
            .collect())
    }

    async fn head(&self) -> Result<u64> {
        Ok(self.read()?.head)
    }
    async fn now_ms(&self) -> Result<u64> {
        now()
    }

    async fn is_purged(&self, document_id: &str) -> Result<bool> {
        validation::document(document_id)?;
        Ok(self.read()?.purged.contains(document_id))
    }

    async fn commit(&self, batch: Commit) -> Result<Receipt> {
        Ok(self.decide(batch)?.0)
    }
    async fn export(&self) -> Result<Snapshot> {
        let data = self.read()?;
        Ok(Snapshot {
            version: SNAPSHOT_VERSION,
            head: data.head,
            records: data
                .records
                .iter()
                .flat_map(|(ns, keys)| {
                    keys.iter().map(move |(key, r)| StoredRecord {
                        namespace: ns.clone(),
                        key: key.clone(),
                        revision: r.revision,
                        value: r.value.clone(),
                    })
                })
                .collect(),
            events: data.events.values().map(|e| (**e).clone()).collect(),
            purged: data.purged.iter().cloned().collect(),
        })
    }

    async fn restore(&self, mut snapshot: Snapshot) -> Result<()> {
        snapshot.prepare_restore()?;
        self.install(snapshot)
    }
}
impl MemoryStore {
    /// Re-open a journal without clearing live fences. Importing a backup
    /// uses Store::restore instead, which invalidates previous owners.
    pub fn resume(snapshot: Snapshot) -> Result<Self> {
        snapshot.validate()?;
        let store = Self::default();
        store.install(snapshot)?;
        Ok(store)
    }
    pub(crate) fn install(&self, snapshot: Snapshot) -> Result<()> {
        let mut restored = Data {
            head: snapshot.head,
            purged: snapshot.purged.into_iter().collect(),
            ..Default::default()
        };
        for r in snapshot.records {
            restored.records.entry(r.namespace).or_default().insert(
                r.key,
                Arc::new(Record {
                    revision: r.revision,
                    value: r.value,
                }),
            );
        }
        for event in snapshot.events {
            restored.append(Arc::new(event));
        }
        let mut data = self.write()?;
        if data.head != 0 || !data.records.is_empty() || !data.purged.is_empty() {
            return Err(StoreError::Conflict(
                "restore requires an empty store".into(),
            ));
        }
        *data = restored;
        Ok(())
    }
}

fn decide(data: &Data, batch: &Commit) -> Result<Receipt> {
    let mut inputs = batch.inputs()?;
    for (&(ns, key), record) in &mut inputs.records {
        if let Some(current) = data.record(ns, key) {
            record.revision = current.revision;
            if ns == lease::NAMESPACE {
                record.value.clone_from(&current.value);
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
    for row in &change.events {
        data.append(row.clone());
    }
    for id in &change.purged {
        data.purge(id.clone())
    }
    data.head = change.head;
}

/// What one commit does. Two stores that apply it share its rows.
pub(crate) struct Change {
    pub head: u64,
    pub records: Vec<(String, String, Arc<Record>)>,
    pub events: Vec<Arc<Event>>,
    pub purged: Vec<String>,
    /// Deadline of the earliest lease used by the decision. A durable
    /// journal checks this deadline again inside its own transaction.
    #[cfg_attr(not(feature = "journal"), allow(dead_code))]
    pub valid_until: Option<u64>,
}
impl Change {
    fn new(batch: Commit, receipt: &Receipt) -> Self {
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
        let records = batch.changes.into_iter().zip(&receipt.revisions);
        let events = batch.appends.into_iter().zip(&receipt.ordinals);
        Self {
            head: receipt.head,
            records: records
                .map(|((ns, key, value), &revision)| {
                    (ns, key, Arc::new(Record { revision, value }))
                })
                .collect(),
            events: events
                .map(|(row, &ordinal)| Arc::new(row.at(ordinal)))
                .collect(),
            purged: batch.purges,
            valid_until,
        }
    }
}

impl MemoryStore {
    /// Commit, and say what the commit did, so that `apply` can repeat it.
    pub(crate) fn decide(&self, batch: Commit) -> Result<(Receipt, Change)> {
        let mut data = self.write()?;
        let receipt = decide(&data, &batch)?;
        let change = Change::new(batch, &receipt);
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
    pub(crate) fn is_empty(&self) -> Result<bool> {
        let data = self.read()?;
        Ok(data.head == 0 && data.records.is_empty() && data.purged.is_empty())
    }
}
