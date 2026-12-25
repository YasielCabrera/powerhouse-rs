//! The records that this process read or wrote last. Only the writer of a store
//! has them, because nobody else can change a record while it holds the lease.
//!
//! A record is never older than the store: a commit takes its records away
//! before it starts, and they come back when the store has answered. While a
//! commit is on its way, everybody reads them from the store.
use ph_store::{Commit, Entry, Receipt, Record};
use serde_json::Value;
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::{Duration, Instant},
};

/// The answers of `is_purged`. No store accepts a namespace with this name.
const PURGED: &str = "\0purged";
/// The lease itself, which the store changes without a commit of this process.
const INTERNAL: &str = "$ph/";
/// Commits without an answer keep this many records out of the memory. With
/// more of them, nothing is kept until the next lease.
const MAX_UNCERTAIN: usize = 4096;

type Name = (String, String);

struct Kept {
    record: Arc<Record>,
    bytes: usize,
    order: u64,
    used: Instant,
}
/// A record with its size. Nothing large is measured or copied under the lock.
struct Weighed(Arc<Record>, usize);
impl Weighed {
    fn new(revision: u64, value: Option<Value>) -> Self {
        let bytes = value.as_ref().map_or(0, size);
        Self(Arc::new(Record { revision, value }), bytes)
    }
}
/// The commits on their way that change one record.
#[derive(Default)]
struct Changing {
    commits: usize,
    /// There were several at once. Their answers can come in another order
    /// than their changes, so only the store knows the last one.
    several: bool,
}
/// The reads of one record that are on their way.
#[derive(Default)]
struct Asked {
    readers: usize,
    /// A commit started since the first of them.
    changed: bool,
}
#[derive(Default)]
struct Shelf {
    entries: HashMap<Name, Kept>,
    /// By the time of the last use.
    order: BTreeMap<u64, Name>,
    clock: u64,
    bytes: usize,
    reading: HashMap<Name, Asked>,
    writing: HashMap<Name, Changing>,
    uncertain: usize,
    /// The namespaces that somebody reads by key. A commit keeps no others.
    namespaces: HashSet<String>,
}
impl Shelf {
    fn remove(&mut self, name: &Name) {
        if let Some(old) = self.entries.remove(name) {
            self.order.remove(&old.order);
            self.bytes -= old.bytes;
        }
    }
    fn oldest(&self) -> Option<Name> {
        self.order.first_key_value().map(|(_, name)| name.clone())
    }
    fn get(&mut self, name: &Name) -> Option<Arc<Record>> {
        let kept = self.entries.get_mut(name)?;
        self.clock += 1;
        self.order.remove(&kept.order);
        kept.order = self.clock;
        kept.used = Instant::now();
        self.order.insert(kept.order, name.clone());
        Some(kept.record.clone())
    }
    fn put(&mut self, limit: usize, name: Name, Weighed(record, bytes): Weighed) {
        self.remove(&name);
        let bytes = 256 + name.0.len() + 2 * name.1.len() + bytes;
        // One very large record must not push out all others.
        if bytes > limit / 4 || self.uncertain > MAX_UNCERTAIN {
            return;
        }
        while self.bytes + bytes > limit
            && let Some(oldest) = self.oldest()
        {
            self.remove(&oldest);
        }
        self.clock += 1;
        self.bytes += bytes;
        self.order.insert(self.clock, name.clone());
        let kept = Kept {
            record,
            bytes,
            order: self.clock,
            used: Instant::now(),
        };
        self.entries.insert(name, kept);
    }
}
/// About what a value needs in memory.
fn size(value: &Value) -> usize {
    32 + match value {
        Value::String(text) => text.len(),
        Value::Array(items) => items.iter().map(size).sum(),
        Value::Object(fields) => fields.iter().map(|(k, v)| 48 + k.len() + size(v)).sum(),
        _ => 0,
    }
}

pub(crate) struct Records {
    limit: usize,
    shelf: Mutex<Shelf>,
}
impl Records {
    /// `None` for a limit of zero bytes.
    pub fn new(limit: usize) -> Option<Self> {
        (limit > 0).then(|| Self {
            limit,
            shelf: Mutex::default(),
        })
    }
    fn shelf(&self) -> MutexGuard<'_, Shelf> {
        self.shelf.lock().unwrap_or_else(PoisonError::into_inner)
    }
    /// The records that are here, and a ticket to bring the others.
    fn ask(&self, names: Vec<Name>) -> (Vec<Option<Arc<Record>>>, Reading<'_>) {
        let mut shelf = self.shelf();
        if let Some((namespace, _)) = names.first()
            && !shelf.namespaces.contains(namespace)
        {
            shelf.namespaces.insert(namespace.clone());
        }
        let found = names.iter().map(|name| shelf.get(name)).collect();
        for name in &names {
            let changed = shelf.writing.contains_key(name);
            let asked = shelf.reading.entry(name.clone()).or_default();
            asked.readers += 1;
            asked.changed |= changed;
        }
        let records = self;
        (found, Reading { records, names })
    }
    /// `read` asks the store if the record is not here.
    pub async fn get<E>(
        &self,
        namespace: &str,
        key: &str,
        read: impl Future<Output = Result<Record, E>>,
    ) -> Result<Record, E> {
        if namespace.starts_with(INTERNAL) {
            return read.await;
        }
        let (mut found, reading) = self.ask(vec![(namespace.into(), key.into())]);
        if let Some(record) = found.pop().flatten() {
            return Ok(Record::clone(&record));
        }
        let record = read.await?;
        reading.keep([(key, record.revision, record.value.clone())].into_iter());
        Ok(record)
    }
    pub async fn is_purged<E>(
        &self,
        id: &str,
        read: impl Future<Output = Result<bool, E>>,
    ) -> Result<bool, E> {
        let read = async {
            let value = Some(Value::Bool(read.await?));
            Ok(Record { revision: 0, value })
        };
        let record = self.get(PURGED, id, read).await?;
        Ok(record.value == Some(Value::Bool(true)))
    }
    /// The live entries with these keys, in the order of the keys. All of them
    /// show the same commit, as those of one statement do.
    pub async fn lookup<E, F: Future<Output = Result<Vec<Entry>, E>>>(
        &self,
        namespace: &str,
        keys: &[&str],
        read: impl Fn(Vec<String>) -> F,
    ) -> Result<Vec<Entry>, E> {
        let all = || keys.iter().map(|key| (*key).to_owned()).collect();
        if namespace.starts_with(INTERNAL) || keys.is_empty() {
            return read(all()).await;
        }
        let keys: std::collections::BTreeSet<&str> = keys.iter().copied().collect();
        let names = keys.iter().map(|key| (namespace.into(), (*key).into()));
        let (found, reading) = self.ask(names.collect());
        let mut missing = vec![];
        let mut entries = BTreeMap::new();
        let mut here = false;
        for (key, record) in keys.iter().zip(found) {
            let Some(record) = record else {
                missing.push((*key).to_owned());
                continue;
            };
            here = true;
            if let Some(value) = record.value.clone() {
                let entry = Entry {
                    key: (*key).to_owned(),
                    revision: record.revision,
                    value,
                };
                entries.insert(entry.key.clone(), entry);
            }
        }
        if missing.is_empty() {
            return Ok(entries.into_values().collect());
        }
        let rows = read(missing).await?;
        if here && reading.changed() {
            // A commit in the meantime can have changed the ones from here.
            return read(all()).await;
        }
        let new = rows.iter();
        reading.keep(new.map(|row| (&*row.key, row.revision, Some(row.value.clone()))));
        entries.extend(rows.into_iter().map(|row| (row.key.clone(), row)));
        Ok(entries.into_values().collect())
    }
    /// Call this before the commit goes to the store.
    pub fn write(&self, batch: &Commit) -> Writing<'_> {
        let known = self.shelf().namespaces.clone();
        let mut changes = HashMap::new();
        for (position, (namespace, key, value)) in batch.changes.iter().enumerate() {
            if namespace.starts_with(INTERNAL) {
                continue;
            }
            let value = known.contains(namespace).then(|| value.clone());
            changes.insert((namespace.clone(), key.clone()), Some((position, value)));
        }
        for id in &batch.purges {
            changes.insert((PURGED.into(), id.clone()), None);
        }
        let mut shelf = self.shelf();
        for name in changes.keys() {
            shelf.remove(name);
            let changing = shelf.writing.entry(name.clone()).or_default();
            changing.commits += 1;
            changing.several |= changing.commits > 1;
            if let Some(asked) = shelf.reading.get_mut(name) {
                asked.changed = true;
            }
        }
        Writing {
            records: self,
            changes,
        }
    }
    /// Give back the memory of the records that nobody used for this time.
    pub fn forget_unused(&self, time: Duration) {
        let mut shelf = self.shelf();
        while let Some(oldest) = shelf.oldest()
            && shelf.entries[&oldest].used.elapsed() >= time
        {
            shelf.remove(&oldest);
        }
        if shelf.entries.is_empty() {
            shelf.entries.shrink_to_fit();
        }
    }
}

/// Reads on their way. What they bring stays here only if no commit changed it
/// in the meantime.
struct Reading<'a> {
    records: &'a Records,
    names: Vec<Name>,
}
impl Reading<'_> {
    fn changed(&self) -> bool {
        let shelf = self.records.shelf();
        let changed = |name| shelf.reading.get(name).is_none_or(|asked| asked.changed);
        self.names.iter().any(changed)
    }
    fn keep<'b>(&self, records: impl Iterator<Item = (&'b str, u64, Option<Value>)>) {
        let records = records.map(|(key, revision, value)| (key, Weighed::new(revision, value)));
        let records: Vec<_> = records.collect();
        let mut shelf = self.records.shelf();
        for (key, record) in records {
            let name = self
                .names
                .binary_search_by(|(_, name)| name.as_str().cmp(key));
            let Some(name) = name.ok().map(|at| &self.names[at]) else {
                continue;
            };
            if shelf.reading.get(name).is_some_and(|asked| !asked.changed) {
                shelf.put(self.records.limit, name.clone(), record);
            }
        }
    }
}
impl Drop for Reading<'_> {
    fn drop(&mut self) {
        let mut shelf = self.records.shelf();
        for name in &self.names {
            if let Some(asked) = shelf.reading.get_mut(name) {
                asked.readers -= 1;
                if asked.readers == 0 {
                    shelf.reading.remove(name);
                }
            }
        }
    }
}

type Changed = Option<(usize, Option<Option<Value>>)>;
/// A commit on its way. Without an answer of the store its records stay out of
/// the memory, because the store can still make this commit later.
pub(crate) struct Writing<'a> {
    records: &'a Records,
    changes: HashMap<Name, Changed>,
}
impl Writing<'_> {
    pub fn done(mut self, receipt: &Receipt) {
        self.finish(Some(receipt));
    }
    /// The store refused the commit, so nothing changed.
    pub fn refused(mut self) {
        self.finish(None);
    }
    fn finish(&mut self, receipt: Option<&Receipt>) {
        let changes = std::mem::take(&mut self.changes).into_iter();
        let changes = changes.map(|(name, change)| {
            let new = change
                .zip(receipt)
                .and_then(|((position, value), receipt)| {
                    let revision = *receipt.revisions.get(position)?;
                    Some(Weighed::new(revision, value?))
                });
            (name, new)
        });
        let changes: Vec<_> = changes.collect();
        let mut shelf = self.records.shelf();
        for (name, new) in changes {
            let Some(changing) = shelf.writing.get_mut(&name) else {
                continue;
            };
            changing.commits -= 1;
            if changing.commits > 0 {
                continue;
            }
            let several = changing.several;
            shelf.writing.remove(&name);
            if let Some(new) = new.filter(|_| !several) {
                shelf.put(self.records.limit, name, new);
            }
        }
    }
}
impl Drop for Writing<'_> {
    fn drop(&mut self) {
        if !self.changes.is_empty() {
            self.records.shelf().uncertain += self.changes.len();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ph_store::{MemoryStore, Store, StoreError};
    use serde_json::json;
    use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
    use tokio::task::{JoinSet, yield_now};

    const KEYS: [&str; 3] = ["a", "b", "c"];

    /// Different every time, also between two tasks.
    fn roll(sides: u64) -> u64 {
        static STATE: AtomicU64 = AtomicU64::new(7);
        let next = STATE.fetch_add(0x9E37_79B9_7F4A_7C15, SeqCst);
        let mixed = (next ^ (next >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        (mixed >> 33) % sides
    }
    async fn wait() {
        for _ in 0..roll(6) {
            yield_now().await;
        }
    }
    /// A store whose requests and answers take a while.
    #[derive(Default)]
    struct Slow(MemoryStore);
    impl Slow {
        async fn get(&self, key: &str) -> ph_store::Result<Record> {
            wait().await;
            let record = self.0.get("test", key).await;
            wait().await;
            record
        }
        async fn lookup(&self, keys: Vec<String>) -> ph_store::Result<Vec<Entry>> {
            let keys: Vec<_> = keys.iter().map(String::as_str).collect();
            wait().await;
            let entries = self.0.lookup("test", &keys).await;
            wait().await;
            entries
        }
        async fn commit(&self, batch: Commit) -> ph_store::Result<Receipt> {
            wait().await;
            let receipt = self.0.commit(batch).await;
            wait().await;
            receipt
        }
    }

    /// The writers raise both numbers together, so a reader can tell whether it
    /// saw a part of a commit or an older one than before.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn no_reader_sees_an_older_record() {
        for limit in [600, 1 << 20] {
            let store = Arc::new(Slow::default());
            let records = Arc::new(Records::new(limit).unwrap());
            // What the finished commits have at least.
            let floor = Arc::new(AtomicU64::new(0));
            let mut tasks = JoinSet::new();
            for writer in 0..4 {
                let (store, records, floor) = (store.clone(), records.clone(), floor.clone());
                tasks.spawn(async move {
                    for _ in 0..400 {
                        let read = store.get(KEYS[0]);
                        let old = records.get("test", KEYS[0], read).await.unwrap();
                        let value = old.value.and_then(|value| value.as_u64()).unwrap_or(0) + 1;
                        let mut batch = Commit::default();
                        batch.guard("test", KEYS[0], old.revision);
                        for key in KEYS {
                            batch.put("test", key, json!(value));
                        }
                        let writing = records.write(&batch);
                        // The store ends a commit whose caller is gone.
                        let running = store.clone();
                        let commit = tokio::spawn(async move { running.commit(batch).await });
                        if writer == 0 && value > 800 && roll(8) == 0 {
                            drop(writing);
                            continue;
                        }
                        match commit.await.unwrap() {
                            Ok(receipt) => {
                                writing.done(&receipt);
                                floor.fetch_max(value, SeqCst);
                            }
                            Err(StoreError::Conflict(_)) => writing.refused(),
                            Err(error) => panic!("{error}"),
                        }
                    }
                });
            }
            for _ in 0..4 {
                let (store, records, floor) = (store.clone(), records.clone(), floor.clone());
                tasks.spawn(async move {
                    let mut last = 0;
                    for _ in 0..1500 {
                        let known = floor.load(SeqCst);
                        let entries = records.lookup("test", &KEYS, |keys| store.lookup(keys));
                        let entries = entries.await.unwrap();
                        let values: Vec<_> = entries.iter().map(|e| e.value.as_u64()).collect();
                        assert!(values.windows(2).all(|pair| pair[0] == pair[1]));
                        let value = values.first().copied().flatten().unwrap_or(0);
                        assert!(value >= known.max(last), "{value} after {known} and {last}");
                        last = value;
                        let key = KEYS[roll(3) as usize];
                        let one = records.get("test", key, store.get(key)).await.unwrap();
                        let one = one.value.and_then(|value| value.as_u64()).unwrap_or(0);
                        assert!(one >= last, "{one} after {last}");
                        last = one;
                    }
                });
            }
            while let Some(task) = tasks.join_next().await {
                task.unwrap();
            }
            let shelf = records.shelf();
            assert!(shelf.bytes <= limit && shelf.reading.is_empty());
        }
    }

    #[tokio::test]
    async fn the_memory_has_a_limit_and_gets_empty() {
        let records = Records::new(100_000).unwrap();
        let large = json!("x".repeat(9_000));
        let read = |value: Value| async {
            Ok::<_, StoreError>(Record {
                revision: 1,
                value: Some(value),
            })
        };
        for n in 0..50 {
            let key = n.to_string();
            records
                .get("test", &key, read(large.clone()))
                .await
                .unwrap();
        }
        assert!((90_000..=100_000).contains(&records.shelf().bytes));
        // The oldest ones left first.
        let first: Vec<_> = records.shelf().order.values().cloned().collect();
        assert_eq!(first.first().map(|name| &*name.1), Some("40"));
        // One record cannot take a large part.
        let huge = json!("x".repeat(30_000));
        records.get("test", "huge", read(huge)).await.unwrap();
        assert!(
            !records
                .shelf()
                .entries
                .contains_key(&("test".into(), "huge".into()))
        );
        records.forget_unused(Duration::from_secs(60));
        assert!(!records.shelf().entries.is_empty());
        records.forget_unused(Duration::ZERO);
        let shelf = records.shelf();
        assert!(shelf.entries.is_empty() && shelf.order.is_empty() && shelf.bytes == 0);
    }
}
