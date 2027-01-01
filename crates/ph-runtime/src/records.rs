//! The records that this process read or wrote last. Only the writer of a store
//! has them, because nobody else can change a record while it holds the lease.
//!
//! A record is never older than the store: a commit takes its records away
//! before it starts, and they come back when the store has answered. While a
//! commit is on its way, everybody reads them from the store.
//!
//! A record that somebody only reads gets in with its second use. A walk over
//! all documents would otherwise fill the memory with records that nobody needs
//! again. A record that changed gets in at once, because its writer reads it
//! next, for example the job of an edit.
use ph_store::{Commit, Entry, Receipt, Record, Store, TextVisitor};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque, hash_map::RandomState},
    hash::BuildHasher,
    sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError},
    time::{Duration, Instant},
};

/// The answers of `is_purged`. No store accepts a namespace with this name.
const PURGED: &str = "\0purged";
/// The lease itself, which the store changes without a commit of this process.
const INTERNAL: &str = "$ph/";
/// Commits without an answer keep this many records out of the memory. With
/// more of them, nothing is kept until the next lease.
const MAX_UNCERTAIN: usize = 4096;

/// The namespace and the key.
type Name = Arc<str>;
fn name(namespace: &str, key: &str) -> Name {
    format!("{namespace}\0{key}").into()
}
/// About what the maps and the allocator need for one record.
const OVERHEAD: usize = 280;
/// The largest record that gets in. A larger one must not push out all others.
fn most(limit: usize) -> usize {
    limit / 4
}
/// The largest text that a reader of a part of it leaves here. The copy of a
/// larger one would cost more than such a read.
const COPIED: usize = 16 * 1024;
/// The records whose readers need the whole text, of any size.
const WHOLE: [&str; 3] = ["reactor.access", "reactor.card", "reactor.drive-node"];

/// The JSON text needs a third of the memory of a parsed value or less, and its
/// size is known.
#[derive(Clone)]
struct Packed {
    revision: u64,
    json: Option<Arc<Box<str>>>,
}
impl Packed {
    /// `None` keeps the record out. A text above `most` bytes is not made.
    fn new(most: usize, revision: u64, value: Option<&Value>) -> Option<Self> {
        let pack = |value| {
            let least = least(value);
            let mut text = Vec::with_capacity(if least > most { return None } else { least });
            serde_json::to_writer(&mut text, value).ok()?;
            let text = String::from_utf8(text).ok()?;
            (text.len() <= most).then(|| Arc::new(text.into_boxed_str()))
        };
        let json = match value {
            Some(value) => Some(pack(value)?),
            None => None,
        };
        Some(Self { revision, json })
    }
    fn value(&self) -> Result<Option<Value>, serde_json::Error> {
        let json = self.json.as_deref();
        json.map(|json| serde_json::from_str(json)).transpose()
    }
}
/// The JSON text of a value has this size or a little more. Only the escaped
/// characters and the other digits of the numbers are missing.
fn least(value: &Value) -> usize {
    match value {
        Value::Null | Value::Bool(_) => 4,
        Value::Number(_) => 1,
        Value::String(text) => text.len() + 2,
        Value::Array(items) => 1 + items.len().max(1) + items.iter().map(least).sum::<usize>(),
        Value::Object(fields) => {
            let texts = fields
                .iter()
                .map(|(name, value)| name.len() + 3 + least(value));
            1 + fields.len().max(1) + texts.sum::<usize>()
        }
    }
}
struct Kept {
    record: Packed,
    bytes: usize,
    order: u64,
    used: Instant,
}
/// The names that came last without getting in, as numbers.
#[derive(Default)]
struct Seen {
    hasher: RandomState,
    names: HashSet<u64>,
    order: VecDeque<u64>,
}
impl Seen {
    /// Whether this name was here. It leaves then.
    fn again(&mut self, limit: usize, name: &Name) -> bool {
        let id = self.hasher.hash_one(name);
        if self.names.remove(&id) {
            return true;
        }
        self.names.insert(id);
        self.order.push_back(id);
        while self.order.len() > limit {
            let oldest = self.order.pop_front();
            oldest.map(|id| self.names.remove(&id));
        }
        false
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
    seen: Seen,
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
    fn get(&mut self, name: &Name, now: Instant) -> Option<Packed> {
        let kept = self.entries.get_mut(name)?;
        self.clock += 1;
        self.order.remove(&kept.order);
        kept.order = self.clock;
        kept.used = now;
        self.order.insert(kept.order, name.clone());
        Some(kept.record.clone())
    }
    fn put(&mut self, limit: usize, name: Name, record: Packed) {
        self.remove(&name);
        let bytes = OVERHEAD + name.len() + record.json.as_ref().map_or(0, |json| json.len());
        if bytes > most(limit) || self.uncertain > MAX_UNCERTAIN {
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
    /// How many names to remember. Records are seldom smaller than this.
    fn names(&self) -> usize {
        (self.limit / 4096).max(64)
    }
    /// The records that are here, and a ticket to bring the others. The names
    /// are in their order. Nobody has to know of a read that brings nothing.
    fn ask(&self, namespace: &str, mut names: Vec<Name>) -> (Vec<Option<Packed>>, Reading<'_>) {
        let mut shelf = self.shelf();
        if !shelf.namespaces.contains(namespace) {
            shelf.namespaces.insert(namespace.to_owned());
        }
        let now = Instant::now();
        let found: Vec<_> = names.iter().map(|name| shelf.get(name, now)).collect();
        if found.iter().all(Option::is_some) {
            names.clear();
        }
        for name in &names {
            let changed = shelf.writing.contains_key(name);
            let asked = shelf.reading.entry(name.clone()).or_default();
            asked.readers += 1;
            asked.changed |= changed;
        }
        let reading = Reading {
            records: self,
            prefix: namespace.len() + 1,
            names,
        };
        (found, reading)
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
        let (mut found, reading) = self.ask(namespace, vec![name(namespace, key)]);
        if let Some(packed) = found.pop().flatten()
            && let Ok(value) = packed.value()
        {
            let revision = packed.revision;
            return Ok(Record { revision, value });
        }
        let record = read.await?;
        reading.keep([(key, record.revision, record.value.as_ref())].into_iter());
        Ok(record)
    }
    /// Bring the ones that are not here with one question. They get in at once,
    /// also those that the store does not have.
    pub async fn expect<E>(
        &self,
        names: &[(&str, &str)],
        purges: &[&str],
        read: impl AsyncFnOnce(&[(&str, &str)], &[&str]) -> Result<(Vec<Record>, Vec<bool>), E>,
    ) -> Result<(), E> {
        let names: BTreeSet<_> = names.iter().copied().collect();
        let names = names.into_iter().filter(|n| !n.0.starts_with(INTERNAL));
        let purges: BTreeSet<_> = purges.iter().map(|id| (PURGED, *id)).collect();
        let mut missing = [vec![], vec![]];
        let mut asked = vec![];
        for (part, (namespace, key)) in names
            .map(|name| (0, name))
            .chain(purges.into_iter().map(|name| (1, name)))
        {
            let (found, reading) = self.ask(namespace, vec![name(namespace, key)]);
            if found[0].is_none() {
                missing[part].push((namespace, key));
                asked.push(reading);
            }
        }
        if asked.is_empty() {
            return Ok(());
        }
        let purges: Vec<_> = missing[1].iter().map(|(_, id)| *id).collect();
        let (records, purged) = read(&missing[0], &purges).await?;
        let purged = purged.into_iter().map(|purged| Record {
            revision: 0,
            value: Some(Value::Bool(purged)),
        });
        for (reading, record) in asked.iter().zip(records.into_iter().chain(purged)) {
            reading.keep_expected(record.revision, record.value.as_ref());
        }
        Ok(())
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
        let keys: BTreeSet<&str> = keys.iter().copied().collect();
        let names = keys.iter().map(|key| name(namespace, key));
        let (found, reading) = self.ask(namespace, names.collect());
        let mut missing = vec![];
        let mut entries = BTreeMap::new();
        let mut here = false;
        for (key, record) in keys.iter().zip(found) {
            let Some((revision, value)) = record.and_then(|packed| {
                let value = packed.value().ok()?;
                Some((packed.revision, value))
            }) else {
                missing.push((*key).to_owned());
                continue;
            };
            here = true;
            if let Some(value) = value {
                let entry = Entry {
                    key: (*key).to_owned(),
                    revision,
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
        reading.keep(new.map(|row| (&*row.key, row.revision, Some(&row.value))));
        entries.extend(rows.into_iter().map(|row| (row.key.clone(), row)));
        Ok(entries.into_values().collect())
    }
    /// Like `lookup`, with the texts instead of the values.
    pub async fn lookup_text(
        &self,
        store: &dyn Store,
        namespace: &str,
        keys: &[&str],
        each: TextVisitor<'_>,
    ) -> ph_store::Result<()> {
        if namespace.starts_with(INTERNAL) || keys.is_empty() {
            return store.lookup_text(namespace, keys, each).await;
        }
        let sorted: BTreeSet<&str> = keys.iter().copied().collect();
        let names = sorted.iter().map(|key| name(namespace, key));
        let (found, reading) = self.ask(namespace, names.collect());
        let mut missing = vec![];
        let mut here = VecDeque::new();
        for (key, record) in sorted.iter().zip(found) {
            match record {
                Some(Packed { revision, json }) => {
                    here.extend(json.map(|json| (*key, revision, json)));
                }
                None => missing.push(*key),
            }
        }
        if !missing.is_empty() {
            let some = missing.len() < sorted.len();
            // The store has read its rows when it gives the first one. A commit
            // before that can have changed the ones from here.
            let old = OnceLock::new();
            let is_old = || *old.get_or_init(|| some && reading.changed());
            let mut merge = |key: &str, revision: u64, text: &str| {
                if is_old() {
                    return;
                }
                while let Some((key, revision, text)) = here.pop_front_if(|row| row.0 < key) {
                    each(key, revision, &text);
                }
                reading.copy(key, revision, text);
                each(key, revision, text);
            };
            store.lookup_text(namespace, &missing, &mut merge).await?;
            if is_old() {
                return store.lookup_text(namespace, keys, each).await;
            }
        }
        for (key, revision, text) in here {
            each(key, revision, &text);
        }
        Ok(())
    }
    /// Call this before the commit goes to the store.
    pub fn write(&self, batch: &Commit) -> Writing<'_> {
        let mut last = HashMap::new();
        for (position, (namespace, key, value)) in batch.changes.iter().enumerate() {
            if !namespace.starts_with(INTERNAL) {
                let change = Some((position, namespace, value));
                last.insert(name(namespace, key), change);
            }
        }
        // The receipt has no revision for them, so the store tells it later.
        for (namespace, key) in &batch.forgotten {
            last.insert(name(namespace, key), None);
        }
        for id in &batch.purges {
            last.insert(name(PURGED, id), None);
        }
        let mut kept = Vec::with_capacity(last.len());
        let mut shelf = self.shelf();
        for (name, change) in last {
            let change = change.filter(|(_, namespace, _)| shelf.namespaces.contains(*namespace));
            shelf.remove(&name);
            let changing = shelf.writing.entry(name.clone()).or_default();
            changing.commits += 1;
            changing.several |= changing.commits > 1;
            if let Some(asked) = shelf.reading.get_mut(&name) {
                asked.changed = true;
            }
            kept.push((name, change));
        }
        drop(shelf);
        // Nobody finds these records now, so this can take its time.
        let changes = kept.into_iter().map(|(name, change)| {
            let new = change.and_then(|(position, _, value)| {
                // The answer of the store has the revision.
                Some((position, Packed::new(most(self.limit), 0, value.as_ref())?))
            });
            (name, new)
        });
        Writing {
            records: self,
            changes: changes.collect(),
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
            shelf.seen = Seen::default();
        }
    }
}

/// Reads on their way. What they bring stays here only if no commit changed it
/// in the meantime.
struct Reading<'a> {
    records: &'a Records,
    /// The length of the namespace in each name.
    prefix: usize,
    /// None if all of them were here at the start.
    names: Vec<Name>,
}
impl Reading<'_> {
    /// Whether the records from here can be older than what the store tells now.
    fn changed(&self) -> bool {
        if self.names.is_empty() {
            return true;
        }
        let shelf = self.records.shelf();
        let changed = |name| shelf.reading.get(name).is_none_or(|asked| asked.changed);
        self.names.iter().any(changed)
    }
    fn name(&self, key: &str) -> Option<&Name> {
        let order = |name: &Name| name[self.prefix..].cmp(key);
        let at = self.names.binary_search_by(order).ok()?;
        Some(&self.names[at])
    }
    /// The same as `keep` for the text of one record.
    fn copy(&self, key: &str, revision: u64, text: &str) {
        let Some(name) = self.name(key) else {
            return;
        };
        let whole = WHOLE.contains(&&name[..self.prefix - 1]);
        let largest = match whole {
            true => most(self.records.limit),
            false => COPIED,
        };
        if text.len() > largest {
            return;
        }
        let mut shelf = self.records.shelf();
        let unchanged = shelf.reading.get(name).is_some_and(|asked| !asked.changed);
        if unchanged && shelf.seen.again(self.records.names(), name) {
            let json = Some(Arc::new(text.into()));
            let record = Packed { revision, json };
            shelf.put(self.records.limit, name.clone(), record);
        }
    }
    fn keep<'b>(&self, records: impl Iterator<Item = (&'b str, u64, Option<&'b Value>)>) {
        let (limit, largest) = (self.records.names(), most(self.records.limit));
        let mut wanted = vec![];
        let mut shelf = self.records.shelf();
        for (key, revision, value) in records {
            let Some(name) = self.name(key) else {
                continue;
            };
            let unchanged = shelf.reading.get(name).is_some_and(|asked| !asked.changed);
            if unchanged && shelf.seen.again(limit, name) {
                wanted.push((name, revision, value));
            }
        }
        drop(shelf);
        let packed = wanted.into_iter().filter_map(|(name, revision, value)| {
            Some((name, Packed::new(largest, revision, value)?))
        });
        let packed: Vec<_> = packed.collect();
        let mut shelf = self.records.shelf();
        for (name, record) in packed {
            // A commit can have started since then.
            if shelf.reading.get(name).is_some_and(|asked| !asked.changed) {
                shelf.put(self.records.limit, name.clone(), record);
            }
        }
    }
}
impl Reading<'_> {
    /// Like `keep` for its only record, also at its first use.
    fn keep_expected(&self, revision: u64, value: Option<&Value>) {
        let (name, limit) = (&self.names[0], self.records.limit);
        let Some(record) = Packed::new(most(limit), revision, value) else {
            return;
        };
        let mut shelf = self.records.shelf();
        if shelf.reading.get(name).is_some_and(|asked| !asked.changed) {
            shelf.put(limit, name.clone(), record);
        }
    }
}
impl Drop for Reading<'_> {
    fn drop(&mut self) {
        if self.names.is_empty() {
            return;
        }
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

/// A commit on its way. Without an answer of the store its records stay out of
/// the memory, because the store can still make this commit later.
pub(crate) struct Writing<'a> {
    records: &'a Records,
    /// The position in the commit of each record that stays here.
    changes: Vec<(Name, Option<(usize, Packed)>)>,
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
                .and_then(|((position, packed), receipt)| {
                    let revision = *receipt.revisions.get(position)?;
                    Some(Packed { revision, ..packed })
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
    use ph_store::{Event, Keys, MemoryStore, Result, StoreError, Stream, Visitor};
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
    struct Slow {
        inner: MemoryStore,
        /// The records that it gave as text.
        texts: AtomicU64,
    }
    #[async_trait::async_trait]
    impl Store for Slow {
        async fn get(&self, namespace: &str, key: &str) -> Result<Record> {
            wait().await;
            let record = self.inner.get(namespace, key).await;
            wait().await;
            record
        }
        async fn lookup(&self, namespace: &str, keys: &[&str]) -> Result<Vec<Entry>> {
            wait().await;
            let entries = self.inner.lookup(namespace, keys).await;
            wait().await;
            entries
        }
        async fn lookup_text(&self, ns: &str, keys: &[&str], each: TextVisitor<'_>) -> Result<()> {
            for entry in self.lookup(ns, keys).await? {
                self.texts.fetch_add(1, SeqCst);
                each(&entry.key, entry.revision, &entry.value.to_string());
            }
            wait().await;
            Ok(())
        }
        async fn commit(&self, batch: Commit) -> Result<Receipt> {
            wait().await;
            let receipt = self.inner.commit(batch).await;
            wait().await;
            receipt
        }
        async fn scan(&self, _: &str, _: &str, _: Option<&str>, _: u32) -> Result<Vec<Entry>> {
            unreachable!()
        }
        async fn visit(&self, _: &[Keys<'_>], _: Visitor<'_>) -> Result<()> {
            unreachable!()
        }
        async fn stream(&self, _: &Stream, _: u64, _: u32) -> Result<Vec<Event>> {
            unreachable!()
        }
        async fn document(&self, _: &str, _: &str, _: u64, _: u32) -> Result<Vec<Event>> {
            unreachable!()
        }
        async fn feed(&self, _: u64, _: u32) -> Result<Vec<Event>> {
            unreachable!()
        }
        async fn head(&self) -> Result<u64> {
            unreachable!()
        }
        async fn is_purged(&self, _: &str) -> Result<bool> {
            unreachable!()
        }
        async fn now_ms(&self) -> Result<u64> {
            unreachable!()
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
                        let read = store.get("test", KEYS[0]);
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
                        let entries = records.lookup("test", &KEYS, |keys| {
                            let store = store.clone();
                            async move {
                                let keys: Vec<_> = keys.iter().map(String::as_str).collect();
                                store.lookup("test", &keys).await
                            }
                        });
                        let entries = entries.await.unwrap();
                        let values: Vec<_> = entries.iter().map(|e| e.value.as_u64()).collect();
                        assert!(values.windows(2).all(|pair| pair[0] == pair[1]));
                        let value = values.first().copied().flatten().unwrap_or(0);
                        assert!(value >= known.max(last), "{value} after {known} and {last}");
                        last = value;

                        let known = floor.load(SeqCst);
                        let mut texts = vec![];
                        let mut each = |key: &str, _: u64, text: &str| {
                            texts.push((key.to_owned(), text.parse::<u64>().unwrap()));
                        };
                        let read = records.lookup_text(&*store, "test", &KEYS, &mut each);
                        read.await.unwrap();
                        let (keys, values): (Vec<_>, Vec<_>) = texts.into_iter().unzip();
                        assert!(keys.is_empty() || keys == KEYS, "{keys:?}");
                        assert!(values.windows(2).all(|pair| pair[0] == pair[1]));
                        let value = values.first().copied().unwrap_or(0);
                        assert!(value >= known.max(last), "{value} after {known} and {last}");
                        last = value;

                        if roll(3) == 0 {
                            let names = KEYS.map(|key| ("test", key));
                            let read = async |names: &[(&str, &str)], purges: &[&str]| {
                                store.records(names, purges).await
                            };
                            records.expect(&names, &[], read).await.unwrap();
                        }
                        let key = KEYS[roll(3) as usize];
                        let one = records.get("test", key, store.get("test", key));
                        let one = one.await.unwrap();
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

    /// Like the walks of many peers over the same documents.
    #[tokio::test]
    async fn a_text_is_read_from_the_store_until_it_is_here() {
        let store = Slow::default();
        let records = Records::new(1 << 20).unwrap();
        let mut batch = Commit::default();
        for key in KEYS {
            batch.put("test", key, json!({ "name": key }));
        }
        batch.put("test", "large", json!("x".repeat(COPIED)));
        store.commit(batch).await.unwrap();
        let read = async || {
            let mut texts = vec![];
            let mut each = |key: &str, revision: u64, text: &str| {
                texts.push((key.to_owned(), revision, text.to_owned()));
            };
            let keys = ["none", "c", "large", "b", "a", "b"];
            let read = records.lookup_text(&store, "test", &keys, &mut each);
            read.await.unwrap();
            (texts, store.texts.swap(0, SeqCst))
        };
        let (first, count) = read().await;
        let names: Vec<_> = first.iter().map(|row| &*row.0).collect();
        assert_eq!((names, count), (vec!["a", "b", "c", "large"], 4));
        // The second read keeps the small ones.
        for count in [4, 1, 1] {
            assert_eq!(read().await, (first.clone(), count));
        }
        // One that changed comes from here with its new text.
        let mut batch = Commit::default();
        batch.put("test", "b", json!("new")).delete("test", "c");
        let writing = records.write(&batch);
        writing.done(&store.commit(batch).await.unwrap());
        let (texts, count) = read().await;
        assert_eq!(count, 1);
        assert_eq!(texts[0], first[0]);
        assert_eq!(texts[1], ("b".to_owned(), 2, "\"new\"".to_owned()));
        assert_eq!(texts[2], first[3]);
        // `get` finds the revision of a text that a walk left here.
        let never = async { Err::<Record, _>("it is not in memory") };
        let record = records.get("test", "a", never).await.unwrap();
        assert_eq!(
            (record.revision, record.value),
            (1, Some(json!({"name":"a"})))
        );
    }

    async fn ask(records: &Records, key: &str, value: &Value) {
        let read = async {
            Ok::<_, StoreError>(Record {
                revision: 1,
                value: Some(value.clone()),
            })
        };
        records.get("test", key, read).await.unwrap();
    }
    fn keys(records: &Records) -> Vec<String> {
        let shelf = records.shelf();
        let keys = shelf.order.values().map(|name| name.split_once('\0'));
        keys.map(|parts| parts.unwrap().1.to_owned()).collect()
    }

    /// Also the ones that the store does not have need no second question.
    #[tokio::test]
    async fn expected_records_are_here_until_somebody_writes_them() {
        let store = MemoryStore::default();
        let mut batch = Commit::default();
        batch.put("test", KEYS[0], json!(1));
        store.commit(batch).await.unwrap();
        let records = Records::new(1 << 20).unwrap();
        let names = [("test", KEYS[0]), ("other", KEYS[1]), ("test", KEYS[1])];
        let read =
            async |names: &[(&str, &str)], purges: &[&str]| store.records(names, purges).await;
        records.expect(&names, &["one"], read).await.unwrap();
        let unread = async |_: &[(&str, &str)], _: &[&str]| -> Result<_> { unreachable!() };
        records.expect(&names, &["one"], unread).await.unwrap();
        let get = async |namespace, key| {
            let read = async { unreachable!("a question to the store") };
            let found: Result<Record> = records.get(namespace, key, read).await;
            found.unwrap()
        };
        assert_eq!(get("test", KEYS[0]).await.value, Some(json!(1)));
        assert_eq!(get("other", KEYS[1]).await, Record::default());
        let purged: Result<bool> = records.is_purged("one", async { unreachable!() }).await;
        assert!(!purged.unwrap());

        let mut batch = Commit::default();
        batch.put("test", KEYS[1], json!(2));
        let writing = records.write(&batch);
        let receipt = store.commit(batch).await.unwrap();
        writing.done(&receipt);
        assert_eq!(get("test", KEYS[1]).await.value, Some(json!(2)));

        // A commit began after the store looked, so its answer counts.
        let mut batch = Commit::default();
        batch.put("test", KEYS[2], json!(3));
        let late = async |names: &[(&str, &str)], purges: &[&str]| {
            let found = store.records(names, purges).await;
            let writing = records.write(&batch);
            let receipt = store.commit(batch.clone()).await.unwrap();
            writing.done(&receipt);
            found
        };
        let names = [("test", KEYS[2])];
        records.expect(&names, &[], late).await.unwrap();
        assert_eq!(get("test", KEYS[2]).await.value, Some(json!(3)));
    }

    #[tokio::test]
    async fn the_memory_has_a_limit_and_gets_empty() {
        let records = Records::new(100_000).unwrap();
        let large = json!("x".repeat(9_000));
        for n in 0..50 {
            for _ in 0..2 {
                ask(&records, &n.to_string(), &large).await;
            }
        }
        assert!((90_000..=100_000).contains(&records.shelf().bytes));
        // The oldest ones left first.
        assert_eq!(keys(&records)[0], "40");
        // One record cannot take a large part.
        let huge = json!("x".repeat(30_000));
        for _ in 0..3 {
            ask(&records, "huge", &huge).await;
        }
        assert!(!keys(&records).contains(&"huge".to_owned()));
        records.forget_unused(Duration::from_secs(60));
        assert!(!records.shelf().entries.is_empty());
        records.forget_unused(Duration::ZERO);
        let shelf = records.shelf();
        assert!(shelf.entries.is_empty() && shelf.order.is_empty() && shelf.bytes == 0);
    }

    /// A window that lists all documents at its start reads each one once.
    #[tokio::test]
    async fn a_walk_over_many_records_leaves_the_used_ones() {
        let records = Records::new(100_000).unwrap();
        let value = json!({"name":"x".repeat(500)});
        for _ in 0..2 {
            ask(&records, "used", &value).await;
        }
        for _ in 0..2 {
            for n in 0..10_000 {
                ask(&records, &n.to_string(), &value).await;
            }
        }
        assert_eq!(keys(&records), ["used"]);
        assert!(records.shelf().seen.order.len() <= records.names());
        // A change gets in at once.
        let store = MemoryStore::default();
        for n in 0..2 {
            let mut batch = Commit::default();
            batch.put("test", "new", json!(n));
            let writing = records.write(&batch);
            writing.done(&store.commit(batch).await.unwrap());
        }
        assert_eq!(keys(&records), ["used", "new"]);
        let never = async { Err::<Record, _>("it is not in memory") };
        let record = records.get("test", "new", never).await.unwrap();
        assert_eq!((record.revision, record.value), (2, Some(json!(1))));
    }

    /// What this thread has on the heap. Other tests run at the same time.
    struct Counted;
    thread_local! {
        static HEAP: std::cell::Cell<isize> = const { std::cell::Cell::new(0) };
    }
    fn count(bytes: isize) {
        let _ = HEAP.try_with(|heap| heap.set(heap.get() + bytes));
    }
    // SAFETY: the allocator of the system does all the work.
    unsafe impl std::alloc::GlobalAlloc for Counted {
        unsafe fn alloc(&self, layout: std::alloc::Layout) -> *mut u8 {
            count(layout.size() as isize);
            unsafe { std::alloc::System.alloc(layout) }
        }
        unsafe fn dealloc(&self, memory: *mut u8, layout: std::alloc::Layout) {
            count(-(layout.size() as isize));
            unsafe { std::alloc::System.dealloc(memory, layout) }
        }
    }
    #[global_allocator]
    static COUNTED: Counted = Counted;

    /// The limit is about the memory that is really in use, for small records
    /// and for large ones.
    #[test]
    fn the_size_of_the_records_is_the_one_on_the_heap() {
        let small = json!({"id":"1","at":5});
        let nested = json!({"header":{"id":"a","name":"b","revision":{"global":1}},
            "state":{"global":{"items":(0..20).map(|n| json!({"id":n})).collect::<Vec<_>>()}}});
        for value in [small, nested, json!("x".repeat(20_000))] {
            let before = HEAP.get();
            let records = Records::new(1 << 20).unwrap();
            let mut shelf = records.shelf();
            for n in 0..20_000 {
                let key = format!("{n:036}:main");
                let record = Packed::new(usize::MAX, 1, Some(&value)).unwrap();
                shelf.put(records.limit, name("reactor.view", &key), record);
            }
            let counted = shelf.bytes as f64;
            assert!(counted > 0.9 * f64::from(1 << 20));
            drop(shelf);
            let real = (HEAP.get() - before) as f64;
            assert!(
                (0.7..1.1).contains(&(real / counted)),
                "{real} of {counted}"
            );
        }
    }
}
