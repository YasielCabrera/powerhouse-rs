#![doc = include_str!("../README.md")]

#[cfg(feature = "archive")]
pub mod archive;
pub mod changes;
mod damage;
#[cfg(feature = "embedded")]
pub mod embedded;
#[cfg(any(
    feature = "embedded",
    all(feature = "sql", not(target_arch = "wasm32"))
))]
mod engine;
#[cfg(feature = "journal")]
pub mod journal;
mod layout;
mod lease;
mod memory;
mod moved;
pub mod segments;
mod share;
#[cfg(all(feature = "sql", not(target_arch = "wasm32")))]
pub mod sql;
pub mod transfer;
mod validation;

use async_trait::async_trait;
pub use damage::{Around, Damage, feed_around, lookup_around, scan_around};
pub use layout::Layout;
pub use lease::{Lease, acquire as acquire_lease, lease_left, stored as stored_lease};
pub use memory::MemoryStore;
pub use moved::{Moved, Moves};
use serde::{Deserialize, Serialize};
use serde_json::Value;
pub use share::Share;
use std::{
    pin::pin,
    sync::Arc,
    task::{Context, Poll, Waker},
};
use thiserror::Error;
pub use transfer::{Export, Import};

pub const MAX_PAGE: u32 = 10_000;
/// Leave room below serde_json's recursion limit for the snapshot envelope.
pub const MAX_JSON_DEPTH: u8 = 120;
pub const SNAPSHOT_VERSION: u32 = 1;
/// The version of the data in a store. Each migration of the tables is one, also
/// if it changes only the records. A program reads the data of earlier versions.
pub const LAYOUT: u32 = 7;
pub type Result<T> = std::result::Result<T, StoreError>;

#[derive(Clone, Debug, Error)]
pub enum StoreError {
    #[error("optimistic concurrency conflict on {0}")]
    Conflict(String),
    #[error("document is permanently purged: {0}")]
    Purged(String),
    #[error("invalid storage request: {0}")]
    Invalid(String),
    #[error("lease expired or superseded: {0}")]
    LeaseLost(String),
    #[error(
        "this program cannot use the store, because its data has version {0} and this program has version {LAYOUT}. If the first is higher, install a later version of the program"
    )]
    Schema(i64),
    /// It has the version of the program that changed the store, see [`Layout`].
    #[error(
        "this program is too old for the store, because version {0} changed its form. Install version {0} or a later one. Nothing was changed"
    )]
    Newer(String),
    /// See [`Import`].
    #[error("a restore into this store did not end. Restore it again")]
    Unfinished,
    /// It has the address of the new server, see [`Moved`].
    #[error("this store moved to {0} and takes no changes any more")]
    Moved(String),
    /// The store works, but it has a value that is not valid.
    #[error("{0}")]
    Damaged(Box<Damage>),
    /// The backend failed. After a commit, nobody knows whether it has it.
    #[error("storage backend failure: {0}")]
    Backend(String),
    /// The backend failed before it had the commit, or it took all of it back.
    #[error("storage backend failure: {0}")]
    Unwritten(String),
}

impl StoreError {
    /// The same failure of a commit that certainly has no effect.
    pub fn unwritten(self) -> Self {
        match self {
            Self::Backend(reason) => Self::Unwritten(reason),
            other => other,
        }
    }
    pub fn is_conflict(&self) -> bool {
        matches!(self, Self::Conflict(_))
    }
    /// Whether the disk of the database has no room, also if a lease ended
    /// because of that.
    pub fn is_full(&self) -> bool {
        let (Self::Backend(text) | Self::Unwritten(text) | Self::LeaseLost(text)) = self else {
            return false;
        };
        // The words of SQLite, and the code of PostgreSQL.
        text.contains("database or disk is full") || text.contains("SQLSTATE 53100")
    }
    /// Whether the same request can succeed later: after an outage, a
    /// conflict, a lost lease or an update of this software. After a move, the
    /// new server can still do it. The others come each time, so nobody should
    /// wait for them.
    pub fn is_temporary(&self) -> bool {
        match self {
            Self::Conflict(_)
            | Self::LeaseLost(_)
            | Self::Schema(_)
            | Self::Newer(_)
            | Self::Unfinished
            | Self::Moved(_)
            | Self::Backend(_)
            | Self::Unwritten(_) => true,
            Self::Invalid(_) | Self::Purged(_) | Self::Damaged(_) => false,
        }
    }
}

/// Whether a record can hold this value with `around` levels of other lists and
/// objects outside of it.
pub fn fits(value: &Value, around: u8) -> bool {
    validation::json(value, MAX_JSON_DEPTH.saturating_sub(around)).is_ok()
}

/// The bytes of a database that cannot grow without an end.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Space {
    pub used: u64,
    /// The host refuses to write more.
    pub limit: u64,
}
impl Space {
    /// From here on, the operator gets a warning.
    pub const HIGH: u64 = 70;
    /// From here on, old operations leave the database earlier.
    pub const TIGHT: u64 = 80;
    /// From here on, the store takes no new documents, so that the ones that it
    /// has can still change.
    pub const FULL: u64 = 95;

    /// Whether this many percent are used.
    pub fn is_over(self, percent: u64) -> bool {
        self.used >= self.limit / 100 * percent
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Record {
    /// Never written = 0. Every mutation, including a delete, increases this.
    pub revision: u64,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "validation::present"
    )]
    pub value: Option<Value>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    pub key: String,
    pub revision: u64,
    pub value: Value,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Stream {
    pub document_id: String,
    pub branch: String,
    pub scope: String,
}

impl Stream {
    pub fn new(
        document_id: impl Into<String>,
        branch: impl Into<String>,
        scope: impl Into<String>,
    ) -> Self {
        Self {
            document_id: document_id.into(),
            branch: branch.into(),
            scope: scope.into(),
        }
    }
}

/// The same operation ID may recur at a new physical index after a rewind.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Append {
    pub stream: Stream,
    pub index: u64,
    pub operation_id: String,
    pub payload: Value,
    pub source_peer: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Event<P = Value> {
    pub ordinal: u64,
    pub stream: Stream,
    pub index: u64,
    pub operation_id: String,
    pub payload: P,
    pub source_peer: Option<String>,
}
impl<P> Event<P> {
    /// The same event with its payload in another form.
    pub(crate) fn with<Q>(self, payload: Q) -> Event<Q> {
        Event {
            ordinal: self.ordinal,
            stream: self.stream,
            index: self.index,
            operation_id: self.operation_id,
            payload,
            source_peer: self.source_peer,
        }
    }
}

impl Append {
    pub fn at(self, ordinal: u64) -> Event {
        Event {
            ordinal,
            stream: self.stream,
            index: self.index,
            operation_id: self.operation_id,
            payload: self.payload,
            source_peer: self.source_peer,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Receipt {
    pub head: u64,
    /// One ordinal per append, in request order.
    pub ordinals: Vec<u64>,
    /// One new revision per metadata update, in request order.
    pub revisions: Vec<u64>,
}

/// The log has gaps after a purge, and the list of the purged documents says
/// so. A removal leaves this name there. No document can have it, because an ID
/// has no control characters.
pub(crate) const REMOVED: &str = "removed\u{1}";

#[derive(Debug, Clone, Default)]
pub struct Commit {
    /// Optional database position reserved by a single purge marker.
    pub marker_after: Option<u64>,
    pub guards: Vec<(String, String, u64)>,
    pub streams: Vec<(Stream, u64)>,
    pub changes: Vec<(String, String, Option<Value>)>,
    /// Records that go away together with their revisions, see
    /// [`Commit::forget`].
    pub forgotten: Vec<(String, String)>,
    pub appends: Vec<Append>,
    pub purges: Vec<String>,
    /// Documents that leave this store, see [`Commit::remove`].
    pub removals: Vec<String>,
    pub fences: Vec<Lease>,
}

impl Commit {
    pub fn guard(
        &mut self,
        namespace: impl Into<String>,
        key: impl Into<String>,
        revision: u64,
    ) -> &mut Self {
        self.guards.push((namespace.into(), key.into(), revision));
        self
    }
    pub fn put(
        &mut self,
        namespace: impl Into<String>,
        key: impl Into<String>,
        value: Value,
    ) -> &mut Self {
        self.changes
            .push((namespace.into(), key.into(), Some(value)));
        self
    }
    /// The key and its revision stay, so that a guard with an earlier revision
    /// fails, also one for a record that was never written.
    pub fn delete(&mut self, namespace: impl Into<String>, key: impl Into<String>) -> &mut Self {
        self.changes.push((namespace.into(), key.into(), None));
        self
    }
    /// Remove the record as if nobody had ever written it: its next revision is
    /// 1 again. This is only right for a key that nobody writes again, such as
    /// the ID of a job, or whose revision no commit guards. The receipt has no
    /// revision for it, and the same commit cannot also change the record.
    pub fn forget(&mut self, namespace: impl Into<String>, key: impl Into<String>) -> &mut Self {
        self.forgotten.push((namespace.into(), key.into()));
        self
    }
    pub fn expect_stream(&mut self, stream: Stream, next_index: u64) -> &mut Self {
        self.streams.push((stream, next_index));
        self
    }
    pub fn append(&mut self, append: Append) -> &mut Self {
        self.appends.push(append);
        self
    }
    /// Remove history across all branches and fence future appends. The host
    /// stages deletion of its projections in this same batch. Then call
    /// [`Store::purge_rest`].
    pub fn purge(&mut self, document_id: impl Into<String>) -> &mut Self {
        self.purges.push(document_id.into());
        self
    }
    /// Remove history across all branches, like [`Commit::purge`], but the ID
    /// can come back: the document lives in another store now. Then call
    /// [`Store::purge_rest`]. Only when [`Store::is_purge_done`] says so, this
    /// store can take operations of the document again.
    pub fn remove(&mut self, document_id: impl Into<String>) -> &mut Self {
        self.removals.push(document_id.into());
        self
    }
    /// There is no retained payload event at this position. The signed
    /// marker is written to the host's separate tombstone namespace.
    pub fn marker_after(&mut self, head: u64) -> &mut Self {
        self.marker_after = Some(head);
        self
    }
    pub fn fence(&mut self, lease: &Lease) -> &mut Self {
        self.fences.push(lease.clone());
        self
    }
    /// Change these records too. They come after the ones of this batch.
    pub fn with_records(&mut self, other: Self) -> &mut Self {
        self.guards.extend(other.guards);
        self.changes.extend(other.changes);
        self.fences.extend(other.fences);
        self
    }
    /// Fail if anybody renewed or took this lease since it was read. It can
    /// have ended.
    pub fn unchanged(&mut self, lease: &Lease) -> &mut Self {
        self.guard(lease::NAMESPACE, &lease.name, lease.fence)
    }
    /// Renew a lease as a part of this batch. It is no fence for the batch.
    pub fn renew(&mut self, lease: &Lease, expires_at_ms: u64) -> &mut Self {
        let next = Lease {
            fence: lease.fence + 1,
            expires_at_ms,
            ..lease.clone()
        };
        self.fence(lease)
            .put(lease::NAMESPACE, &lease.name, serde_json::json!(next))
    }
    /// Take a lease as a part of this batch. `revision` is the one of its
    /// record, and an earlier lease must have ended.
    pub fn acquire(&mut self, lease: &Lease) -> &mut Self {
        self.guard(lease::NAMESPACE, &lease.name, lease.fence - 1)
            .put(lease::NAMESPACE, &lease.name, serde_json::json!(lease))
    }
    /// Give a lease back as a part of this batch.
    pub fn release(&mut self, lease: &Lease) -> &mut Self {
        self.fence(lease)
            .delete(lease::NAMESPACE, &lease.name)
            .forget(lease::LENGTHS, &lease.name)
    }
    /// Give a lease back, or remove one that has ended, together with its
    /// fence. It fails if somebody changed the lease since. This is only right
    /// for a name that nobody uses again: the next lease with it would begin
    /// with fence 1.
    pub fn retire(&mut self, lease: &Lease) -> &mut Self {
        self.unchanged(lease).forget(lease::NAMESPACE, &lease.name)
    }
}

/// Transactionally consistent transfer image. Tombstones retain revision history.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Snapshot {
    pub version: u32,
    pub head: u64,
    pub records: Vec<StoredRecord>,
    pub events: Vec<Event>,
    pub purged: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(bound(deserialize = "V: Deserialize<'de>"))]
pub struct StoredRecord<V = Value> {
    pub namespace: String,
    pub key: String,
    pub revision: u64,
    /// None is a deletion. A present JSON null remains a live value.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "validation::present"
    )]
    pub value: Option<V>,
}
impl<V> StoredRecord<V> {
    /// The same record with its value in another form.
    pub(crate) fn with<W>(self, value: Option<W>) -> StoredRecord<W> {
        StoredRecord {
            namespace: self.namespace,
            key: self.key,
            revision: self.revision,
            value,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct PoolStats {
    pub size: u32,
    pub idle: usize,
    pub waiting: usize,
}
pub trait PoolObserver: std::fmt::Debug + Send + Sync {
    fn acquired(&self, elapsed: std::time::Duration);
}

#[derive(Debug, PartialEq, Eq)]
pub enum Reclaim {
    Busy,
    Unsupported(&'static str),
    Done {
        before: u64,
        after: u64,
        /// Another call can give more space back.
        more: bool,
        message: &'static str,
    },
}

/// The keys of one namespace from `start` up to `end`, which is not included.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Keys<'a> {
    pub namespace: &'a str,
    pub start: String,
    pub end: String,
}
/// The keys of one namespace that begin with `prefix` and follow `after`, as in
/// [`Store::scan`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Scan<'a> {
    pub namespace: &'a str,
    pub prefix: &'a str,
    pub after: Option<&'a str>,
}
/// A part of the keys that deletes left behind, see [`Store::deleted`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Deleted {
    /// Each key with its last revision, in UTF-8 byte order.
    pub keys: Vec<(String, u64)>,
    /// Where the next call goes on. `None` at the end of the namespace.
    pub next: Option<String>,
}
/// Receives the entries of [`Store::visit`].
pub type Visitor<'a> = &'a mut (dyn FnMut(usize, Entry) + Send);
/// Gets the key of a record, its revision and its value as JSON text.
pub type TextVisitor<'a> = &'a mut (dyn FnMut(&str, u64, &str) + Send);

/// The end of work that never waits.
fn at_once<T>(work: impl Future<Output = Result<T>>) -> Result<T> {
    match pin!(work).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(result) => result,
        Poll::Pending => Err(StoreError::Backend(
            "the store waits where nothing may wait".into(),
        )),
    }
}

/// Reads of a store that has its data in this process. They return at once, so
/// also code that cannot wait may ask, such as a rule that decides about one
/// document of a list. They see every commit that returned.
pub trait AtOnce: Send + Sync {
    /// Like [`Store::lookup`].
    fn lookup_now(&self, namespace: &str, keys: &[&str]) -> Result<Vec<Entry>>;
    /// Like [`Store::scan`], but only the last page can be shorter than `limit`.
    fn scan_now(
        &self,
        namespace: &str,
        prefix: &str,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<Entry>>;
}

#[async_trait]
pub trait Store: Send + Sync {
    fn pool_stats(&self) -> Option<PoolStats> {
        None
    }
    fn observe_pool(&self, _observer: std::sync::Weak<dyn PoolObserver>) {}
    /// Give unused physical storage back to the OS. Only invoked on explicit
    /// operator request. No record or revision is removed by this operation.
    async fn reclaim(&self, _budget_ms: u64) -> Result<Reclaim> {
        Ok(Reclaim::Unsupported(
            "This store has no online disk compaction operation.",
        ))
    }
    /// Release an exclusively owned external journal after the final write.
    /// Shared connection pools keep their ordinary reference-counted lifetime.
    async fn close(&self) -> Result<()> {
        Ok(())
    }
    /// None if a read of this store can wait, as for a server or a disk.
    fn at_once(&self) -> Option<&dyn AtOnce> {
        None
    }
    /// How full the place of the store is, if somebody limits it.
    fn space(&self) -> Option<Space> {
        None
    }
    /// None if this store keeps all operations in its database.
    fn segments(&self) -> Option<&dyn segments::Segments> {
        None
    }
    async fn get(&self, namespace: &str, key: &str) -> Result<Record>;
    /// These records in one question, in their order, each with its namespace
    /// and its key. With `purges`, also whether these documents were purged.
    async fn records(
        &self,
        names: &[(&str, &str)],
        purges: &[&str],
    ) -> Result<(Vec<Record>, Vec<bool>)> {
        let (mut records, mut purged) = (vec![], vec![]);
        for (namespace, key) in names {
            records.push(self.get(namespace, key).await?);
        }
        for id in purges {
            purged.push(self.is_purged(id).await?);
        }
        Ok((records, purged))
    }
    /// The caller asks for these records next, one after the other. A store that
    /// keeps records in the memory gets them with one question now. For every
    /// other store this does nothing.
    async fn expect(&self, _names: &[(&str, &str)], _purges: &[&str]) -> Result<()> {
        Ok(())
    }
    /// Like a scan limited to an explicit set of keys. Only live entries,
    /// once per key in UTF-8 byte order. Missing names and tombstones are
    /// omitted. Use get() for the revision of a deleted key.
    async fn lookup(&self, namespace: &str, keys: &[&str]) -> Result<Vec<Entry>> {
        let mut entries = Vec::new();
        for key in validation::live_keys(namespace, keys)? {
            let record = self.get(namespace, key).await?;
            if let Some(value) = record.value {
                entries.push(Entry {
                    key: key.to_owned(),
                    revision: record.revision,
                    value,
                });
            }
        }
        Ok(entries)
    }
    /// Like [`Store::lookup`], for a caller that needs a small part of large
    /// records. `each` must not wait for this store.
    async fn lookup_text(
        &self,
        namespace: &str,
        keys: &[&str],
        each: TextVisitor<'_>,
    ) -> Result<()> {
        for entry in self.lookup(namespace, keys).await? {
            each(&entry.key, entry.revision, &entry.value.to_string());
        }
        Ok(())
    }
    /// Live entries only, in UTF-8 byte order. Prefix is literal and after is exclusive.
    async fn scan(
        &self,
        namespace: &str,
        prefix: &str,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<Entry>>;
    /// Several scans, each with this limit. A store behind a network answers
    /// them together. They can show different commits.
    async fn scans(&self, scans: &[Scan<'_>], limit: u32) -> Result<Vec<Vec<Entry>>> {
        let mut found = vec![];
        for scan in scans {
            let page = self.scan(scan.namespace, scan.prefix, scan.after, limit);
            found.push(page.await?);
        }
        Ok(found)
    }
    /// The deleted records among the next `limit` ones of this namespace after
    /// this key. The live ones count too, so that a call never reads more. A
    /// store that does not keep the keys of deleted records has none.
    async fn deleted(
        &self,
        _namespace: &str,
        _after: Option<&str>,
        _limit: u32,
    ) -> Result<Deleted> {
        Ok(Deleted::default())
    }
    /// Give `each` the live entries of these key ranges, range by range and in
    /// UTF-8 byte order. It also gets the position of the range. All ranges
    /// show the same commit, also while somebody else writes. `each` must not
    /// wait for this store, because a store can have only one connection.
    async fn visit(&self, ranges: &[Keys<'_>], each: Visitor<'_>) -> Result<()>;
    /// The same for ranges that mostly have few entries. A store behind a
    /// network answers them with one question. Longer ones cost more than with
    /// `visit`.
    async fn visit_short(&self, ranges: &[Keys<'_>], each: Visitor<'_>) -> Result<()> {
        self.visit(ranges, each).await
    }
    /// Inclusive stream index.
    async fn stream(&self, stream: &Stream, from_index: u64, limit: u32) -> Result<Vec<Event>>;
    /// The ordinal of the operation with this index, if it has this ID. A store
    /// with segments does not read them for this, so a wrong ID can pass there,
    /// about once in ten thousand times.
    async fn place(&self, stream: &Stream, index: u64, id: &str) -> Result<Option<u64>> {
        let found = self.stream(stream, index, 1).await?;
        let found = found
            .first()
            .filter(|event| event.index == index && event.operation_id == id);
        Ok(found.map(|event| event.ordinal))
    }
    /// Exclusive database ordinal.
    async fn document(
        &self,
        document_id: &str,
        branch: &str,
        after_ordinal: u64,
        limit: u32,
    ) -> Result<Vec<Event>>;
    /// Check physical history for an operation ID, including rows relocated by
    /// conflict resolution. Use a stream guard when acting on a negative result.
    async fn has_operations(&self, id: &str, branch: &str, ids: &[String]) -> Result<bool> {
        if ids.is_empty() {
            return Ok(false);
        }
        let wanted = ids.iter().collect::<std::collections::BTreeSet<_>>();
        let mut after = 0;
        loop {
            let page = self.document(id, branch, after, 1024).await?;
            if page.iter().any(|e| wanted.contains(&e.operation_id)) {
                return Ok(true);
            }
            if page.len() < 1024 {
                return Ok(false);
            }
            after = page.last().unwrap().ordinal;
        }
    }
    /// Exclusive database ordinal, independent of stream indices and remote acknowledgements.
    async fn feed(&self, after_ordinal: u64, limit: u32) -> Result<Vec<Event>>;
    /// A branch's events for an exact set of document IDs in (after, through],
    /// in physical ordinal order. An empty selection yields no events. A short
    /// page means that no matching rows remain inside that interval.
    async fn collection(
        &self,
        ids: &[&str],
        branch: &str,
        after: u64,
        through: u64,
        limit: u32,
    ) -> Result<Vec<Event>> {
        let selected = validation::selected(ids, branch, after, through, limit)?;
        let mut result = Vec::new();
        let mut cursor = after;
        while !selected.is_empty() && cursor < through {
            let page = self.feed(cursor, 256).await?;
            let done = page.len() < 256;
            for event in page {
                cursor = event.ordinal;
                if cursor > through {
                    return Ok(result);
                }
                if event.stream.branch == branch
                    && selected.contains(event.stream.document_id.as_str())
                {
                    result.push(event);
                    if result.len() == limit as usize {
                        return Ok(result);
                    }
                }
            }
            if done {
                break;
            }
        }
        Ok(result)
    }
    /// The positions of a [`Store::collection`]. A host with little memory reads
    /// them first, and then a few events at once with [`Store::events_at`].
    async fn positions(
        &self,
        ids: &[&str],
        branch: &str,
        after: u64,
        through: u64,
        limit: u32,
    ) -> Result<Vec<u64>> {
        let events = self.collection(ids, branch, after, through, limit).await?;
        Ok(events.iter().map(|event| event.ordinal).collect())
    }
    /// Read the specified source positions once each, in increasing order.
    /// Missing or purged positions are holes, never replaced by a later row.
    async fn events_at(&self, ordinals: &[u64]) -> Result<Vec<Event>> {
        let mut events = Vec::new();
        for n in validation::positions(ordinals)? {
            if let Some(event) = self.feed(n - 1, 1).await?.pop().filter(|e| e.ordinal == n) {
                events.push(event);
            }
        }
        Ok(events)
    }
    async fn head(&self) -> Result<u64>;
    async fn is_purged(&self, document_id: &str) -> Result<bool>;
    /// Delete the next rows that a purge left. A commit with
    /// [`Commit::purge`] hides the document from every reader at once. But a
    /// store may delete only the first rows of a long history there, so that no
    /// transaction takes long. Call this until it is false. Then no store has a
    /// row of a purged document.
    /// An error about one document does not hold up the others.
    async fn purge_rest(&self) -> Result<bool> {
        Ok(false)
    }
    /// Whether [`Store::purge_rest`] has nothing left of this purged document.
    async fn is_purge_done(&self, document_id: &str) -> Result<bool> {
        Ok(self.get("store.purges", document_id).await?.value.is_none())
    }
    /// The commit is durable when this returns.
    async fn commit(&self, batch: Commit) -> Result<Receipt>;
    /// This store with its waiting commits: a commit returns before it is
    /// durable, and reads see it. One write can then make many commits
    /// durable. The caller must not tell anybody about such a commit before
    /// `settle` returns. None if this store always writes at once.
    fn ahead(&self) -> Option<Arc<dyn Store>> {
        None
    }
    /// Wait until all commits before this call are durable.
    async fn settle(&self) -> Result<()> {
        Ok(())
    }
    /// Read the whole store in parts, for example for a backup. A store that
    /// has only one connection waits with its commits until the export goes
    /// away.
    async fn begin_export(&self) -> Result<Box<dyn Export + '_>> {
        Err(StoreError::Invalid("this store has no export".into()))
    }
    /// Fill this store, which must be empty.
    async fn begin_import(&self) -> Result<Box<dyn Import + '_>> {
        Err(StoreError::Invalid("this store has no import".into()))
    }
    /// The whole store in memory. Use it only for a small one.
    async fn export(&self) -> Result<Snapshot> {
        let mut export = self.begin_export().await?;
        Snapshot::collect(export.as_mut()).await
    }
    /// Restore a validated snapshot into an empty database.
    async fn restore(&self, snapshot: Snapshot) -> Result<()> {
        let mut export = snapshot.into_export()?;
        let import = self.begin_import().await?;
        transfer::fill(export.as_mut(), import).await.map(drop)
    }
    async fn now_ms(&self) -> Result<u64>;

    /// False while every commit is refused, because a wrapper lost its right to
    /// write. Reading can still work. A store has no such state of its own.
    fn writable(&self) -> bool {
        true
    }
    /// False while a read can miss the commits of another process, because a
    /// wrapper lost its right to write. If it still knows that there is no other
    /// writer, reads go on.
    fn readable(&self) -> bool {
        self.writable()
    }
    /// Why every commit is refused, if [`Self::writable`] is false and this
    /// store knows the reason. It has the text of the database, so it is for
    /// the log and not for a client.
    fn outage(&self) -> Option<StoreError> {
        None
    }
    /// Where this store moved to, as far as this process knows without a read.
    /// Every commit with data then fails with [`StoreError::Moved`], so nobody
    /// should begin such work.
    fn moved_to(&self) -> Option<Arc<str>> {
        None
    }
    /// Whether several processes can write to this store at the same time, and
    /// each one reads the commits of the others.
    fn takes_many(&self) -> bool {
        false
    }
    /// None while only this process writes to the store. Otherwise other
    /// processes can change every record at any time, so what this one keeps in
    /// memory needs a check, see [`changes`]. The number moves when this
    /// process was away for a while. It then has to read everything again.
    fn shared(&self) -> Option<u64> {
        None
    }
    /// False when the store cannot work again until it is opened again.
    async fn healthy(&self) -> bool {
        true
    }

    /// The stored lease, also after it has expired. None after a release.
    async fn lease(&self, name: &str) -> Result<Option<Lease>> {
        lease::read(self, name).await
    }
    /// The time until somebody else can have this lease of [`Self::acquire_lease`],
    /// if its owner does not renew it.
    async fn lease_left(&self, lease: &Lease) -> Result<std::time::Duration> {
        lease::left(self, lease).await
    }
    /// The stored leases with this beginning of their names, also those that
    /// have expired. A lease and its revision come from one read.
    async fn leases(&self, prefix: &str) -> Result<Vec<Lease>> {
        lease::scan(self, prefix).await
    }
    async fn acquire_lease(&self, name: &str, owner: &str, ttl_ms: u64) -> Result<Lease> {
        lease::acquire(self, name, owner, ttl_ms).await
    }
    async fn renew_lease(&self, lease: &Lease, ttl_ms: u64) -> Result<Lease> {
        // Its end can stop the whole server.
        Share::first().hold(lease::renew(self, lease, ttl_ms)).await
    }
    /// Take a lease again that ended without a release. It fails with a
    /// conflict if anybody had the lease since then, or if it has not ended.
    async fn resume_lease(&self, lease: &Lease, ttl_ms: u64) -> Result<Lease> {
        Share::first()
            .hold(lease::resume(self, lease, ttl_ms))
            .await
    }
    async fn release_lease(&self, lease: &Lease) -> Result<()> {
        lease::release(self, lease).await
    }
}
