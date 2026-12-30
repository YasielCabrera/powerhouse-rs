use crate::{
    Commit, Event, Lease, MAX_JSON_DEPTH, MAX_PAGE, Receipt, Record, Result, SNAPSHOT_VERSION,
    Snapshot, StoreError, StoredRecord, Stream,
    lease::{self, NAMESPACE},
};
use serde::{Deserialize, Deserializer};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

pub(crate) fn present<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    d: D,
) -> std::result::Result<Option<T>, D::Error> {
    T::deserialize(d).map(Some)
}

fn invalid(message: &str) -> StoreError {
    StoreError::Invalid(message.to_owned())
}

// A program can construct a Value too deep to deserialize. Reject it before
// it can make an otherwise valid store impossible to export or restore.
pub(crate) fn json(value: &Value, depth: u8) -> Result<()> {
    match value {
        Value::Object(_) | Value::Array(_) if depth == 0 => Err(invalid(&format!(
            "a record can have {MAX_JSON_DEPTH} levels of lists and objects"
        ))),
        Value::Object(map) => map.values().try_for_each(|v| json(v, depth - 1)),
        Value::Array(items) => items.iter().try_for_each(|v| json(v, depth - 1)),
        _ => Ok(()),
    }
}

pub(crate) fn field(input: &str, name: &str, max_bytes: usize) -> Result<()> {
    if input.is_empty() || input.len() > max_bytes || input.contains('\0') {
        return Err(invalid(&format!(
            "{name} must contain 1..={max_bytes} UTF-8 bytes and no NUL"
        )));
    }
    Ok(())
}

pub(crate) fn key(ns: &str, key: &str) -> Result<()> {
    field(ns, "namespace", 256)?;
    field(key, "key", 2048)
}
pub(crate) fn live_keys<'a>(ns: &str, keys: &[&'a str]) -> Result<BTreeSet<&'a str>> {
    field(ns, "namespace", 256)?;
    if keys.len() > MAX_PAGE as usize {
        return Err(invalid("too many record keys"));
    }
    let mut unique = BTreeSet::new();
    for k in keys {
        key(ns, k)?;
        unique.insert(*k);
    }
    Ok(unique)
}

pub(crate) fn document(doc: &str) -> Result<()> {
    field(doc, "document ID", 768)
}

pub(crate) fn branch(name: &str) -> Result<()> {
    field(name, "branch", 512)
}

pub(crate) fn scan(ns: &str, prefix: &str, after: Option<&str>, limit: u32) -> Result<()> {
    field(ns, "namespace", 256)?;
    for s in [Some(prefix), after]
        .into_iter()
        .flatten()
        .filter(|s| !s.is_empty())
    {
        field(s, "scan key", 2048)?;
    }
    page(0, limit)
}

pub(crate) fn ranges(ranges: &[crate::Keys<'_>]) -> Result<()> {
    for range in ranges {
        field(range.namespace, "namespace", 256)?;
        field(&range.end, "end of a key range", 2048)?;
        if !range.start.is_empty() {
            field(&range.start, "start of a key range", 2048)?;
        }
    }
    Ok(())
}

pub(crate) fn page(cursor: u64, limit: u32) -> Result<()> {
    if !(1..=MAX_PAGE).contains(&limit) {
        return Err(invalid(&format!("limit must be 1..={MAX_PAGE}")));
    }
    counter(cursor)?;
    Ok(())
}

pub(crate) fn counter(n: u64) -> Result<i64> {
    n.try_into()
        .map_err(|_| invalid("counter exceeds the portable signed 64-bit range"))
}

pub(crate) fn selected<'a>(
    ids: &[&'a str],
    branch_name: &str,
    after: u64,
    through: u64,
    limit: u32,
) -> Result<BTreeSet<&'a str>> {
    branch(branch_name)?;
    page(after, limit)?;
    counter(through)?;
    let mut names = BTreeSet::new();
    for id in ids {
        document(id)?;
        names.insert(*id);
    }
    Ok(names)
}

pub(crate) fn positions(ordinals: &[u64]) -> Result<Vec<u64>> {
    if ordinals.len() > MAX_PAGE as usize {
        return Err(invalid("too many physical positions"));
    }
    if ordinals.iter().any(|&n| n == 0 || n > i64::MAX as u64) {
        return Err(invalid("invalid physical position"));
    }
    let mut keys = ordinals.to_vec();
    keys.sort_unstable();
    keys.dedup();
    Ok(keys)
}

pub(crate) fn increment(n: u64) -> Result<u64> {
    let next = n
        .checked_add(1)
        .ok_or_else(|| invalid("counter overflow"))?;
    counter(next)?;
    Ok(next)
}

impl Stream {
    pub(crate) fn validate(&self) -> Result<()> {
        document(&self.document_id)?;
        branch(&self.branch)?;
        field(&self.scope, "scope", 256)
    }
}

impl<P> Event<P> {
    pub(crate) fn validate(&self) -> Result<()> {
        let source = self.source_peer.as_deref();
        operation(&self.stream, self.index, &self.operation_id, source)
    }
}

pub(crate) fn operation_id(id: &str) -> Result<()> {
    field(id, "operation ID", 768)
}

fn operation(stream: &Stream, index: u64, id: &str, source: Option<&str>) -> Result<()> {
    stream.validate()?;
    increment(index)?;
    operation_id(id)?;
    if let Some(peer) = source {
        field(peer, "source peer", 2048)?;
    }
    Ok(())
}

/// The only data needed for a commit decision. Adapters fill this small
/// read set inside their write lock, including metadata for dependent streams.
#[derive(Default)]
pub(crate) struct Inputs<'a> {
    pub records: BTreeMap<(&'a str, &'a str), Record>,
    pub streams: BTreeMap<&'a Stream, u64>,
    /// The documents of these streams that are purged.
    #[cfg(any(feature = "embedded", feature = "sql"))]
    pub purged: BTreeSet<String>,
}
#[cfg(any(feature = "embedded", feature = "sql"))]
impl Inputs<'_> {
    pub(crate) fn none_purged(&self) -> Result<()> {
        let ids = self.streams.keys().map(|stream| &stream.document_id);
        match { ids }.find(|id| self.purged.contains(*id)) {
            Some(id) => Err(StoreError::Purged(id.clone())),
            None => Ok(()),
        }
    }
}

impl Commit {
    /// The names that this commit adds to the list of the purged documents.
    pub(crate) fn fenced(&self) -> Vec<String> {
        let removed = (!self.removals.is_empty()).then(|| crate::REMOVED.to_owned());
        self.purges.iter().cloned().chain(removed).collect()
    }
    pub(crate) fn requires_time(&self) -> bool {
        !self.fences.is_empty() || self.changes.iter().any(|(ns, _, _)| ns == NAMESPACE)
    }

    /// Whether it changes only records and adds operations. Then one read, one
    /// decision and one write are enough for several of them.
    #[cfg(all(feature = "sql", not(target_arch = "wasm32")))]
    pub(crate) fn is_plain(&self) -> bool {
        let changed = self.changes.iter().map(|(ns, ..)| ns);
        let mut names = changed.chain(self.forgotten.iter().map(|(ns, _)| ns));
        names.all(|ns| ns != NAMESPACE)
            && self.closes().is_none()
            && self.purges.is_empty()
            && self.removals.is_empty()
            && self.marker_after.is_none()
    }

    /// The milliseconds until the first lease of this commit ends.
    #[cfg(all(feature = "sql", not(target_arch = "wasm32")))]
    pub(crate) fn held_for(&self, now: u64) -> Option<u64> {
        let ends = self.fences.iter().map(|fence| fence.expires_at_ms);
        ends.min().map(|end| end.saturating_sub(now))
    }

    pub(crate) fn inputs(&self) -> Result<Inputs<'_>> {
        if self.marker_after.is_some() && (self.purges.len() != 1 || !self.appends.is_empty()) {
            return Err(invalid(
                "a marker requires exactly one purge and no appends",
            ));
        }
        let mut input = Inputs::default();
        let mut leases = BTreeSet::new();
        for (ns, k, value) in &self.changes {
            key(ns, k)?;
            if ns == NAMESPACE && !leases.insert(k) {
                return Err(invalid("duplicate lease mutation"));
            }
            if let Some(value) = value {
                json(value, MAX_JSON_DEPTH)?;
            }
            input.records.entry((ns, k)).or_default();
        }
        for (ns, k) in &self.forgotten {
            key(ns, k)?;
            // The revision of a lease is its fence. See `Commit::retire`.
            let known = self.fences.iter().any(|fence| fence.name == *k)
                || self
                    .guards
                    .iter()
                    .any(|(at, name, _)| (at, name) == (ns, k));
            if ns == NAMESPACE && !known {
                return Err(invalid("only a known lease can be forgotten"));
            }
            // So far only the changes are in it.
            if input.records.contains_key(&(ns.as_str(), k.as_str())) {
                return Err(invalid("a commit cannot change and forget a record"));
            }
        }
        for (ns, k, revision) in &self.guards {
            key(ns, k)?;
            counter(*revision)?;
            input.records.entry((ns, k)).or_default();
        }
        for fence in &self.fences {
            key(NAMESPACE, &fence.name)?;
            input.records.entry((NAMESPACE, &fence.name)).or_default();
        }
        for (stream, n) in &self.streams {
            stream.validate()?;
            counter(*n)?;
            input.streams.insert(stream, 0);
        }
        let mut purged = BTreeSet::new();
        for id in self.purges.iter().chain(&self.removals) {
            document(id)?;
            purged.insert(id);
        }
        for row in &self.appends {
            json(&row.payload, MAX_JSON_DEPTH)?;
            operation(
                &row.stream,
                row.index,
                &row.operation_id,
                row.source_peer.as_deref(),
            )?;
            input.streams.insert(&row.stream, 0);
            if purged.contains(&row.stream.document_id) {
                return Err(invalid("cannot append to a document that goes away"));
            }
        }
        Ok(input)
    }

    pub(crate) fn decide<'a>(
        &'a self,
        mut input: Inputs<'a>,
        head: u64,
        now: u64,
    ) -> Result<Receipt> {
        for (ns, key, revision) in &self.guards {
            if input.records[&(ns.as_str(), key.as_str())].revision != *revision {
                return Err(StoreError::Conflict(format!("{ns}/{key}")));
            }
        }
        for fence in &self.fences {
            let record = &input.records[&(NAMESPACE, fence.name.as_str())];
            if record.revision != fence.fence
                || record.value.as_ref() != Some(&serde_json::json!(fence))
            {
                return Err(StoreError::LeaseLost(fence.name.clone()));
            }
            fence.active(now)?;
        }
        for (stream, n) in &self.streams {
            if input.streams[stream] != *n {
                return Err(StoreError::Conflict(format!("read stream {stream:?}")));
            }
        }
        let mut receipt = Receipt {
            head,
            ordinals: Vec::with_capacity(self.appends.len()),
            revisions: Vec::with_capacity(self.changes.len()),
        };
        if let Some(expected) = self.marker_after {
            if head != expected {
                return Err(StoreError::Conflict("purge marker position".into()));
            }
            receipt.head = increment(head)?;
        }
        for row in &self.appends {
            let next = input
                .streams
                .get_mut(&row.stream)
                .expect("append stream in read set");
            if *next != row.index {
                return Err(StoreError::Conflict(format!(
                    "stream {:?} expects index {next}, received {}",
                    row.stream, row.index
                )));
            }
            *next = increment(*next)?;
            receipt.head = increment(receipt.head)?;
            receipt.ordinals.push(receipt.head);
        }
        for (ns, k, value) in &self.changes {
            let rec = input
                .records
                .get_mut(&(ns.as_str(), k.as_str()))
                .expect("mutation in read set");
            if ns == NAMESPACE {
                lease::validate_change(self, k, rec, value.as_ref(), now)?;
            }
            rec.revision = increment(rec.revision)?;
            receipt.revisions.push(rec.revision);
        }
        Ok(receipt)
    }
}

/// Check a stored record by itself.
pub(crate) fn record(entry: &StoredRecord) -> Result<()> {
    key(&entry.namespace, &entry.key)?;
    counter(entry.revision)?;
    if entry.revision == 0 {
        return Err(invalid("unversioned metadata record"));
    }
    let Some(value) = &entry.value else {
        return Ok(());
    };
    json(value, MAX_JSON_DEPTH)?;
    if entry.namespace == NAMESPACE {
        let lease: Lease =
            serde_json::from_value(value.clone()).map_err(|_| invalid("invalid lease snapshot"))?;
        lease.validate(&entry.key, entry.revision)?;
    }
    Ok(())
}

impl Snapshot {
    /// Validate identity, sequence and purge invariants before any external data
    /// reaches a live database. Content signatures remain the Reactor's job.
    pub fn validate(&self) -> Result<()> {
        if self.version != SNAPSHOT_VERSION {
            return Err(StoreError::Schema(self.version.into()));
        }
        counter(self.head)?;
        let mut keys = BTreeSet::new();
        for entry in &self.records {
            record(entry)?;
            if !keys.insert((&entry.namespace, &entry.key)) {
                return Err(invalid("duplicate metadata record"));
            }
        }
        let mut purged = BTreeSet::new();
        for id in &self.purged {
            document(id)?;
            if !purged.insert(id) {
                return Err(invalid("duplicate purge fence"));
            }
        }
        let mut last = 0;
        let mut indexes = BTreeMap::new();
        for row in &self.events {
            json(&row.payload, MAX_JSON_DEPTH)?;
            row.validate()?;
            if purged.contains(&row.stream.document_id) {
                return Err(invalid("purged document in history"));
            }
            if row.ordinal <= last
                || row.ordinal > self.head
                || (purged.is_empty() && row.ordinal != last + 1)
            {
                return Err(invalid("inconsistent event ordinal"));
            }
            last = row.ordinal;
            let expected = indexes.entry(&row.stream).or_insert(0);
            if row.index != *expected {
                return Err(invalid("non-contiguous stream index"));
            }
            *expected += 1;
        }
        if purged.is_empty() && last != self.head {
            return Err(invalid("snapshot head does not match event history"));
        }
        Ok(())
    }
}
