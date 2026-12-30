use anyhow::{Context, Result, ensure};
use ph_signing::{RefusalCode, SignatureError};
use ph_wire::{
    AUTH, Action, DOCUMENT, DocumentKey, Fault, Operation, compare_operations, parse_millis,
};
use std::{
    cmp::Ordering,
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
};

fn duplicate(key: &DocumentKey, action: &Action) -> SignatureError {
    let code = RefusalCode::DuplicateAction;
    let reason = "is already in the stream";
    SignatureError::new(&key.document_id, &action.id, code, reason)
}

/// Only the first upgrade belongs to the genesis pair.
pub fn genesis_rank(op: &Operation) -> u8 {
    match op.action.kind.as_str() {
        "CREATE_DOCUMENT" => 0,
        "UPGRADE_DOCUMENT" if op.action.input["fromVersion"] == 0 => 1,
        _ => 2,
    }
}

fn order(a: &Operation, b: &Operation) -> Ordering {
    genesis_rank(a)
        .cmp(&genesis_rank(b))
        .then_with(|| compare_operations(a, b))
}

pub fn merged_order(a: &Operation, b: &Operation) -> Ordering {
    genesis_rank(a)
        .cmp(&genesis_rank(b))
        .then_with(|| {
            parse_millis(&a.timestamp_utc_ms)
                .ok()
                .cmp(&parse_millis(&b.timestamp_utc_ms).ok())
        })
        .then_with(|| {
            if a.action.scope == b.action.scope {
                a.index.cmp(&b.index)
            } else {
                (b.action.scope == AUTH)
                    .cmp(&(a.action.scope == AUTH))
                    .then_with(|| compare_operations(a, b))
            }
        })
}

/// Walk backward so rewinding the row that performed an earlier rewind also
/// cancels that earlier rewind. The input must be in physical index order.
pub fn positional(rows: &[Operation]) -> Vec<&Operation> {
    let mut next = u64::MAX;
    let mut result = Vec::new();
    for row in rows.iter().rev() {
        if u64::from(row.index) < next {
            result.push(row);
            next = row.index.saturating_sub(row.skip).into();
        }
    }
    result.reverse();
    result
}

/// The most operations that one action moves when its author had them.
const MAX_KNOWN_REWIND: usize = 50_000;

/// The operations that an insertion at this time moves for the first time. As
/// in TypeScript, a row that an earlier insertion moved does not count again.
/// Otherwise nobody could add a late edit to a busy document. The first two
/// rows of a document never move.
fn first_moves(rows: &[Operation], from: i64) -> Result<Vec<&str>> {
    let times = rows.iter().map(|op| parse_millis(&op.timestamp_utc_ms));
    let times = times.collect::<Result<Vec<_>>>()?;
    let start = times.iter().position(|time| *time >= from);
    let mut copies: HashMap<&str, usize> = HashMap::new();
    for op in &rows[start.unwrap_or(rows.len())..] {
        *copies.entry(&op.id).or_default() += 1;
    }
    let moved = positional(rows).into_iter().filter(|op| {
        let action = &op.action;
        let first = action.kind == "CREATE_DOCUMENT"
            || action.kind == "UPGRADE_DOCUMENT" && action.input["fromVersion"] == 0;
        !first && times[op.index as usize] >= from && copies.get(op.id.as_str()) == Some(&1)
    });
    Ok(moved.map(|op| op.id.as_str()).collect())
}

/// The most operations, and the most bytes of them as JSON, that one commit
/// appends again because of new decisions. A host with 128 MB of memory can
/// take them, and so can a server whose lease is only a few seconds long.
const MAX_AGAIN: (usize, usize) = (10_000, 4 * 1024 * 1024);

/// Take the scopes out of `changed` that one commit has no room for, and return
/// them. `rows` are the operations that count, and `changed` has the index of
/// the first one of each scope that the commit appends again.
pub fn leave_too_long(rows: &[Operation], changed: &mut BTreeMap<String, u32>) -> Vec<String> {
    let mut sizes: BTreeMap<&str, (usize, usize)> = BTreeMap::new();
    for row in rows {
        let scope = row.action.scope.as_str();
        if changed.get(scope).is_none_or(|first| row.index < *first) {
            continue;
        }
        let (count, bytes) = sizes.entry(scope).or_default();
        *count += 1;
        // More bytes change nothing.
        if *count <= MAX_AGAIN.0 && *bytes <= MAX_AGAIN.1 {
            *bytes += json_size(row);
        }
    }
    let (mut count, mut bytes, mut left) = (0, 0, vec![]);
    for (scope, size) in sizes {
        if count + size.0 > MAX_AGAIN.0 || bytes + size.1 > MAX_AGAIN.1 {
            left.push(scope.to_owned());
        } else {
            (count, bytes) = (count + size.0, bytes + size.1);
        }
    }
    changed.retain(|scope, _| !left.contains(scope));
    left
}
fn json_size(row: &Operation) -> usize {
    struct Size(usize);
    impl std::io::Write for Size {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0 += bytes.len();
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut size = Size(0);
    match serde_json::to_writer(&mut size, row) {
        Ok(()) => size.0,
        Err(_) => usize::MAX / 2,
    }
}

#[derive(Debug, Clone, Default)]
pub struct History {
    pub streams: BTreeMap<String, Vec<Operation>>,
}

/// Physical writes, including relocated rows. Incoming ids identify only
/// newly accepted actions. Identical redeliveries never become new writes.
#[derive(Debug, Default)]
pub struct Delta {
    pub rows: Vec<Operation>,
    pub incoming: BTreeSet<String>,
}
impl Delta {
    /// Append new operations of one scope, and again every operation that sorts
    /// after the first of them. `original` has the effective rows from the
    /// physical index `first` on, and `next` is the next physical index.
    pub(crate) fn insert(
        &mut self,
        mut incoming: Vec<Operation>,
        original: &[&Operation],
        first: u32,
        next: u32,
    ) -> Result<usize> {
        incoming.sort_by(order);
        let Some(earliest) = incoming.first() else {
            return Ok(0);
        };
        let pivot = original.partition_point(|op| order(op, earliest) == Ordering::Less);
        let start = original[..pivot].last().map_or(first, |op| op.index + 1);
        incoming.extend(original[pivot..].iter().map(|op| (*op).clone()));
        incoming.sort_by(order);
        self.place(incoming, start, next)?;
        Ok(original.len() - pivot)
    }
    /// Put operations of one scope at the end of the stream. They replace what
    /// counts from the index `start` on.
    fn place(&mut self, rows: Vec<Operation>, start: u32, next: u32) -> Result<()> {
        for (offset, mut op) in rows.into_iter().enumerate() {
            op.index = next
                .checked_add(u32::try_from(offset)?)
                .context("stream overflow")?;
            op.skip = if offset == 0 { next - start } else { 0 };
            op.hash.clear();
            op.error = None;
            op.error_code = None;
            op.error_name = None;
            op.denied_reason = None;
            self.rows.push(op);
        }
        Ok(())
    }
}
impl History {
    pub fn from_rows(rows: impl IntoIterator<Item = Operation>) -> Result<Self> {
        let mut result = Self::default();
        for row in rows {
            result.push(row)?;
        }
        Ok(result)
    }

    pub fn push(&mut self, row: Operation) -> Result<()> {
        let stream = self.streams.entry(row.action.scope.clone()).or_default();
        ensure!(
            row.index as usize == stream.len() && row.skip <= row.index,
            "broken physical stream at {}",
            row.index
        );
        stream.push(row);
        Ok(())
    }

    pub fn stream(&self, scope: &str) -> &[Operation] {
        self.streams
            .get(scope)
            .map(Vec::as_slice)
            .unwrap_or_default()
    }

    /// The type that the first action gives to the document.
    pub fn document_type(&self) -> Option<&str> {
        self.stream("document").first()?.action.input["model"].as_str()
    }

    pub fn effective(&self) -> Vec<&Operation> {
        let mut rows: Vec<_> = self
            .streams
            .values()
            .flat_map(|rows| positional(rows))
            .collect();
        rows.sort_by(|a, b| merged_order(a, b));
        rows
    }

    pub fn revisions(&self) -> BTreeMap<String, u32> {
        self.streams
            .iter()
            .map(|(k, v)| (k.clone(), v.len() as u32))
            .collect()
    }

    /// Append the operations of these scopes again, each from the index of the
    /// first one with another decision on. As in TypeScript, the log then tells
    /// everyone who follows it what counts now. `delta` has the newest rows of
    /// this log, which nobody stored yet. See [`leave_too_long`] for the limit.
    pub fn write_again(
        &mut self,
        delta: &mut Delta,
        changed: &BTreeMap<String, u32>,
    ) -> Result<()> {
        for (scope, first) in changed {
            let stream = self.streams.get_mut(scope).context("missing stream")?;
            let effective = positional(stream);
            let at = effective.partition_point(|op| op.index < *first);
            let start = effective[..at].last().map_or(0, |op| op.index + 1);
            let tail = effective[at..].iter().map(|op| (*op).clone()).collect();
            let before = delta.rows.len();
            delta.rows.retain(|op| op.action.scope != *scope);
            stream.truncate(stream.len() - (before - delta.rows.len()));
            let (kept, next) = (delta.rows.len(), u32::try_from(stream.len())?);
            delta.place(tail, start, next)?;
            stream.extend_from_slice(&delta.rows[kept..]);
        }
        delta.rows.sort_by(merged_order);
        Ok(())
    }

    /// Leave out the actions that repeat an id with other content or other
    /// signatures. A peer load skips them silently, as TypeScript does.
    /// Otherwise one action that two peers hold with different signatures
    /// would stop every later edit of the document.
    pub fn without_repeats(&self, key: &DocumentKey, actions: &[Action]) -> Vec<Action> {
        let stored = self.streams.values().flatten();
        let mut known: HashMap<_, _> = stored.map(|op| (op.id.clone(), &op.action)).collect();
        let mut kept = vec![];
        for action in actions {
            let first = known.entry(action.operation_id(key)).or_insert(action);
            if first.same_signed_payload(action) {
                kept.push(action.clone());
            }
        }
        kept
    }

    /// Produce a minimal append-only change to each affected stream.
    /// Verify signatures before calling. Inputs from another replica are
    /// reduced against this replica's prefix, even if their hashes differ.
    pub fn plan(
        &self,
        key: &DocumentKey,
        actions: Vec<Action>,
        max_rewind: usize,
    ) -> Result<Delta> {
        self.plan_after(key, actions, max_rewind, &HashSet::new())
    }
    /// As `plan`, for actions of an author who had the operations `known`. The
    /// limit does not count these, up to `MAX_KNOWN_REWIND`.
    pub fn plan_after(
        &self,
        key: &DocumentKey,
        actions: Vec<Action>,
        max_rewind: usize,
        known: &HashSet<String>,
    ) -> Result<Delta> {
        key.validate()?;
        let mut delta = Delta::default();
        let mut additions: BTreeMap<String, Vec<Operation>> = BTreeMap::new();
        // The place of each action in its scope.
        let mut seen: HashMap<String, (String, usize)> = HashMap::new();
        for a in actions {
            a.validate()?;
            let id = a.operation_id(key);
            if let Some((scope, at)) = seen.get(&id) {
                if !additions[scope][*at].action.same_signed_payload(&a) {
                    return Err(duplicate(key, &a).into());
                }
                continue;
            }
            let at = additions.get(&a.scope).map_or(0, Vec::len);
            seen.insert(id, (a.scope.clone(), at));
            ensure!(
                !matches!(a.kind.as_str(), "UNDO" | "REDO"),
                Fault::SUBMITTED_UNDO_REFUSED.because("submit a signed RETRACT for v3")
            );
            ensure!(
                a.kind != "RETRACT" || !matches!(a.scope.as_str(), DOCUMENT | AUTH),
                Fault::RESERVED_ACTION.because("cannot retract document or auth history")
            );
            if a.kind == "RETRACT" {
                ensure!(
                    a.input["target"].as_str().is_some_and(|s| !s.is_empty()),
                    "missing retraction target"
                );
            }
            let scope = a.scope.clone();
            additions
                .entry(scope)
                .or_default()
                .push(Operation::new(key, a));
        }
        for (scope, mut incoming) in additions {
            let stored = self.stream(&scope);
            let prior: HashMap<_, _> = stored.iter().map(|op| (&op.id, &op.action)).collect();
            for op in &incoming {
                if let Some(previous) = prior.get(&op.id)
                    && !previous.same_signed_payload(&op.action)
                {
                    return Err(duplicate(key, &op.action).into());
                }
            }
            incoming.retain(|op| !prior.contains_key(&op.id));
            if incoming.is_empty() {
                continue;
            }
            let original = positional(stored);
            if scope == AUTH {
                let mut last = stored
                    .last()
                    .map(|r| parse_millis(&r.timestamp_utc_ms))
                    .transpose()?;
                for op in &incoming {
                    let ms = parse_millis(&op.timestamp_utc_ms)?;
                    ensure!(
                        last.is_none_or(|v| ms > v),
                        "AuthTimestampNotMonotonicError"
                    );
                    last = Some(ms);
                }
            }
            delta
                .incoming
                .extend(incoming.iter().map(|op| op.id.clone()));
            incoming.sort_by(order);
            let pivot = original.partition_point(|op| order(op, &incoming[0]) == Ordering::Less);
            if original.len() - pivot > max_rewind {
                let from = parse_millis(&incoming[0].timestamp_utc_ms)?;
                let moved = first_moves(stored, from)?;
                let count = moved.iter().filter(|id| !known.contains(**id)).count();
                ensure!(
                    count <= max_rewind && moved.len() <= max_rewind.max(MAX_KNOWN_REWIND),
                    Fault::EXCESSIVE_RESHUFFLE.because(format!(
                        "a late edit would reorder {} operations in scope {scope:?} of \
                         document {}. The limit is {max_rewind}. The setting node.maxRewind \
                         raises it",
                        if count > max_rewind {
                            count
                        } else {
                            moved.len()
                        },
                        key.document_id
                    ))
                );
            }
            let next = u32::try_from(stored.len())?;
            delta.insert(incoming, &original, 0, next)?;
        }
        delta.rows.sort_by(merged_order);
        Ok(delta)
    }
}
