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
        for (offset, mut op) in incoming.into_iter().enumerate() {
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
        Ok(original.len() - pivot)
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
