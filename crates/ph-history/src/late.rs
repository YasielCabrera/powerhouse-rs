//! An operation that sorts before the last ones needs no replay from the
//! beginning. A checkpoint before it and the rows since then are sufficient.
use crate::{
    Checkpoint, Delta, Document, Evidence, Projection, Replay, Suffix, Targets,
    stream::{merged_order, positional},
};
use anyhow::{Context, Result};
use ph_wire::{Action, GLOBAL, LOCAL, Operation};
use std::collections::{BTreeMap, BTreeSet, HashMap};

/// A document as a physical prefix of its log gives it.
pub struct Prefix {
    pub document: Document,
    pub targets: BTreeMap<String, Targets>,
    pub checkpoint: Checkpoint,
    /// The last row of the prefix. It is one of the new rows.
    pub anchor: Operation,
}
/// Edits of the content that sort after a checkpoint, but before some of the
/// rows that follow it.
pub struct LateEdit<'a> {
    pub actions: &'a [Action],
    /// All physical rows since the checkpoint.
    pub tail: &'a [Operation],
    /// How many operations of one scope the actions can move.
    pub max_rewind: usize,
    /// Whether the caller wants to continue from the state in between.
    pub middle: bool,
}
pub struct Late {
    /// The rows of the projection start after the given checkpoint.
    pub suffix: Suffix,
    /// The state directly after the new actions, if the log ever has it. The
    /// next late actions can start there.
    pub middle: Option<Prefix>,
}

/// The effective rows of one scope after a checkpoint. `None` if one of them
/// moved a row of the prefix.
fn effective(rows: &[Operation], first: u32) -> Option<Vec<&Operation>> {
    let whole = rows.iter().zip(first..).all(|(row, at)| row.index == at);
    let rows = positional(rows);
    let inside = |row: &&Operation| row.index.checked_sub(row.skip) >= Some(first);
    (whole && rows.iter().all(inside)).then_some(rows)
}

/// Whether the reducer of today gives the stored hashes of the rows before the
/// first new action. After another decision about a row they can differ, and
/// also if the row before it is a copy that came later.
fn same_hashes(tail: &[Operation], rows: &[Operation], delta: &Delta) -> bool {
    let stored = tail.iter().enumerate();
    let stored: HashMap<_, _> = stored
        .map(|(at, row)| (row.id.as_str(), (at, row)))
        .collect();
    let mut latest = 0;
    for row in rows {
        let Some((at, saved)) = stored.get(row.id.as_str()) else {
            break;
        };
        if delta.incoming.contains(&row.id) || saved.denied_reason != row.denied_reason {
            break;
        }
        if latest <= *at && saved.hash != row.hash {
            return false;
        }
        latest = latest.max(*at);
    }
    true
}

impl Replay<'_> {
    /// The same result as a complete replay with these edits. `None` if only
    /// that replay can tell, for example after a change of the permissions or
    /// of the reducer.
    ///
    /// The caller has the same duties as for `append_new`.
    pub fn insert_late(
        &self,
        checkpoint: &Checkpoint,
        doc: &Document,
        targets: &BTreeMap<String, Targets>,
        edit: LateEdit<'_>,
        evidence: &Evidence,
    ) -> Result<Option<Late>> {
        let LateEdit { actions, tail, .. } = edit;
        self.options.check()?;
        let follows = |action: &Action| {
            matches!(action.scope.as_str(), GLOBAL | LOCAL)
                && checkpoint.can_append(self.options, std::slice::from_ref(action))
        };
        if actions.is_empty()
            || !actions.iter().all(follows)
            || !tail.iter().all(|row| follows(&row.action))
            || !checkpoint.valid(doc, targets)
            || !doc.fits(self.registry)
            || !checkpoint.groups().keys().eq(evidence.groups.keys())
        {
            return Ok(None);
        }
        let key = doc.key();
        let mut revisions = doc.revisions.clone();
        let mut delta = Delta::default();
        let mut kept = vec![];
        for scope in [GLOBAL, LOCAL] {
            let rows = tail.iter().filter(|row| row.action.scope == scope);
            let rows: Vec<_> = rows.cloned().collect();
            let first = doc.revision(scope);
            let next = first
                .checked_add(u32::try_from(rows.len())?)
                .context("stream overflow")?;
            let Some(original) = effective(&rows, first) else {
                return Ok(None);
            };
            let incoming = actions.iter().filter(|action| action.scope == scope);
            let incoming = incoming.map(|action| Operation::new(&key, action.clone()));
            let incoming: Vec<_> = incoming.collect();
            delta
                .incoming
                .extend(incoming.iter().map(|op| op.id.clone()));
            let before = delta.rows.len();
            let moved = delta.insert(incoming, &original, first, next)?;
            if moved > edit.max_rewind {
                return Ok(None);
            }
            let stay = original[..original.len() - moved].iter();
            kept.extend(stay.map(|op| (*op).clone()));
            let added = u32::try_from(delta.rows.len() - before)?;
            let next = next.checked_add(added).context("stream overflow")?;
            if next > 0 {
                revisions.insert(scope.into(), next);
            }
        }
        delta.rows.sort_by(merged_order);
        let mut rows: Vec<_> = kept.iter().chain(&delta.rows).collect();
        rows.sort_by(|a, b| merged_order(a, b));
        let last = rows
            .iter()
            .rposition(|row| delta.incoming.contains(&row.id));
        let later = rows.split_off(last.context("missing late action")? + 1);
        let anchor = rows.last().copied().context("missing late action")?.clone();

        // The log has exactly these rows at some time if it already moved the
        // later ones. Each scope moves with the first new action in it.
        let moved: BTreeSet<_> = delta.rows.iter().map(|row| &row.action.scope).collect();
        let is_prefix = later.iter().all(|row| moved.contains(&row.action.scope));
        let mut between = revisions.clone();
        for row in delta.rows.iter().rev() {
            if later.iter().any(|other| other.id == row.id) {
                between.insert(row.action.scope.clone(), row.index);
            }
        }
        let cover = |from: &Checkpoint, rows: &[Operation]| -> Result<Checkpoint> {
            let mut next = from.clone();
            next.follow(rows, evidence.marks())?;
            Ok(next)
        };
        let mut first =
            self.reduce_ordered(doc.clone(), rows, between, targets.clone(), evidence, None)?;
        if !same_hashes(tail, &first.rows, &delta) {
            return Ok(None);
        }
        let mut next = cover(checkpoint, &first.rows)?;
        let middle = match edit.middle && is_prefix && !later.is_empty() {
            true => {
                let mut checkpoint = next.clone();
                checkpoint.seal_for(&first.document, &first.targets)?;
                Some(Prefix {
                    document: first.document.clone(),
                    targets: first.targets.clone(),
                    checkpoint,
                    anchor,
                })
            }
            false => None,
        };
        let projection = match later.is_empty() {
            true => first,
            false => {
                let (document, targets) = (first.document, first.targets);
                let second =
                    self.reduce_ordered(document, later, revisions, targets, evidence, None)?;
                next = cover(&next, &second.rows)?;
                first.rows.extend(second.rows);
                first.applied.extend(second.applied);
                first.dispatches.extend(second.dispatches);
                first.membership.extend(second.membership);
                first.links.extend(second.links);
                Projection {
                    document: second.document,
                    targets: second.targets,
                    rows: first.rows,
                    applied: first.applied,
                    dispatches: first.dispatches,
                    membership: first.membership,
                    links: first.links,
                    continues: second.continues,
                    hashed: second.hashed,
                }
            }
        };
        next.seal_for(&projection.document, &projection.targets)?;
        Ok(Some(Late {
            suffix: Suffix {
                delta,
                projection,
                next,
            },
            middle,
        }))
    }
}
