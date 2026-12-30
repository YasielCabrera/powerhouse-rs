//! Which model version reduces each operation of an upgraded document. The rule
//! is the one of TypeScript: an upgrade records how many operations of each
//! scope its author had, and the version of a later one is the one it names.
//!
//! A new decision about an operation appends it again, with the later ones of
//! its scope. A peer that got everything in its order has no such copies. So
//! that both have the same state, a copy keeps the place of its operation, and
//! an upgrade that counted copies does not include the edits after it. A late
//! edit moves the later operations, as in TypeScript.
use crate::{History, genesis_rank, merged_order};
use anyhow::Result;
use ph_wire::{AUTH, Action, DOCUMENT, Operation, parse_millis};
use std::collections::{BTreeMap, HashMap};

/// An upgrade after the one that creates the first state.
pub fn is_migration(a: &Action) -> bool {
    let version = |name: &str| a.input[name].as_u64().unwrap_or(0);
    a.scope == DOCUMENT
        && a.kind == "UPGRADE_DOCUMENT"
        && version("fromVersion") > 0
        && version("toVersion") > version("fromVersion")
}

/// The place of each row of a scope in a log without the copies that a new
/// decision wrote. These begin with an operation that the log has already. What
/// a late edit moves begins with that edit, and so do the operations after a
/// new one that came together with the decision.
fn places(stream: &[Operation]) -> Vec<u32> {
    let mut last: HashMap<&str, u32> = HashMap::new();
    let (mut next, mut decided) = (0, false);
    let mut places = Vec::with_capacity(stream.len());
    for row in stream {
        let known = last.get(row.id.as_str()).copied();
        decided = known.is_some() && (decided || row.skip > 0);
        let place = known.filter(|_| decided).unwrap_or_else(|| {
            next += 1;
            next - 1
        });
        last.insert(&row.id, place);
        places.push(place);
    }
    places
}

/// Sort the rows into the order of their reduction, and return the version for
/// each operation of the other scopes. The rows are the ones of `history` that
/// count, in the order of time. A refused upgrade has no place in the result.
pub(crate) fn arrange(
    history: &History,
    rows: &mut Vec<&Operation>,
    refused: impl Fn(&str) -> bool,
) -> Result<HashMap<String, u32>> {
    let mut accepted = Vec::new();
    for row in rows.iter() {
        if is_migration(&row.action) && !refused(&row.id) {
            accepted.push(Upgrade {
                op: row,
                from: crate::document::version(&row.action.input, "fromVersion")?,
                to: crate::document::version(&row.action.input, "toVersion")?,
            });
        }
    }
    let mut versions = HashMap::new();
    if accepted.is_empty() {
        return Ok(versions);
    }
    let streams = history.streams.iter();
    let places_of: BTreeMap<_, _> = streams
        .map(|(s, rows)| (s.as_str(), places(rows)))
        .collect();
    // Without permissions, no decision about an edit can change.
    let decides = rows.iter().any(|row| row.action.scope == AUTH);
    // How many upgrades ran before the next row of each scope.
    let mut done: BTreeMap<&str, usize> = BTreeMap::new();
    let mut places: HashMap<&str, (usize, bool)> = HashMap::new();
    for row in rows.iter() {
        let place = if genesis_rank(row) < 2 {
            0
        } else if row.action.scope == DOCUMENT {
            let earlier = |upgrade: &&Upgrade| upgrade.op.index < row.index;
            accepted.iter().filter(earlier).count()
        } else {
            let place = places_of[row.action.scope.as_str()][row.index as usize];
            let known = |upgrade: &&Upgrade| !upgrade.follows(row, place, decides);
            let version = match accepted.iter().take_while(known).last() {
                Some(upgrade) => upgrade.to,
                None => accepted[0].from,
            };
            versions.insert(row.id.clone(), version);
            // Every upgrade up to this version runs before the row, also a
            // second one from the same version.
            let done = done.entry(&row.action.scope).or_default();
            let waiting = accepted[*done..].iter();
            *done += waiting.take_while(|next| next.to <= version).count();
            *done
        };
        let upgrade = accepted.iter().any(|upgrade| upgrade.op.id == row.id);
        places.insert(&row.id, (place, upgrade));
    }
    rows.sort_by(|a, b| {
        let rank = |op: &Operation| genesis_rank(op).min(2);
        rank(a)
            .cmp(&rank(b))
            .then_with(|| places[a.id.as_str()].cmp(&places[b.id.as_str()]))
            .then_with(|| merged_order(a, b))
    });
    Ok(versions)
}

struct Upgrade<'a> {
    op: &'a Operation,
    from: u32,
    to: u32,
}
impl Upgrade<'_> {
    /// Whether the author of the upgrade counted this operation, which has this
    /// place in its scope. Without the revisions, the time decides. If the log
    /// of the author can have copies (`decides`), the number can be too high, so
    /// it does not count an operation that is later in time.
    fn follows(&self, op: &Operation, place: u32, decides: bool) -> bool {
        let time = |op: &Operation| parse_millis(&op.timestamp_utc_ms).ok();
        let revision = &self.op.action.input["revision"];
        if revision.is_object() {
            return u64::from(place) < revision[&op.action.scope].as_u64().unwrap_or(0)
                && !(decides && time(op) > time(self.op));
        }
        time(op) < time(self.op)
    }
}
