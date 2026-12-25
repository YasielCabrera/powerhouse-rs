//! Which model version reduces each operation of an upgraded document. The rule
//! is the one of TypeScript: an upgrade records how many operations of each
//! scope its author had, and the version of a later one is the one it names.
use crate::{genesis_rank, merged_order};
use anyhow::Result;
use ph_wire::{Action, DOCUMENT, Operation, parse_millis};
use std::collections::{BTreeMap, HashMap};

/// An upgrade after the one that creates the first state.
pub fn is_migration(a: &Action) -> bool {
    let version = |name: &str| a.input[name].as_u64().unwrap_or(0);
    a.scope == DOCUMENT
        && a.kind == "UPGRADE_DOCUMENT"
        && version("fromVersion") > 0
        && version("toVersion") > version("fromVersion")
}

/// Sort the rows into the order of their reduction, and return the version for
/// each operation of the other scopes. The rows arrive in the order of time. A
/// refused upgrade has no place in the result.
pub(crate) fn arrange(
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
            let known = |upgrade: &&Upgrade| !upgrade.follows(row);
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
    /// Whether the author of the upgrade counted this operation. Without the
    /// revisions, the time decides.
    fn follows(&self, op: &Operation) -> bool {
        let revision = &self.op.action.input["revision"];
        if revision.is_object() {
            return u64::from(op.index) < revision[&op.action.scope].as_u64().unwrap_or(0);
        }
        parse_millis(&op.timestamp_utc_ms).ok() < parse_millis(&self.op.timestamp_utc_ms).ok()
    }
}
