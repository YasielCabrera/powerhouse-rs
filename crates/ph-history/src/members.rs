//! Who belongs to a group, and since when. A grant to a group asks only
//! whether the signer of an operation was a member at that time.
use anyhow::Result;
use ph_wire::{AUTH, Operation, compare_ids, parse_millis};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    cmp::Ordering,
    collections::{BTreeSet, HashMap},
};

/// One operation of a group that changed its members. The addresses are in
/// lower case, because grants ignore the case.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MemberChange {
    pub timestamp: String,
    pub action_id: String,
    pub operation_id: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub added: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub removed: Vec<String>,
}

fn addresses(members: &Value) -> BTreeSet<String> {
    let members = members.as_array().into_iter().flatten();
    members
        .filter_map(Value::as_str)
        .map(str::to_lowercase)
        .collect()
}

impl MemberChange {
    /// `None` if both lists have the same members.
    pub fn between(op: &Operation, before: &Value, after: &Value) -> Option<Self> {
        if before == after {
            return None;
        }
        let (before, after) = (addresses(before), addresses(after));
        (before != after).then(|| Self {
            timestamp: op.timestamp_utc_ms.clone(),
            action_id: op.action.id.clone(),
            operation_id: op.id.clone(),
            added: after.difference(&before).cloned().collect(),
            removed: before.difference(&after).cloned().collect(),
        })
    }
    pub fn millis(&self) -> Result<i64> {
        parse_millis(&self.timestamp)
    }
}

/// How much of the changes of a group a result knows.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupMark {
    /// Moves when a late operation replaces changes that were stored already.
    pub generation: u32,
    /// The number of changes.
    pub changes: u32,
}

#[derive(Clone, Debug)]
struct Place {
    millis: i64,
    timestamp: String,
    action_id: String,
    operation_id: String,
}
impl Place {
    /// As `compare_operations`.
    fn compare(&self, op: &Operation, millis: Option<i64>) -> Ordering {
        Some(self.millis)
            .cmp(&millis)
            .then_with(|| compare_ids(&self.action_id, &op.action.id))
            .then_with(|| compare_ids(&self.operation_id, &op.id))
    }
}

/// The members of one group for a replay.
#[derive(Clone, Debug, Default)]
pub struct Membership {
    mark: GroupMark,
    /// The members before the first place.
    first: BTreeSet<String>,
    /// In the order of the operations, which is the one of `compare_operations`
    /// inside one scope.
    places: Vec<Place>,
    /// For each address the places that changed it, and whether it was in the
    /// group after that.
    changes: HashMap<String, Vec<(usize, bool)>>,
}

impl Membership {
    /// Every change, in the order of the replay that found them.
    pub fn new(mark: GroupMark, history: Vec<MemberChange>) -> Result<Self> {
        let mut result = Self::unused(mark);
        for (place, change) in history.into_iter().enumerate() {
            let millis = change.millis()?;
            let both = [(change.added, true), (change.removed, false)];
            for (addresses, member) in both {
                for address in addresses {
                    let changes = result.changes.entry(address).or_default();
                    changes.push((place, member));
                }
            }
            result.places.push(Place {
                millis,
                timestamp: change.timestamp,
                action_id: change.action_id,
                operation_id: change.operation_id,
            });
        }
        Ok(result)
    }
    /// The present members, for operations that are later than every change.
    pub fn present(mark: GroupMark, state: &Value) -> Self {
        Self {
            first: addresses(&state["members"]),
            ..Self::unused(mark)
        }
    }
    /// A group without members, or one that no grant names now.
    pub fn unused(mark: GroupMark) -> Self {
        Self {
            mark,
            ..Self::default()
        }
    }
    pub fn mark(&self) -> GroupMark {
        self.mark
    }
    /// Whether this address, in lower case, was in the group for an operation.
    pub(crate) fn has(&self, address: &str, op: &Operation) -> bool {
        let millis = parse_millis(&op.timestamp_utc_ms).ok();
        let mut before = self
            .places
            .partition_point(|place| place.compare(op, millis).is_lt());
        // Permissions change before everything else at the same time.
        while op.action.scope == AUTH
            && before > 0
            && self.places[before - 1].timestamp == op.timestamp_utc_ms
        {
            before -= 1;
        }
        let changes = self.changes.get(address).map_or(&[][..], Vec::as_slice);
        let last = changes.partition_point(|(place, _)| *place < before);
        match last.checked_sub(1) {
            Some(last) => changes[last].1,
            None => self.first.contains(address),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ph_wire::{Action, DocumentKey, GLOBAL, compare_operations, millis_iso};
    use serde_json::json;

    /// The last list before the operation, from the complete list after each
    /// operation of the group.
    fn oracle(history: &[(Operation, Value)], op: &Operation, address: &str) -> bool {
        let before = history.iter().rev().find(|(change, _)| {
            let together =
                op.action.scope == AUTH && change.timestamp_utc_ms == op.timestamp_utc_ms;
            !together && compare_operations(change, op).is_lt()
        });
        before.is_some_and(|(_, members)| addresses(members).contains(address))
    }

    #[test]
    fn small_changes_answer_as_complete_lists() -> Result<()> {
        let mut seed = 7u64;
        let mut next = |below: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % below
        };
        let (group, document) = (DocumentKey::main("group"), DocumentKey::main("document"));
        let people = ["0xa", "0xb", "0xc", "0xd"];
        for _ in 0..300 {
            // Many operations share a time, and some share an action id.
            let mut op = |key: &DocumentKey, scope: &str| -> Result<Operation> {
                let mut action = Action::scoped(scope, "EDIT", json!({}));
                action.id = format!("{}", next(40));
                action.timestamp_utc_ms = millis_iso(1_000 + next(12) as i64)?;
                Ok(Operation::new(key, action))
            };
            let mut edits = (0..12)
                .map(|_| op(&group, GLOBAL))
                .collect::<Result<Vec<_>>>()?;
            let asked = (0..24)
                .map(|n| op(&document, if n % 3 == 0 { AUTH } else { GLOBAL }))
                .collect::<Result<Vec<_>>>()?;
            edits.sort_by(compare_operations);
            let mut state = json!([]);
            let mut known = Value::Null;
            let (mut history, mut changes) = (vec![], vec![]);
            for edit in edits {
                // Some edits change nothing, and some change several members.
                for _ in 0..next(3) {
                    let who = people[next(4) as usize];
                    let list = state.as_array_mut().unwrap();
                    match list.iter().position(|member| member == who) {
                        Some(at) => drop(list.remove(at)),
                        None => list.push(json!(who)),
                    }
                }
                changes.extend(MemberChange::between(&edit, &known, &state));
                known.clone_from(&state);
                history.push((edit, state.clone()));
            }
            let mark = GroupMark {
                generation: 0,
                changes: changes.len() as u32,
            };
            let members = Membership::new(mark, changes)?;
            for op in &asked {
                for who in people {
                    assert_eq!(members.has(who, op), oracle(&history, op, who));
                }
            }
        }
        Ok(())
    }
}
