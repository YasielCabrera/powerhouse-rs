use ph_wire::{AUTH, DOCUMENT, Operation};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet, VecDeque};

pub fn is_header(kind: &str) -> bool {
    matches!(
        kind,
        "SET_NAME" | "SET_SLUG" | "SET_PREFERRED_EDITOR" | "UNDO" | "REDO"
    )
}

pub fn is_content(row: &Operation) -> bool {
    row.denied_reason.is_none()
        && !is_header(&row.action.kind)
        && !matches!(row.action.scope.as_str(), AUTH | DOCUMENT)
        && !matches!(row.action.kind.as_str(), "RETRACT" | "NOOP")
}

fn target(row: &Operation) -> Option<&str> {
    if row.action.kind == "RETRACT" {
        row.action.input["target"].as_str()
    } else {
        None
    }
}

#[derive(Default, Debug)]
pub struct Retractions<'a> {
    pub suppressed: HashSet<&'a str>,
    pub named: HashSet<&'a str>,
}

impl<'a> Retractions<'a> {
    /// Operates on one positional stream. An id on a cycle never suppresses
    /// its target. Kahn's walk leaves exactly these edges unvisited, because
    /// a retraction has at most one target.
    pub fn resolve(rows: &[&'a Operation]) -> Self {
        let mut this = Self::default();
        let mut incoming: HashMap<&str, usize> = HashMap::new();
        let mut edges: HashMap<&str, &str> = HashMap::new();
        let mut present = HashMap::new();
        let mut duplicate = HashSet::new();
        for &row in rows {
            let id = row.action.id.as_str();
            if present.insert(id, row).is_some() {
                duplicate.insert(id);
            }
            incoming.insert(id, 0);
        }
        for &row in rows {
            let Some(to) = target(row) else {
                continue;
            };
            this.named.insert(to);
            let from = row.action.id.as_str();
            if row.denied_reason.is_some()
                || duplicate.contains(from)
                || from == to
                || !present
                    .get(to)
                    .is_some_and(|op| !is_header(&op.action.kind))
            {
                continue;
            }
            *incoming.get_mut(to).unwrap() += 1;
            edges.insert(from, to);
        }
        let mut ready: VecDeque<_> = incoming
            .iter()
            .filter_map(|(&k, &n)| (n == 0).then_some(k))
            .collect();
        while let Some(from) = ready.pop_front() {
            let Some(&to) = edges.get(from) else { continue };
            if !this.suppressed.contains(from) {
                this.suppressed.insert(to);
            }
            let n = incoming.get_mut(to).unwrap();
            *n -= 1;
            if *n == 0 {
                ready.push_back(to);
            }
        }
        this
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Targets {
    pub undo_target: Option<String>,
    pub redo_target: Option<String>,
}

pub fn targets(rows: &[&Operation], applied: &HashSet<String>) -> Targets {
    let live = Retractions::resolve(rows);
    let by_id: HashMap<_, _> = rows.iter().map(|r| (r.action.id.as_str(), *r)).collect();
    let mut result = Targets::default();
    let mut redo_open = true;
    for &row in rows.iter().rev() {
        if row.denied_reason.is_some() || live.suppressed.contains(row.action.id.as_str()) {
            continue;
        }
        if is_content(row) && applied.contains(&row.action.id) {
            result.undo_target = Some(row.action.id.clone());
            break;
        }
        if redo_open
            && target(row)
                .and_then(|id| by_id.get(id))
                .is_some_and(|r| is_content(r))
        {
            result.redo_target = Some(row.action.id.clone());
            redo_open = false;
        }
    }
    result
}

fn group(id: &str) -> Option<&str> {
    id.split_once("~ug:")
        .map(|(_, g)| g)
        .filter(|g| !g.is_empty())
}

/// A grouped undo emits one signed RETRACT per member, newest first.
/// Redo reverses those retractions in the opposite order.
pub fn grouped_targets(rows: &[&Operation], applied: &HashSet<String>, redo: bool) -> Vec<String> {
    let selection = targets(rows, applied);
    let selected = if redo {
        selection.redo_target
    } else {
        selection.undo_target
    };
    let Some(id) = selected else {
        return Vec::new();
    };
    let original = |row: &Operation| -> Option<String> {
        if redo {
            target(row).map(str::to_owned)
        } else {
            Some(row.action.id.clone())
        }
    };
    let group_id = rows
        .iter()
        .find(|op| op.action.id == id)
        .and_then(|op| original(op));
    let Some(group) = group_id.as_deref().and_then(group) else {
        return vec![id];
    };
    let live = Retractions::resolve(rows);
    let mut result = Vec::new();
    for &row in rows.iter().rev() {
        if row.denied_reason.is_some() || live.suppressed.contains(row.action.id.as_str()) {
            continue;
        }
        if !redo && (!is_content(row) || !applied.contains(&row.action.id)) {
            continue;
        }
        if result.is_empty() && row.action.id != id {
            continue;
        }
        let Some(original) = original(row) else {
            break;
        };
        if self::group(&original) != Some(group) {
            break;
        }
        result.push(row.action.id.clone());
    }
    result
}
