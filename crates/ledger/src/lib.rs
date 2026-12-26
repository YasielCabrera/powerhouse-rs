//! One source of model semantics for native Rust and WebAssembly.
use schemars::{JsonSchema, schema_for};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

#[cfg(all(target_arch = "wasm32", feature = "guest"))]
mod wasm;

pub const ID: &str = "lab/points-ledger";
pub const VERSION: u32 = 1;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Entry {
    pub id: String,
    pub label: String,
    pub points: i32,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Ledger {
    pub title: String,
    pub entries: Vec<Entry>,
    pub total: i32,
}

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
#[serde(
    tag = "type",
    content = "input",
    rename_all = "SCREAMING_SNAKE_CASE",
    deny_unknown_fields
)]
pub enum Action {
    SetTitle { title: String },
    AddEntry(Entry),
    RemoveEntry { id: String },
}

impl Ledger {
    /// Validate before mutating. A failed action leaves the value unchanged.
    pub fn apply(&mut self, action: Action) -> Result<(), &'static str> {
        match action {
            Action::SetTitle { title } => self.title = title,
            Action::AddEntry(entry) => {
                if entry.id.trim().is_empty() || entry.label.trim().is_empty() {
                    return Err("entry needs an id and label");
                }
                if self.entries.iter().any(|e| e.id == entry.id) {
                    return Err("duplicate entry id");
                }
                self.total = self
                    .total
                    .checked_add(entry.points)
                    .ok_or("points overflow")?;
                self.entries.push(entry);
            }
            Action::RemoveEntry { id } => {
                let i = self
                    .entries
                    .iter()
                    .position(|e| e.id == id)
                    .ok_or("unknown entry")?;
                self.total = self
                    .total
                    .checked_sub(self.entries[i].points)
                    .ok_or("points overflow")?;
                self.entries.remove(i);
            }
        }
        Ok(())
    }
}

/// A small, JSON-compatible boundary. Both hosts call this exact reducer.
pub fn reduce(state: &Value, kind: &str, input: &Value) -> Result<Value, String> {
    let mut ledger: Ledger = serde_json::from_value(state.clone()).map_err(|e| e.to_string())?;
    let action =
        serde_json::from_value(json!({"type": kind, "input": input})).map_err(|e| e.to_string())?;
    ledger.apply(action)?;
    Ok(json!(ledger))
}

/// These schemas travel with the Wasm so the host needs no copy of the model.
pub fn describe() -> Value {
    json!({
        "id": ID, "version": VERSION, "name": "PointsLedger", "extension": "points",
        "initial": Ledger::default(),
        "state": schema_for!(Ledger),
        "actions": schema_for!(Action),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(id: &str, points: i32) -> Action {
        Action::AddEntry(Entry {
            id: id.into(),
            label: "Test".into(),
            points,
        })
    }

    #[test]
    fn invalid_operations_do_not_change_state() {
        let mut ledger = Ledger::default();
        ledger.apply(entry("a", i32::MAX)).unwrap();
        let expected = ledger.clone();
        for bad in [
            entry("a", -1),
            entry("b", 1),
            entry(" ", 0),
            Action::RemoveEntry { id: "b".into() },
        ] {
            assert!(ledger.apply(bad).is_err());
            assert_eq!(ledger, expected);
        }
        ledger
            .apply(Action::RemoveEntry { id: "a".into() })
            .unwrap();
        assert_eq!(ledger, Ledger::default());
    }

    #[test]
    fn json_boundary_rejects_wrong_shape() {
        let initial = json!(Ledger::default());
        for (kind, input) in [
            ("OTHER", json!({})),
            ("SET_TITLE", json!({"title":"ok", "extra":1})),
            ("ADD_ENTRY", json!({"id":"x","label":"x","points":0.5})),
        ] {
            assert!(reduce(&initial, kind, &input).is_err());
        }
    }
}
