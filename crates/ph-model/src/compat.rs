//! Tell a harmless edit of a released model version from one that can change
//! what stored operations replay to. A definition cannot describe its reducer,
//! so an edit of the code alone stays the author's responsibility.
use crate::{Model, Value, equals, json};
use std::collections::BTreeMap;

fn items<'a>(value: &'a Value, key: &str) -> impl Iterator<Item = &'a Value> {
    value[key].as_array().into_iter().flatten()
}
fn text<'a>(value: &'a Value, key: &str) -> &'a str {
    value[key].as_str().unwrap_or_default()
}

/// Keep the fields that validation and default values read.
fn record(ty: &Value) -> Value {
    let fields: Vec<_> = items(ty, "fields")
        .map(|field| {
            let mut kept = json!({"key": field["key"], "type": field["type"]});
            if let Some(default) = field.get("defaultValue") {
                kept["defaultValue"] = default.clone();
            }
            if let Some(pattern) = equals::pattern(field) {
                kept["equals"] = json!(pattern);
            }
            kept
        })
        .collect();
    json!({"kind": ty["kind"], "fields": fields, "unknownKeys": ty["unknownKeys"]})
}

fn by_name<'a>(values: impl Iterator<Item = &'a Value>, key: &str) -> BTreeMap<&'a str, &'a Value> {
    values.map(|v| (text(v, key), v)).collect()
}

fn compare_types(old: &Value, new: &Value, path: &str, changes: &mut Vec<String>) {
    let same = old["kind"] == new["kind"] && old["name"] == new["name"];
    if !same {
        changes.push(format!("{path} has another type"));
    } else if new["required"] == true && old["required"] != true {
        changes.push(format!("{path} is now required"));
    } else if old["kind"] == "list" {
        compare_types(&old["item"], &new["item"], path, changes);
    }
}

fn compare_records(old: &Value, new: &Value, path: &str, changes: &mut Vec<String>) {
    if old["kind"] != new["kind"] {
        changes.push(format!("{path} is another kind of type"));
        return;
    }
    if old["unknownKeys"] != new["unknownKeys"] {
        changes.push(format!("{path} treats unknown keys differently"));
    }
    let (before, after) = (
        by_name(items(old, "fields"), "key"),
        by_name(items(new, "fields"), "key"),
    );
    for (key, field) in &before {
        let path = format!("{path}.{key}");
        let Some(next) = after.get(key) else {
            changes.push(format!("{path} was removed"));
            continue;
        };
        compare_types(&field["type"], &next["type"], &path, changes);
        if field.get("defaultValue") != next.get("defaultValue") {
            changes.push(format!("{path} has another default"));
        }
        if field["equals"] != next["equals"] {
            changes.push(format!("{path} has another equals"));
        }
    }
    for (key, field) in &after {
        if !before.contains_key(key)
            && field["type"]["required"] == true
            && field.get("defaultValue").is_none()
        {
            changes.push(format!("{path}.{key} is new and required"));
        }
    }
}

impl Model {
    /// The parts of this version that can change stored results. Descriptions,
    /// examples and error texts are left out.
    pub fn replay_contract(&self) -> Value {
        let spec = self.specification();
        let mut types = serde_json::Map::new();
        for ty in items(spec, "types") {
            let kept = match text(ty, "kind") {
                "enum" => {
                    let names: Vec<_> = items(ty, "values").map(|v| &v["name"]).collect();
                    json!({"kind": "enum", "members": names})
                }
                "union" => json!({"kind": "union", "members": ty["members"]}),
                _ => record(ty),
            };
            types.insert(text(ty, "name").into(), kept);
        }
        let mut operations = serde_json::Map::new();
        for op in items(spec, "modules").flat_map(|m| items(m, "operations")) {
            operations.insert(
                text(op, "actionType").into(),
                json!({"scope": op["scope"], "input": record(&op["input"])}),
            );
        }
        let mut scalars = serde_json::Map::new();
        for scalar in items(spec, "scalars") {
            scalars.insert(
                text(scalar, "name").into(),
                json!([
                    scalar["implementation"],
                    scalar["definition"]["representation"]
                ]),
            );
        }
        let state = |scope: &str| {
            let state = &spec["state"][scope];
            json!({"root": state["root"], "initialValue": state["initialValue"]})
        };
        json!({
            "state": {"global": state("global"), "local": state("local")},
            "types": types,
            "operations": operations,
            "scalars": scalars
        })
    }

    /// What differs from an earlier [`Model::replay_contract`] in a way that
    /// can change stored results. New operations, types, enum values and
    /// optional fields leave every accepted operation as it was, so they are
    /// not listed.
    pub fn replay_changes(&self, old: &Value) -> Vec<String> {
        let new = self.replay_contract();
        let mut changes = vec![];
        for scope in ["global", "local"] {
            let (old, new) = (&old["state"][scope], &new["state"][scope]);
            if old["initialValue"] != new["initialValue"] {
                changes.push(format!("the initial {scope} state changed"));
            }
            compare_types(
                &old["root"],
                &new["root"],
                &format!("{scope} state"),
                &mut changes,
            );
        }
        let removed = |section: &str, name: &str| format!("{section} {name} was removed");
        for (name, old) in old["types"].as_object().into_iter().flatten() {
            let Some(new) = new["types"].get(name) else {
                changes.push(removed("type", name));
                continue;
            };
            if old["kind"] == new["kind"] && old["members"].is_array() {
                for member in items(old, "members") {
                    if !items(new, "members").any(|m| m == member) {
                        changes.push(format!("{name} lost the value {member}"));
                    }
                }
            } else {
                compare_records(old, new, name, &mut changes);
            }
        }
        for (name, old) in old["operations"].as_object().into_iter().flatten() {
            let Some(new) = new["operations"].get(name) else {
                changes.push(removed("operation", name));
                continue;
            };
            if old["scope"] != new["scope"] {
                changes.push(format!("{name} has another scope"));
            }
            compare_records(&old["input"], &new["input"], name, &mut changes);
        }
        for (name, old) in old["scalars"].as_object().into_iter().flatten() {
            match new["scalars"].get(name) {
                None => changes.push(removed("scalar", name)),
                Some(new) if new != old => changes.push(format!("scalar {name} changed")),
                Some(_) => {}
            }
        }
        changes
    }
}
