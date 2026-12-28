//! The history names the documents that a step returned, and does not have
//! their data. The marker and the rules are those of TypeScript.
use crate::{Result, Value, json, redact::UNAVAILABLE};
use serde_json::Map;
use std::collections::BTreeMap;

pub(crate) const KEY: &str = "$documentRef";
/// Fields of a document. A step can add others, and they stay.
const PARTS: [&str; 5] = ["header", "state", "initialState", "operations", "clipboard"];
/// A value below this level stays as it is.
const DEPTH: usize = 64;

/// A reference to the document that these fields are.
fn reference(fields: &Map<String, Value>) -> Option<Value> {
    let header = fields.get("header")?;
    let text = |name: &str| header[name].as_str();
    let named = |name: &str| text(name).filter(|text| !text.is_empty());
    let (id, kind, branch) = (named("id")?, named("documentType")?, text("branch")?);
    text("createdAtUtcIso").and(text("lastModifiedAtUtcIso"))?;
    let complete = is_revision(&header["revision"]) && fields.get("state")?.is_object();
    let revision = &header["revision"];
    complete.then(|| {
        json!({"documentId":id,"documentType":kind,"branch":branch,
        "revision":revision})
    })
}
fn is_revision(value: &Value) -> bool {
    let counts = value.as_object();
    counts.is_some_and(|counts| counts.values().all(Value::is_number))
}
pub(crate) fn marked(fields: &Map<String, Value>) -> Option<&Value> {
    let reference = fields.get(KEY)?;
    let named = ["documentId", "documentType", "branch"];
    let named = named.iter().all(|name| reference[*name].is_string());
    (named && is_revision(&reference["revision"])).then_some(reference)
}
/// Look at each object, the outer ones first. `change` gives the fields that
/// take the place of some of its own.
fn walk(
    value: &mut Value,
    depth: usize,
    change: &mut impl FnMut(&mut Map<String, Value>) -> Option<Map<String, Value>>,
) {
    if depth > DEPTH {
        return;
    }
    match value {
        Value::Array(items) => {
            for item in items {
                walk(item, depth + 1, change);
            }
        }
        Value::Object(fields) => {
            let new = change(fields);
            for value in fields.values_mut() {
                walk(value, depth + 1, change);
            }
            fields.extend(new.into_iter().flatten());
        }
        _ => {}
    }
}
/// Put a marker in place of each document.
pub(crate) fn shorten(value: &mut Value) {
    walk(value, 0, &mut |fields| {
        let reference = reference(fields)?;
        fields.retain(|name, _| !PARTS.contains(&name.as_str()));
        Some(Map::from_iter([(KEY.to_owned(), reference)]))
    });
}
/// Put the fields that `document` gives in place of each marker.
pub(crate) fn expand(value: &mut Value, document: impl Fn(&Value) -> Value) {
    walk(value, 0, &mut |fields| {
        let found = document(marked(fields)?);
        fields.remove(KEY);
        match found {
            Value::Object(found) => Some(found),
            _ => None,
        }
    });
}
/// The references in this value.
pub(crate) fn all(value: &Value) -> Vec<&Value> {
    fn visit<'a>(value: &'a Value, depth: usize, found: &mut Vec<&'a Value>) {
        if depth > DEPTH {
            return;
        }
        match value {
            Value::Array(items) => items.iter().for_each(|item| visit(item, depth + 1, found)),
            Value::Object(fields) => {
                found.extend(marked(fields));
                let values = fields.values();
                values.for_each(|value| visit(value, depth + 1, found));
            }
            _ => {}
        }
    }
    let mut found = vec![];
    visit(value, 0, &mut found);
    found
}
pub(crate) fn has_any(value: &Value) -> bool {
    !all(value).is_empty()
}
/// Put an error in place of each marker, for a step that needs the document.
pub(crate) fn withhold(value: &mut Value, what: &str) {
    expand(value, |reference| {
        let id = reference["documentId"].as_str().unwrap_or_default();
        let why = format!(
            "{what} is unavailable: the run history has only a reference to document \"{id}\""
        );
        json!({UNAVAILABLE:why,"was":{KEY:reference}})
    });
}
/// The value with its documents as `read` gives them, or the ID of one that it
/// cannot read, with the reason.
pub(crate) async fn read<F: Future<Output = Result<Value>>>(
    mut value: Value,
    read: impl Fn(String, String) -> F,
) -> std::result::Result<Value, String> {
    let mut found = BTreeMap::new();
    let key = |reference: &Value| {
        let text = |name: &str| reference[name].as_str().unwrap_or_default().to_owned();
        (text("documentId"), text("branch"))
    };
    for reference in all(&value) {
        let (id, branch) = key(reference);
        if found.contains_key(&(id.clone(), branch.clone())) {
            continue;
        }
        let document = read(id.clone(), branch.clone()).await;
        let document = document
            .map_err(|error| format!("document \"{id}\", which cannot be read now: {error}"))?;
        found.insert((id, branch), document);
    }
    expand(&mut value, |reference| found[&key(reference)].clone());
    Ok(value)
}
