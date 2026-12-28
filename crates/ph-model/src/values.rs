use crate::likeness::{alike, one_number};
use serde::Serialize;
use serde_json::{
    Value,
    ser::{Formatter, Serializer},
};
use std::{
    collections::BTreeMap,
    io::{self, Write},
};

/// Keep serde's declared field order and use ECMAScript number spelling in
/// materialized JSON. This string is itself part of the format-1 definition.
struct JsNumbers;

impl Formatter for JsNumbers {
    fn write_f64<W: ?Sized + Write>(&mut self, writer: &mut W, value: f64) -> io::Result<()> {
        writer.write_all(ryu_js::Buffer::new().format_finite(value).as_bytes())
    }

    fn write_f32<W: ?Sized + Write>(&mut self, writer: &mut W, value: f32) -> io::Result<()> {
        writer.write_all(ryu_js::Buffer::new().format_finite(value).as_bytes())
    }
}

pub(crate) fn stringify(value: &impl Serialize) -> serde_json::Result<String> {
    let mut buffer = Vec::new();
    value.serialize(&mut Serializer::with_formatter(&mut buffer, JsNumbers))?;
    String::from_utf8(buffer).map_err(serde::ser::Error::custom)
}

/// The place of each record that has an ID.
fn ids(records: &[Value]) -> BTreeMap<&str, usize> {
    let records = records.iter().enumerate();
    records
        .filter_map(|(i, v)| v.get("id")?.as_str().map(|id| (id, i)))
        .collect()
}

/// What `preserve` does for an original that has other forms of the same
/// numbers than the typed value: a number that did not change keeps its form.
pub(crate) fn preserve_numbers(original: &Value, after: &mut Value) {
    match (original, after) {
        (Value::Number(raw), Value::Number(result)) => {
            if one_number(raw, result) {
                result.clone_from(raw);
            }
        }
        (Value::Object(raw), Value::Object(result)) => {
            for (key, value) in result {
                if let Some(old) = raw.get(key) {
                    preserve_numbers(old, value);
                }
            }
        }
        (Value::Array(raw), Value::Array(result)) => {
            let same_length = result.len() == raw.len();
            let equal = same_length && raw.iter().zip(&*result).all(|(a, b)| alike(a, b));
            let ids = if equal { BTreeMap::new() } else { ids(raw) };
            for (i, value) in result.iter_mut().enumerate() {
                let old = match value.get("id").and_then(Value::as_str) {
                    Some(id) if !equal => ids.get(id).map(|i| &raw[*i]),
                    _ => raw.get(i).filter(|old| same_length || alike(old, value)),
                };
                if let Some(old) = old {
                    preserve_numbers(old, value);
                }
            }
        }
        _ => {}
    }
}

/// Preserve forward-compatible fields that a typed serde projection did not
/// read. Match reordered list records by id to keep extensions on their owner.
pub(crate) fn preserve(original: &Value, before: &Value, after: &mut Value) {
    if before == after {
        after.clone_from(original);
        return;
    }
    match (original, before, after) {
        (Value::Object(raw), Value::Object(known), Value::Object(result)) => {
            for (key, old) in raw {
                if let Some(field) = known.get(key) {
                    if let Some(output) = result.get_mut(key) {
                        preserve(old, field, output);
                    }
                } else if !result.contains_key(key) {
                    result.insert(key.clone(), old.clone());
                }
            }
            result.retain(|key, value| raw.contains_key(key) || known.get(key) != Some(value));
        }
        (Value::Array(raw), Value::Array(known), Value::Array(result))
            if raw.len() == known.len() =>
        {
            let ids = ids(known);
            let same_length = result.len() == known.len();
            for (i, value) in result.iter_mut().enumerate() {
                let index = match value.get("id").and_then(Value::as_str) {
                    Some(id) => ids.get(id).copied(),
                    None if same_length || known.get(i) == Some(value) => Some(i),
                    None => None,
                };
                if let Some(index) = index {
                    preserve(&raw[index], &known[index], value);
                }
            }
        }
        _ => {}
    }
}
