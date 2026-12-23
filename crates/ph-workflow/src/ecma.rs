//! Values as the TypeScript blocks read and write them.
use crate::Value;

/// What `String.trim` removes.
pub(crate) fn is_space(c: char) -> bool {
    c == '\u{feff}' || (c.is_whitespace() && c != '\u{85}')
}
pub(crate) fn trim(text: &str) -> &str {
    text.trim_matches(is_space)
}
/// `JSON.stringify`, but with the keys of an object in alphabetical order.
pub(crate) fn json(value: &Value) -> String {
    match value {
        Value::Number(n) => number(n),
        Value::Array(items) => {
            let items: Vec<_> = items.iter().map(json).collect();
            format!("[{}]", items.join(","))
        }
        Value::Object(map) => {
            let field = |(key, value): (&String, &Value)| {
                format!("{}:{}", Value::from(key.as_str()), json(value))
            };
            let fields: Vec<_> = map.iter().map(field).collect();
            format!("{{{}}}", fields.join(","))
        }
        value => value.to_string(),
    }
}
/// `String(value)`.
pub(crate) fn string(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        Value::Number(n) => number(n),
        Value::Array(items) => {
            let text = |item: &Value| match item {
                Value::Null => String::new(),
                item => string(item),
            };
            items.iter().map(text).collect::<Vec<_>>().join(",")
        }
        Value::Object(_) => "[object Object]".into(),
        value => value.to_string(),
    }
}
/// Every number of JavaScript is a double, and `5.0` is written as `5`.
fn number(n: &serde_json::Number) -> String {
    let double = n.as_f64().unwrap_or(f64::NAN);
    serde_json_canonicalizer::to_string(&double).unwrap_or_else(|_| n.to_string())
}
