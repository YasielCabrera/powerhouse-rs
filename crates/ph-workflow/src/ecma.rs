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
    write(value, number)
}
/// The same, but with every digit of a whole number. JavaScript rounds one
/// above 2^53, and then it is the ID of something else.
pub(crate) fn exact_json(value: &Value) -> String {
    write(value, |n| match n.is_f64() {
        true => number(n),
        false => n.to_string(),
    })
}
fn write(value: &Value, number: fn(&serde_json::Number) -> String) -> String {
    let json = |value: &Value| write(value, number);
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
/// `Number(text)` for a text that is not blank, or `None` for `NaN`.
pub(crate) fn to_number(text: &str) -> Option<f64> {
    let text = trim(text);
    let radix = |digits: &str, radix| {
        let digit = |c: char| Some(f64::from(c.to_digit(radix)?));
        let mut digits = digits.chars();
        let first = digit(digits.next()?)?;
        digits.try_fold(first, |n, c| Some(n * f64::from(radix) + digit(c)?))
    };
    match text.get(..2) {
        Some("0x" | "0X") => return radix(&text[2..], 16),
        Some("0o" | "0O") => return radix(&text[2..], 8),
        Some("0b" | "0B") => return radix(&text[2..], 2),
        _ => {}
    }
    if text.trim_start_matches(['+', '-']) == "Infinity" && text.len() <= 9 {
        let sign = if text.starts_with('-') { -1. } else { 1. };
        return Some(sign * f64::INFINITY);
    }
    // Rust also reads names such as `inf`.
    let digits = |c: char| c.is_ascii_digit() || matches!(c, '+' | '-' | '.' | 'e' | 'E');
    text.parse().ok().filter(|_| text.chars().all(digits))
}
