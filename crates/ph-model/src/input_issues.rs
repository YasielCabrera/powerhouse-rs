//! A rejected v3 row can persist the original validator's issue text. Render
//! common shape failures in Zod's property and GraphQL field order. Validation
//! itself remains in Contract. Unknown refinements keep their own diagnostics.
use crate::{Value, equals, types::runs};
use serde::Serialize;
use std::{borrow::Cow, cmp::Ordering, collections::BTreeMap};

/// The pattern that Zod reports with a value that is not a date and time.
const DATE_TIME: &str = r"/^(?:(?:\d\d[2468][048]|\d\d[13579][26]|\d\d0[48]|[02468][048]00|[13579][26]00)-02-29|\d{4}-(?:(?:0[13578]|1[02])-(?:0[1-9]|[12]\d|3[01])|(?:0[469]|11)-(?:0[1-9]|[12]\d|30)|(?:02)-(?:0[1-9]|1\d|2[0-8])))T(?:(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d(?:\.\d+)?(?:Z))$/";

/// The fields are in the order in which Zod writes them.
#[derive(Serialize, Default)]
struct Issue {
    #[serde(skip_serializing_if = "Option::is_none")]
    expected: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    origin: Option<&'static str>,
    code: &'static str,
    #[serde(rename = "expected", skip_serializing_if = "Option::is_none")]
    missing: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    values: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    format: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pattern: Option<Cow<'static, str>>,
    path: Vec<Value>,
    message: String,
}

fn natural(a: &str, b: &str) -> Ordering {
    fn number(bytes: &mut &[u8]) -> f64 {
        let mut n = 0.0;
        while let Some(digit) = bytes.first().filter(|d| d.is_ascii_digit()) {
            n = n * 10.0 + f64::from(*digit - b'0');
            *bytes = &bytes[1..];
            if n == 0.0 {
                break;
            }
        }
        n
    }
    let (mut left, mut right) = (a.as_bytes(), b.as_bytes());
    while let (Some(x), Some(y)) = (left.first(), right.first()) {
        let ord = if x.is_ascii_digit() && y.is_ascii_digit() {
            number(&mut left).total_cmp(&number(&mut right))
        } else {
            let ord = x.cmp(y);
            left = &left[1..];
            right = &right[1..];
            ord
        };
        if ord != Ordering::Equal {
            return ord;
        }
    }
    a.len().cmp(&b.len())
}

struct Issues<'a> {
    types: &'a BTreeMap<String, Value>,
    issues: Vec<Issue>,
    path: Vec<Value>,
}

impl Issues<'_> {
    fn expected(&mut self, expected: &'static str, value: Option<&Value>) {
        let received = match value {
            None => "undefined",
            Some(Value::Null) => "null",
            Some(Value::Bool(_)) => "boolean",
            Some(Value::Number(_)) => "number",
            Some(Value::String(_)) => "string",
            Some(Value::Array(_)) => "array",
            Some(Value::Object(_)) => "object",
        };
        if received != expected {
            self.issues.push(Issue {
                expected: Some(expected),
                code: "invalid_type",
                path: self.path.clone(),
                message: format!("Invalid input: expected {expected}, received {received}"),
                ..Issue::default()
            });
        }
    }

    fn record(&mut self, ty: &Value, value: Option<&Value>) -> Option<()> {
        let Some(obj) = value.and_then(Value::as_object) else {
            self.expected("object", value);
            return Some(());
        };
        let mut fields = ty["fields"].as_array()?.iter().collect::<Vec<_>>();
        if fields.is_empty()
            && let Some(field) = obj.get("_empty").filter(|v| !v.is_null())
        {
            self.path.push("_empty".into());
            self.expected("boolean", Some(field));
            self.path.pop();
        }
        fields.sort_by(|a, b| {
            natural(
                a["key"].as_str().unwrap_or_default(),
                b["key"].as_str().unwrap_or_default(),
            )
        });
        for field in fields {
            let key = field["key"].as_str()?;
            self.path.push(key.into());
            let fallback = field.get("defaultValue");
            let fallback = fallback.filter(|v| runs(field["type"]["kind"] == "list", v));
            let value = obj.get(key).or(fallback);
            self.field(&field["type"], value)?;
            let text = value.filter(|value| value.is_string());
            if let Some(pattern) = text.and_then(|text| equals::refused(field, text)) {
                let pattern = format!("/^{pattern}$/");
                self.issues.push(Issue {
                    origin: Some("string"),
                    code: "invalid_format",
                    format: Some("regex"),
                    path: self.path.clone(),
                    message: format!("Invalid string: must match pattern {pattern}"),
                    pattern: Some(pattern.into()),
                    ..Issue::default()
                });
            }
            self.path.pop();
        }
        Some(())
    }

    fn field(&mut self, ty: &Value, value: Option<&Value>) -> Option<()> {
        if self.path.len() > 96 || self.issues.len() >= 512 {
            return None;
        }
        if ty["required"] != true && value.is_none_or(Value::is_null) {
            return Some(());
        }
        if ty["kind"] == "list" {
            if let Some(list) = value.and_then(Value::as_array) {
                for (index, item) in list.iter().enumerate() {
                    self.path.push(index.into());
                    self.field(&ty["item"], Some(item))?;
                    self.path.pop();
                }
            } else {
                self.expected("array", value);
            }
            return Some(());
        }
        let name = ty["name"].as_str()?;
        if ty["kind"] == "scalar" {
            match name {
                "Int" | "Float" | "Amount_Money" | "Amount_Tokens" | "Amount_Percentage" => {
                    self.expected("number", value)
                }
                "Boolean" => self.expected("boolean", value),
                "String" | "ID" | "PHID" | "OID" | "OLabel" | "Currency" => {
                    self.expected("string", value)
                }
                "Unknown" | "Upload" if value.is_none() => self.issues.push(Issue {
                    code: "invalid_type",
                    missing: Some("nonoptional"),
                    path: self.path.clone(),
                    message: "Invalid input: expected nonoptional, received undefined".into(),
                    ..Issue::default()
                }),
                "Unknown" | "Upload" => {}
                "Date" | "DateTime" => match value {
                    Some(Value::String(text)) if crate::contract::date_time(text) => {}
                    Some(Value::String(_)) => self.issues.push(Issue {
                        origin: Some("string"),
                        code: "invalid_format",
                        format: Some("datetime"),
                        pattern: Some(DATE_TIME.into()),
                        path: self.path.clone(),
                        message: "Invalid ISO datetime".into(),
                        ..Issue::default()
                    }),
                    _ => self.expected("string", value),
                },
                _ => return None,
            }
            return Some(());
        }
        let target = self.types.get(name)?;
        if target["kind"] == "input" {
            return self.record(target, value);
        }
        if target["kind"] != "enum" {
            return None;
        }
        let mut values = target["values"]
            .as_array()?
            .iter()
            .map(|v| v["name"].as_str().map(str::to_owned))
            .collect::<Option<Vec<_>>>()?;
        if value
            .and_then(Value::as_str)
            .is_some_and(|actual| values.iter().any(|v| v == actual))
        {
            return Some(());
        }
        values.sort_by(|a, b| natural(a, b));
        let allowable = values
            .iter()
            .map(|s| format!("{s:?}"))
            .collect::<Vec<_>>()
            .join("|");
        let message = if values.len() == 1 {
            format!("Invalid input: expected {allowable}")
        } else {
            format!("Invalid option: expected one of {allowable}")
        };
        self.issues.push(Issue {
            code: "invalid_value",
            values: Some(values),
            path: self.path.clone(),
            message,
            ..Issue::default()
        });
        Some(())
    }
}

pub(crate) fn message(
    types: &BTreeMap<String, Value>,
    input: &Value,
    value: &Value,
) -> Option<String> {
    let mut found = Issues {
        types,
        issues: vec![],
        path: vec![],
    };
    found.record(input, Some(value))?;
    if found.issues.is_empty() {
        return None;
    }
    serde_json::to_string_pretty(&found.issues).ok()
}
