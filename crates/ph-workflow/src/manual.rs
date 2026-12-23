//! The inputs that the author of a manual trigger declares. A payload is
//! checked and completed before a person starts the workflow.
use crate::{Result, Value, json};
use anyhow::bail;
use serde_json::Map;

const TYPES: [&str; 7] = [
    "text",
    "text_area",
    "number",
    "toggle",
    "date",
    "dropdown",
    "json",
];

struct Input {
    name: String,
    kind: String,
    required: bool,
    default: Option<String>,
    /// The label and the value of each choice.
    options: Vec<(String, String)>,
}
fn text(value: &Value) -> Option<String> {
    let text = value.as_str()?.trim();
    (!text.is_empty()).then(|| text.to_owned())
}
fn default_text(value: &Value) -> Option<String> {
    match value {
        Value::Null => None,
        Value::String(text) => (!text.is_empty()).then(|| text.clone()),
        value => Some(value.to_string()),
    }
}
/// `Label = value`, or a value that is its own label.
fn option_line(line: &str) -> Option<(String, String)> {
    let (label, value) = match line.split_once(" = ") {
        Some((label, value)) => (label.trim(), value.trim()),
        None => (line.trim(), line.trim()),
    };
    let label = if label.is_empty() { value } else { label };
    (!value.is_empty()).then(|| (label.to_owned(), value.to_owned()))
}
fn options(value: &Value) -> Vec<(String, String)> {
    let entry = |entry: &Value| {
        if !entry.is_object() {
            return option_line(&default_text(entry)?);
        }
        let value = default_text(&entry["value"])?.trim().to_owned();
        let label = text(&entry["label"]).unwrap_or_else(|| value.clone());
        (!value.is_empty()).then_some((label, value))
    };
    let all: Vec<_> = match value {
        Value::Array(list) => list.iter().filter_map(entry).collect(),
        Value::String(lines) => lines.lines().filter_map(option_line).collect(),
        _ => vec![],
    };
    let mut options: Vec<(String, String)> = vec![];
    for option in all {
        if !options.iter().any(|(_, value)| *value == option.1) {
            options.push(option);
        }
    }
    options
}
fn inputs(config: &Value) -> Vec<Input> {
    let mut inputs: Vec<Input> = vec![];
    for row in config["inputs"].as_array().into_iter().flatten() {
        let (Some(name), Some(kind)) = (text(&row["name"]), row["type"].as_str()) else {
            continue;
        };
        if !TYPES.contains(&kind) {
            continue;
        }
        inputs.retain(|input| input.name != name);
        inputs.push(Input {
            name,
            kind: kind.to_owned(),
            required: row["required"] == true,
            default: default_text(&row["defaultValue"]),
            options: options(&row["options"]),
        });
    }
    inputs
}
/// A calendar date, or a date and a time. Without an offset the time is UTC.
fn date(text: &str) -> Option<String> {
    let text = text.trim();
    let time = chrono::DateTime::parse_from_rfc3339(&text.replacen(' ', "T", 1))
        .or_else(|_| chrono::DateTime::parse_from_str(text, "%Y-%m-%dT%H:%M:%S%.f%z"))
        .map(|time| time.with_timezone(&chrono::Utc));
    let local = || {
        let time = text.replacen(' ', "T", 1);
        ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%dT%H:%M"]
            .iter()
            .find_map(|form| chrono::NaiveDateTime::parse_from_str(&time, form).ok())
            .or_else(|| {
                let day = chrono::NaiveDate::parse_from_str(text, "%Y-%m-%d").ok()?;
                (text.len() == 10).then(|| day.and_time(chrono::NaiveTime::MIN))
            })
            .map(|time| time.and_utc())
    };
    let time = time.ok().or_else(local)?;
    Some(time.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
}
impl Input {
    /// The value in the type of this input, or why it is none.
    fn read(&self, raw: &Value) -> std::result::Result<Value, String> {
        let plain = match raw {
            Value::String(text) => Some(text.clone()),
            Value::Number(_) | Value::Bool(_) => Some(raw.to_string()),
            _ => None,
        };
        match self.kind.as_str() {
            "number" => {
                let parsed = || raw.as_str()?.trim().parse::<f64>().ok();
                let number = raw.as_f64().or_else(parsed).filter(|n| n.is_finite());
                let whole = |n: f64| n.fract() == 0. && n.abs() < 9e15;
                number
                    .map(|n| match raw {
                        Value::Number(_) => raw.clone(),
                        _ if whole(n) => json!(n as i64),
                        _ => json!(n),
                    })
                    .ok_or_else(|| "must be a number".into())
            }
            "toggle" => {
                let word = plain.map(|text| text.trim().to_ascii_lowercase());
                match word.as_deref().filter(|_| !raw.is_number()) {
                    Some("true") => Ok(json!(true)),
                    Some("false") => Ok(json!(false)),
                    _ => Err("must be true or false".into()),
                }
            }
            "date" => raw
                .as_str()
                .and_then(date)
                .map(Value::from)
                .ok_or_else(|| "must be an ISO 8601 date".into()),
            "dropdown" => {
                let value = plain.filter(|_| !raw.is_boolean()).unwrap_or_default();
                let values: Vec<_> = self.options.iter().map(|(_, value)| value).collect();
                if values.is_empty() {
                    return match value.is_empty() {
                        true => Err("must be text".into()),
                        false => Ok(json!(value)),
                    };
                }
                if values.contains(&&value) {
                    return Ok(json!(value));
                }
                let values: Vec<_> = values.iter().map(|v| format!("\"{v}\"")).collect();
                Err(format!("must be one of {}", values.join(", ")))
            }
            "json" => Ok(raw.clone()),
            _ => plain
                .map(Value::from)
                .ok_or_else(|| "must be text".to_owned()),
        }
    }
    fn default(&self) -> Option<Value> {
        let default = self.default.as_ref()?;
        match self.kind.as_str() {
            "json" => Some(serde_json::from_str(default).unwrap_or_else(|_| json!(default))),
            "dropdown" => {
                let find = |matches: &dyn Fn(&(String, String)) -> bool| {
                    self.options.iter().find(|option| matches(option))
                };
                let option = find(&|(_, value)| value == default)
                    .or_else(|| find(&|(label, _)| label == default));
                match option {
                    Some((_, value)) => Some(json!(value)),
                    None => self.read(&json!(default)).ok(),
                }
            }
            _ => self.read(&json!(default)).ok(),
        }
    }
}
/// The payload with each declared input in its type, and with the defaults.
pub(crate) fn payload(config: &Value, payload: Value) -> Result<Value> {
    let inputs = inputs(config);
    if inputs.is_empty() {
        return Ok(payload);
    }
    let mut fields = match payload {
        Value::Null => Map::new(),
        Value::Object(fields) => fields,
        _ => bail!("Manual trigger payload: must be a JSON object"),
    };
    let mut errors = vec![];
    for input in inputs {
        let raw = fields.remove(&input.name);
        let given = |value: &Value| !value.is_null() && *value != "";
        let raw = raw.filter(given);
        let Some(raw) = raw.or_else(|| input.default().filter(given)) else {
            if input.required {
                errors.push(format!("\"{}\" is required", input.name));
            }
            continue;
        };
        match input.read(&raw) {
            Ok(value) => {
                fields.insert(input.name, value);
            }
            Err(error) => errors.push(format!("\"{}\" {error}", input.name)),
        }
    }
    if !errors.is_empty() {
        bail!("Manual trigger payload: {}", errors.join("; "));
    }
    Ok(Value::Object(fields))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fire(inputs: Value, given: Value) -> std::result::Result<Value, String> {
        payload(&json!({"inputs":inputs}), given).map_err(|error| error.to_string())
    }

    #[test]
    fn a_payload_gets_the_declared_types_and_the_defaults() {
        let inputs = json!([
            {"name":" email ","type":"text","required":true},
            {"name":"count","type":"number"},
            {"name":"urgent","type":"toggle","defaultValue":true},
            {"name":"due","type":"date"},
            {"name":"priority","type":"dropdown","options":"Low = 1\nHigh = 2","defaultValue":"High"},
            {"name":"extra","type":"json","defaultValue":"{\"a\":[1]}"},
            {"name":"empty","type":"text"},
            {"name":"later","type":"unknown","required":true},
        ]);
        let given = json!({"email":"ada@example.test","count":" 3 ","due":"2026-02-03","empty":"","more":[1]});
        assert_eq!(
            fire(inputs, given).unwrap(),
            json!({"email":"ada@example.test","count":3,"urgent":true,"due":"2026-02-03T00:00:00.000Z",
                "priority":"2","extra":{"a":[1]},"more":[1]})
        );
        // A workflow without inputs takes everything.
        for given in [Value::Null, json!([1]), json!("text")] {
            assert_eq!(fire(json!([]), given.clone()).unwrap(), given);
        }
    }

    #[test]
    fn a_wrong_payload_names_every_wrong_input() {
        let inputs = json!([
            {"name":"email","type":"text","required":true},
            {"name":"count","type":"number"},
            {"name":"urgent","type":"toggle"},
            {"name":"due","type":"date"},
            {"name":"priority","type":"dropdown","options":["low",{"label":"High","value":"high"}]},
        ]);
        let given = json!({"count":"many","urgent":1,"due":"soon","priority":"High"});
        assert_eq!(
            fire(inputs.clone(), given).unwrap_err(),
            "Manual trigger payload: \"email\" is required; \"count\" must be a number; \
             \"urgent\" must be true or false; \"due\" must be an ISO 8601 date; \
             \"priority\" must be one of \"low\", \"high\""
        );
        let error = fire(inputs, json!(["ada"])).unwrap_err();
        assert_eq!(error, "Manual trigger payload: must be a JSON object");
    }
}
