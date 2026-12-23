//! The core blocks that test values: `branch`, `router`, `assert` and the
//! items of `loop`. They give the answers and errors of the TypeScript blocks.
//! A value of the wrong type fails the step.
use crate::{Failure, Outcome, Value, dates, ecma, json};
use std::borrow::Cow;

type Tested<T> = Result<T, String>;

/// The operators for which a value may be missing, because they ask that.
pub(crate) fn asks_existence(operator: &Value) -> bool {
    matches!(operator.as_str(), Some("EXISTS" | "DOES_NOT_EXIST"))
}

/// A value in an error. `None` is a missing one.
fn describe(value: Option<&Value>) -> String {
    let Some(value) = value else {
        return "nothing".into();
    };
    let text = ecma::json(value);
    let units: Vec<_> = text.encode_utf16().collect();
    if units.len() > 60 {
        return String::from_utf16_lossy(&units[..57]) + "...";
    }
    text
}
struct Operand<'a> {
    side: &'static str,
    value: Option<&'a Value>,
}
impl Operand<'_> {
    fn must<T>(&self, be: &str, value: Option<T>) -> Tested<T> {
        let (side, got) = (self.side, self.value);
        value.ok_or_else(|| format!("{side} must be {be}, got {}", describe(got)))
    }
    fn text(&self, case_sensitive: bool) -> Tested<String> {
        let plain = |v: &&Value| v.is_string() || v.is_number() || v.is_boolean();
        let text = self.must("text", self.value.filter(plain).map(ecma::string))?;
        Ok(cased(text, case_sensitive))
    }
    fn number(&self) -> Tested<f64> {
        let number = match self.value {
            Some(Value::Number(n)) => n.as_f64(),
            Some(Value::String(text)) => decimal(ecma::trim(text)),
            _ => None,
        };
        self.must("a number", number)
    }
    fn boolean(&self) -> Tested<bool> {
        let boolean = match self.value {
            Some(Value::Bool(value)) => Some(*value),
            Some(Value::String(text)) => text.parse().ok(),
            _ => None,
        };
        self.must("true or false", boolean)
    }
    fn date(&self) -> Tested<f64> {
        let time = match self.value {
            Some(Value::Number(n)) => n.as_f64(),
            Some(Value::String(text)) => dates::parse(text).map(|ms| ms as f64),
            _ => None,
        };
        self.must("a date", time)
    }
    fn list(&self) -> Tested<&Vec<Value>> {
        self.must("a list", self.value.and_then(Value::as_array))
    }
    fn blank(&self) -> bool {
        self.value.is_none_or(|v| v.is_null() || v == "")
    }
}
fn cased(text: String, case_sensitive: bool) -> String {
    if case_sensitive {
        return text;
    }
    text.to_lowercase()
}
/// Digits with an optional sign, point and exponent.
fn decimal(text: &str) -> Option<f64> {
    let first = text.strip_prefix(['+', '-']).unwrap_or(text);
    let digits = |c: char| c.is_ascii_digit() || matches!(c, '+' | '-' | '.' | 'e' | 'E');
    let decimal = first.starts_with(|c: char| c.is_ascii_digit() || c == '.');
    text.parse()
        .ok()
        .filter(|_| decimal && text.chars().all(digits))
}

/// What a condition gives: its operator, its values and its result.
fn evaluate(config: &Value) -> Tested<(Value, bool)> {
    let config = config.as_object().ok_or("the config must be an object")?;
    let given = config.get("operator");
    let Some(given) = given.filter(|v| !v.is_null() && *v != "") else {
        return Err("an operator is required".into());
    };
    let unknown = || format!("unknown operator {}", describe(Some(given)));
    let operator = given.as_str().ok_or_else(unknown)?;
    let sensitive = match config.get("caseSensitive") {
        None => false,
        Some(Value::Bool(sensitive)) => *sensitive,
        Some(_) => return Err("caseSensitive must be true or false".into()),
    };
    let operand = |side| Operand {
        side,
        value: config.get(side),
    };
    let (left, right) = (operand("left"), operand("right"));
    let texts = |test: fn(&str, &str) -> bool| {
        Ok::<_, String>(test(&left.text(sensitive)?, &right.text(sensitive)?))
    };
    let numbers =
        |test: fn(&f64, &f64) -> bool| Ok::<_, String>(test(&left.number()?, &right.number()?));
    let times = |test: fn(&f64, &f64) -> bool| Ok::<_, String>(test(&left.date()?, &right.date()?));
    let contains = || {
        let wanted = right.text(sensitive)?;
        let mut items = left.list()?.iter();
        Ok::<_, String>(items.any(|item| {
            let plain = !item.is_object() && !item.is_array();
            plain && cased(ecma::string(item), sensitive) == wanted
        }))
    };
    let mut binary = true;
    let mut alone = |result| {
        binary = false;
        result
    };
    let result = match operator {
        "TEXT_EXACTLY_MATCHES" => texts(|a, b| a == b)?,
        "TEXT_DOES_NOT_EXACTLY_MATCH" => texts(|a, b| a != b)?,
        "TEXT_CONTAINS" => texts(|a, b| a.contains(b))?,
        "TEXT_DOES_NOT_CONTAIN" => texts(|a, b| !a.contains(b))?,
        "TEXT_STARTS_WITH" => texts(|a, b| a.starts_with(b))?,
        "TEXT_DOES_NOT_START_WITH" => texts(|a, b| !a.starts_with(b))?,
        "TEXT_ENDS_WITH" => texts(|a, b| a.ends_with(b))?,
        "TEXT_DOES_NOT_END_WITH" => texts(|a, b| !a.ends_with(b))?,
        "NUMBER_IS_EQUAL_TO" => numbers(f64::eq)?,
        "NUMBER_IS_GREATER_THAN" => numbers(f64::gt)?,
        "NUMBER_IS_LESS_THAN" => numbers(f64::lt)?,
        "DATE_IS_EQUAL" => times(f64::eq)?,
        "DATE_IS_BEFORE" => times(f64::lt)?,
        "DATE_IS_AFTER" => times(f64::gt)?,
        "LIST_CONTAINS" => contains()?,
        "LIST_DOES_NOT_CONTAIN" => !contains()?,
        "BOOLEAN_IS_TRUE" => alone(left.boolean()?),
        "BOOLEAN_IS_FALSE" => alone(!left.boolean()?),
        "LIST_IS_EMPTY" => alone(left.list()?.is_empty()),
        "LIST_IS_NOT_EMPTY" => alone(!left.list()?.is_empty()),
        "EXISTS" => alone(!left.blank()),
        "DOES_NOT_EXIST" => alone(left.blank()),
        _ => return Err(unknown()),
    };
    let mut outcome = json!({"operator":operator,"result":result});
    for side in [Some(left), binary.then_some(right)] {
        if let Some((side, value)) = side.and_then(|v| Some((v.side, v.value?))) {
            outcome[side] = value.clone();
        }
    }
    Ok((outcome, result))
}
pub(crate) fn branch(input: &Value) -> Result<Outcome, Failure> {
    let (outcome, result) = evaluate(input)
        .map_err(|error| Failure::new("BranchConfigError", format!("Branch: {error}")))?;
    Ok(Outcome::port(
        if result { "true" } else { "false" },
        outcome,
    ))
}
/// The first branch whose condition holds.
pub(crate) fn router(input: &Value) -> Result<Outcome, Failure> {
    for (i, branch) in input["branches"]
        .as_array()
        .into_iter()
        .flatten()
        .enumerate()
    {
        let index = i + 1;
        let name = match ecma::trim(branch["name"].as_str().unwrap_or_default()) {
            "" => Cow::Owned(format!("Branch {index}")),
            name => Cow::Borrowed(name),
        };
        // An entry that is no object has no operator.
        let branch = if branch.is_object() {
            branch
        } else {
            &json!({})
        };
        let (_, result) = evaluate(branch).map_err(|error| {
            Failure::new("Error", format!("Router: branch \"{name}\": {error}"))
        })?;
        if result {
            return Ok(Outcome::port(
                &format!("branch_{index}"),
                json!({"branch":name,"index":index}),
            ));
        }
    }
    let none = json!({"branch":null,"index":null});
    Ok(Outcome::port("otherwise", none))
}

pub(crate) fn assert(input: &Value) -> Result<Outcome, Failure> {
    let value = input.get("value");
    let text = match value {
        None | Some(Value::Null) => String::new(),
        Some(Value::String(text)) => text.clone(),
        Some(value) => ecma::json(value),
    };
    let text = ecma::trim(&text);
    let list = |name: &str| {
        let entries = match &input[name] {
            text @ Value::String(_) => std::slice::from_ref(text),
            Value::Array(entries) => entries,
            _ => &[],
        };
        let entries = entries
            .iter()
            .map(|entry| ecma::trim(&ecma::string(entry)).to_lowercase());
        entries
            .filter(|entry| !entry.is_empty())
            .collect::<Vec<_>>()
    };
    let (found, allowed) = (text.to_lowercase(), list("allowValues"));
    let reason = if text.is_empty() && input["allowEmpty"] != true {
        "value is empty".into()
    } else if list("rejectValues").contains(&found) {
        format!("value is a rejected value (\"{text}\")")
    } else if !allowed.is_empty() && !allowed.contains(&found) {
        let allowed = allowed.join(", ");
        format!("value \"{text}\" is not one of the allowed values ({allowed})")
    } else {
        return Ok(Outcome::next(
            value.map_or_else(|| json!({}), |value| json!({"value":value})),
        ));
    };
    let message = input["message"].as_str().filter(|text| !text.is_empty());
    let message = message.map_or_else(|| format!("Assert: {reason}"), str::to_owned);
    Err(Failure::new("Error", message))
}
/// Only a list has items.
pub(crate) fn loop_items(input: &Value) -> Result<Outcome, Failure> {
    let items = &input["items"];
    if items.is_array() {
        return Ok(Outcome::Loop);
    }
    let kind = match items {
        Value::Null => "",
        Value::Bool(_) => "boolean ",
        Value::Number(_) => "number ",
        Value::String(_) => "string ",
        _ => "object ",
    };
    let got = match items {
        Value::Null => "nothing".into(),
        items => {
            let units: Vec<_> = ecma::json(items).encode_utf16().take(60).collect();
            format!("{kind}{}", String::from_utf16_lossy(&units))
        }
    };
    let message = format!("Loop: items must be a list, got {got}");
    Err(Failure::new("LoopItemsError", message))
}
