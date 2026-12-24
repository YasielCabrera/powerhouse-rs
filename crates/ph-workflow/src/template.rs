//! Data-only workflow expressions. No JavaScript execution or host globals.
use crate::{
    Failure, Step,
    conditions::asks_existence,
    ecma,
    redact::{unavailable, withheld},
};
use anyhow::{Context, Result, bail, ensure};
use serde_json::{Map, Value};
use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet},
};

/// The value that a path names does not exist.
#[derive(Debug)]
struct Unresolved(String);
impl std::fmt::Display for Unresolved {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Unresolved reference {{{{{}}}}}", self.0)
    }
}
impl std::error::Error for Unresolved {}

fn alternatives(s: &str) -> Result<Vec<&str>> {
    let mut result = vec![];
    let mut quote = None;
    let mut escaped = false;
    let mut start = 0;
    let mut it = s.char_indices().peekable();
    while let Some((i, c)) = it.next() {
        if escaped {
            escaped = false;
            continue;
        }
        if c == '\\' {
            escaped = true;
            continue;
        }
        if quote.is_some() {
            if quote == Some(c) {
                quote = None
            }
            continue;
        }
        if matches!(c, '\'' | '"') {
            quote = Some(c);
            continue;
        }
        if c == '|' && it.next_if(|(_, c)| *c == '|').is_some() {
            result.push(s[start..i].trim());
            start = i + 2;
        }
    }
    ensure!(quote.is_none() && !escaped, "unterminated expression");
    result.push(s[start..].trim());
    ensure!(!result.contains(&""), "empty expression");
    Ok(result)
}

fn quoted(s: &str) -> Result<(String, &str)> {
    let mut escaped = false;
    let quote = s.chars().next().context("missing quote")?;
    let mut out = String::new();
    for (i, c) in s.char_indices().skip(1) {
        if escaped {
            out.push(match c {
                'n' => '\n',
                't' => '\t',
                'r' => '\r',
                v => v,
            });
            escaped = false;
        } else if c == '\\' {
            escaped = true
        } else if c == quote {
            return Ok((out, &s[i + 1..]));
        } else {
            out.push(c)
        }
    }
    bail!("unterminated quoted value")
}

enum Part {
    Key(String),
    Index(usize),
}
fn parts(path: &str) -> Result<Vec<Part>> {
    let mut found = vec![];
    let mut rest = path;
    let mut depth = 0;
    while !rest.is_empty() {
        depth += 1;
        ensure!(depth <= 64, "expression path too deep");
        if let Some(tail) = rest.strip_prefix('[') {
            let inner = tail.trim_start();
            if inner.starts_with(['\'', '"']) {
                let (key, tail) = quoted(inner)?;
                found.push(Part::Key(key));
                rest = tail
                    .trim_start()
                    .strip_prefix(']')
                    .context("missing closing bracket")?;
            } else {
                let (index, tail) = inner.split_once(']').context("missing array index")?;
                let index: usize = index.trim().parse().context("invalid array index")?;
                found.push(Part::Index(index));
                rest = tail;
            }
        } else {
            if depth > 1 {
                rest = rest.strip_prefix('.').context("invalid expression path")?;
            }
            let end = rest.find(['.', '[']).unwrap_or(rest.len());
            let key = &rest[..end];
            ensure!(
                !key.is_empty()
                    && key
                        .chars()
                        .all(|c| c.is_alphanumeric() || matches!(c, '_' | '-' | '$')),
                "invalid path component"
            );
            found.push(Part::Key(key.to_owned()));
            rest = &rest[end..];
        }
    }
    ensure!(depth > 0, "empty expression path");
    Ok(found)
}
/// What an object or a list of JavaScript has under this name. A list also has
/// its `length`, and a text has nothing.
fn member<'a>(value: &'a Value, part: &Part) -> Option<Cow<'a, Value>> {
    let found = match (value, part) {
        (Value::Array(items), Part::Key(key)) if key == "length" => {
            return Some(Cow::Owned(items.len().into()));
        }
        (Value::Array(items), Part::Key(key)) => {
            let index: usize = key.parse().ok()?;
            items.get(index).filter(|_| index.to_string() == *key)
        }
        (Value::Object(fields), Part::Index(index)) => fields.get(&index.to_string()),
        (value, Part::Key(key)) => value.get(key),
        (value, Part::Index(index)) => value.get(index),
    };
    found.map(Cow::Borrowed)
}
fn read<'a>(scope: &'a Value, path: &str) -> Result<Option<Cow<'a, Value>>> {
    let mut current = Some(Cow::Borrowed(scope));
    for part in parts(path)? {
        if let Some(why) = current.as_deref().and_then(withheld) {
            bail!("{why}");
        }
        current = match current {
            Some(Cow::Borrowed(value)) => member(value, &part),
            // Only a length, and a number has no parts.
            _ => None,
        };
    }
    if let Some(why) = current.as_deref().and_then(unavailable) {
        bail!("{why}");
    }
    Ok(current)
}
/// The terms between `||`. A text in quotes reads nothing.
fn paths(s: &str) -> Result<Vec<Vec<Part>>> {
    let terms = alternatives(s)?.into_iter();
    terms
        .filter(|term| !term.starts_with(['\'', '"']))
        .map(|term| parts(term.strip_suffix('?').unwrap_or(term).trim()))
        .collect()
}
/// What the expressions of a block read from the blocks before it.
#[derive(Default)]
pub(crate) struct References {
    pub trigger: bool,
    /// `{{steps}}` reads every step before this one.
    pub every_step: bool,
    /// For each key of a step the fields, or `*` for the whole step.
    pub steps: BTreeMap<String, BTreeSet<String>>,
}
impl References {
    /// An expression with a mistake reads nothing here. The step fails with it.
    pub fn of(config: &Value) -> Self {
        let mut found = Self::default();
        found.collect(config);
        found
    }
    fn collect(&mut self, value: &Value) {
        match value {
            Value::Array(items) => items.iter().for_each(|item| self.collect(item)),
            Value::Object(map) => map.values().for_each(|item| self.collect(item)),
            Value::String(text) => self.scan(text),
            _ => {}
        }
    }
    fn scan(&mut self, text: &str) {
        let mut rest = text;
        while let Some((before, tail)) = rest.split_once("{{") {
            if before.ends_with('\\') {
                rest = tail;
                continue;
            }
            let Some((code, after)) = tail.split_once("}}") else {
                return;
            };
            for path in paths(code).unwrap_or_default() {
                let mut path = path.into_iter().map(|part| match part {
                    Part::Key(key) => key,
                    Part::Index(index) => index.to_string(),
                });
                match path.next().as_deref() {
                    Some("trigger") => self.trigger = true,
                    Some("steps") => match path.next() {
                        Some(key) => {
                            let field = path.next().unwrap_or_else(|| "*".into());
                            self.steps.entry(key).or_default().insert(field);
                        }
                        None => self.every_step = true,
                    },
                    _ => {}
                }
            }
            rest = after;
        }
    }
}
fn eval(scope: &Value, s: &str) -> Result<Value> {
    let terms = alternatives(s)?;
    for (i, v) in terms.iter().enumerate() {
        let val = if v.starts_with(['\'', '"']) {
            let (literal, rest) = quoted(v)?;
            ensure!(rest.trim().is_empty(), "unexpected text after literal");
            Some(Value::String(literal))
        } else {
            let optional = v.strip_suffix('?');
            let value = read(scope, optional.unwrap_or(v).trim())?.map(Cow::into_owned);
            value.or_else(|| optional.map(|_| Value::Null))
        };
        if let Some(value) = val
            && (i + 1 == terms.len() || (!value.is_null() && value != ""))
        {
            return Ok(value);
        }
    }
    // Only the last one has to exist.
    bail!(Unresolved(terms.last().copied().unwrap_or(s).to_owned()))
}
fn template(scope: &Value, s: &str) -> Result<Value> {
    let mut out = String::new();
    let mut rest = s;
    while let Some((before, tail)) = rest.split_once("{{") {
        if let Some(prefix) = before.strip_suffix('\\') {
            out.push_str(prefix);
            out.push_str("{{");
            rest = tail;
            continue;
        }
        let (code, after) = tail.split_once("}}").context("unterminated template")?;
        let value = eval(scope, code)?;
        if out.is_empty() && before.trim().is_empty() && after.trim().is_empty() {
            return Ok(value);
        }
        out.push_str(before);
        match value {
            Value::String(v) => out.push_str(&v),
            Value::Null => {}
            v => out.push_str(&ecma::exact_json(&v)),
        }
        rest = after;
        ensure!(out.len() <= 1024 * 1024, "template output too large");
    }
    out.push_str(rest);
    Ok(Value::String(out))
}
pub fn resolve(scope: &Value, config: &Value) -> Result<Value> {
    fn walk(scope: &Value, v: &Value, depth: usize, budget: &mut usize) -> Result<Value> {
        ensure!(depth < 60, "input too deep");
        Ok(match v {
            Value::Object(map) => Value::Object(
                map.iter()
                    .map(|(k, v)| Ok((k.clone(), walk(scope, v, depth + 1, budget)?)))
                    .collect::<Result<_>>()?,
            ),
            Value::Array(items) => Value::Array(
                items
                    .iter()
                    .map(|v| walk(scope, v, depth + 1, budget))
                    .collect::<Result<_>>()?,
            ),
            _ => {
                let val = if let Some(s) = v.as_str() {
                    template(scope, s)?
                } else {
                    v.clone()
                };
                *budget = budget
                    .checked_sub(serde_json::to_vec(&val)?.len())
                    .context("resolved input exceeds 1 MiB")?;
                val
            }
        })
    }
    walk(scope, config, 0, &mut 1_048_576)
}
/// The configuration of a step with the values of its expressions. In a
/// condition that asks whether a value exists, that value can be missing.
pub(crate) fn step_input(scope: &Value, step: &Step) -> std::result::Result<Value, Failure> {
    let input = match &step.config {
        Value::Object(config) if step.is_core("branch") => resolve_condition(scope, config),
        Value::Object(config)
            if step.is_core("router") && config.get("branches").is_some_and(Value::is_array) =>
        {
            resolve_router(scope, config)
        }
        config => resolve(scope, config),
    };
    input.map_err(|error| {
        let missing = error.is::<Unresolved>();
        let name = if missing {
            "UnresolvedReferenceError"
        } else {
            "ExpressionError"
        };
        Failure::new(name, error.to_string())
    })
}
fn resolve_router(scope: &Value, config: &Map<String, Value>) -> Result<Value> {
    let mut rest = config.clone();
    let branches = rest.remove("branches").unwrap_or_default();
    let mut input = resolve(scope, &Value::Object(rest))?;
    let branches = branches.as_array().into_iter().flatten();
    input["branches"] = branches
        .map(|branch| match branch {
            Value::Object(branch) => resolve_condition(scope, branch),
            branch => resolve(scope, branch),
        })
        .collect::<Result<_>>()?;
    Ok(input)
}
fn resolve_condition(scope: &Value, config: &Map<String, Value>) -> Result<Value> {
    let mut rest = config.clone();
    let operator = resolve(scope, config.get("operator").unwrap_or(&Value::Null))?;
    let left = rest.remove("left").filter(|_| asks_existence(&operator));
    let Some(left) = left else {
        return resolve(scope, &Value::Object(config.clone()));
    };
    let mut input = resolve(scope, &Value::Object(rest))?;
    match resolve(scope, &left) {
        Ok(value) => input["left"] = value,
        Err(error) if error.is::<Unresolved>() => {}
        Err(error) => return Err(error),
    }
    Ok(input)
}
pub fn condition(scope: &Value, s: &str) -> Result<bool> {
    let v = template(scope, s)?;
    Ok(!v.is_null()
        && v != false
        && v.as_f64() != Some(0.)
        && !matches!(v.as_str(), Some("" | "false" | "0")))
}
#[test]
fn template_rules() -> Result<()> {
    use serde_json::json;
    let s = json!({"trigger":{"payload":{"items":[{"a.b":4}]}},"variables":{"n":null,"empty":"","flag":false}});
    let refs = json!([
        r#" {{trigger.payload.items[0]["a.b"]}} "#,
        r"hello \{{name}}",
        "{{variables.flag || 'ok'}}",
        "{{missing?}}",
        "{{x || variables.empty || 'a||b'}}",
        "raw {{variables.n}}"
    ]);
    assert_eq!(
        resolve(&s, &refs)?,
        json!([4, "hello {{name}}", false, null, "a||b", "raw "])
    );
    assert!(resolve(&s, &json!("{{x}}")).is_err());
    assert!(!condition(&s, "{{variables.flag}}")?);
    Ok(())
}
#[test]
fn a_text_and_a_path_read_values_as_in_javascript() -> Result<()> {
    use serde_json::json;
    let scope = json!({"n":5.0,"id":1_234_567_890_123_456_789_u64,"big":1e21,"half":0.5,"list":[7,{"n":2.0}],
        "map":{"0":"zero","length":"own"},"text":"four"});
    let cases = [
        ("n: {{n}}", json!("n: 5")),
        ("{{big}} {{half}}", json!("1e+21 0.5")),
        ("id {{id}}", json!("id 1234567890123456789")),
        ("{{list}}!", json!(r#"[7,{"n":2}]!"#)),
        ("{{list.length}}", json!(2)),
        ("{{list['length']}} items", json!("2 items")),
        ("{{list.0}} {{list.1.n}}", json!("7 2")),
        ("{{map[0]}} {{map.length}}", json!("zero own")),
    ];
    for (text, value) in cases {
        assert_eq!(resolve(&scope, &json!(text))?, value, "{text}");
    }
    // Alone, the expression is the value itself.
    assert_eq!(resolve(&scope, &json!("{{list}}"))?, scope["list"]);
    for text in [
        "{{list.00}}",
        "{{list.2}}",
        "{{list.length.x}}",
        "{{text.length}}",
        "{{text[0]}}",
    ] {
        let error = resolve(&scope, &json!(text)).unwrap_err();
        assert!(error.is::<Unresolved>(), "{text}: {error}");
    }
    Ok(())
}
#[test]
fn the_references_of_a_step() {
    use serde_json::json;
    let config = json!({"a":"{{trigger.payload.id}} and \\{{steps.no}}",
        "b":["{{steps.one.output.x || steps['two words'].error?}}"],"c":"{{steps.three}}",
        "d":"{{steps.broken","e":"{{'steps.text'}} {{variables.steps}}"});
    let found = References::of(&config);
    assert!(found.trigger && !found.every_step);
    assert_eq!(
        json!(found.steps),
        json!({"one":["output"],"three":["*"],"two words":["error"]})
    );
    assert!(References::of(&json!("{{ steps }}")).every_step);
}
