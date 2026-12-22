//! Data-only workflow expressions. No JavaScript execution or host globals.
use anyhow::{Context, Result, bail, ensure};
use serde_json::Value;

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

fn read<'a>(scope: &'a Value, path: &str) -> Result<Option<&'a Value>> {
    let mut current = Some(scope);
    let mut rest = path;
    let mut depth = 0;
    while !rest.is_empty() {
        depth += 1;
        ensure!(depth <= 64, "expression path too deep");
        if let Some(tail) = rest.strip_prefix('[') {
            let inner = tail.trim_start();
            if inner.starts_with(['\'', '"']) {
                let (key, tail) = quoted(inner)?;
                current = current.and_then(|o| o.get(&key));
                rest = tail
                    .trim_start()
                    .strip_prefix(']')
                    .context("missing closing bracket")?;
            } else {
                let (index, tail) = inner.split_once(']').context("missing array index")?;
                let index: usize = index.trim().parse().context("invalid array index")?;
                current = current.and_then(|v| v.get(index));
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
            current = current.and_then(|o| o.get(key));
            rest = &rest[end..];
        }
    }
    ensure!(depth > 0, "empty expression path");
    Ok(current)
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
            let value = read(scope, optional.unwrap_or(v).trim())?.cloned();
            value.or_else(|| optional.map(|_| Value::Null))
        };
        if let Some(value) = val
            && (i + 1 == terms.len() || (!value.is_null() && value != ""))
        {
            return Ok(value);
        }
    }
    bail!("Unresolved reference {{{{{s}}}}}")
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
            v => out.push_str(&v.to_string()),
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
