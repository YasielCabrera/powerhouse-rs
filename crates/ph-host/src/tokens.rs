//! Typed host export expressions. All lookups use explicit inputs. Importing
//! an export cannot copy arbitrary environment variables into a public app.
use anyhow::{Context, Result, bail, ensure};
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;

#[derive(Default)]
pub struct Sources {
    pub project_root: String,
    pub user_data: String,
    /// Only values explicitly supplied by the embedding host are available.
    pub env: BTreeMap<String, String>,
    /// Producer folder and member key → actual output document.
    pub outputs: BTreeMap<(String, String), Value>,
}

struct Frame {
    name: Option<String>,
    key: Value,
    value: Value,
}

fn path<'a>(mut value: &'a Value, at: &Value) -> Result<&'a Value> {
    for part in at.as_array().context("expected a path array")? {
        value = if let Some(name) = part.as_str() {
            value.get(name)
        } else if let Some(index) = part.as_u64() {
            value.get(usize::try_from(index)?)
        } else {
            bail!("invalid output path")
        }
        .with_context(|| format!("missing output field {part}"))?;
    }
    Ok(value)
}

fn field<'a>(object: &'a Value, name: &str) -> Result<&'a str> {
    object[name]
        .as_str()
        .filter(|s| !s.is_empty())
        .with_context(|| format!("missing {name}"))
}

impl Sources {
    pub fn resolve(&self, input: &Value) -> Result<Value> {
        let mut resolver = Resolver {
            sources: self,
            stack: vec![],
            remaining: 100_000,
        };
        resolver.render(input, 0)?.context("empty host expression")
    }

    /// A copy of a host without tokens.
    pub(crate) fn host(&self, host: &crate::Host) -> Result<crate::Host> {
        Ok(serde_json::from_value(self.resolve(&json!(host))?)?)
    }
}

struct Resolver<'a> {
    sources: &'a Sources,
    stack: Vec<Frame>,
    remaining: usize,
}

impl Resolver<'_> {
    fn frame(&self, name: Option<&str>) -> Result<&Frame> {
        self.stack
            .iter()
            .rev()
            .find(|frame| name.is_none() || frame.name.as_deref() == name)
            .context("unbound map element")
    }
    fn render(&mut self, input: &Value, depth: u32) -> Result<Option<Value>> {
        ensure!(
            depth < 80 && self.remaining > 0,
            "host expression exceeds limits"
        );
        self.remaining -= 1;
        let next = depth + 1;
        let sources = self.sources;
        Ok(Some(match input {
            Value::String(text) => Value::String(
                text.replace("${projectRoot}", &sources.project_root)
                    .replace("${userData}", &sources.user_data),
            ),
            Value::Array(items) => {
                let mut values = Vec::new();
                for item in items {
                    if let Some(value) = self.render(item, next)? {
                        values.push(value);
                    }
                }
                Value::Array(values)
            }
            Value::Object(obj) => {
                let (kind, value) = if obj.len() == 1 {
                    let (k, v) = obj.iter().next().unwrap();
                    (k.as_str(), v)
                } else {
                    ("", input)
                };
                match kind {
                    // Keep the escape through the validation walk. Otherwise
                    // the literal would be indistinguishable from a token.
                    "$$" => input.clone(),
                    "$env" => {
                        let (name, optional) = if let Some(name) = value.as_str() {
                            (name, false)
                        } else {
                            ensure!(value["optional"] == true, "invalid $env");
                            (field(value, "name")?, true)
                        };
                        let v = match name {
                            "projectRoot" => Some(&sources.project_root),
                            "userData" => Some(&sources.user_data),
                            _ => sources.env.get(name),
                        };
                        if optional && v.is_none() {
                            return Ok(None);
                        }
                        json!(v.with_context(|| format!("missing declared host variable {name}"))?)
                    }
                    "$output" => {
                        let host = field(value, "host")?;
                        let member = value
                            .get("member")
                            .map(|_| field(value, "member"))
                            .transpose()?;
                        let mut candidates = sources
                            .outputs
                            .iter()
                            .filter(|((h, k), _)| h == host && member.is_none_or(|m| k == m));
                        let (_, outputs) = candidates
                            .next()
                            .with_context(|| format!("host output for {host} is unavailable"))?;
                        ensure!(
                            candidates.next().is_none(),
                            "ambiguous output from {host}, select a member"
                        );
                        path(outputs, &value["path"])?.clone()
                    }
                    "$concat" => {
                        let mut text = String::new();
                        for item in value.as_array().context("expected $concat list")? {
                            match self
                                .render(item, next)?
                                .context("absent $concat component")?
                            {
                                Value::String(s) => text.push_str(&s),
                                Value::Number(n) => text.push_str(&n.to_string()),
                                _ => bail!("$concat components must be strings or numbers"),
                            }
                            ensure!(text.len() <= 1_048_576, "host expression too long");
                        }
                        Value::String(text)
                    }
                    "$key" => {
                        let name = if value == true {
                            None
                        } else {
                            Some(value.as_str().context("invalid $key")?)
                        };
                        self.frame(name)?.key.clone()
                    }
                    "$item" => {
                        let (name, at) = if value.is_array() {
                            (None, value)
                        } else {
                            (Some(field(value, "as")?), &value["path"])
                        };
                        path(&self.frame(name)?.value, at)?.clone()
                    }
                    "$map" => {
                        ensure!(
                            value.get("into").is_none() || value["into"] == "record",
                            "invalid $map destination"
                        );
                        let record = value["into"] == "record";
                        let name = value
                            .get("as")
                            .map(|_| field(value, "as").map(str::to_owned))
                            .transpose()?;
                        let template = value.get("to").context("missing $map template")?;
                        let items: Vec<(Value, Value)> = match self.render(&value["over"], next)? {
                            Some(Value::Array(a)) => a
                                .into_iter()
                                .enumerate()
                                .map(|(i, v)| (json!(i), v))
                                .collect(),
                            Some(Value::Object(o)) => {
                                let mut items: Vec<_> = o.into_iter().collect();
                                items.sort_by(|(a, _), (b, _)| {
                                    a.encode_utf16().cmp(b.encode_utf16())
                                });
                                items.into_iter().map(|(key, v)| (json!(key), v)).collect()
                            }
                            _ => bail!("expected a record or array for $map"),
                        };
                        ensure!(items.len() <= self.remaining, "host map exceeds limits");
                        let mut list = Vec::new();
                        let mut map = Map::new();
                        for (key, value) in items {
                            self.stack.push(Frame {
                                name: name.clone(),
                                key: key.clone(),
                                value,
                            });
                            let item = self.render(template, next)?;
                            self.stack.pop();
                            if let Some(item) = item {
                                if record {
                                    map.insert(
                                        key.as_str()
                                            .context("record maps need record keys")?
                                            .to_owned(),
                                        item,
                                    );
                                } else {
                                    list.push(item);
                                }
                            }
                        }
                        if record {
                            Value::Object(map)
                        } else {
                            Value::Array(list)
                        }
                    }
                    _ => {
                        let mut map = Map::new();
                        for (key, child) in obj {
                            if let Some(value) = self
                                .render(child, next)
                                .with_context(|| format!("resolving {key}"))?
                            {
                                map.insert(key.clone(), value);
                            }
                        }
                        Value::Object(map)
                    }
                }
            }
            _ => input.clone(),
        }))
    }
}
