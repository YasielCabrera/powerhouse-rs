//! Typed host export expressions. All lookups use explicit inputs. Importing
//! an export cannot copy arbitrary environment variables into a public app.
use crate::Verb;
use anyhow::{Context, Result, bail, ensure};
use serde_json::{Map, Value, json};
use std::{
    collections::{BTreeMap, BTreeSet, btree_map::Entry},
    sync::{Arc, Mutex, PoisonError},
};

#[derive(Default)]
pub struct Sources {
    /// What to do with the host.
    pub verb: Verb,
    pub project_root: String,
    pub user_data: String,
    /// Values that the operator lists. They win over the environment.
    pub env: BTreeMap<String, String>,
    /// The environment. Without it only the listed values are available.
    pub shell: Option<fn(&str) -> Option<String>>,
    /// The values that the tokens of this host used.
    pub hidden: Hidden,
    /// The outputs that the operator lists, by the folder of the host. They
    /// also answer a token with a member.
    pub outputs: BTreeMap<String, Value>,
    /// The outputs of the other members, by the folder and the member key.
    pub members: BTreeMap<(String, String), Value>,
    /// Finds the outputs of a running host that is in neither, by its folder
    /// and the member key of the token.
    pub running: Option<Running>,
}
pub type Running = Box<dyn Fn(&str, Option<&str>) -> Result<Value>>;

/// Values of variables, to keep them out of messages. A value can be a secret,
/// so an output shows the name of its variable instead.
#[derive(Clone, Default)]
pub struct Hidden(Arc<Mutex<BTreeMap<String, String>>>);
impl Hidden {
    /// Shorter values, such as `1`, also occur by accident inside other text.
    const SHORT: usize = 4;

    fn add(&self, value: &str, shown: String) {
        let mut all = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if value.is_empty() {
            return;
        }
        // The slug of a drive has this form in an address.
        let mut link = url::Url::parse("http://localhost/").expect("a constant address");
        if let Ok(mut path) = link.path_segments_mut() {
            path.pop_if_empty().push(value);
        }
        all.insert(
            link.path().trim_start_matches('/').to_owned(),
            shown.clone(),
        );
        all.insert(value.to_owned(), shown);
    }
    /// The variables behind the values.
    pub(crate) fn names(&self) -> BTreeSet<String> {
        let all = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let names = all.values().filter_map(|shown| {
            let name = shown.strip_prefix("${")?.strip_suffix('}')?;
            (!name.contains(['$', '{', '}'])).then(|| name.to_owned())
        });
        names.collect()
    }
    pub fn text(&self, text: &str) -> String {
        let all = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(shown) = all.get(text) {
            return shown.clone();
        }
        let mut values: Vec<_> = all.iter().filter(|(v, _)| v.len() >= Self::SHORT).collect();
        // A value can be a part of another one.
        values.sort_by_key(|(value, _)| std::cmp::Reverse(value.len()));
        values.iter().fold(text.to_owned(), |text, (value, shown)| {
            text.replace(*value, shown)
        })
    }
    pub fn json(&self, value: &Value) -> Value {
        match value {
            Value::String(text) => self.text(text).into(),
            Value::Array(items) => items.iter().map(|item| self.json(item)).collect(),
            Value::Object(object) => object
                .iter()
                .map(|(key, value)| (self.text(key), self.json(value)))
                .collect(),
            _ => value.clone(),
        }
    }
    pub fn error(&self, error: anyhow::Error) -> anyhow::Error {
        let text = format!("{error:#}");
        let shown = self.text(&text);
        if shown == text {
            error
        } else {
            anyhow::anyhow!(shown)
        }
    }
}

struct Frame {
    name: Option<String>,
    key: Value,
    value: Value,
}

fn path<'a>(mut value: &'a Value, at: &Value) -> Result<&'a Value> {
    let mut place = String::new();
    for part in at.as_array().context("expected a path array")? {
        let (next, name) = if let Some(name) = part.as_str() {
            (value.get(name), name.to_owned())
        } else if let Some(index) = part.as_u64() {
            (value.get(usize::try_from(index)?), index.to_string())
        } else {
            bail!("invalid output path")
        };
        if !place.is_empty() {
            place.push('.');
        }
        place.push_str(&name);
        value = next.with_context(|| {
            let has = match value {
                Value::Object(fields) => fields.keys().cloned().collect::<Vec<_>>().join(", "),
                Value::Array(items) => format!("{} items", items.len()),
                _ => "no fields".into(),
            };
            format!("there is no field {place}. At this level is: {has}")
        })?;
    }
    Ok(value)
}

/// The only optional output is the MCP endpoint of a Switchboard. Without the
/// plugin, a property that reads it is left out, as in TypeScript.
fn left_out(outputs: &Value, at: &Value) -> bool {
    let endpoints = &outputs["endpoints"];
    *at == json!(["endpoints", "mcp"])
        && endpoints["graphql"].is_string()
        && endpoints.get("mcp").is_none()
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
            found: BTreeMap::new(),
            remaining: 100_000,
        };
        resolver.render(input, 0)?.context("empty host expression")
    }

    fn variable(&self, name: &str) -> Option<String> {
        let listed = self.env.get(name).cloned();
        let value = listed.or_else(|| self.shell?(name))?;
        self.hidden.add(&value, format!("${{{name}}}"));
        Some(value)
    }

    /// A copy of a host without tokens, and with the plain values of its
    /// escapes. This is the last step before the settings are read.
    pub(crate) fn host(&self, host: &crate::Host) -> Result<crate::Host> {
        Ok(serde_json::from_value(plain(self.resolve(&json!(host))?))?)
    }
}

/// `{ $$: x }` protects x from the resolver. Inside x nothing changes.
fn plain(value: Value) -> Value {
    match value {
        Value::Array(items) => items.into_iter().map(plain).collect(),
        Value::Object(mut object) => match object.len() {
            1 if object.contains_key("$$") => object.remove("$$").unwrap_or_default(),
            _ => object.into_iter().map(|(k, v)| (k, plain(v))).collect(),
        },
        _ => value,
    }
}

struct Resolver<'a> {
    sources: &'a Sources,
    stack: Vec<Frame>,
    /// All tokens of one host read the same answer of a running host.
    found: BTreeMap<(String, Option<String>), Value>,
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
    /// What the host in this folder tells to others.
    fn outputs(&mut self, host: &str, member: Option<&str>) -> Result<&Value> {
        let sources = self.sources;
        let mut members = sources
            .members
            .iter()
            .filter(|((folder, key), _)| folder == host && member.is_none_or(|m| key == m));
        if let Some((_, outputs)) = members.next() {
            ensure!(
                members.next().is_none(),
                "ambiguous output from {host}, select a member"
            );
            return Ok(outputs);
        }
        if let Some(outputs) = sources.outputs.get(host) {
            return Ok(outputs);
        }
        let running = sources.running.as_ref().with_context(|| {
            format!(
                "the outputs of the host {host:?} are not known here. Add them to the JSON file of --outputs"
            )
        })?;
        Ok(
            match self
                .found
                .entry((host.to_owned(), member.map(String::from)))
            {
                Entry::Occupied(found) => found.into_mut(),
                Entry::Vacant(place) => place.insert(running(host, member)?),
            },
        )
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
                    values.push(
                        self.render(item, next)?.context(
                            "an optional value that is absent cannot be an item of a list",
                        )?,
                    );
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
                            "projectRoot" => Some(sources.project_root.clone()),
                            "userData" => Some(sources.user_data.clone()),
                            _ => sources.variable(name),
                        };
                        if optional && v.is_none() {
                            return Ok(None);
                        }
                        json!(v.with_context(|| {
                            let shell = if sources.shell.is_some() {
                                "Set it in the environment, or add"
                            } else {
                                "Add"
                            };
                            format!("missing declared host variable {name}. {shell} it to the JSON file of --variables")
                        })?)
                    }
                    "$output" => {
                        let host = field(value, "host")?;
                        let member = value
                            .get("member")
                            .map(|_| field(value, "member"))
                            .transpose()?;
                        let outputs = self.outputs(host, member)?;
                        let at = &value["path"];
                        if left_out(outputs, at) {
                            return Ok(None);
                        }
                        let found = path(outputs, at).with_context(|| {
                            let early = outputs["origin"] == "${origin}" && at[0] == "drives";
                            let hint = if early {
                                ". A drive with a remote has no outputs. The drive of a package plugin is not known before the start, so declare it in reactor.drives of that host"
                            } else {
                                ""
                            };
                            format!("reading the outputs of the host {host:?}{hint}")
                        });
                        found?.clone()
                    }
                    "$concat" => {
                        let mut text = String::new();
                        let mut shown = String::new();
                        for item in value.as_array().context("expected $concat list")? {
                            match self
                                .render(item, next)?
                                .context("absent $concat component")?
                            {
                                Value::String(s) => {
                                    text.push_str(&s);
                                    shown.push_str(&sources.hidden.text(&s));
                                }
                                Value::Number(n) => {
                                    text.push_str(&n.to_string());
                                    shown.push_str(&n.to_string());
                                }
                                _ => bail!("$concat components must be strings or numbers"),
                            }
                            ensure!(text.len() <= 1_048_576, "host expression too long");
                        }
                        if shown != text {
                            sources.hidden.add(&text, shown);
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
                            None => return Ok(None),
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
                            let item = item.context(
                                "an optional value that is absent cannot be the whole $map template",
                            )?;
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
