//! Render the code-first model projection. Keep the state input loose, except
//! when an operation already declares an input of the same name.
use super::{fields, text};
use anyhow::{Context, Result, bail, ensure};
use heck::ToLowerCamelCase;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

const CATALOG: &str = "Unknown DateTime Address AttachmentRef Amount_Tokens EthereumAddress EmailAddress Amount_Percentage Date URL Amount_Money OLabel Currency PHID OID Amount_Fiat Amount_Currency Amount_Crypto Amount Upload JSONObject";

/// The only field of an input type that declares none.
pub(super) const PLACEHOLDER: &str = "_empty";

/// What a generated mutation submits.
pub(super) struct Operation {
    pub scope: String,
    pub action: String,
    pub input: Value,
    pub is_async: bool,
}

#[derive(Default)]
pub(super) struct Projection {
    pub scalars: BTreeSet<String>,
    pub declarations: String,
    pub mutations: String,
    pub operations: BTreeMap<String, Operation>,
    pub abstracts: BTreeMap<String, Vec<Member>>,
}

pub(crate) struct Member {
    pub name: String,
    pub qualified: String,
    pub unique: BTreeSet<String>,
}

fn comment(v: &Value) -> String {
    v["description"]
        .as_str()
        .map(|s| format!("{} ", Value::from(s)))
        .unwrap_or_default()
}

fn deprecated(v: &Value) -> String {
    v["deprecated"]
        .as_str()
        .map(|s| format!(" @deprecated(reason: {})", Value::from(s)))
        .unwrap_or_default()
}

struct Types<'a> {
    prefix: &'a str,
    named: BTreeMap<&'a str, &'a Value>,
    scalars: BTreeSet<String>,
}

impl Types<'_> {
    fn item(&mut self, t: &Value, input: bool, partial: bool) -> Result<String> {
        let mut ty = match t["kind"].as_str() {
            Some("list") => format!("[{}]", self.item(&t["item"], input, partial)?),
            Some("named") => {
                let name = text(t, "name")?;
                let declared = self
                    .named
                    .get(name)
                    .with_context(|| format!("missing model type {name}"))?;
                match (input, declared["kind"].as_str()) {
                    (true, Some("object")) => format!("{}_{name}Input", self.prefix),
                    (true, Some("interface" | "union")) => "JSONObject".into(),
                    _ => format!("{}_{name}", self.prefix),
                }
            }
            Some("scalar") => {
                let name = text(t, "name")?;
                if !matches!(name, "Boolean" | "String" | "ID" | "Float" | "Int") {
                    self.scalars.insert(name.into());
                }
                name.to_owned()
            }
            _ => bail!("unsupported GraphQL field type"),
        };
        if !partial && t["required"] == true {
            ty.push('!')
        }
        Ok(ty)
    }

    fn literal(&self, v: &Value, kind: &Value) -> Result<String> {
        if let Some(items) = v.as_array() {
            let entries = items
                .iter()
                .map(|entry| self.literal(entry, &kind["item"]))
                .collect::<Result<Vec<_>>>()?;
            return Ok(format!("[{}]", entries.join(", ")));
        }
        let definition = kind["name"]
            .as_str()
            .and_then(|name| self.named.get(name))
            .copied()
            .unwrap_or(&Value::Null);
        if definition["kind"] == "enum" && !v.is_null() {
            return Ok(text(v, "")?.into());
        }
        if let Some(obj) = v.as_object() {
            // A JSON object here has no order. Authors write the declared one.
            let position =
                |key: &str| fields(&definition["fields"]).position(|field| field["name"] == key);
            let mut entries: Vec<_> = obj.iter().collect();
            entries.sort_by_key(|(key, _)| position(key).unwrap_or(usize::MAX));
            let entries = entries
                .into_iter()
                .map(|(key, value)| {
                    let name = super::identifier(key)?;
                    let ty = fields(&definition["fields"])
                        .find(|field| field["name"] == key.as_str())
                        .map(|field| &field["type"])
                        .unwrap_or(&Value::Null);
                    Ok(format!("{name}: {}", self.literal(value, ty)?))
                })
                .collect::<Result<Vec<_>>>()?;
            return Ok(format!("{{{}}}", entries.join(", ")));
        }
        Ok(v.to_string())
    }

    fn fields(&mut self, item: &Value, input: bool, partial: bool) -> Result<String> {
        let mut result = String::new();
        for field in fields(&item["fields"]) {
            let name = text(field, "name")?;
            let ty = self.item(&field["type"], input, partial)?;
            let value = match field.get("defaultValue") {
                Some(v) if input && !partial => format!(" = {}", self.literal(v, &field["type"])?),
                _ => String::new(),
            };
            let (doc, directive) = if partial {
                (String::new(), String::new())
            } else {
                (comment(field), deprecated(field))
            };
            result.push_str(&format!(" {doc}{name}: {ty}{value}{directive}\n"));
        }
        if input && result.is_empty() {
            result = format!(" {PLACEHOLDER}: Boolean\n");
        }
        Ok(result)
    }

    fn members(&self, names: &[&str]) -> Result<Vec<Member>> {
        let mut counts = BTreeMap::new();
        let mut members = vec![];
        for &name in names {
            let ty = self
                .named
                .get(name)
                .with_context(|| format!("missing union member {name}"))?;
            ensure!(ty["kind"] == "object", "invalid abstract member {name}");
            let mut unique = BTreeSet::new();
            for f in fields(&ty["fields"]) {
                let field = text(f, "name")?;
                *counts.entry(field).or_insert(0) += 1;
                unique.insert(field.to_owned());
            }
            members.push(Member {
                name: name.to_owned(),
                qualified: format!("{}_{name}", self.prefix),
                unique,
            });
        }
        for member in &mut members {
            member.unique.retain(|key| counts[key.as_str()] == 1);
        }
        Ok(members)
    }
}

pub(super) fn project(prefix: &str, spec: &Value) -> Result<Projection> {
    project_for(prefix, spec, true)
}

pub(super) fn state_declarations(prefix: &str, spec: &Value) -> Result<Projection> {
    project_for(prefix, spec, false)
}

pub(super) fn scalar_catalog() -> BTreeSet<String> {
    CATALOG.split_whitespace().map(str::to_owned).collect()
}

fn project_for(prefix: &str, spec: &Value, actions: bool) -> Result<Projection> {
    let mut types = Types {
        prefix,
        named: fields(&spec["types"])
            .map(|v| Ok((text(v, "name")?, v)))
            .collect::<Result<_>>()?,
        scalars: scalar_catalog(),
    };
    let mut p = Projection::default();
    let mut inputs = BTreeMap::new();
    let mut partials = BTreeMap::new();
    for item in fields(&spec["types"]) {
        let name = text(item, "name")?;
        let ty = format!("{prefix}_{name}");
        let doc = comment(item);
        match item["kind"].as_str() {
            Some("enum") => {
                let values = fields(&item["values"])
                    .map(|v| {
                        Ok(format!(
                            "{}{}{}",
                            comment(v),
                            text(v, "name")?,
                            deprecated(v)
                        ))
                    })
                    .collect::<Result<Vec<_>>>()?
                    .join("\n");
                p.declarations
                    .push_str(&format!("{doc}enum {ty} {{ {values} }}\n"));
            }
            Some("object") => {
                let state = types.fields(item, false, false)?;
                let interfaces = fields(&item["implements"])
                    .map(|v| Ok(format!("{prefix}_{}", text(v, "")?)))
                    .collect::<Result<Vec<_>>>()?;
                let implements = if interfaces.is_empty() {
                    String::new()
                } else {
                    format!(" implements {}", interfaces.join(" & "))
                };
                p.declarations
                    .push_str(&format!("{doc}type {ty}{implements} {{ {state} }}\n"));
                if actions {
                    partials.insert(
                        format!("{name}Input"),
                        (String::new(), types.fields(item, true, true)?),
                    );
                }
            }
            Some("interface") => {
                let state = types.fields(item, false, false)?;
                let names = fields(&spec["types"])
                    .filter(|v| {
                        v["kind"] == "object" && fields(&v["implements"]).any(|i| i == name)
                    })
                    .map(|v| text(v, "name"))
                    .collect::<Result<Vec<_>>>()?;
                p.declarations
                    .push_str(&format!("{doc}interface {ty} {{ {state} }}\n"));
                p.abstracts.insert(ty, types.members(&names)?);
            }
            Some("union") => {
                let names = fields(&item["members"])
                    .map(|v| text(v, ""))
                    .collect::<Result<Vec<_>>>()?;
                ensure!(!names.is_empty(), "empty union {name}");
                let members = types.members(&names)?;
                let options = members
                    .iter()
                    .map(|m| m.qualified.as_str())
                    .collect::<Vec<_>>()
                    .join(" | ");
                p.declarations
                    .push_str(&format!("{doc}union {ty} = {options}\n"));
                p.abstracts.insert(ty, members);
            }
            Some("input") if !actions => {}
            Some("input") => {
                inputs.insert(name.to_owned(), (doc, types.fields(item, true, false)?));
            }
            _ => bail!("unsupported model type {name}"),
        }
    }
    for op in fields(&spec["modules"])
        .filter(|_| actions)
        .flat_map(|m| fields(&m["operations"]))
    {
        let field = text(op, "name")?.to_lower_camel_case();
        super::identifier(&field)?;
        let action = text(op, "actionType")?;
        let scope = text(op, "scope")?;
        let input = &op["input"];
        // The code-first GraphQL adapter only exposes operations with an input
        // type, which can be empty. Actions without one remain executable on
        // the Reactor endpoint.
        if input.is_null() {
            continue;
        }
        let name = text(input, "name")?;
        let body = types.fields(input, true, false)?;
        if let Some((_, old)) = inputs.insert(name.to_string(), (comment(input), body.clone())) {
            ensure!(body == old, "conflicting GraphQL input {name}")
        }
        let args = format!(
            r#"documentIdOrSlug: String, docId: PHID @deprecated(reason: "Use documentIdOrSlug."), input: {prefix}_{name}!"#
        );
        for (op_name, output, is_async) in [
            (field.clone(), format!("{prefix}MutationResult!"), false),
            (format!("{field}Async"), "String!".into(), true),
        ] {
            let operation = Operation {
                scope: scope.into(),
                action: action.into(),
                input: input.clone(),
                is_async,
            };
            ensure!(
                p.operations.insert(op_name.clone(), operation).is_none(),
                "conflicting GraphQL mutation {op_name}"
            );
            p.mutations
                .push_str(&format!("{op_name}({args}): {output}\n"));
        }
    }
    partials.extend(inputs);
    for (name, (doc, body)) in partials {
        p.declarations
            .push_str(&format!("{doc}input {prefix}_{name} {{ {body} }}\n"));
    }
    if actions {
        for scalar in types.scalars {
            p.declarations.push_str(&format!("scalar {scalar}\n"));
        }
    } else {
        p.scalars = types.scalars;
    }
    Ok(p)
}
