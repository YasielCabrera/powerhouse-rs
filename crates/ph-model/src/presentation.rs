//! The public Reactor catalog describes a materialized code-first model.
//! It is a read-only projection. Execution and version checks always use
//! the original structured definition.
use crate::{
    Model, Value, json,
    types::{deprecated, description, graphql_string, reference},
};
use std::collections::{BTreeMap, BTreeSet};

fn list(v: &Value) -> impl Iterator<Item = &Value> {
    v.as_array().into_iter().flatten()
}
fn name(v: &Value) -> &str {
    v["name"].as_str().unwrap_or_default()
}
type Index<'a> = BTreeMap<&'a str, &'a Value>;

fn literal(v: &Value, ty: &Value, types: &Index<'_>) -> String {
    if ty["kind"] == "list" && !v.is_array() {
        return literal(v, &ty["item"], types);
    }
    let target = types.get(name(ty)).copied().unwrap_or(&Value::Null);
    match v {
        Value::String(text)
            if target["kind"] == "enum"
                && list(&target["values"]).any(|item| name(item) == text) =>
        {
            text.clone()
        }
        Value::String(text) => graphql_string(text),
        Value::Array(items) => format!(
            "[{}]",
            items
                .iter()
                .map(|item| literal(item, &ty["item"], types))
                .collect::<Vec<_>>()
                .join(", ")
        ),
        Value::Object(fields) => {
            // A JSON object here has no order. Authors write the declared one.
            let declared = list(&target["fields"])
                .filter_map(|f| Some((name(f), fields.get(name(f))?, &f["type"])));
            let other = fields
                .iter()
                .filter(|(key, _)| !list(&target["fields"]).any(|f| name(f) == *key))
                .map(|(key, item)| (key.as_str(), item, &Value::Null));
            let values = declared
                .chain(other)
                .map(|(key, item, ty)| format!("{key}: {}", literal(item, ty, types)))
                .collect::<Vec<_>>();
            format!("{{{}}}", values.join(", "))
        }
        _ => crate::values::stringify(v).unwrap_or_else(|_| v.to_string()),
    }
}
pub(crate) fn directives(field: &Value, types: &Index<'_>) -> String {
    list(&field["directives"])
        .map(|d| {
            let args = list(&d["arguments"])
                .map(|arg| {
                    format!(
                        "{}: {}",
                        name(arg),
                        literal(&arg["value"], &Value::Null, types)
                    )
                })
                .collect::<Vec<_>>();
            if args.is_empty() {
                format!(" @{}", name(d))
            } else {
                format!(" @{}({})", name(d), args.join(", "))
            }
        })
        .collect()
}

fn input_sdl(input: &Value, types: &Index<'_>) -> String {
    let mut fields = vec![];
    for f in list(&input["fields"]) {
        let default = f
            .get("defaultValue")
            .map(|v| format!(" = {}", literal(v, &f["type"], types)))
            .unwrap_or_default();
        fields.push(format!(
            "{}  {}: {}{default}{}{}",
            description(f, "  "),
            name(f),
            reference(&f["type"]),
            deprecated(f),
            directives(f, types)
        ));
    }
    if fields.is_empty() {
        fields.push("  _empty: Boolean".into());
    }
    format!(
        "{}input {} {{\n{}\n}}",
        description(input, ""),
        name(input),
        fields.join("\n")
    )
}

struct Inputs<'a> {
    spec: &'a Value,
    types: Index<'a>,
    claimed: BTreeSet<&'a str>,
}
impl<'a> Inputs<'a> {
    fn new(spec: &'a Value) -> Self {
        let operations = list(&spec["modules"])
            .flat_map(|m| list(&m["operations"]))
            .map(|op| &op["input"]);
        let types = list(&spec["types"])
            .chain(operations)
            .filter(|d| !d.is_null())
            .map(|d| (name(d), d))
            .collect();
        Self {
            spec,
            types,
            claimed: BTreeSet::new(),
        }
    }
    /// A nested input is printed once, with the first operation that
    /// references it. Keep declaration order even for recursive types.
    fn segment(&mut self, root: &'a Value) -> String {
        if root.is_null() {
            return String::new();
        }
        let mut declarations = vec![input_sdl(root, &self.types)];
        self.claimed.insert(name(root));
        let mut stack = vec![root];
        let mut seen = BTreeSet::new();
        while let Some(next) = stack.pop() {
            if !seen.insert(name(next)) {
                continue;
            }
            for field in list(&next["fields"]) {
                let mut t = &field["type"];
                while t["kind"] == "list" {
                    t = &t["item"];
                }
                if t["kind"] == "named"
                    && let Some(item) = self.types.get(name(t))
                {
                    stack.push(item);
                }
            }
        }
        for ty in list(&self.spec["types"]) {
            if ty["kind"] == "input" && seen.contains(name(ty)) && self.claimed.insert(name(ty)) {
                declarations.push(input_sdl(ty, &self.types));
            }
        }
        declarations.join("\n\n") + "\n"
    }
}

fn examples(v: &Value) -> Vec<Value> {
    list(v)
        .map(|sample| json!({"id":sample["id"],"value":sample["value"]}))
        .collect()
}
impl Model {
    /// The public GraphQL DocumentModelGlobalState.specification projection.
    pub fn api_specification(&self) -> Value {
        let spec = self.specification();
        let mut inputs = Inputs::new(spec);
        let modules=list(&spec["modules"]).map(|module|{
            let operations=list(&module["operations"]).map(|op|{
                let errors=list(&op["errors"]).map(|e|json!({
                    "id":e["id"],"code":e["code"],"name":e["name"],
                    "description":e["description"],"template":e["template"]
                })).collect::<Vec<_>>();
                json!({"id":op["id"],"name":op["name"],"description":op["description"],"schema":inputs.segment(&op["input"]),
                    "template":op["template"],"reducer":op["reducer"],"errors":errors,"examples":examples(&op["examples"]),"scope":op["scope"]})
            }).collect::<Vec<_>>();
            json!({"id":module["id"],"name":module["name"],"description":module["description"],"operations":operations})
        }).collect::<Vec<_>>();
        let state = |scope: &str| {
            let s = &spec["state"][scope]["materialized"];
            json!({"schema":s["schema"],"initialValue":s["initialValue"],"examples":examples(&s["examples"])})
        };
        json!({"version":spec["version"],"state":{"global":state("global"),"local":state("local")},"modules":modules,"changeLog":spec["changeLog"]})
    }
}
