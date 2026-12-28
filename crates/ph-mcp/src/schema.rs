use super::views::select;
use crate::error::ToolError;
use anyhow::{Result, bail, ensure};
use ph_sdk::{
    Registry,
    model::{Model, compact_type},
};
use serde_json::{Value, json};

fn entries(v: &Value) -> impl Iterator<Item = &Value> {
    v.as_array().into_iter().flatten()
}
fn text<'a>(v: &'a Value, k: &str) -> &'a str {
    v[k].as_str().unwrap_or_default()
}

pub(crate) fn list(models: &Registry) -> Value {
    let info=models.iter().filter(|m|models.latest(m.id()).is_some_and(|n|n.version()==m.version())).map(|m|{
        let d=&m.definition()["model"];
        json!({"type":m.id(),"name":text(d,"name"),"description":text(d,"description"),"extension":text(d,"extension"),"authorName":text(&d["author"],"name"),"authorWebsite":text(&d["author"],"website")})
    }).collect::<Vec<_>>();
    json!({"documentModels":info})
}

pub(crate) fn base(name: &str) -> Option<(&'static str, &'static str)> {
    Some(match name {
        "SET_NAME" => ("global", "input SetNameInput { name: String! }"),
        "SET_PREFERRED_EDITOR" => (
            "header",
            "input SetPreferredEditorInput { preferredEditor: String }",
        ),
        "UNDO" => ("global", "input UndoInput { count: Int }"),
        "REDO" => ("global", "input RedoInput { count: Int }"),
        "NOOP" => ("global", ""),
        _ => return None,
    })
}
pub(crate) fn resolve<'a>(model: &'a Model, name: &str) -> Option<(&'a Value, &'a Value)> {
    entries(&model.specification()["modules"]).find_map(|module| {
        entries(&module["operations"])
            .find(|op| op["actionType"] == name || op["name"] == name || op["creatorKey"] == name)
            .map(|op| (module, op))
    })
}
/// The newest version of a model, or an error that names the known types.
pub(crate) fn latest<'a>(models: &'a Registry, name: &str) -> Result<&'a Model> {
    if let Some(model) = models.latest(name) {
        return Ok(model);
    }
    let known: std::collections::BTreeSet<_> = models.iter().map(Model::id).collect();
    let known = known.into_iter().collect::<Vec<_>>().join(", ");
    bail!(ToolError::not_found(format!(
        "Unknown document type \"{name}\". Known types: {known}"
    )))
}
pub(crate) fn action_types(model: &Model) -> Vec<&str> {
    let own = entries(&model.specification()["modules"])
        .flat_map(|m| entries(&m["operations"]))
        .filter_map(|op| op["actionType"].as_str());
    own.chain(["SET_NAME", "SET_PREFERRED_EDITOR", "UNDO", "REDO", "NOOP"])
        .collect()
}
fn operation(model: &Model, name: &str) -> Result<Value> {
    if let Some((module, op)) = resolve(model, name) {
        let mut result =
            json!({"name":op["actionType"],"module":module["name"],"scope":op["scope"]});
        if let Some(schema) = compact_type(&op["input"]) {
            result["schema"] = json!(schema)
        }
        if op["description"].is_string() {
            result["description"] = op["description"].clone()
        }
        if entries(&op["errors"]).next().is_some() {
            let error = |e: &Value| {
                let mut error = json!({"name":e["name"]});
                for key in ["code", "description"] {
                    if e[key].is_string() {
                        error[key] = e[key].clone()
                    }
                }
                error
            };
            let named = entries(&op["errors"]).filter(|e| e["name"].is_string());
            result["errors"] = named.map(error).collect()
        }
        Ok(result)
    } else if let Some((scope, schema)) = base(name) {
        let mut result = json!({"name":name,"module":"base","scope":scope});
        if !schema.is_empty() {
            result["schema"] = json!(schema)
        }
        Ok(result)
    } else {
        bail!(ToolError::not_found(format!(
            "Unknown operation \"{name}\". Known operations: {}",
            action_types(model).join(", ")
        )))
    }
}

pub(crate) fn describe(models: &Registry, args: &Value) -> Result<Value> {
    let model = latest(models, text(args, "type"))?;
    let identity = &model.definition()["model"];
    let spec = model.specification();
    let mut result = json!({"type":model.id()});
    if args["compact"] == true {
        let actions=entries(&spec["modules"]).flat_map(|m|entries(&m["operations"])).map(|op|json!({"type":op["actionType"],"scope":op["scope"],"input":compact_type(&op["input"])})).collect::<Vec<_>>();
        let mut compact = json!({"id":model.id(),"name":identity["name"],"version":model.version(),"actions":actions});
        let mut pending = vec![];
        for op in entries(&spec["modules"]).flat_map(|m| entries(&m["operations"])) {
            pending.push(&op["input"])
        }
        let mut types = json!({});
        while let Some(input) = pending.pop() {
            for field in entries(&input["fields"]) {
                let mut ty = &field["type"];
                while ty["kind"] == "list" {
                    ty = &ty["item"];
                }
                let name = text(ty, "name");
                if ty["kind"] == "named"
                    && types.get(name).is_none()
                    && let Some(def) = entries(&spec["types"]).find(|t| t["name"] == name)
                {
                    // An input without fields has no text.
                    let text = compact_type(def);
                    types[name] = json!(text.unwrap_or_else(|| format!("input {name}")));
                    pending.push(def);
                }
            }
        }
        if types != json!({}) {
            compact["types"] = types;
        }
        result["compact"] = compact;
        return Ok(result);
    }
    let mut sliced = false;
    if let Some(name) = args["operation"].as_str() {
        result["operation"] = operation(model, name)?;
        sliced = true;
    }
    if let Some(scope) = args["state"].as_str() {
        ensure!(
            matches!(scope, "global" | "local"),
            ToolError::invalid("unknown scope")
        );
        let body = &spec["state"][scope]["materialized"];
        result["state"] = json!({"scope":scope,"schema":text(body,"schema"),"initialValue":text(body,"initialValue")});
        sliced = true;
    }
    if let Some(filter) = args["filter"].as_str() {
        result["value"] = select(spec, filter)?;
        sliced = true;
    }
    if !sliced {
        let modules = entries(&spec["modules"])
            .map(|m| {
                let ops = entries(&m["operations"])
                    .filter_map(|op| op["name"].as_str())
                    .collect::<Vec<_>>();
                json!({"name":m["name"],"operations":ops})
            })
            .collect::<Vec<_>>();
        result["model"] = json!({"type":model.id(),"description":text(identity,"description"),"name":identity["name"],"version":model.version(),"modules":modules});
        if args["definition"] == true {
            result["definition"] = model.definition().clone()
        }
    }
    Ok(result)
}
