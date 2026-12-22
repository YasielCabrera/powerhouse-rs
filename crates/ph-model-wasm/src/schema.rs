//! The proof guest describes schemars records. Its TypeScript package maps
//! only required fields, int32, strings, booleans, lists and local $defs.
//! Verify that exact subset before binding an independently stored definition.
use crate::fault;
use ph_model::{Model, Result, Value};
use std::collections::BTreeSet;

struct Shape<'a> {
    root: &'a Value,
    types: &'a [Value],
}

impl<'a> Shape<'a> {
    fn resolve(&self, schema: &'a Value) -> Option<&'a Value> {
        match schema.get("$ref") {
            None => Some(schema),
            Some(reference) => {
                let name = reference.as_str()?.strip_prefix("#/$defs/")?;
                self.root["$defs"].get(name)
            }
        }
    }

    fn record(&self, schema: &'a Value, record: &Value, depth: usize) -> bool {
        let Some(schema) = self.resolve(schema) else {
            return false;
        };
        let (Some(properties), Some(required), Some(fields)) = (
            schema["properties"].as_object(),
            schema["required"].as_array(),
            record["fields"].as_array(),
        ) else {
            return false;
        };
        schema["type"] == "object"
            && properties.len() == fields.len()
            && fields.iter().all(|field| {
                let Some(name) = field["key"].as_str() else {
                    return false;
                };
                required.iter().any(|key| key == name)
                    && properties
                        .get(name)
                        .is_some_and(|property| self.field(property, &field["type"], depth + 1))
            })
    }

    fn field(&self, schema: &'a Value, field: &Value, depth: usize) -> bool {
        if depth > 64 || field["required"] != true {
            return false;
        }
        match field["kind"].as_str() {
            Some("list") => {
                schema["type"] == "array" && self.field(&schema["items"], &field["item"], depth + 1)
            }
            Some("scalar") => match field["name"].as_str() {
                Some("Int") => schema["type"] == "integer" && schema["format"] == "int32",
                Some("String") => schema["type"] == "string",
                Some("Boolean") => schema["type"] == "boolean",
                _ => false,
            },
            Some("named") => self
                .types
                .iter()
                .find(|ty| ty["name"] == field["name"] && ty["kind"] == "object")
                .is_some_and(|record| self.record(schema, record, depth)),
            _ => false,
        }
    }
}

pub(crate) fn verify(model: &Model, description: &Value) -> Result<()> {
    let meta = &model.definition()["model"];
    let spec = model.specification();
    let types = spec["types"]
        .as_array()
        .ok_or_else(|| fault("missing model types"))?;
    let global = Shape {
        root: &description["state"],
        types,
    };
    if description["id"] != model.id()
        || description["name"] != meta["name"]
        || description["extension"] != meta["extension"]
        || &description["initial"] != model.initial("global")
        || !spec["state"]["local"]["root"].is_null()
        || !global.field(global.root, &spec["state"]["global"]["root"], 0)
    {
        return Err(fault("guest description differs from approved definition"));
    }
    let actions = Shape {
        root: &description["actions"],
        types,
    };
    let mut approved = spec["modules"]
        .as_array()
        .into_iter()
        .flatten()
        .flat_map(|m| m["operations"].as_array().into_iter().flatten())
        .filter_map(|op| op["actionType"].as_str())
        .collect::<BTreeSet<_>>();
    for action in actions.root["oneOf"]
        .as_array()
        .ok_or_else(|| fault("missing guest actions"))?
    {
        let kind = action["properties"]["type"]["const"]
            .as_str()
            .ok_or_else(|| fault("missing guest action type"))?;
        let op = model
            .operation(kind)
            .ok_or_else(|| fault("unapproved action type"))?;
        if !approved.remove(kind)
            || op["scope"] != "global"
            || !actions.record(&action["properties"]["input"], &op["input"], 0)
        {
            return Err(fault(format!("guest signature differs for {kind}")));
        }
    }
    if !approved.is_empty() {
        return Err(fault("guest is missing approved operations"));
    }
    Ok(())
}
