//! What a block gives to later steps, for the picker of the editor.
use super::*;
use crate::references;
use async_graphql_parser::{
    Positioned,
    types::{BaseType, Type, TypeKind, TypeSystemDefinition},
};
use ph_api::parse_schema;
use std::sync::LazyLock;

const DEPTH: usize = 6;
/// What the core blocks give, as TypeScript describes it.
static CORE: LazyLock<Value> = LazyLock::new(|| {
    let text = include_str!("../../schema/core-outputs.json");
    serde_json::from_str(text).expect("valid outputs of the core blocks")
});
fn tree(source: &str, nodes: impl Into<Value>) -> Value {
    json!({"source":source,"nodes":nodes.into()})
}
pub(super) fn core(name: &str) -> Value {
    match &CORE[name] {
        Value::Null => tree("none", json!([])),
        nodes => tree("static", nodes.clone()),
    }
}
/// The shape that the author of a piece wrote, or else the one of the sample.
pub(super) fn of_piece(block: &Value) -> Value {
    let fields = block["outputSchema"]["fields"].as_array();
    // Without a node, the output is one value.
    if let Some(fields) = fields.filter(|fields| !fields.is_empty()) {
        return tree("schema", from_fields(fields));
    }
    match nodes(&block["sampleData"], 0) {
        nodes if nodes.is_empty() => tree("none", nodes),
        nodes => tree("sample", nodes),
    }
}
/// The fields of the type for the global state of a model.
pub(crate) fn state_fields(schema: &str, model: &str) -> Vec<Value> {
    let plain = |name: &str| {
        let name = name.chars().filter(char::is_ascii_alphanumeric);
        name.collect::<String>().to_ascii_lowercase()
    };
    let Ok(document) = parse_schema(schema) else {
        return vec![];
    };
    let types = document.definitions.into_iter().filter_map(|definition| {
        let TypeSystemDefinition::Type(definition) = definition else {
            return None;
        };
        let definition = definition.node;
        let text = |text: Option<Positioned<String>>| text.map(|text| text.node);
        let fields: Vec<Field> = match definition.kind {
            TypeKind::Object(object) => object
                .fields
                .into_iter()
                .map(|f| {
                    (
                        f.node.name.node.to_string(),
                        f.node.ty.node,
                        text(f.node.description),
                    )
                })
                .collect(),
            TypeKind::InputObject(object) => object
                .fields
                .into_iter()
                .map(|f| {
                    (
                        f.node.name.node.to_string(),
                        f.node.ty.node,
                        text(f.node.description),
                    )
                })
                .collect(),
            _ => return None,
        };
        Some((definition.name.node.to_string(), fields))
    });
    let types: Vec<_> = types.collect();
    let model = plain(model);
    let root = ["state", "globalstate"].iter().find_map(|end| {
        let root = format!("{model}{end}");
        types.iter().find(|(name, _)| plain(name) == root)
    });
    root.map_or_else(Vec::new, |(name, _)| fields_of(&types, name, 0))
}
/// The name of a field, its type and its description.
type Field = (String, Type, Option<String>);
fn fields_of(types: &[(String, Vec<Field>)], name: &str, depth: usize) -> Vec<Value> {
    let found = types.iter().rfind(|(known, _)| known == name);
    let Some((_, fields)) = found.filter(|_| depth <= DEPTH) else {
        return vec![];
    };
    let nodes = fields.iter().map(|(name, ty, description)| {
        let mut node = json!({"name":name,"type":ty.to_string()});
        if let Some(text) = description {
            node["description"] = json!(text);
        }
        let mut inner = &ty.base;
        let inner = loop {
            match inner {
                BaseType::Named(name) => break name,
                BaseType::List(item) => inner = &item.base,
            }
        };
        let children = fields_of(types, inner, depth + 1);
        if !children.is_empty() {
            node["children"] = json!(children);
        }
        node
    });
    nodes.collect()
}
/// A document as a step gives it, with these fields in its state.
fn document(fields: Vec<Value>) -> Vec<Value> {
    let mut global =
        json!({"name":"global","type":"object","description":"Document global state as read"});
    if !fields.is_empty() {
        global["children"] = json!(fields);
    }
    vec![
        json!({"name":"header","type":"object","children":[
            {"name":"id","type":"PHID!"},
            {"name":"documentType","type":"String!"},
            {"name":"name","type":"String"},
            {"name":"slug","type":"String"},
            {"name":"branch","type":"String!"},
            {"name":"revision","type":"JSONObject!","description":"Operation count per scope"},
            {"name":"createdAtUtcIso","type":"DateTime!"},
            {"name":"lastModifiedAtUtcIso","type":"DateTime!"},
        ]}),
        json!({"name":"state","type":"object","children":[global]}),
    ]
}
/// The sample of a test, with the types of the fields in place of a document
/// that it names. `fields` gives those of a document type.
pub(super) fn shape(mut sample: Value, fields: &dyn Fn(&str) -> Vec<Value>) -> Value {
    fn values(nodes: &[Value]) -> Value {
        let nodes = nodes.iter().map(|node| {
            let value = match node["children"].as_array() {
                Some(children) => values(children),
                None => node["type"].clone(),
            };
            (node["name"].as_str().unwrap_or_default().to_owned(), value)
        });
        Value::Object(nodes.collect())
    }
    references::expand(&mut sample, |reference| {
        let kind = reference["documentType"].as_str().unwrap_or_default();
        let mut shape = values(&document(fields(kind)));
        shape["header"]["id"] = reference["documentId"].clone();
        for name in ["documentType", "branch", "revision"] {
            shape["header"][name] = reference[name].clone();
        }
        shape
    });
    sample
}
/// What is in this value.
pub(super) fn nodes(v: &Value, depth: usize) -> Vec<Value> {
    with_documents(v, depth, &|_| vec![])
}
/// The same. A reference to a document has the fields of the document.
pub(super) fn with_documents(
    v: &Value,
    depth: usize,
    fields: &dyn Fn(&str) -> Vec<Value>,
) -> Vec<Value> {
    if depth > DEPTH {
        return vec![];
    }
    let one = |k: &str, v: &Value| {
        let kind = match v {
            Value::Object(_) => "object",
            Value::Array(_) => "array",
            Value::Number(_) => "number",
            Value::Bool(_) => "boolean",
            Value::String(_) => "string",
            Value::Null => "null",
        };
        let mut node = json!({"name":k,"type":kind});
        let children = with_documents(v, depth + 1, fields);
        if !children.is_empty() {
            node["children"] = json!(children);
        }
        node
    };
    match v {
        Value::Array(v) => v.first().map(|n| one("0", n)).into_iter().collect(),
        Value::Object(v) => {
            let reference = references::marked(v);
            let kind = reference.and_then(|r| r["documentType"].as_str());
            let mut found = kind.map_or_else(Vec::new, |kind| document(fields(kind)));
            let rest = v
                .iter()
                .filter(|(k, _)| kind.is_none() || *k != references::KEY);
            found.extend(rest.map(|(k, v)| one(k, v)));
            found
        }
        _ => vec![],
    }
}
fn from_fields(fields: &[Value]) -> Vec<Value> {
    let mut nodes = merged(fields.iter().flat_map(from_field));
    nodes.retain(|node| node["name"] != "");
    nodes
}
/// An expression follows the `value` of a field, which is its real place in
/// the output, and not its key.
fn from_field(field: &Value) -> Vec<Value> {
    let items = field["listItems"].as_array();
    let inner = field["children"].as_array();
    let inner = inner.or_else(|| field["properties"].as_array()).or(items);
    let children = merged(inner.into_iter().flatten().flat_map(from_field));
    let path = field["value"].as_str().or_else(|| field["key"].as_str());
    let path = path.unwrap_or_default();
    // The field is the whole output.
    if path.is_empty() {
        return children;
    }
    let kind = match field["format"].as_str() {
        _ if items.is_some() => "array",
        Some(format) => format,
        None if children.is_empty() => "value",
        None => "object",
    };
    let mut names = path.rsplit('.');
    let mut node = json!({"name":names.next(),"type":kind});
    if field["description"].is_string() {
        node["description"] = field["description"].clone();
    }
    if !children.is_empty() {
        node["children"] = json!(children);
    }
    for name in names {
        node = json!({"name":name,"type":"object","children":[node]});
    }
    vec![node]
}
/// Fields such as `a.b` and `a.c` are in one node.
fn merged(nodes: impl IntoIterator<Item = Value>) -> Vec<Value> {
    let mut all: Vec<Value> = vec![];
    for node in nodes {
        let Some(known) = all.iter_mut().find(|known| known["name"] == node["name"]) else {
            all.push(node);
            continue;
        };
        if let (Some(own), Some(more)) = (known["children"].as_array(), node["children"].as_array())
        {
            known["children"] = json!(merged(own.iter().chain(more).cloned()));
        }
    }
    all
}

#[test]
fn a_block_shows_the_output_that_its_author_wrote() {
    let block = |fields: Value| json!({"outputSchema":{"fields":fields},"sampleData":{"old":1}});
    let fields = json!([
        {"key":"id","label":"ID","format":"number","description":"The row"},
        {"key":"first","value":"user.name.first"},
        {"key":"last","value":"user.name.last"},
        {"key":"rows","listItems":[{"key":"cell"}]},
        {"key":"all","value":"","children":[{"key":"hoisted"}]},
        {"key":"box","properties":[{"key":"in"}]},
    ]);
    let expected = json!([
        {"name":"id","type":"number","description":"The row"},
        {"name":"user","type":"object","children":[{"name":"name","type":"object","children":[
            {"name":"first","type":"value"},{"name":"last","type":"value"}]}]},
        {"name":"rows","type":"array","children":[{"name":"cell","type":"value"}]},
        {"name":"hoisted","type":"value"},
        {"name":"box","type":"object","children":[{"name":"in","type":"value"}]},
    ]);
    assert_eq!(of_piece(&block(fields)), tree("schema", expected));
    // The whole output is one value, so there is nothing to choose.
    let scalar = json!([{"key":"text","value":""}]);
    assert_eq!(of_piece(&block(scalar)), tree("schema", json!([])));
    let sample = json!([{"name":"old","type":"number"}]);
    assert_eq!(of_piece(&block(json!([]))), tree("sample", sample));
    assert_eq!(of_piece(&Value::Null), tree("none", json!([])));
    for block in ["action", "trigger"] {
        let list = &super::catalog::CORE_PIECE[format!("{block}s")];
        for block in list.as_array().unwrap() {
            let name = block["name"].as_str().unwrap();
            assert_eq!(core(name)["source"] == "static", name != "manual", "{name}");
        }
    }
}
