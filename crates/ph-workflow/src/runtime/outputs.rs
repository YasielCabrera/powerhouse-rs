//! What a block gives to later steps, for the picker of the editor.
use super::*;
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
/// What is in this value.
pub(super) fn nodes(v: &Value, depth: usize) -> Vec<Value> {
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
        let children = nodes(v, depth + 1);
        if !children.is_empty() {
            node["children"] = json!(children);
        }
        node
    };
    match v {
        Value::Array(v) => v.first().map(|n| one("0", n)).into_iter().collect(),
        Value::Object(v) => v.iter().map(|(k, v)| one(k, v)).collect(),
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
