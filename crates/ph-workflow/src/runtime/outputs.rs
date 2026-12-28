//! What a block gives to later steps, for the picker of the editor.
use super::*;
use crate::references;
use async_graphql_parser::{
    Positioned,
    types::{BaseType, Type, TypeKind, TypeSystemDefinition},
};
use ph_api::parse_schema;
use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    rc::Rc,
    sync::LazyLock,
};

const DEPTH: usize = 6;
/// The most fields that one schema gives. A type can contain itself many times.
const FIELDS: usize = 2000;
/// What the core blocks give, as TypeScript describes it.
static CORE: LazyLock<Value> = LazyLock::new(|| {
    let text = include_str!("../../schema/core-outputs.json");
    serde_json::from_str(text).expect("valid outputs of the core blocks")
});
/// What the blocks of the Reactor give, by the kind and the name of the block.
/// `interop/block-forms.mjs` takes it from TypeScript.
static REACTOR: LazyLock<Value> = LazyLock::new(|| {
    let text = include_str!("../../schema/reactor-outputs.json");
    serde_json::from_str(text).expect("valid outputs of the Reactor blocks")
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
/// The output of a block of the Reactor. `fields` are the ones that its model
/// adds: to the state of the document that it reads, or to the input of the
/// action that starts it.
pub(super) fn reactor(kind: &str, name: &str, fields: Vec<Value>) -> Option<Value> {
    let mut nodes = REACTOR.get(kind)?.get(name)?.clone();
    if fields.is_empty() {
        return Some(tree("static", nodes));
    }
    let place = match name {
        "document-get" => "/1/children/0",
        _ => "/4/children/1",
    };
    nodes.pointer_mut(place)?["children"] = json!(fields);
    Some(tree("schema", nodes))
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
    let model = plain(model);
    fields_from(
        schema,
        &[format!("{model}state"), format!("{model}globalstate")],
    )
}
/// The fields of the type for the input of an operation.
pub(super) fn input_fields(schema: &str, operation: &str) -> Vec<Value> {
    fields_from(schema, &[format!("{}input", plain(operation))])
}
/// `SET_GOAL` and `SetGoal` are the same name.
fn plain(name: &str) -> String {
    let name = name.chars().filter(char::is_ascii_alphanumeric);
    name.collect::<String>().to_ascii_lowercase()
}
/// The fields of the first of these types that the schema has.
fn fields_from(schema: &str, roots: &[String]) -> Vec<Value> {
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
    let mut roots = roots.iter();
    let root = roots.find_map(|root| types.iter().find(|(name, _)| plain(name) == *root));
    let mut left = FIELDS;
    root.map_or_else(Vec::new, |(name, _)| fields_of(&types, name, 0, &mut left))
}
/// The name of a field, its type and its description.
type Field = (String, Type, Option<String>);
/// `left` is the number of fields that still fit. All fields of a type come
/// before those inside them.
fn fields_of(
    types: &[(String, Vec<Field>)],
    name: &str,
    depth: usize,
    left: &mut usize,
) -> Vec<Value> {
    let found = types.iter().rfind(|(known, _)| known == name);
    let Some((_, fields)) = found.filter(|_| depth <= DEPTH) else {
        return vec![];
    };
    let fields = &fields[..fields.len().min(*left)];
    *left -= fields.len();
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
        let children = fields_of(types, inner, depth + 1, left);
        if !children.is_empty() {
            node["children"] = json!(children);
        }
        node
    });
    nodes.collect()
}
/// A document as a step gives it, with these fields in its state.
fn document(fields: Vec<Value>) -> Vec<Value> {
    let tree = reactor("action", "document-get", fields).unwrap_or_default();
    tree["nodes"].as_array().cloned().unwrap_or_default()
}
/// The nodes of a document type, and their size.
type Shape = Rc<(Vec<Value>, usize)>;
/// The documents of one answer. A sample can name many of them, so each type
/// is read once, and those above the limit stay references.
pub(super) struct Shapes<'a> {
    /// The fields in the state of a document type.
    fields: &'a dyn Fn(&str) -> Vec<Value>,
    known: RefCell<BTreeMap<String, Shape>>,
    left: Cell<usize>,
}
impl<'a> Shapes<'a> {
    pub fn new(fields: &'a dyn Fn(&str) -> Vec<Value>, bytes: usize) -> Self {
        Self {
            fields,
            known: Default::default(),
            left: Cell::new(bytes),
        }
    }
    fn of(&self, kind: &str) -> Option<Shape> {
        let mut known = self.known.borrow_mut();
        let shape = known.entry(kind.to_owned()).or_insert_with(|| {
            let nodes = document((self.fields)(kind));
            let size = serde_json::to_vec(&nodes).map_or(usize::MAX, |bytes| bytes.len());
            Rc::new((nodes, size))
        });
        self.left.set(self.left.get().checked_sub(shape.1)?);
        Some(shape.clone())
    }
}
/// The sample of a test, with the types of the fields in place of a document
/// that it names.
pub(super) fn shape(mut sample: Value, shapes: &Shapes) -> Value {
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
        let Some(shape) = shapes.of(kind) else {
            return json!({references::KEY:reference});
        };
        let mut shape = values(&shape.0);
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
    with_documents(v, depth, &Shapes::new(&|_| vec![], usize::MAX))
}
/// The same. A reference to a document has the fields of the document.
pub(super) fn with_documents(v: &Value, depth: usize, shapes: &Shapes) -> Vec<Value> {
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
        let children = with_documents(v, depth + 1, shapes);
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
            let shape = kind.and_then(|kind| shapes.of(kind));
            let mut found = shape
                .as_ref()
                .map_or_else(Vec::new, |shape| shape.0.clone());
            let rest = v
                .iter()
                .filter(|(k, _)| shape.is_none() || *k != references::KEY);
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
fn a_document_type_is_read_once_for_an_answer() {
    let reads = Cell::new(0);
    let fields = |_: &str| {
        reads.set(reads.get() + 1);
        vec![json!({"name":"goal","type":"String"})]
    };
    let reference = |n: usize| json!({references::KEY:{"documentId":n.to_string(),"documentType":"lab/sprint","branch":"main","revision":{}}});
    let sample: Value = (0..1000).map(reference).collect();
    let all = Shapes::new(&fields, usize::MAX);
    let nodes = with_documents(&sample, 0, &all);
    assert_eq!(nodes[0]["children"][0]["name"], "header");
    let full = shape(sample.clone(), &all);
    assert_eq!(full[999]["state"]["global"]["goal"], "String");
    assert_eq!(full[999]["header"]["id"], "999");
    assert_eq!(reads.get(), 1);
    // What does not fit stays as the history has it.
    let limit = 10_000;
    let part = shape(sample.clone(), &Shapes::new(&fields, limit));
    let size = |value: &Value| value.to_string().len();
    assert!(size(&part) < size(&sample) + limit, "{}", size(&part));
    assert_eq!(part[0], full[0]);
    assert_eq!(part[999], sample[999]);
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

#[test]
fn a_type_that_contains_itself_gives_a_limited_number_of_fields() {
    fn count(nodes: &[Value]) -> usize {
        let inner = nodes.iter().filter_map(|node| node["children"].as_array());
        nodes.len() + inner.map(|nodes| count(nodes)).sum::<usize>()
    }
    let fields: String = (0..10).map(|n| format!("f{n}: TreeState ")).collect();
    let nodes = state_fields(&format!("type TreeState {{ {fields} }}"), "Tree");
    assert_eq!(count(&nodes), FIELDS);
    let names: Vec<_> = nodes
        .iter()
        .filter_map(|node| node["name"].as_str())
        .collect();
    assert_eq!(names.join(" "), "f0 f1 f2 f3 f4 f5 f6 f7 f8 f9");
}
