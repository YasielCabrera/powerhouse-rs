//! The node list of a document-drive, apart from the rest of its state. A row
//! changes few nodes, so a store can keep each change, and a copy of the list
//! shares the nodes that stay the same. The reducer and the readers of stored
//! changes apply them with the same code.
use super::{Change, compare_ids, refuse};
use ph_model::{ModelError, Value, json};
use serde::{Deserialize, Deserializer, Serialize, Serializer, de, ser};
use std::{
    borrow::Cow,
    cmp::Ordering,
    collections::{BTreeMap, BTreeSet},
    ops::Range,
    sync::Arc,
};

fn canonical(value: &Value) -> Result<String, ModelError> {
    serde_json_canonicalizer::to_string(value).map_err(|e| ModelError::Invalid(e.to_string()))
}
/// A string as the canonical JSON has it.
pub(super) fn quoted(text: &str) -> String {
    // A string has no part that JSON cannot write.
    canonical(&Value::from(text)).unwrap_or_default()
}
fn text(json: &str) -> Option<Cow<'_, str>> {
    let inner = json.strip_prefix('"')?.strip_suffix('"')?;
    if inner.contains('\\') {
        return serde_json::from_str(json).ok().map(Cow::Owned);
    }
    Some(Cow::Borrowed(inner))
}

/// One node as canonical JSON, the form that the hash of the state covers. It
/// has every key that TypeScript keeps, and needs little memory.
#[derive(Clone, Debug)]
pub struct Node(Arc<Fields>);
#[derive(Debug)]
struct Fields {
    json: Box<str>,
    /// Where the JSON has these values. An empty range is a missing key.
    id: Range<u32>,
    name: Range<u32>,
    kind: Range<u32>,
    parent: Range<u32>,
}
impl PartialEq for Node {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0) || self.0.json == other.0.json
    }
}
impl Eq for Node {}

impl Node {
    pub fn new(value: &Value) -> Result<Self, ModelError> {
        let (mut id, mut name, mut kind, mut parent) = Default::default();
        let json = if let Some(fields) = value.as_object() {
            let mut keys: Vec<_> = fields.iter().collect();
            keys.sort_by(|(a, _), (b, _)| a.encode_utf16().cmp(b.encode_utf16()));
            let mut json = String::from("{");
            for (key, value) in keys {
                if json.len() > 1 {
                    json.push(',');
                }
                json.push_str(&quoted(key));
                json.push(':');
                let start = json.len();
                json.push_str(&canonical(value)?);
                let place = |n: usize| u32::try_from(n).map_err(invalid);
                let range = place(start)?..place(json.len())?;
                match key.as_str() {
                    "id" => id = range,
                    "name" => name = range,
                    "kind" => kind = range,
                    "parentFolder" => parent = range,
                    _ => {}
                }
            }
            json.push('}');
            json
        } else {
            canonical(value)?
        };
        Ok(Self(Arc::new(Fields {
            json: json.into(),
            id,
            name,
            kind,
            parent,
        })))
    }
    pub fn json(&self) -> &str {
        &self.0.json
    }
    pub fn value(&self) -> serde_json::Result<Value> {
        serde_json::from_str(self.json())
    }
    fn part(&self, range: &Range<u32>) -> &str {
        &self.0.json[range.start as usize..range.end as usize]
    }
    pub fn id(&self) -> Option<Cow<'_, str>> {
        text(self.part(&self.0.id))
    }
    fn has_id(&self, quoted: &str) -> bool {
        self.part(&self.0.id) == quoted
    }
    pub(super) fn name(&self) -> Option<Cow<'_, str>> {
        text(self.part(&self.0.name))
    }
    /// As JSON. A missing kind is `null`.
    pub(super) fn kind(&self) -> &str {
        match self.part(&self.0.kind) {
            "" => "null",
            kind => kind,
        }
    }
    pub(super) fn is_file(&self) -> bool {
        self.kind() == "\"file\""
    }
    pub(super) fn is_folder(&self) -> bool {
        self.kind() == "\"folder\""
    }
    /// As JSON. A missing parent is empty.
    pub(super) fn parent(&self) -> &str {
        self.part(&self.0.parent)
    }
    fn size(&self) -> usize {
        // The fields, two counters, and the pointer in the list.
        self.json().len() + size_of::<Fields>() + 24
    }
}
impl Serialize for Node {
    fn serialize<S: Serializer>(&self, to: S) -> Result<S::Ok, S::Error> {
        self.value().map_err(ser::Error::custom)?.serialize(to)
    }
}
impl<'de> Deserialize<'de> for Node {
    fn deserialize<D: Deserializer<'de>>(from: D) -> Result<Self, D::Error> {
        Self::new(&Value::deserialize(from)?).map_err(de::Error::custom)
    }
}

/// What one accepted row, or a part of a complete state, does to the list.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum NodeChange {
    /// Nodes that a complete state brought. They stay in its order.
    List {
        nodes: Vec<Node>,
        /// The nodes before it are gone.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        fresh: bool,
        /// These belong to the initial state too.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        initial: bool,
    },
    /// An accepted row. The list is in the order of the IDs after it.
    Edit {
        /// Replace the first node with the same ID, or add a node.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        put: Vec<Node>,
        /// The IDs of the nodes that go away.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        cut: Vec<String>,
    },
}
/// How many nodes of a complete state are in one change.
const LISTED: usize = 32;

impl NodeChange {
    /// How many nodes it names.
    pub fn len(&self) -> usize {
        match self {
            Self::List { nodes, .. } => nodes.len(),
            Self::Edit { put, cut } => put.len() + cut.len(),
        }
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    pub(super) fn put(node: &Value) -> Result<Self, ModelError> {
        Ok(Self::Edit {
            put: vec![Node::new(node)?],
            cut: vec![],
        })
    }
}

/// The nodes in the order of the state. A copy shares them until one changes.
#[derive(Clone, Debug, Default)]
pub struct Nodes {
    list: Arc<Vec<Node>>,
    /// A complete state can bring nodes in another order than that of the IDs.
    unsorted: bool,
    bytes: usize,
}
impl PartialEq for Nodes {
    fn eq(&self, other: &Self) -> bool {
        self.list == other.list
    }
}
impl Eq for Nodes {}

fn order(a: &Node, b: &Node) -> Ordering {
    compare_ids(&a.id().unwrap_or_default(), &b.id().unwrap_or_default())
}

impl Nodes {
    pub fn new(nodes: &[Value]) -> Result<Self, ModelError> {
        let mut list = Self::default();
        for node in nodes {
            list.push(Node::new(node)?);
        }
        Ok(list)
    }
    pub fn iter(&self) -> impl ExactSizeIterator<Item = &Node> {
        self.list.iter()
    }
    pub fn len(&self) -> usize {
        self.list.len()
    }
    pub fn is_empty(&self) -> bool {
        self.list.is_empty()
    }
    /// About how much memory the nodes need.
    pub fn bytes(&self) -> usize {
        self.bytes
    }
    pub fn values(&self) -> serde_json::Result<Value> {
        let nodes = self.list.iter().map(Node::value);
        Ok(Value::Array(nodes.collect::<Result<_, _>>()?))
    }
    fn push(&mut self, node: Node) {
        self.bytes += node.size();
        self.unsorted |= self
            .list
            .last()
            .is_some_and(|last| order(last, &node).is_gt());
        Arc::make_mut(&mut self.list).push(node);
    }
    fn position(&self, id: &str) -> Option<usize> {
        let quoted = quoted(id);
        if self.unsorted {
            return self.list.iter().position(|node| node.has_id(&quoted));
        }
        let key = |node: &Node| compare_ids(&node.id().unwrap_or_default(), id);
        let first = self.list.partition_point(|node| key(node).is_lt());
        // Different IDs can be equal in this order.
        let mut equal = self.list[first..].iter().take_while(|n| key(n).is_eq());
        equal
            .position(|node| node.has_id(&quoted))
            .map(|n| first + n)
    }
    pub fn find(&self, id: &str) -> Option<&Node> {
        self.position(id).map(|index| &self.list[index])
    }

    /// Whether this changed anything.
    pub fn apply(&mut self, change: &NodeChange) -> bool {
        let before = self.list.len();
        let (put, cut) = match change {
            NodeChange::List { nodes, fresh, .. } => {
                if *fresh {
                    *self = Self::default();
                }
                nodes.iter().for_each(|node| self.push(node.clone()));
                return *fresh || !nodes.is_empty();
            }
            NodeChange::Edit { put, cut } => (put, cut),
        };
        let mut changed = self.unsorted;
        if self.unsorted {
            Arc::make_mut(&mut self.list).sort_by(order);
            self.unsorted = false;
        }
        if !cut.is_empty() {
            let cut: BTreeSet<_> = cut.iter().map(|id| quoted(id)).collect();
            let bytes = &mut self.bytes;
            Arc::make_mut(&mut self.list).retain(|node| {
                let keep = !cut.contains(node.part(&node.0.id));
                *bytes -= if keep { 0 } else { node.size() };
                keep
            });
            changed |= self.list.len() != before;
        }
        for node in put {
            self.bytes += node.size();
            if let Some(index) = node.id().and_then(|id| self.position(&id)) {
                changed |= self.list[index] != *node;
                self.bytes -= self.list[index].size();
                Arc::make_mut(&mut self.list)[index] = node.clone();
            } else {
                let after = self.list.partition_point(|old| order(old, node).is_le());
                Arc::make_mut(&mut self.list).insert(after, node.clone());
                changed = true;
            }
        }
        changed
    }

    /// The changes that make this list out of an empty one, or out of another
    /// one with `fresh`. Each of them is small.
    pub fn listed(&self, fresh: bool, initial: bool) -> Vec<NodeChange> {
        let mut changes: Vec<_> = self
            .list
            .chunks(LISTED)
            .map(|nodes| NodeChange::List {
                nodes: nodes.to_vec(),
                fresh: false,
                initial,
            })
            .collect();
        if fresh {
            if changes.is_empty() {
                changes.push(NodeChange::List {
                    nodes: vec![],
                    fresh,
                    initial,
                });
            } else if let NodeChange::List { fresh, .. } = &mut changes[0] {
                *fresh = true;
            }
        }
        changes
    }
    /// The changes that make this list out of `before`. Each of them is small.
    pub fn since(&self, before: &Self) -> Vec<NodeChange> {
        if self == before {
            return vec![];
        }
        fn known(nodes: &Nodes) -> Option<BTreeMap<&str, &Node>> {
            let ids = nodes.list.iter().map(|node| (node.part(&node.0.id), node));
            let ids: BTreeMap<_, _> = ids.filter(|(id, _)| id.starts_with('"')).collect();
            (ids.len() == nodes.len()).then_some(ids)
        }
        // Without its own ID for each node, only the complete list is certain.
        if let (Some(old), Some(new)) = (known(before), known(self)) {
            let cut = old.iter().filter(|(id, _)| !new.contains_key(*id));
            let cut = cut.filter_map(|(_, node)| node.id().map(Cow::into_owned));
            let put = new.iter().filter(|(id, node)| old.get(*id) != Some(node));
            let (put, cut): (Vec<_>, Vec<_>) = (
                put.map(|(_, node)| (*node).clone()).collect(),
                cut.collect(),
            );
            let cut = cut.chunks(LISTED).map(|cut| NodeChange::Edit {
                put: vec![],
                cut: cut.to_vec(),
            });
            let put = put.chunks(LISTED).map(|put| NodeChange::Edit {
                put: put.to_vec(),
                cut: vec![],
            });
            let changes: Vec<_> = cut.chain(put).collect();
            let mut next = before.clone();
            for change in &changes {
                next.apply(change);
            }
            if next == *self {
                return changes;
            }
        }
        self.listed(!before.is_empty(), false)
    }

    /// The name, or a numbered copy of it when a node of the same kind in the
    /// target folder has that name. `except` leaves one node out. The kind and
    /// the parent are JSON.
    fn free_name(&self, name: &str, kind: &str, parent: &str, except: Option<&str>) -> String {
        let parent = if parent == "\"\"" { "null" } else { parent };
        let except = except.map(quoted);
        let taken = || {
            let except = except.as_deref();
            self.list
                .iter()
                .filter(move |n| n.parent() == parent && n.kind() == kind)
                .filter(move |n| except.is_none_or(|id| !n.has_id(id)))
                .filter_map(Node::name)
        };
        if !taken().any(|other| other == name) {
            return name.to_owned();
        }
        let last = taken()
            .filter_map(|other| super::copy_number(&other, name))
            .fold(0.0, f64::max);
        // JavaScript writes 1e21 and larger numbers with an exponent.
        let number = match last + 1.0 {
            n if n.is_infinite() => "Infinity".into(),
            n if n >= 1e21 => format!("{n:e}").replace('e', "e+"),
            n => n.to_string(),
        };
        format!("{name} (copy) {number}")
    }
    /// Everything below a node, children before grandchildren. A peer picks
    /// the depth, so this does not recurse.
    fn descendants(&self, id: &str) -> Change<Vec<String>> {
        enum Visit<'a> {
            Enter(Cow<'a, str>),
            Leave(Cow<'a, str>),
        }
        let quoted = quoted(id);
        if !self.list.iter().any(|node| node.parent() == quoted) {
            return Ok(vec![]);
        }
        let mut children = BTreeMap::<Cow<str>, Vec<Cow<str>>>::new();
        for node in self.iter() {
            if let (Some(parent), Some(id)) = (text(node.parent()), node.id()) {
                children.entry(parent).or_default().push(id);
            }
        }
        let (mut found, mut path) = (vec![], BTreeSet::new());
        let mut visits = vec![Visit::Enter(Cow::Borrowed(id))];
        while let Some(visit) = visits.pop() {
            match visit {
                Visit::Leave(id) => {
                    path.remove(&id);
                }
                Visit::Enter(id) => {
                    if !path.insert(id.clone()) {
                        // TypeScript recurses until the stack of V8 is full.
                        return refuse("Maximum call stack size exceeded");
                    }
                    let below = children.get(&id).map(Vec::as_slice).unwrap_or_default();
                    visits.push(Visit::Leave(id));
                    found.extend(below.iter().map(|id| id.clone().into_owned()));
                    visits.extend(below.iter().rev().cloned().map(Visit::Enter));
                }
            }
        }
        Ok(found)
    }
}

fn get<'a>(input: &'a Value, key: &str) -> Option<&'a str> {
    input[key].as_str()
}
/// `value || null`
fn folder(value: Option<&str>) -> Value {
    json!(value.filter(|id| !id.is_empty()))
}
fn invalid(error: impl std::fmt::Display) -> ModelError {
    ModelError::Invalid(error.to_string())
}

pub(super) enum Asked {
    Changed(NodeChange),
    /// Run this on the rest of the state.
    Other,
}

/// What TypeScript refuses before it reads the nodes. A row in the local scope,
/// which has no nodes, gets this error first too.
pub(super) fn check(kind: &str, input: &Value) -> Result<(), ModelError> {
    match kind {
        "UPDATE_FILE" | "UPDATE_NODE" => {
            if let Some(name) = get(input, "name").filter(|name| !name.is_empty()) {
                super::check_name(name)?;
            }
        }
        "MOVE_NODE"
            if get(input, "targetParentFolder")
                == Some(get(input, "srcFolder").unwrap_or_default()) =>
        {
            refuse(
                "Circular Reference Error: Attempting to move a node to its current parent folder",
            )?;
        }
        _ => {}
    }
    Ok(())
}

/// What this row does to the nodes. Only the drive decides that, so it needs
/// no other part of the state.
pub(super) fn change(
    nodes: &Nodes,
    kind: &str,
    input: &Value,
    signals: &mut Vec<super::Signal>,
) -> Result<Asked, ModelError> {
    use super::Signal;
    check(kind, input)?;
    let id = get(input, "id").unwrap_or_default();
    let change = match kind {
        "ADD_FILE" | "ADD_FOLDER" => {
            if nodes.find(id).is_some() {
                refuse(format!("Node with id {id} already exists!"))?;
            }
            let name = get(input, "name").unwrap_or_default();
            super::check_name(name)?;
            let file = kind == "ADD_FILE";
            let kind = if file { "file" } else { "folder" };
            // A folder keeps every key of its input.
            let mut node = if file {
                json!({"id":id,"documentType":input["documentType"]})
            } else {
                input.clone()
            };
            let parent = canonical(&folder(get(input, "parentFolder")))?;
            node["name"] = nodes.free_name(name, &quoted(kind), &parent, None).into();
            node["kind"] = kind.into();
            node["parentFolder"] = input["parentFolder"].clone();
            if file {
                signals.push(Signal::CreateChildDocument {
                    id: id.into(),
                    document_type: get(input, "documentType").unwrap_or_default().into(),
                });
            }
            NodeChange::put(&node)?
        }
        "DELETE_NODE" => {
            if nodes.find(id).is_none() {
                refuse(format!("Node with id {id} not found"))?;
            }
            let mut cut = vec![id.to_owned()];
            cut.extend(nodes.descendants(id)?);
            for id in &cut {
                if nodes.find(id).is_some_and(Node::is_file) {
                    signals.push(Signal::DeleteChildDocument { id: id.clone() });
                }
            }
            NodeChange::Edit { put: vec![], cut }
        }
        "UPDATE_FILE" | "UPDATE_NODE" => {
            let Some(found) = nodes.find(id) else {
                return Ok(Asked::Changed(NodeChange::Edit {
                    put: vec![],
                    cut: vec![],
                }));
            };
            let mut node = found.value().map_err(invalid)?;
            let file = kind == "UPDATE_FILE" || found.is_file();
            // The parent only selects the folder for the name check.
            let parent = match &input["parentFolder"] {
                Value::Null => match found.parent() {
                    "" => "null".to_owned(),
                    parent => parent.to_owned(),
                },
                parent => canonical(parent)?,
            };
            let old = found.name();
            node["name"] = nodes
                .free_name(
                    get(input, "name").or(old.as_deref()).unwrap_or_default(),
                    &quoted(if file { "file" } else { "folder" }),
                    &parent,
                    Some(id),
                )
                .into();
            if kind == "UPDATE_FILE" {
                if let Some(document_type) = get(input, "documentType") {
                    node["documentType"] = document_type.into();
                }
            } else if input.get("parentFolder") == Some(&Value::Null) {
                node["parentFolder"] = Value::Null;
            }
            NodeChange::put(&node)?
        }
        "COPY_NODE" => {
            let source = get(input, "srcId").unwrap_or_default();
            let target = get(input, "targetId").unwrap_or_default();
            let Some(found) = nodes.find(source) else {
                return refuse(format!("Node with id {source} not found")).map_err(Into::into);
            };
            if nodes.find(target).is_some() {
                refuse(format!("Node with id {target} already exists"))?;
            }
            let parent = folder(get(input, "targetParentFolder"));
            let name = get(input, "targetName").filter(|name| !name.is_empty());
            let old = found.name();
            let name = nodes.free_name(
                name.or(old.as_deref()).unwrap_or_default(),
                found.kind(),
                &canonical(&parent)?,
                None,
            );
            let mut node = found.value().map_err(invalid)?;
            node["name"] = name.into();
            node["id"] = target.into();
            node["slug"] = target.into();
            node["parentFolder"] = parent;
            if found.is_file() {
                signals.push(Signal::CopyChildDocument {
                    id: source.into(),
                    new_id: target.into(),
                });
            }
            NodeChange::put(&node)?
        }
        "MOVE_NODE" => {
            let source = get(input, "srcFolder").unwrap_or_default();
            let target = get(input, "targetParentFolder");
            let Some(found) = nodes.find(source) else {
                return refuse(format!("Node with id {source} not found")).map_err(Into::into);
            };
            let parent = folder(target);
            // The moved node counts too, so a move to its own folder renames it.
            let old = found.name();
            let name = nodes.free_name(
                old.as_deref().unwrap_or_default(),
                found.kind(),
                &canonical(&parent)?,
                None,
            );
            if found.is_folder()
                && let below = nodes.descendants(source)?
                && target.is_some_and(|target| below.iter().any(|id| id == target))
            {
                refuse("Circular Reference Error: Cannot move a folder to one of its descendants")?;
            }
            let mut node = found.value().map_err(invalid)?;
            node["name"] = name.into();
            node["parentFolder"] = parent;
            NodeChange::put(&node)?
        }
        _ => return Ok(Asked::Other),
    };
    Ok(Asked::Changed(change))
}
