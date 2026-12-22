//! The drive that TypeScript's `client.drives.create` and Connect make.
//!
//! TypeScript ships this model in its older stored format, as it does for the
//! Reactor Drive, so no declaration can be loaded here. This is a separate
//! implementation of that one model. It has to store the same bytes as
//! `packages/shared/document-drive/src/reducers` for every row, including the
//! rows that TypeScript refuses. `interop/drive-cases.json` holds the rows of
//! a real TypeScript Reactor.
//!
//! Node records belong to the model and do not grant access to any document.
//! File dispatches are requests to the application, never implicit permission
//! to create, clone, or erase arbitrary children.
use super::{Availability, Icon, Name};
use ph_model::{
    DomainError, Model, ModelBuilder, ModelType, Result, Signal, Transition, Value, json,
};
use serde::{Deserialize, Serialize};
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

pub const ID: &str = "powerhouse/document-drive";

/// A node as TypeScript stores it. The state has no type name, and a folder
/// that UPDATE_FILE touched can have a document type.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Record {
    pub id: String,
    pub name: String,
    pub kind: String,
    pub parent_folder: Option<String>,
    pub document_type: Option<String>,
}

/// The nodes in a drive's global state.
pub fn records(global: &Value) -> Result<Vec<Record>> {
    Vec::deserialize(&global["nodes"]).map_err(|e| ph_model::ModelError::Invalid(e.to_string()))
}

// The types below only declare the model. `reduce` works on the stored JSON,
// because TypeScript keeps keys on a node that the declaration does not have.
#[derive(Default, Serialize, Deserialize, ModelType)]
pub struct State {
    pub name: String,
    #[ph(
        deprecated = "Use the reactor-drive subgraph (`reactorDrive.rootNodes`, `ReactorDriveFolderNode.children`) for paged listings."
    )]
    pub nodes: Vec<Node>,
    pub icon: Option<String>,
}

#[derive(Clone, Serialize, Deserialize, ModelType)]
#[serde(tag = "__typename")]
pub enum Node {
    FolderNode(FolderNode),
    FileNode(FileNode),
}
#[derive(Clone, Serialize, Deserialize, ModelType)]
#[serde(rename_all = "camelCase")]
pub struct FolderNode {
    pub id: String,
    pub name: String,
    pub kind: String,
    pub parent_folder: Option<String>,
}
#[derive(Clone, Serialize, Deserialize, ModelType)]
#[serde(rename_all = "camelCase")]
pub struct FileNode {
    pub id: String,
    pub name: String,
    pub kind: String,
    pub document_type: String,
    pub parent_folder: Option<String>,
}

#[derive(Serialize, Deserialize, ModelType)]
#[serde(rename_all = "camelCase")]
pub struct Local {
    pub sharing_type: Option<String>,
    pub listeners: Vec<Listener>,
    pub triggers: Vec<Trigger>,
    pub available_offline: bool,
}
#[derive(Serialize, Deserialize, ModelType)]
#[serde(rename_all = "camelCase")]
pub struct ListenerFilter {
    pub document_type: Option<Vec<String>>,
    #[ph(scalar = "ID")]
    pub document_id: Option<Vec<String>>,
    pub scope: Option<Vec<String>>,
    pub branch: Option<Vec<String>>,
}
#[derive(Serialize, Deserialize, ModelType)]
pub enum TransmitterType {
    Internal,
    SwitchboardPush,
    PullResponder,
    SecureConnect,
    MatrixConnect,
    RESTWebhook,
}
#[derive(Serialize, Deserialize, ModelType)]
#[serde(rename_all = "camelCase")]
pub struct ListenerCallInfo {
    pub transmitter_type: Option<TransmitterType>,
    pub name: Option<String>,
    pub data: Option<String>,
}
#[derive(Serialize, Deserialize, ModelType)]
#[serde(rename_all = "camelCase")]
pub struct Listener {
    #[ph(scalar = "ID")]
    pub listener_id: String,
    pub label: Option<String>,
    pub block: bool,
    pub system: bool,
    pub filter: ListenerFilter,
    pub call_info: Option<ListenerCallInfo>,
}
#[derive(Serialize, Deserialize, ModelType)]
pub enum TriggerType {
    PullResponder,
}
#[derive(Serialize, Deserialize, ModelType)]
#[serde(rename_all = "camelCase")]
pub struct PullResponderTriggerData {
    #[ph(scalar = "ID")]
    pub listener_id: String,
    pub url: String,
    pub interval: String,
}
#[derive(Serialize, Deserialize, ModelType)]
#[serde(tag = "__typename")]
pub enum TriggerData {
    PullResponderTriggerData(PullResponderTriggerData),
}
#[derive(Serialize, Deserialize, ModelType)]
pub struct Trigger {
    #[ph(scalar = "ID")]
    pub id: String,
    pub r#type: TriggerType,
    pub data: Option<TriggerData>,
}

#[derive(Deserialize, ModelType)]
#[serde(rename_all = "camelCase")]
pub struct AddFile {
    #[ph(scalar = "ID")]
    pub id: String,
    pub name: String,
    pub document_type: String,
    #[ph(scalar = "ID")]
    pub parent_folder: Option<String>,
}
#[derive(Deserialize, ModelType)]
#[serde(rename_all = "camelCase")]
pub struct AddFolder {
    #[ph(scalar = "ID")]
    pub id: String,
    pub name: String,
    #[ph(scalar = "ID")]
    pub parent_folder: Option<String>,
}
#[derive(Deserialize, ModelType)]
pub struct DeleteNode {
    #[ph(scalar = "ID")]
    pub id: String,
}
#[derive(Deserialize, ModelType)]
#[serde(rename_all = "camelCase")]
pub struct UpdateFile {
    #[ph(scalar = "ID")]
    pub id: String,
    #[ph(scalar = "ID")]
    pub parent_folder: Option<String>,
    pub name: Option<String>,
    pub document_type: Option<String>,
}
#[derive(Deserialize, ModelType)]
#[serde(rename_all = "camelCase")]
pub struct UpdateNode {
    #[ph(scalar = "ID")]
    pub id: String,
    #[ph(scalar = "ID")]
    pub parent_folder: Option<String>,
    pub name: Option<String>,
}
#[derive(Deserialize, ModelType)]
#[serde(rename_all = "camelCase")]
pub struct CopyNode {
    #[ph(scalar = "ID")]
    pub src_id: String,
    #[ph(scalar = "ID")]
    pub target_id: String,
    pub target_name: Option<String>,
    #[ph(scalar = "ID")]
    pub target_parent_folder: Option<String>,
}
#[derive(Deserialize, ModelType)]
#[serde(rename_all = "camelCase")]
pub struct MoveNode {
    #[ph(scalar = "ID")]
    pub src_folder: String,
    #[ph(scalar = "ID")]
    pub target_parent_folder: Option<String>,
}
#[derive(Deserialize, ModelType)]
pub struct SharingType {
    pub r#type: String,
}
#[derive(Deserialize, ModelType)]
pub struct AddListener {
    pub listener: Listener,
}
#[derive(Deserialize, ModelType)]
#[serde(rename_all = "camelCase")]
pub struct RemoveListener {
    pub listener_id: String,
}
#[derive(Deserialize, ModelType)]
#[ph(name = "TriggerInput")]
pub struct TriggerInput {
    #[ph(scalar = "ID")]
    pub id: String,
    pub r#type: TriggerType,
    pub data: Option<PullResponderTriggerData>,
}
#[derive(Deserialize, ModelType)]
pub struct AddTrigger {
    pub trigger: TriggerInput,
}
#[derive(Deserialize, ModelType)]
#[serde(rename_all = "camelCase")]
pub struct RemoveTrigger {
    pub trigger_id: String,
}

type Change<T = ()> = std::result::Result<T, DomainError>;

/// TypeScript throws a plain `Error`, whose name is `Error`.
fn refuse<T>(reason: impl Into<String>) -> Change<T> {
    Err(DomainError::new("INVALID_DRIVE_CHANGE", reason))
}

/// Punctuation, digits and letters in the order of `localeCompare`.
const ORDER: &[u8] =
    b"\t\n\x0b\x0c\r _-,;:!?.'\"()[]{}@*/\\&#%`^+<=>|~$0123456789abcdefghijklmnopqrstuvwxyz";

/// Compare node ids as `localeCompare` does in an English locale. Generated
/// ids are ASCII. Other characters sort after ASCII, by code point.
fn compare_ids(a: &str, b: &str) -> Ordering {
    let key = |id: &str| -> Vec<usize> {
        id.chars()
            .filter_map(|c| match u8::try_from(c) {
                Ok(byte) if byte.is_ascii() => {
                    ORDER.iter().position(|o| *o == byte.to_ascii_lowercase())
                }
                _ => Some(ORDER.len() + c as usize),
            })
            .collect()
    };
    let upper = |id: &str| -> Vec<bool> {
        id.chars()
            .filter(|c| !c.is_ascii_control() || c.is_ascii_whitespace() || *c == '\u{b}')
            .map(|c| c.is_ascii_uppercase())
            .collect()
    };
    key(a).cmp(&key(b)).then_with(|| upper(a).cmp(&upper(b)))
}

fn check_name(name: &str) -> Change {
    // JavaScript trims U+FEFF and keeps U+0085.
    let space = |c: char| c == '\u{feff}' || (c.is_whitespace() && c != '\u{85}');
    if name.chars().all(space) || name.chars().any(|c| c.is_ascii_control()) {
        return refuse(format!(
            "Invalid name: '{name}'. Names must not be empty or contain control characters."
        ));
    }
    Ok(())
}

/// The number after `name (copy)`, or 1 when it has none.
fn copy_number(name: &str, base: &str) -> Option<f64> {
    let rest = name.strip_prefix(base)?.strip_prefix(" (copy)")?;
    if rest.is_empty() {
        return Some(1.0);
    }
    let digits = rest.strip_prefix(' ')?;
    (!digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()))
        .then(|| digits.parse().ok())?
}

fn text<'a>(value: &'a Value, key: &str) -> Option<&'a str> {
    value[key].as_str()
}

/// `value || null`
fn folder(value: Option<&str>) -> Value {
    json!(value.filter(|id| !id.is_empty()))
}

/// Accepted rows build the new node list here and install it sorted.
struct Nodes(Vec<Value>);

impl Nodes {
    fn read(state: &Value) -> Change<Self> {
        match state["nodes"].as_array() {
            Some(nodes) => Ok(Self(nodes.clone())),
            // The local scope has no nodes. This is V8's text for the row.
            None => refuse(
                "(intermediate value)(intermediate value)(intermediate value) is not iterable",
            ),
        }
    }
    fn write(mut self, state: &mut Value) {
        self.0
            .sort_by(|a, b| compare_ids(text(a, "id").unwrap_or(""), text(b, "id").unwrap_or("")));
        state["nodes"] = self.0.into();
    }
    fn find(&self, id: &str) -> Option<&Value> {
        self.0.iter().find(|n| n["id"] == id)
    }
    /// The name, or a numbered copy of it when a node of the same kind in the
    /// target folder has that name. `except` leaves one node out.
    fn free_name(&self, name: &str, kind: &Value, parent: &Value, except: Option<&str>) -> String {
        let parent = if *parent == "" { &Value::Null } else { parent };
        let taken: Vec<_> = self
            .0
            .iter()
            .filter(|n| except.is_none_or(|id| n["id"] != id))
            .filter(|n| n.get("parentFolder") == Some(parent) && n["kind"] == *kind)
            .filter_map(|n| text(n, "name"))
            .collect();
        if !taken.contains(&name) {
            return name.to_owned();
        }
        let last = taken
            .iter()
            .filter_map(|other| copy_number(other, name))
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
            Enter(&'a str),
            Leave(&'a str),
        }
        let mut children = BTreeMap::<&str, Vec<&str>>::new();
        for node in &self.0 {
            if let (Some(parent), Some(id)) = (text(node, "parentFolder"), text(node, "id")) {
                children.entry(parent).or_default().push(id);
            }
        }
        let (mut found, mut path) = (vec![], BTreeSet::new());
        let mut visits = vec![Visit::Enter(id)];
        while let Some(visit) = visits.pop() {
            match visit {
                Visit::Leave(id) => {
                    path.remove(id);
                }
                Visit::Enter(id) => {
                    if !path.insert(id) {
                        // TypeScript recurses until the stack of V8 is full.
                        return refuse("Maximum call stack size exceeded");
                    }
                    visits.push(Visit::Leave(id));
                    let below = children.get(id).map(Vec::as_slice).unwrap_or_default();
                    found.extend(below.iter().map(|id| (*id).to_owned()));
                    visits.extend(below.iter().rev().map(|id| Visit::Enter(id)));
                }
            }
        }
        Ok(found)
    }
}

/// Run one row on the state of the scope that the action names.
fn change(state: &mut Value, kind: &str, input: &Value, signals: &mut Vec<Signal>) -> Change {
    let get = |key: &str| text(input, key);
    let id = get("id").unwrap_or_default();
    match kind {
        "ADD_FILE" | "ADD_FOLDER" => {
            let mut nodes = Nodes::read(state)?;
            if nodes.find(id).is_some() {
                return refuse(format!("Node with id {id} already exists!"));
            }
            let name = get("name").unwrap_or_default();
            check_name(name)?;
            let file = kind == "ADD_FILE";
            let kind = json!(if file { "file" } else { "folder" });
            // A folder keeps every key of its input.
            let mut node = if file {
                json!({"id":id,"documentType":input["documentType"]})
            } else {
                input.clone()
            };
            node["name"] = nodes
                .free_name(name, &kind, &folder(get("parentFolder")), None)
                .into();
            node["kind"] = kind;
            node["parentFolder"] = input["parentFolder"].clone();
            nodes.0.push(node);
            nodes.write(state);
            if file {
                signals.push(Signal::CreateChildDocument {
                    id: id.into(),
                    document_type: get("documentType").unwrap_or_default().into(),
                });
            }
        }
        "DELETE_NODE" => {
            let mut nodes = Nodes::read(state)?;
            if nodes.find(id).is_none() {
                return refuse(format!("Node with id {id} not found"));
            }
            let mut removed = vec![id.to_owned()];
            removed.extend(nodes.descendants(id)?);
            for id in &removed {
                if nodes.find(id).is_some_and(|n| n["kind"] == "file") {
                    signals.push(Signal::DeleteChildDocument { id: id.clone() });
                }
            }
            let removed: BTreeSet<_> = removed.iter().map(String::as_str).collect();
            nodes
                .0
                .retain(|n| !text(n, "id").is_some_and(|id| removed.contains(id)));
            nodes.write(state);
        }
        "UPDATE_FILE" | "UPDATE_NODE" => {
            if let Some(name) = get("name").filter(|name| !name.is_empty()) {
                check_name(name)?;
            }
            let mut nodes = Nodes::read(state)?;
            if let Some(index) = nodes.0.iter().position(|n| n["id"] == id) {
                let mut node = nodes.0[index].clone();
                let file = kind == "UPDATE_FILE" || node["kind"] == "file";
                // The parent only selects the folder for the name check.
                let parent = match &input["parentFolder"] {
                    Value::Null => &node["parentFolder"],
                    parent => parent,
                };
                node["name"] = nodes
                    .free_name(
                        get("name").or(text(&node, "name")).unwrap_or_default(),
                        &json!(if file { "file" } else { "folder" }),
                        parent,
                        Some(id),
                    )
                    .into();
                if kind == "UPDATE_FILE" {
                    if let Some(document_type) = get("documentType") {
                        node["documentType"] = document_type.into();
                    }
                } else if input.get("parentFolder") == Some(&Value::Null) {
                    node["parentFolder"] = Value::Null;
                }
                nodes.0[index] = node;
            }
            nodes.write(state);
        }
        "COPY_NODE" => {
            let mut nodes = Nodes::read(state)?;
            let (source, target) = (
                get("srcId").unwrap_or_default(),
                get("targetId").unwrap_or_default(),
            );
            let Some(mut node) = nodes.find(source).cloned() else {
                return refuse(format!("Node with id {source} not found"));
            };
            if nodes.find(target).is_some() {
                return refuse(format!("Node with id {target} already exists"));
            }
            let parent = folder(get("targetParentFolder"));
            let name = get("targetName").filter(|name| !name.is_empty());
            node["name"] = nodes
                .free_name(
                    name.or(text(&node, "name")).unwrap_or_default(),
                    &node["kind"],
                    &parent,
                    None,
                )
                .into();
            node["id"] = target.into();
            node["slug"] = target.into();
            node["parentFolder"] = parent;
            if node["kind"] == "file" {
                signals.push(Signal::CopyChildDocument {
                    id: source.into(),
                    new_id: target.into(),
                });
            }
            nodes.0.push(node);
            nodes.write(state);
        }
        "MOVE_NODE" => {
            let source = get("srcFolder").unwrap_or_default();
            let target = get("targetParentFolder");
            if target == Some(source) {
                return refuse(
                    "Circular Reference Error: Attempting to move a node to its current parent folder",
                );
            }
            let mut nodes = Nodes::read(state)?;
            let Some(index) = nodes.0.iter().position(|n| n["id"] == source) else {
                return refuse(format!("Node with id {source} not found"));
            };
            let node = &nodes.0[index];
            let parent = folder(target);
            // The moved node counts too, so a move to its own folder renames it.
            let name = nodes.free_name(
                text(node, "name").unwrap_or_default(),
                &node["kind"],
                &parent,
                None,
            );
            if node["kind"] == "folder"
                && let below = nodes.descendants(source)?
                && target.is_some_and(|target| below.iter().any(|id| id == target))
            {
                return refuse(
                    "Circular Reference Error: Cannot move a folder to one of its descendants",
                );
            }
            nodes.0[index]["name"] = name.into();
            nodes.0[index]["parentFolder"] = parent;
            nodes.write(state);
        }
        "SET_DRIVE_NAME" => state["name"] = input["name"].clone(),
        "SET_DRIVE_ICON" => state["icon"] = input["icon"].clone(),
        "SET_SHARING_TYPE" => state["sharingType"] = input["type"].clone(),
        "SET_AVAILABLE_OFFLINE" => state["availableOffline"] = input["availableOffline"].clone(),
        "ADD_LISTENER" => {
            let new = &input["listener"];
            let id = &new["listenerId"];
            let listeners = list(state, "listeners", "find")?;
            if listeners.iter().any(|l| l["listenerId"] == *id) {
                return refuse(format!(
                    "A listener with Id: {} already exists",
                    id.as_str().unwrap_or_default()
                ));
            }
            let (filter, call) = (&new["filter"], &new["callInfo"]);
            listeners.push(json!({
                "listenerId":id,"label":new["label"],"block":new["block"],"system":new["system"],
                "filter":{"documentType":filter["documentType"],"documentId":filter["documentId"],
                    "scope":filter["scope"],"branch":filter["branch"]},
                "callInfo":call.is_object().then(||json!({"transmitterType":call["transmitterType"],
                    "name":call["name"],"data":call["data"]})),
            }));
        }
        "REMOVE_LISTENER" => list(state, "listeners", "filter")?
            .retain(|listener| listener["listenerId"] != input["listenerId"]),
        "ADD_TRIGGER" => {
            let new = &input["trigger"];
            let id = &new["id"];
            let triggers = list(state, "triggers", "find")?;
            if triggers.iter().any(|t| t["id"] == *id) {
                return refuse(format!(
                    "A trigger with Id: {} already exists",
                    id.as_str().unwrap_or_default()
                ));
            }
            triggers.push(json!({"id":id,"type":new["type"],"data":new["data"]}));
        }
        "REMOVE_TRIGGER" => {
            list(state, "triggers", "filter")?.retain(|trigger| trigger["id"] != input["triggerId"])
        }
        _ => {}
    }
    Ok(())
}

/// The global scope has no listeners and triggers. This is V8's text for it.
fn list<'a>(state: &'a mut Value, key: &str, method: &str) -> Change<&'a mut Vec<Value>> {
    match state.get_mut(key).and_then(Value::as_array_mut) {
        Some(list) => Ok(list),
        None => refuse(format!(
            "Cannot read properties of undefined (reading '{method}')"
        )),
    }
}

fn reduce(declared: &Model, state: &Value, action: &Value) -> Result<Transition> {
    let mut next = Transition::new(state.clone());
    let kind = text(action, "type").unwrap_or_default();
    // TypeScript ignores an unknown action and checks the input of the others.
    // The scope is whatever the action names.
    let Some(operation) = declared.operation(kind) else {
        return Ok(next);
    };
    let scope = text(operation, "scope").unwrap_or("global");
    declared.validate_input(scope, kind, &action["input"])?;
    let mut signals = vec![];
    change(&mut next.state, kind, &action["input"], &mut signals)?;
    next.dispatches = signals.iter().map(|signal| json!(signal)).collect();
    Ok(next)
}

pub fn model() -> Result<Model> {
    let declared = ModelBuilder::new(ID, "DocumentDrive", 1, State::default())
        .author("Powerhouse Inc")
        .website("https://www.powerhouse.inc/")
        .extension("phdd")
        .description("The drive of Connect, with ordered node records and device settings.")
        .local_state(Local {
            sharing_type: Some("private".into()),
            listeners: vec![],
            triggers: vec![],
            available_offline: false,
        })
        .global::<AddFile>("Node", "addFile", |_, _, _| Ok(()))
        .global::<AddFolder>("Node", "addFolder", |_, _, _| Ok(()))
        .global::<DeleteNode>("Node", "deleteNode", |_, _, _| Ok(()))
        .global::<UpdateFile>("Node", "updateFile", |_, _, _| Ok(()))
        .global::<UpdateNode>("Node", "updateNode", |_, _, _| Ok(()))
        .global::<CopyNode>("Node", "copyNode", |_, _, _| Ok(()))
        .global::<MoveNode>("Node", "moveNode", |_, _, _| Ok(()))
        .global::<Name>("Drive", "setDriveName", |_, _, _| Ok(()))
        .global::<Icon>("Drive", "setDriveIcon", |_, _, _| Ok(()))
        .local::<SharingType>("Drive", "setSharingType", |_, _, _| Ok(()))
        .local::<Availability>("Drive", "setAvailableOffline", |_, _, _| Ok(()))
        .local::<AddListener>("Drive", "addListener", |_, _, _| Ok(()))
        .local::<RemoveListener>("Drive", "removeListener", |_, _, _| Ok(()))
        .local::<AddTrigger>("Drive", "addTrigger", |_, _, _| Ok(()))
        .local::<RemoveTrigger>("Drive", "removeTrigger", |_, _, _| Ok(()))
        .build()?;
    let definition = declared.definition().clone();
    let model = Model::new(definition, 1, move |state, action, _| {
        reduce(&declared, state, action)
    })?;
    Ok(model.with_raw_dispatch())
}
