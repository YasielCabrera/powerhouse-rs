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
    DomainError, Model, ModelBuilder, ModelError, ModelType, Result, Signal, Transition, Value,
    json,
};
use serde::{Deserialize, Serialize};
use std::{cmp::Ordering, sync::OnceLock};

mod nodes;
use nodes::Asked;
pub use nodes::{Node as StoredNode, NodeChange, Nodes};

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

/// The actions that read or change the nodes.
const NODE_ACTIONS: [&str; 7] = [
    "ADD_FILE",
    "ADD_FOLDER",
    "UPDATE_FILE",
    "UPDATE_NODE",
    "MOVE_NODE",
    "COPY_NODE",
    "DELETE_NODE",
];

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
    fn key(id: &str) -> impl Iterator<Item = u32> {
        id.chars().filter_map(|c| match u8::try_from(c) {
            Ok(byte) if byte.is_ascii() => RANKS[usize::from(byte)].checked_sub(1).map(u32::from),
            _ => Some(ORDER.len() as u32 + c as u32),
        })
    }
    fn upper(id: &str) -> impl Iterator<Item = bool> {
        id.chars()
            .filter(|c| !c.is_ascii_control() || c.is_ascii_whitespace() || *c == '\u{b}')
            .map(|c| c.is_ascii_uppercase())
    }
    key(a).cmp(key(b)).then_with(|| upper(a).cmp(upper(b)))
}
/// The place of each ASCII character in `ORDER`, from 1. Zero has none.
const RANKS: [u8; 128] = {
    let mut ranks = [0; 128];
    let mut place = 0;
    while place < ORDER.len() {
        ranks[ORDER[place] as usize] = place as u8 + 1;
        ranks[ORDER[place].to_ascii_uppercase() as usize] = place as u8 + 1;
        place += 1;
    }
    ranks
};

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

/// Run one row on the state of the scope that the action names.
fn change(state: &mut Value, kind: &str, input: &Value) -> Change {
    match kind {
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

/// Check an action. `None` is an unknown one, which TypeScript ignores. The
/// scope of an action can be another one than its operation has.
fn checked<'a>(declared: &Model, action: &'a Value) -> Result<Option<&'a str>> {
    let kind = text(action, "type").unwrap_or_default();
    let Some(operation) = declared.operation(kind) else {
        return Ok(None);
    };
    let scope = text(operation, "scope").unwrap_or("global");
    declared.validate_input(scope, kind, &action["input"])?;
    Ok(Some(kind))
}

fn reduce(declared: &Model, state: &Value, action: &Value) -> Result<Transition> {
    let mut next = Transition::new(state.clone());
    let Some(kind) = checked(declared, action)? else {
        return Ok(next);
    };
    if !NODE_ACTIONS.contains(&kind) {
        change(&mut next.state, kind, &action["input"])?;
        return Ok(next);
    }
    nodes::check(kind, &action["input"])?;
    let Some(list) = state["nodes"].as_array() else {
        // The local scope has no nodes. This is V8's text for the row.
        refuse("(intermediate value)(intermediate value)(intermediate value) is not iterable")?;
        return Ok(next);
    };
    let mut list = Nodes::new(list)?;
    let mut signals = vec![];
    if let Asked::Changed(change) = nodes::change(&list, kind, &action["input"], &mut signals)? {
        list.apply(&change);
        next.state["nodes"] = list
            .values()
            .map_err(|e| ModelError::Invalid(e.to_string()))?;
    }
    next.dispatches = signals.iter().map(|signal| json!(signal)).collect();
    Ok(next)
}

/// The result of a row on a global state without its nodes.
#[derive(Debug, Default)]
pub struct Reduced {
    pub dispatches: Vec<Value>,
    /// Whether the row changed the state.
    pub changed: bool,
    /// What the row did to the nodes.
    pub change: Option<NodeChange>,
}
/// Run a row of the global scope as [`model`] does, with the nodes apart. The
/// work and the result are about the nodes that the row changes. After an
/// error, `rest` and `nodes` are as before.
pub fn reduce_apart(rest: &mut Value, nodes: &mut Nodes, action: &Value) -> Result<Reduced> {
    let mut reduced = Reduced::default();
    let Some(kind) = checked(declared()?, action)? else {
        return Ok(reduced);
    };
    let mut signals = vec![];
    match nodes::change(nodes, kind, &action["input"], &mut signals)? {
        Asked::Changed(change) => {
            reduced.changed = nodes.apply(&change);
            reduced.change = reduced.changed.then_some(change);
            reduced.dispatches = signals.iter().map(|signal| json!(signal)).collect();
        }
        Asked::Other => {
            // A refusal comes before the first change.
            change(rest, kind, &action["input"])?;
            reduced.changed = true;
        }
    }
    Ok(reduced)
}

/// Whether this is the model of this module. A package can bring its own model
/// with the same ID, and then only that one may reduce the drive.
pub fn is_native(model: &Model) -> bool {
    MODEL.get().is_some_and(|native| native.runs_as(model))
}

static DECLARED: OnceLock<Model> = OnceLock::new();
static MODEL: OnceLock<Model> = OnceLock::new();

pub fn model() -> Result<Model> {
    if MODEL.get().is_none() {
        let definition = declared()?.definition().clone();
        let model = Model::new(definition, 1, |state, action, _| {
            reduce(declared()?, state, action)
        })?;
        // Another thread can be first. Every caller then gets that one.
        let _ = MODEL.set(model.with_raw_dispatch());
    }
    MODEL
        .get()
        .cloned()
        .ok_or_else(|| ModelError::Host("the drive model did not start".into()))
}
fn declared() -> Result<&'static Model> {
    if let Some(declared) = DECLARED.get() {
        return Ok(declared);
    }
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
    Ok(DECLARED.get_or_init(|| declared))
}
