//! Executable code-first DocumentDrive. Its public inputs follow the structured
//! corpus declaration in Powerhouse. The corpus supplies no reducer behavior.
//! Explicitly pin this implementation on both peers (native Rust or Wasm).
//! New applications normally use ReactorDrive's relationship projection.
//!
//! Node records here belong to the model, and do not grant access to any
//! documents. File dispatches are requests to the application, never implicit
//! permission to create, clone, or erase arbitrary children.
use super::{Availability, Icon, Name};
use ph_model::{DomainError, Model, ModelBuilder, ModelType, ReducerContext, Result, Signal};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

pub const ID: &str = "powerhouse/document-drive";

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
fn invalid(reason: &str) -> DomainError {
    DomainError::new("INVALID_DRIVE_CHANGE", reason)
}
fn required(value: &str) -> Change {
    if value.trim().is_empty() {
        Err(invalid("Expected a nonempty value"))
    } else {
        Ok(())
    }
}
impl Node {
    pub fn id(&self) -> &str {
        match self {
            Self::FileNode(n) => &n.id,
            Self::FolderNode(n) => &n.id,
        }
    }
    pub fn parent(&self) -> Option<&str> {
        match self {
            Self::FileNode(n) => n.parent_folder.as_deref(),
            Self::FolderNode(n) => n.parent_folder.as_deref(),
        }
    }
    fn rename(&mut self, name: String) -> Change {
        required(&name)?;
        match self {
            Self::FileNode(n) => n.name = name,
            Self::FolderNode(n) => n.name = name,
        }
        Ok(())
    }
    fn place(&mut self, target: Option<String>) {
        match self {
            Self::FileNode(n) => n.parent_folder = target,
            Self::FolderNode(n) => n.parent_folder = target,
        }
    }
}
impl State {
    fn position(&self, id: &str) -> Change<usize> {
        self.nodes
            .iter()
            .position(|n| n.id() == id)
            .ok_or_else(|| invalid("Missing node"))
    }
    fn validate_target(&self, id: &str, parent: Option<&str>) -> Change {
        let mut seen = BTreeSet::new();
        let mut current = parent;
        while let Some(key) = current {
            if key == id || !seen.insert(key) {
                return Err(invalid("Folder cycle"));
            }
            let Node::FolderNode(folder) = &self.nodes[self.position(key)?] else {
                return Err(invalid("Expected a folder"));
            };
            current = folder.parent_folder.as_deref();
        }
        Ok(())
    }
    fn insert(&mut self, node: Node) -> Change {
        required(node.id())?;
        if self.nodes.iter().any(|n| n.id() == node.id()) {
            return Err(invalid("Duplicate node ID"));
        }
        self.validate_target(node.id(), node.parent())?;
        self.nodes.push(node);
        Ok(())
    }
    fn change(
        &mut self,
        id: String,
        name: Option<String>,
        parent: Option<Option<String>>,
    ) -> Change {
        let idx = self.position(&id)?;
        if let Some(target) = parent {
            self.validate_target(&id, target.as_deref())?;
            self.nodes[idx].place(target);
        }
        if let Some(name) = name {
            self.nodes[idx].rename(name)?;
        }
        Ok(())
    }
    fn delete(&mut self, id: String, ctx: &mut ReducerContext<'_>) -> Change {
        self.position(&id)?;
        let mut children = BTreeMap::<_, Vec<_>>::new();
        for n in &self.nodes {
            if let Some(parent) = n.parent() {
                children.entry(parent).or_default().push(n.id());
            }
        }
        let mut ids = BTreeSet::new();
        let mut pending = vec![id.as_str()];
        while let Some(next) = pending.pop() {
            if ids.insert(next.to_owned())
                && let Some(list) = children.remove(next)
            {
                pending.extend(list);
            }
        }
        self.nodes.retain(|n| {
            if !ids.contains(n.id()) {
                return true;
            }
            if let Node::FileNode(file) = n {
                ctx.signal(Signal::DeleteChildDocument {
                    id: file.id.clone(),
                });
            }
            false
        });
        Ok(())
    }
}
fn specified(ctx: &ReducerContext<'_>, key: &str) -> bool {
    ctx.action["input"].get(key).is_some()
}

pub fn model() -> Result<Model> {
    let mut builder=ModelBuilder::new(ID,"DocumentDrive",1,State::default())
        .author("Powerhouse Inc").website("https://www.powerhouse.inc/").extension("phdd")
        .description("Code-first drive with ordered node records and device settings.")
        .local_state(Local{sharing_type:Some("private".into()),listeners:vec![],triggers:vec![],available_offline:false})
        .global::<AddFile>("Node","addFile",|s,i,ctx|{
            required(&i.name)?;
            required(&i.document_type)?;
            s.insert(Node::FileNode(FileNode{id:i.id.clone(),name:i.name,kind:"file".into(),document_type:i.document_type.clone(),parent_folder:i.parent_folder}))?;
            ctx.signal(Signal::CreateChildDocument{id:i.id,document_type:i.document_type});
            Ok(())
        })
        .global::<AddFolder>("Node","addFolder",|s,i,_|{
            required(&i.name)?;
            s.insert(Node::FolderNode(FolderNode{id:i.id,name:i.name,kind:"folder".into(),parent_folder:i.parent_folder}))
        })
        .global::<DeleteNode>("Node","deleteNode",|s,i,c|s.delete(i.id,c))
        .global::<UpdateFile>("Node","updateFile",|s,i,ctx|{
            let index=s.position(&i.id)?;
            let Node::FileNode(file)=&mut s.nodes[index]else{return Err(invalid("Expected a file"))};
            if let Some(ty)=i.document_type{required(&ty)?;file.document_type=ty;}
            s.change(i.id,i.name,specified(ctx,"parentFolder").then_some(i.parent_folder))
        })
        .global::<UpdateNode>("Node","updateNode",|s,i,ctx|s.change(i.id,i.name,specified(ctx,"parentFolder").then_some(i.parent_folder)))
        .global::<CopyNode>("Node","copyNode",|s,i,ctx|{
            let mut node=s.nodes[s.position(&i.src_id)?].clone();
            match &mut node{
                Node::FileNode(file)=>{
                    ctx.signal(Signal::CopyChildDocument{id:i.src_id,new_id:i.target_id.clone()});
                    file.id=i.target_id;
                }
                Node::FolderNode(folder)=>folder.id=i.target_id,
            }
            if let Some(name)=i.target_name{node.rename(name)?;}
            if specified(ctx,"targetParentFolder"){node.place(i.target_parent_folder);}
            s.insert(node)
        })
        .global::<MoveNode>("Node","moveNode",|s,i,_|s.change(i.src_folder,None,Some(i.target_parent_folder)))
        .global::<Name>("Drive","setDriveName",|s,i,_|{s.name=i.name;Ok(())})
        .global::<Icon>("Drive","setDriveIcon",|s,i,_|{s.icon=i.icon;Ok(())})
        .local::<SharingType>("Drive","setSharingType",|s,i,_|{s.sharing_type=Some(i.r#type);Ok(())})
        .local::<Availability>("Drive","setAvailableOffline",|s,i,_|{s.available_offline=i.available_offline;Ok(())})
        .local::<AddListener>("Drive","addListener",|s,i,_|{
            required(&i.listener.listener_id)?;
            if s.listeners.iter().any(|l|l.listener_id==i.listener.listener_id){return Err(invalid("Duplicate listener"));}
            s.listeners.push(i.listener);Ok(())
        })
        .local::<RemoveListener>("Drive","removeListener",|s,i,_|{
            s.listeners.retain(|l|l.listener_id!=i.listener_id);
            s.triggers.retain(|t|!matches!(&t.data,Some(TriggerData::PullResponderTriggerData(d)) if d.listener_id==i.listener_id));
            Ok(())
        })
        .local::<AddTrigger>("Drive","addTrigger",|s,i,_|{
            let t=i.trigger;
            required(&t.id)?;
            if s.triggers.iter().any(|v|v.id==t.id){return Err(invalid("Duplicate trigger"));}
            if let Some(info)=&t.data&&!s.listeners.iter().any(|l|l.listener_id==info.listener_id){return Err(invalid("Missing listener"));}
            s.triggers.push(Trigger{id:t.id,r#type:t.r#type,data:t.data.map(TriggerData::PullResponderTriggerData)});
            Ok(())
        })
        .local::<RemoveTrigger>("Drive","removeTrigger",|s,i,_|{s.triggers.retain(|v|v.id!=i.trigger_id);Ok(())});
    for op in [
        "addFile",
        "addFolder",
        "deleteNode",
        "updateFile",
        "updateNode",
        "copyNode",
        "moveNode",
        "addListener",
        "addTrigger",
    ] {
        builder = builder.error(op, "InvalidDriveChange", "INVALID_DRIVE_CHANGE");
    }
    builder.build()
}

#[cfg(test)]
mod tests {
    use super::*;
    use ph_model::{ModelError, Value, json};

    #[test]
    fn cycles_duplicates_and_unknown_parents_do_not_modify_previous_state() -> Result<()> {
        let drive = model()?;
        let apply = |state: &Value, kind: &str, input: Value| {
            drive.reduce(
                state,
                &json!({"scope":"global","type":kind,"input":input}),
                &Value::Null,
            )
        };
        let a = apply(
            drive.initial("global"),
            "ADD_FOLDER",
            json!({"id":"a","name":"A"}),
        )?;
        let b = apply(
            &a.state,
            "ADD_FOLDER",
            json!({"id":"b","name":"B","parentFolder":"a"}),
        )?;
        for (kind, input) in [
            (
                "MOVE_NODE",
                json!({"srcFolder":"a","targetParentFolder":"b"}),
            ),
            (
                "UPDATE_NODE",
                json!({"id":"a","parentFolder":"a","name":"Broken"}),
            ),
            ("ADD_FOLDER", json!({"id":"a","name":"A"})),
            (
                "ADD_FILE",
                json!({"id":"file","name":"Doc","parentFolder":"no","documentType":"test/board"}),
            ),
            ("COPY_NODE", json!({"srcId":"a","targetId":"b"})),
        ] {
            assert!(
                matches!(apply(&b.state,kind,input),Err(ModelError::Domain(e)) if e.code=="INVALID_DRIVE_CHANGE")
            );
        }
        assert_eq!(b.state["nodes"][0]["name"], "A");
        assert_eq!(b.state["nodes"][1]["parentFolder"], "a");
        Ok(())
    }
}
