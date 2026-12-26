//! Drive nodes are derived from document operations and relationships. They
//! do not participate in the reducer checksum for a model's global state.
use anyhow::{Context, Result, ensure};
use ph_wire::{Action, DOCUMENT, validate_name};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

mod names;
mod tree;
pub use names::base;
pub use ph_system_models::{DRIVE, document_drive};
pub use tree::{About, Child, Live, NODE_ACTIONS, Placed, Row, Step, Tree, Turn, numbered, placed};
pub const CHILD: &str = "drive/child";
pub const FOLDER_ACTIONS: [&str; 3] = ["ADD_FOLDER", "UPDATE_FOLDER", "REMOVE_FOLDER"];

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Kind {
    File,
    Folder,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Node {
    pub id: String,
    pub name: String,
    pub drive_id: String,
    pub kind: Kind,
    pub parent_folder: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub document_type: Option<String>,
    /// When the node entered the drive, in milliseconds. It orders listings.
    #[serde(skip)]
    pub created: i64,
}

/// The nodes of one drive in the order that TypeScript lists them: by
/// creation, then by id.
#[derive(Debug, Clone, Default)]
pub struct Listing {
    nodes: Vec<Node>,
    index: BTreeMap<String, usize>,
}

impl FromIterator<Node> for Listing {
    fn from_iter<T: IntoIterator<Item = Node>>(nodes: T) -> Self {
        let mut nodes: Vec<_> = nodes.into_iter().collect();
        nodes.sort_by(|a, b| (a.created, &a.id).cmp(&(b.created, &b.id)));
        let index = nodes.iter().enumerate();
        let index = index.map(|(i, node)| (node.id.clone(), i)).collect();
        Self { nodes, index }
    }
}

impl Listing {
    pub fn get(&self, id: &str) -> Option<&Node> {
        self.index.get(id).map(|index| &self.nodes[*index])
    }
    /// None lists all nodes, Some(None) lists only the root.
    pub fn list(&self, parent: Option<Option<&str>>, kind: Option<Kind>) -> Vec<&Node> {
        self.nodes
            .iter()
            .filter(|n| {
                kind.is_none_or(|k| k == n.kind)
                    && parent.is_none_or(|p| p == n.parent_folder.as_deref())
            })
            .collect()
    }
    /// The node and everything below it. Concurrent moves can leave folders
    /// that contain each other, so a node counts once.
    pub fn descendants(&self, root: &str) -> Vec<&Node> {
        let mut by_parent = BTreeMap::<&str, Vec<&Node>>::new();
        for n in &self.nodes {
            if let Some(parent) = &n.parent_folder {
                by_parent.entry(parent).or_default().push(n)
            }
        }
        let mut visited = BTreeSet::new();
        let mut queue: VecDeque<_> = self.get(root).into_iter().collect();
        let mut result = vec![];
        while let Some(node) = queue.pop_front() {
            if visited.insert(&node.id) {
                result.push(node);
                if let Some(children) = by_parent.get(node.id.as_str()) {
                    queue.extend(children.iter().copied())
                }
            }
        }
        result
    }
}

pub fn add_folder(id: &str, name: &str, parent: Option<&str>) -> Action {
    Action::scoped(
        DOCUMENT,
        "ADD_FOLDER",
        json!({"folderId":id,"name":name,"parentFolderId":parent}),
    )
}
pub fn update_folder(id: &str, name: Option<&str>, parent: Option<Option<&str>>) -> Action {
    let mut input = json!({"folderId":id});
    if let Some(name) = name {
        input["name"] = name.into()
    }
    if let Some(parent) = parent {
        input["parentFolderId"] = json!(parent)
    }
    Action::scoped(DOCUMENT, "UPDATE_FOLDER", input)
}
pub fn remove_folder(id: &str) -> Action {
    Action::scoped(DOCUMENT, "REMOVE_FOLDER", json!({"folderId":id}))
}
pub fn metadata(model: &str, parent: Option<&str>) -> Value {
    json!({"kind":"file","parentFolderId":parent,"documentType":model})
}
pub fn collection(drive_id: &str, branch: &str) -> String {
    format!("drive.{branch}.{drive_id}")
}

/// TypeScript's DriveCollectionId splits at the last dot. A branch can
/// contain dots, while a document id is a single final component.
pub fn parse_collection(key: &str) -> Result<(&str, &str)> {
    ensure!(key.len() <= 1024, "oversized collection identifier");
    let (branch, drive) = key
        .strip_prefix("drive.")
        .and_then(|rest| rest.rsplit_once('.'))
        .context("InvalidCollectionError")?;
    validate_name(branch)?;
    validate_name(drive)?;
    Ok((drive, branch))
}
