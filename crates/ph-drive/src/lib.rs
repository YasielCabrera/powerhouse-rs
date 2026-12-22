//! Drive nodes are derived from document operations and relationships. They
//! do not participate in the reducer checksum for a model's global state.
use anyhow::{Context, Result, bail, ensure};
use ph_wire::{Action, DOCUMENT, validate_name};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

pub use ph_system_models::{DRIVE, document_drive};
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
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Folders(pub BTreeMap<String, Node>);

fn parent(input: &Value) -> Result<Option<String>> {
    match &input["parentFolderId"] {
        Value::Null => Ok(None),
        Value::String(id) => {
            validate_name(id)?;
            Ok(Some(id.clone()))
        }
        _ => bail!("invalid folder parent"),
    }
}

impl Folders {
    pub fn apply(&mut self, drive: &str, a: &Action) -> Result<()> {
        let id = a.input["folderId"]
            .as_str()
            .context("folder id is required")?;
        validate_name(id)?;
        let existing = self.0.get(id);
        let name = a.input["name"].as_str();
        match a.kind.as_str() {
            "REMOVE_FOLDER" => {
                self.0.remove(id);
                for node in self
                    .0
                    .values_mut()
                    .filter(|n| n.parent_folder.as_deref() == Some(id))
                {
                    node.parent_folder = None;
                }
                return Ok(());
            }
            "ADD_FOLDER" => ensure!(existing.is_none(), "FolderAlreadyExistsError"),
            "UPDATE_FOLDER" => ensure!(existing.is_some(), "FolderNotFoundError"),
            _ => bail!("invalid folder action"),
        }
        let name = name
            .or_else(|| existing.map(|v| v.name.as_str()))
            .context("folder name is required")?;
        ensure!(!name.trim().is_empty(), "missing folder name");
        let next = if a.input.get("parentFolderId").is_some() {
            parent(&a.input)?
        } else {
            existing.and_then(|n| n.parent_folder.clone())
        };
        let mut cursor = next.as_deref();
        let mut seen = BTreeSet::new();
        while let Some(value) = cursor {
            ensure!(value != id && seen.insert(value), "FolderCycleError");
            cursor = self
                .0
                .get(value)
                .context("FolderNotFoundError")?
                .parent_folder
                .as_deref();
        }
        self.0.insert(
            id.into(),
            Node {
                id: id.into(),
                kind: Kind::Folder,
                drive_id: drive.into(),
                name: name.into(),
                parent_folder: next,
                document_type: None,
            },
        );
        Ok(())
    }

    pub fn listing(&self) -> Listing {
        Listing {
            nodes: self.0.clone(),
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct Listing {
    nodes: BTreeMap<String, Node>,
}

impl Listing {
    pub fn file(
        &mut self,
        drive: &str,
        id: &str,
        header_name: &str,
        model: &str,
        metadata: &Value,
    ) -> Result<()> {
        ensure!(!self.nodes.contains_key(id), "duplicate drive node");
        let name = if header_name.is_empty() {
            metadata["name"].as_str().unwrap_or_default()
        } else {
            header_name
        };
        let folder = parent(metadata)?.filter(|id| self.nodes.contains_key(id));
        self.nodes.insert(
            id.into(),
            Node {
                id: id.into(),
                drive_id: drive.into(),
                name: name.into(),
                kind: Kind::File,
                document_type: Some(model.into()),
                parent_folder: folder,
            },
        );
        Ok(())
    }
    pub fn get(&self, id: &str) -> Option<&Node> {
        self.nodes.get(id)
    }
    /// None lists all nodes, Some(None) lists only the root.
    pub fn list(&self, parent: Option<Option<&str>>, kind: Option<Kind>) -> Vec<&Node> {
        let mut result: Vec<_> = self
            .nodes
            .values()
            .filter(|n| {
                kind.is_none_or(|k| k == n.kind)
                    && parent.is_none_or(|p| p == n.parent_folder.as_deref())
            })
            .collect();
        result.sort_by(|a, b| a.name.cmp(&b.name).then(a.id.cmp(&b.id)));
        result
    }
    pub fn descendants(&self, root: &str) -> Vec<&Node> {
        let mut by_parent = BTreeMap::<&str, Vec<&Node>>::new();
        for n in self.nodes.values() {
            if let Some(parent) = &n.parent_folder {
                by_parent.entry(parent).or_default().push(n)
            }
        }
        let mut visited = BTreeSet::new();
        let mut queue: VecDeque<_> = self.nodes.get(root).into_iter().collect();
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

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn folder_rename_is_distinct_from_explicit_root_move() -> Result<()> {
        let mut f = Folders::default();
        f.apply("d", &add_folder("a", "parent", None))?;
        f.apply("d", &add_folder("b", "child", Some("a")))?;
        f.apply("d", &update_folder("b", Some("new"), None))?;
        assert_eq!(f.0["b"].parent_folder.as_deref(), Some("a"));
        assert!(
            f.apply("d", &update_folder("a", None, Some(Some("b"))))
                .is_err()
        );
        let mut l = f.listing();
        l.file(
            "d",
            "t",
            "child",
            "lab/sprint",
            &metadata("lab/sprint", Some("b")),
        )?;
        assert_eq!(l.descendants("a").len(), 3);
        f.apply("d", &update_folder("b", None, Some(None)))?;
        assert_eq!(f.listing().list(Some(None), None).len(), 2);
        Ok(())
    }
}
