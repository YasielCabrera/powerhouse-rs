//! The code-first DocumentDrive keeps user-visible placements in global
//! state. Only a relationship grants collection membership. A stale file
//! record on its own must never make a child readable or deletable.
use crate::Document;
use anyhow::{Context, Result, ensure};
use ph_drive::{self as drive, CHILD, Kind, Listing, Node, document_drive};
use ph_wire::{Action, DocumentKey, GLOBAL, Relationship};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

/// Read the drive once and plan parent operations for the selected model.
/// The caller still validates each write under its own authorization rules.
pub struct DriveLayout {
    key: DocumentKey,
    folder_records: BTreeSet<String>,
    structured: bool,
    folders: drive::Folders,
    files: BTreeMap<String, document_drive::FileNode>,
}

impl DriveLayout {
    pub fn read(doc: &Document) -> Result<Self> {
        Self::from_parts(
            doc.key(),
            &doc.header.document_type,
            doc.state.get(GLOBAL),
            doc.folders.clone(),
        )
    }

    /// The same placement commands can be planned from an authorized
    /// remote snapshot without reconstructing an embedded document.
    pub fn from_parts(
        key: DocumentKey,
        model: &str,
        global: Option<&Value>,
        folders: drive::Folders,
    ) -> Result<Self> {
        let mut result = Self {
            key,
            folder_records: Default::default(),
            structured: model == document_drive::ID,
            folders,
            files: BTreeMap::new(),
        };
        if result.structured {
            let Some(global) = global else {
                return Ok(result);
            };
            let nodes = document_drive::State::deserialize(global)?.nodes;
            for n in nodes {
                match n {
                    document_drive::Node::FolderNode(n) => {
                        result.folder_records.insert(n.id.clone());
                        result.folders.0.insert(
                            n.id.clone(),
                            Node {
                                id: n.id,
                                name: n.name,
                                kind: Kind::Folder,
                                drive_id: result.key.document_id.clone(),
                                parent_folder: n.parent_folder,
                                document_type: None,
                            },
                        );
                    }
                    document_drive::Node::FileNode(n) => {
                        result.files.insert(n.id.clone(), n);
                    }
                }
            }
        }
        Ok(result)
    }
    pub fn listing(&self) -> Listing {
        self.folders.listing()
    }
    pub fn file(
        &self,
        out: &mut Listing,
        drive: &str,
        child: &Document,
        edge: &Value,
    ) -> Result<()> {
        let header = &child.header;
        if let Some(record) = self.files.get(&header.id) {
            out.file(
                drive,
                &header.id,
                &record.name,
                &header.document_type,
                &drive::metadata(&header.document_type, record.parent_folder.as_deref()),
            )
        } else {
            out.file(drive, &header.id, &header.name, &header.document_type, edge)
        }
    }
    pub fn mkdir(&self, id: &str, name: &str, parent: Option<&str>) -> Action {
        if self.structured {
            Action::new(
                "ADD_FOLDER",
                json!({"id":id,"name":name,"parentFolder":parent}),
            )
        } else {
            drive::add_folder(id, name, parent)
        }
    }
    /// Add the routing edge and (on a structured drive) the visible node
    /// in one parent job, including when retrying an interrupted file add.
    pub fn attach(
        &self,
        id: &str,
        name: &str,
        model: &str,
        parent: Option<&str>,
    ) -> Result<Vec<Action>> {
        ensure!(
            id != self.key.document_id && !self.folders.0.contains_key(id),
            "invalid file id"
        );
        let edge = Relationship::new(&self.key, id, CHILD).metadata(drive::metadata(model, parent));
        let mut actions = vec![edge.action("ADD_RELATIONSHIP")];
        if self.structured {
            ensure!(!name.trim().is_empty(), "missing node name");
            let op = if self.files.contains_key(id) {
                "UPDATE_FILE"
            } else {
                "ADD_FILE"
            };
            actions.push(Action::new(
                op,
                json!({"id":id,"name":name,"documentType":model,"parentFolder":parent}),
            ));
        }
        Ok(actions)
    }
    pub fn change(
        &self,
        node: &Node,
        name: Option<&str>,
        parent: Option<Option<&str>>,
    ) -> Option<Action> {
        if self.folder_records.contains(&node.id) || self.files.contains_key(&node.id) {
            let mut input = json!({"id":node.id});
            if let Some(name) = name {
                input["name"] = name.into();
            }
            if let Some(parent) = parent {
                input["parentFolder"] = json!(parent);
            }
            Some(Action::new("UPDATE_NODE", input))
        } else if node.kind == Kind::Folder {
            Some(drive::update_folder(&node.id, name, parent))
        } else {
            None
        }
    }
    pub fn remove(&self, id: &str) -> Option<Action> {
        if self.files.contains_key(id) || self.folder_records.contains(id) {
            Some(Action::new("DELETE_NODE", json!({"id":id})))
        } else if self.folders.0.contains_key(id) {
            Some(drive::remove_folder(id))
        } else {
            None
        }
    }
    /// A drive can expose a file via either or both child edge types.
    /// Move every matching edge so the visible parent never depends on
    /// which one the backing index returns first.
    pub fn relocate<'a>(
        &self,
        node: &Node,
        parent: Option<&str>,
        edges: impl IntoIterator<Item = &'a str>,
    ) -> Result<Vec<Action>> {
        ensure!(node.drive_id == self.key.document_id, "wrong drive");
        let mut actions = Vec::new();
        if node.kind == Kind::File {
            let meta = drive::metadata(
                node.document_type.as_deref().context("missing model")?,
                parent,
            );
            for link in self.links(&node.id, edges)? {
                actions.push(link.action("REMOVE_RELATIONSHIP"));
                actions.push(link.metadata(meta.clone()).action("ADD_RELATIONSHIP"));
            }
        }
        actions.extend(self.change(node, None, Some(parent)));
        Ok(actions)
    }
    fn links<'a>(
        &self,
        target: &str,
        edges: impl IntoIterator<Item = &'a str>,
    ) -> Result<Vec<Relationship>> {
        let mut seen = BTreeSet::new();
        let mut links = vec![];
        for kind in edges {
            if matches!(kind, CHILD | "child") && seen.insert(kind) {
                links.push(Relationship::new(&self.key, target, kind));
            }
        }
        ensure!(!links.is_empty(), "missing drive relationship");
        Ok(links)
    }
    pub fn detach<'a>(
        &self,
        target: &str,
        edges: impl IntoIterator<Item = &'a str>,
    ) -> Result<Vec<Action>> {
        let mut actions = self
            .links(target, edges)?
            .into_iter()
            .map(|link| link.action("REMOVE_RELATIONSHIP"))
            .collect::<Vec<_>>();
        if self.files.contains_key(target) {
            actions.extend(self.remove(target));
        }
        Ok(actions)
    }
}

/// Unlink a deleted file across both membership edge kinds. The child may
/// also belong to other parents with independent placements.
pub fn detach_file(doc: &Document, target: &str) -> Result<Vec<Action>> {
    DriveLayout::read(doc)?.detach(
        target,
        doc.relationships
            .iter()
            .filter(|e| e.target_id == target)
            .map(|e| e.relationship_type.as_str()),
    )
}
