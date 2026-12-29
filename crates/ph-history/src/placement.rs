//! A document-drive keeps user-visible placements in global
//! state. Only a relationship grants collection membership. A stale file
//! record on its own must never make a child readable or deletable.
use crate::{Document, Edge};
use anyhow::{Context, Result, ensure};
use ph_drive::document_drive::{self, Record, StoredNode};
use ph_drive::{self as drive, CHILD, Child, Kind, Listing, Live, Node, Row};
use ph_wire::{Action, DOCUMENT, DocumentKey, GLOBAL, Relationship, parse_millis};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

impl Document {
    /// Keep an accepted row that shapes the tree of a drive.
    pub(crate) fn place(&mut self, action: &Action) -> Result<Option<Row>> {
        let input = &action.input;
        let input = match (action.kind.as_str(), self.header.document_type.as_str()) {
            ("ADD_RELATIONSHIP" | "REMOVE_RELATIONSHIP", model) => {
                if !edges(model)
                    .iter()
                    .any(|kind| input["relationshipType"] == *kind)
                {
                    return Ok(None);
                }
                json!({"targetId":input["targetId"],"relationshipType":input["relationshipType"],
                    "metadata":input["metadata"]})
            }
            // The state of this model has everything except the time.
            ("ADD_FILE" | "ADD_FOLDER", document_drive::ID) => json!({"id":input["id"]}),
            ("COPY_NODE", document_drive::ID) => json!({"targetId":input["targetId"]}),
            (_, document_drive::ID) => return Ok(None),
            (kind, _) if drive::FOLDER_ACTIONS.contains(&kind) => input.clone(),
            (kind, drive::DRIVE) if drive::NODE_ACTIONS.contains(&kind) => input.clone(),
            _ => return Ok(None),
        };
        let at = parse_millis(&action.timestamp_utc_ms)?;
        let row = Row::new(at, &action.kind, input);
        self.folders.extend([row.clone()]);
        Ok(Some(row))
    }

    /// Forget the children that a reader may not know about.
    pub fn retain_children(&mut self, keep: impl Fn(&str) -> bool) {
        self.relationships.retain(|edge| keep(&edge.target_id));
        self.folders.retain_files(keep);
    }

    /// The names, deletion and type that a drive listing needs.
    pub fn child(&self) -> Result<Child> {
        let previous = self.renames.iter().map(|(_, name)| name);
        let mut names = previous.chain([&self.header.name]).cloned();
        let name = names.next().unwrap_or_default();
        let times = self.renames.iter().map(|(at, _)| *at);
        let deleted = &self.state[DOCUMENT]["deletedAtUtcIso"];
        Ok(Child {
            name,
            renames: times.zip(names).collect(),
            deleted: deleted
                .as_str()
                .filter(|_| self.deleted())
                .map(parse_millis)
                .transpose()?,
            document_type: self.header.document_type.clone(),
            linked: false,
        })
    }
}

/// One node of a document-drive. Its state declares the record, and `added` is
/// when the drive got it. A file needs a relationship and its document.
pub fn declared_node(
    drive: &str,
    id: &str,
    record: Option<&Node>,
    edge: Option<&Edge>,
    child: Option<&Child>,
    added: Option<i64>,
) -> Result<Option<Node>> {
    if let Some(record) = record.filter(|node| node.kind == Kind::Folder) {
        let created = added.unwrap_or(record.created);
        let folder = record.clone();
        return Ok(Some(Node { created, ..folder }));
    }
    let (Some(edge), Some(child)) = (edge, child.filter(|child| child.deleted.is_none())) else {
        return Ok(None);
    };
    let mut node = record.cloned().unwrap_or_else(|| Node {
        id: id.into(),
        name: child.latest().into(),
        kind: Kind::File,
        drive_id: drive.into(),
        parent_folder: edge.metadata["parentFolderId"].as_str().map(str::to_owned),
        document_type: None,
        created: 0,
    });
    node.document_type = Some(child.document_type.clone());
    node.created = match added {
        Some(at) => at,
        None => parse_millis(&edge.created_at)?,
    };
    Ok(Some(node))
}

fn declared(drive: &str, record: Record) -> Node {
    let folder = record.kind == "folder";
    Node {
        id: record.id,
        name: record.name,
        kind: if folder { Kind::Folder } else { Kind::File },
        drive_id: drive.into(),
        parent_folder: record.parent_folder,
        document_type: record.document_type.filter(|_| !folder),
        created: 0,
    }
}
/// What this node of a document-drive says about itself.
pub fn record(drive: &str, node: &StoredNode) -> Result<Node> {
    Ok(declared(drive, serde_json::from_str(node.json())?))
}

/// The relationships that place a file in a drive of this model.
pub fn edges(model: &str) -> &'static [&'static str] {
    if model == drive::DRIVE {
        &[CHILD]
    } else {
        &[CHILD, "child"]
    }
}

/// Read the drive once and plan parent operations for the selected model.
/// The caller still validates each write under its own authorization rules.
pub struct DriveLayout {
    key: DocumentKey,
    model: String,
    links: BTreeMap<String, Edge>,
    tree: drive::Tree,
    /// Folders and files that the state of a document-drive declares.
    records: BTreeMap<String, Node>,
    folders: Listing,
    /// Every relationship has its row, so later rows can follow.
    complete: bool,
}

impl DriveLayout {
    pub fn read(doc: &Document) -> Result<Self> {
        let links = doc.relationships.iter().cloned();
        Self::with_links(doc, doc.folders.clone(), links)
    }
    /// Like `read`, but the document loses its links. A large drive has many,
    /// and a copy of them needs as much memory as the drive itself.
    pub fn take(doc: &mut Document) -> Result<Self> {
        let tree = std::mem::take(&mut doc.folders);
        let links = std::mem::take(&mut doc.relationships);
        Self::with_links(doc, tree, links)
    }
    fn with_links(
        doc: &Document,
        mut tree: drive::Tree,
        links: impl IntoIterator<Item = Edge>,
    ) -> Result<Self> {
        let global = doc.state.get(GLOBAL);
        let inline = global.filter(|_| !doc.is_apart());
        let mut layout = Self::from_parts(doc.key(), &doc.header.document_type, inline)?;
        if let Some(contents) = doc.contents().filter(|_| global.is_some()) {
            let nodes = contents.nodes.iter();
            let nodes = nodes.map(|node| record(&doc.header.id, node));
            layout = layout.with_records(nodes.collect::<Result<Vec<_>>>()?);
        }
        let mut without_row = vec![];
        let placed = tree.files();
        for edge in links {
            if edges(&layout.model).contains(&edge.relationship_type.as_str()) {
                if !placed.contains(edge.target_id.as_str()) {
                    // An earlier version stored only the relationship.
                    let input = json!({"targetId":edge.target_id,
                        "relationshipType":edge.relationship_type,"metadata":edge.metadata});
                    without_row.push((parse_millis(&edge.created_at)?, input));
                }
                let links = layout.links.entry(edge.target_id.clone());
                links.or_insert(edge);
            }
        }
        layout.complete = without_row.is_empty();
        for (at, input) in without_row {
            tree.push(at, "ADD_RELATIONSHIP", input);
        }
        layout.tree = tree;
        layout.folders = layout.listing(&BTreeMap::new())?;
        Ok(layout)
    }

    /// The same placement commands can be planned from an authorized
    /// remote snapshot without reconstructing an embedded document.
    pub fn from_parts(key: DocumentKey, model: &str, global: Option<&Value>) -> Result<Self> {
        let records = match global.filter(|_| model == document_drive::ID) {
            Some(global) => document_drive::records(global)?,
            None => vec![],
        };
        let records = records.into_iter();
        let records = records.map(|record| declared(&key.document_id, record));
        let records: Vec<_> = records.collect();
        let layout = Self {
            key,
            model: model.into(),
            links: BTreeMap::new(),
            tree: drive::Tree::default(),
            folders: Listing::default(),
            records: BTreeMap::new(),
            complete: true,
        };
        Ok(layout.with_records(records))
    }
    /// What the state of a document-drive declares about its nodes, or about
    /// the ones that the next commands are about.
    pub fn with_records(mut self, records: impl IntoIterator<Item = Node>) -> Self {
        let records = records.into_iter().map(|node| (node.id.clone(), node));
        self.records = records.collect();
        let folders = self.records.values();
        let folders = folders.filter(|node| node.kind == Kind::Folder);
        self.folders = folders.cloned().collect();
        self
    }
    fn structured(&self) -> bool {
        self.model == document_drive::ID
    }

    pub fn folders(&self) -> &Listing {
        &self.folders
    }
    /// What the state of a document-drive declares about its nodes.
    pub fn into_records(self) -> BTreeMap<String, Node> {
        self.records
    }
    /// A layout that knows only these nodes of a drive. It plans commands about
    /// them without the others. A new parent needs its own parents here too.
    pub fn with_nodes(mut self, nodes: impl IntoIterator<Item = Node>) -> Self {
        let folders = nodes.into_iter().filter(|node| node.kind == Kind::Folder);
        self.folders = folders.collect();
        self
    }

    /// The documents that `listing` uses. The caller passes the ones that
    /// the reader may see, deleted documents included, and can pass more.
    pub fn files(&self) -> BTreeSet<&str> {
        if self.structured() {
            self.links.keys().map(String::as_str).collect()
        } else {
            self.tree.files()
        }
    }
    pub fn listing(&self, documents: &BTreeMap<String, Document>) -> Result<Listing> {
        let mut children = BTreeMap::new();
        for id in self.files() {
            if let Some((id, doc)) = documents.get_key_value(id)
                && !(self.structured() && doc.deleted())
            {
                children.insert(id.clone(), doc.child()?);
            }
        }
        self.nodes(children)
    }
    /// Like `listing`, for a caller that keeps only the needed part of each
    /// document.
    pub fn nodes(&self, children: BTreeMap<String, Child>) -> Result<Listing> {
        let drive = &self.key.document_id;
        if !self.structured() {
            return Ok(self
                .tree
                .listing(drive, edges(&self.model), self.linked(children)));
        }
        let created = self.tree.created();
        let folders = self.records.values();
        let folders = folders.filter(|node| node.kind == Kind::Folder);
        let ids = folders.map(|node| &node.id).chain(self.links.keys());
        let mut nodes = vec![];
        for id in ids.collect::<BTreeSet<_>>() {
            nodes.extend(declared_node(
                drive,
                id,
                self.records.get(id),
                self.links.get(id),
                children.get(id),
                created.get(id.as_str()).copied(),
            )?);
        }
        Ok(nodes.into_iter().collect())
    }
    /// The nodes for a caller that continues with the rows of later links.
    /// `None` if the model or an earlier version does not store all rows. Such
    /// a drive needs a new listing after each change.
    pub fn live(&self, children: BTreeMap<String, Child>) -> Option<Live> {
        let (drive, edges) = (&self.key.document_id, edges(&self.model));
        (self.complete && !self.structured())
            .then(|| self.tree.live(drive, edges, self.linked(children)))
    }
    fn linked(&self, mut children: BTreeMap<String, Child>) -> BTreeMap<String, Child> {
        for (id, child) in &mut children {
            child.linked = self.links.contains_key(id);
        }
        children
    }
    pub fn mkdir(&self, id: &str, name: &str, parent: Option<&str>) -> Action {
        if self.structured() {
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
            id != self.key.document_id && self.folders.get(id).is_none(),
            "invalid file id"
        );
        let edge = Relationship::new(&self.key, id, CHILD).metadata(drive::metadata(model, parent));
        let mut actions = vec![edge.action("ADD_RELATIONSHIP")];
        if self.structured() {
            let record = self.records.get(id);
            // As in TypeScript, a document without a name gets a node with its
            // ID. A node that is here already keeps its own name.
            let name = match name {
                "" => record.map_or(id, |node| &node.name),
                name => name,
            };
            let op = if record.is_some() {
                "UPDATE_FILE"
            } else {
                "ADD_FILE"
            };
            actions.push(Action::new(
                op,
                json!({"id":id,"name":name,"documentType":model,"parentFolder":parent}),
            ));
            // UPDATE_FILE never moves a node.
            actions.extend(record.and_then(|node| shift(node, parent)));
        }
        Ok(actions)
    }
    /// Rename a node that the drive itself names.
    pub fn rename(&self, node: &Node, name: &str) -> Option<Action> {
        if self.records.contains_key(&node.id) {
            Some(Action::new(
                "UPDATE_NODE",
                json!({"id":node.id,"name":name}),
            ))
        } else if node.kind == Kind::Folder {
            Some(drive::update_folder(&node.id, Some(name), None))
        } else {
            None
        }
    }
    pub fn remove(&self, id: &str) -> Option<Action> {
        if self.records.contains_key(id) {
            Some(Action::new("DELETE_NODE", json!({"id":id})))
        } else if self.folders.get(id).is_some() {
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
        if node.kind == Kind::Folder {
            // A peer's row can still make a cycle, but no command here does.
            let below = self.folders.descendants(&node.id);
            ensure!(
                parent != Some(&node.id) && !below.iter().any(|n| Some(n.id.as_str()) == parent),
                "FolderCycleError"
            );
        } else {
            let meta = drive::metadata(
                node.document_type.as_deref().context("missing model")?,
                parent,
            );
            for link in self.links(&node.id, edges)? {
                actions.push(link.action("REMOVE_RELATIONSHIP"));
                actions.push(link.metadata(meta.clone()).action("ADD_RELATIONSHIP"));
            }
        }
        if let Some(record) = self.records.get(&node.id) {
            actions.extend(shift(record, parent));
        } else if node.kind == Kind::Folder {
            actions.push(drive::update_folder(&node.id, None, Some(parent)));
        }
        if actions.is_empty() {
            // The node is already there. Commit a row that changes nothing.
            actions.push(Action::new("UPDATE_NODE", json!({"id":node.id})));
        }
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
        if self.records.contains_key(target) {
            actions.extend(self.remove(target));
        }
        Ok(actions)
    }
}

/// A move to the folder that already holds the node would rename the node.
fn shift(node: &Node, parent: Option<&str>) -> Option<Action> {
    (node.parent_folder.as_deref() != parent).then(|| {
        Action::new(
            "MOVE_NODE",
            json!({"srcFolder":node.id,"targetParentFolder":parent}),
        )
    })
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
