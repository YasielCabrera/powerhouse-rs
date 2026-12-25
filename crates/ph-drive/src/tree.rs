//! The folder tree of a Reactor Drive. TypeScript's `NodeProcessor` in
//! `packages/reactor-drive/src/processors` keeps this tree in a table and
//! applies each accepted row to it. No row is refused: a duplicate add
//! replaces the node, an update of a missing folder does nothing, and a parent
//! can be missing or part of a cycle.
//!
//! Display names depend on that history. The first node keeps its name, the
//! next one with the same name in the same folder becomes `name (2)`, and
//! removing the first does not rename the second. This module keeps the rows
//! and applies them again for each listing, in the order of their timestamps,
//! so every peer that has the same rows shows the same names.
use crate::{Kind, Listing, Node};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

/// Actions of `powerhouse/document-drive`. TypeScript also applies them to the
/// tree of a Reactor Drive, whose model ignores them.
pub const NODE_ACTIONS: [&str; 7] = [
    "ADD_FILE",
    "ADD_FOLDER",
    "UPDATE_FILE",
    "UPDATE_NODE",
    "MOVE_NODE",
    "COPY_NODE",
    "DELETE_NODE",
];

/// One accepted row. A store can keep it apart from the rows before it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Row {
    at: i64,
    kind: String,
    input: Value,
}

impl Row {
    pub fn new(at: i64, kind: &str, input: Value) -> Self {
        Self {
            at,
            kind: kind.into(),
            input,
        }
    }
    /// The file that this row adds or removes.
    fn file(&self) -> Option<&str> {
        let key = match self.kind.as_str() {
            "ADD_RELATIONSHIP" | "REMOVE_RELATIONSHIP" | "COPY_NODE" => "targetId",
            "ADD_FILE" => "id",
            _ => return None,
        };
        filled(&self.input, key)
    }
}

impl Extend<Row> for Tree {
    fn extend<I: IntoIterator<Item = Row>>(&mut self, rows: I) {
        self.0.extend(rows);
    }
}

/// The accepted rows that shape a drive, oldest first.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(from = "Stored")]
pub struct Tree(Vec<Row>);

impl Serialize for Tree {
    /// A document without rows keeps the form that earlier versions stored,
    /// so its checkpoint stays valid.
    fn serialize<S: serde::Serializer>(&self, to: S) -> Result<S::Ok, S::Error> {
        if self.0.is_empty() {
            return BTreeMap::<String, Node>::new().serialize(to);
        }
        self.0.serialize(to)
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Stored {
    Rows(Vec<Row>),
    /// Earlier versions stored the folders themselves.
    Folders(BTreeMap<String, Node>),
}
impl From<Stored> for Tree {
    fn from(stored: Stored) -> Self {
        Self(match stored {
            Stored::Rows(rows) => rows,
            Stored::Folders(folders) => {
                let row = |node: Node| Row {
                    at: 0,
                    kind: "ADD_FOLDER".into(),
                    input: json!({"folderId":node.id,"name":node.name,"parentFolderId":node.parent_folder}),
                };
                folders.into_values().map(row).collect()
            }
        })
    }
}

/// What a listing needs from the document behind a file.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Child {
    /// The name at creation.
    pub name: String,
    /// Later names, oldest first.
    pub renames: Vec<(i64, String)>,
    pub deleted: Option<i64>,
    pub document_type: String,
    /// The drive has a relationship to the document now. A file row alone
    /// never makes a document part of the drive.
    pub linked: bool,
}

impl Child {
    /// The name now.
    pub fn latest(&self) -> &str {
        self.renames.last().map_or(&self.name, |(_, name)| name)
    }
}

fn text<'a>(input: &'a Value, key: &str) -> Option<&'a str> {
    input[key].as_str()
}
fn filled<'a>(input: &'a Value, key: &str) -> Option<&'a str> {
    text(input, key).filter(|id| !id.is_empty())
}

impl Tree {
    pub fn push(&mut self, at: i64, kind: &str, input: Value) {
        self.0.push(Row::new(at, kind, input));
    }
    pub fn into_rows(self) -> Vec<Row> {
        self.0
    }
    /// Forget the files that `keep` refuses.
    pub fn retain_files(&mut self, keep: impl Fn(&str) -> bool) {
        self.0.retain(|row| row.file().is_none_or(&keep));
    }
    /// Every document that the drive has or had a relationship to.
    pub fn files(&self) -> BTreeSet<&str> {
        let links = self.0.iter().filter(|row| row.kind == "ADD_RELATIONSHIP");
        links
            .filter_map(|row| filled(&row.input, "targetId"))
            .collect()
    }
    /// When each node of a document-drive was added last. Its other fields
    /// come from the state of that model.
    pub fn created(&self) -> BTreeMap<&str, i64> {
        let mut created = BTreeMap::new();
        for row in &self.0 {
            let key = match row.kind.as_str() {
                "ADD_FILE" | "ADD_FOLDER" => "id",
                "COPY_NODE" => "targetId",
                _ => continue,
            };
            if let Some(id) = filled(&row.input, key) {
                created.insert(id, row.at);
            }
        }
        created
    }
    /// Apply the rows. A file whose document is not in `children` is left out
    /// completely, so neither a node nor the number in another name shows that
    /// it exists. `edges` are the relationship types that place a file.
    pub fn listing(
        &self,
        drive: &str,
        edges: &'static [&'static str],
        children: BTreeMap<String, Child>,
    ) -> Listing {
        let live = self.live(drive, edges, children);
        live.nodes.keys().filter_map(|id| live.node(id)).collect()
    }
    /// Like `listing`, for a caller that continues with later rows.
    pub fn live(
        &self,
        drive: &str,
        edges: &'static [&'static str],
        children: BTreeMap<String, Child>,
    ) -> Live {
        let mut live = Live {
            drive: drive.into(),
            edges,
            children: BTreeMap::new(),
            nodes: BTreeMap::new(),
            inside: BTreeSet::new(),
            taken: BTreeSet::new(),
            numbers: BTreeMap::new(),
            unknown: BTreeSet::new(),
            files: BTreeMap::new(),
            touched: BTreeSet::new(),
            row: i64::MIN,
            event: i64::MIN,
        };
        let mut events = vec![];
        for (id, child) in children {
            events.extend(
                child
                    .events(0, false)
                    .map(|(at, event)| (at, id.clone(), event)),
            );
            live.children.insert(id.as_str().into(), Known::new(child));
        }
        live.advance(events, &self.0);
        live.touched.clear();
        live
    }
}

enum Event {
    Name(String),
    Deleted,
}
impl Child {
    /// The later names after this number of them, and the deletion.
    fn events(&self, names: usize, deleted: bool) -> impl Iterator<Item = (i64, Event)> + use<> {
        let later = self.renames[names.min(self.renames.len())..].to_vec();
        let names = later.into_iter().map(|(at, name)| (at, Event::Name(name)));
        let deleted = self.deleted.filter(|_| !deleted);
        names.chain(deleted.map(|at| (at, Event::Deleted)))
    }
}

struct Known {
    child: Child,
    /// The name at this point of the history.
    name: String,
    /// The relationships now, one bit for each type.
    edges: u8,
}
impl Known {
    fn new(child: Child) -> Self {
        Self {
            name: child.name.clone(),
            child,
            edges: 0,
        }
    }
}

struct Entry {
    kind: Kind,
    name: Arc<str>,
    /// The name before a number was added.
    requested: Arc<str>,
    parent: Option<Arc<str>>,
    created: i64,
    /// One bit for each type of a relationship that keeps the file here.
    edges: u8,
}

type Label = (Option<Arc<str>>, Arc<str>);

/// The nodes of a drive after its rows. It can take the next rows without the
/// ones before, so a change costs the same in a small and in a large drive.
pub struct Live {
    drive: String,
    edges: &'static [&'static str],
    children: BTreeMap<Arc<str>, Known>,
    nodes: BTreeMap<Arc<str>, Entry>,
    /// The parent and id of every node.
    inside: BTreeSet<Label>,
    taken: BTreeSet<Label>,
    /// Only for a name that two nodes wanted.
    numbers: BTreeMap<Label, Numbers>,
    /// Files in the rows whose document is not in `children`.
    unknown: BTreeSet<String>,
    /// How many files each folder has.
    files: BTreeMap<Arc<str>, usize>,
    touched: BTreeSet<Arc<str>>,
    /// The latest time of a row and of an event.
    row: i64,
    event: i64,
}

/// The numbers of one requested name in one folder. A peer chooses the rows,
/// and every listing applies them, so a search must not start at 1 each time.
struct Numbers {
    /// Numbers from here on were never tried.
    next: u64,
    /// Smaller numbers that a node gave back.
    freed: BTreeSet<u64>,
}

impl Live {
    /// Apply the changes of these documents and the rows that follow. It
    /// returns the IDs of the nodes that can be different now. Without an
    /// answer, something belongs between the rows before, and the caller has
    /// to read everything again.
    pub fn follow<'a>(
        &mut self,
        changed: impl IntoIterator<Item = &'a str>,
        rows: &[Row],
        child: impl Fn(&str) -> Option<Child>,
    ) -> Option<BTreeSet<Arc<str>>> {
        let mut events = vec![];
        for id in changed {
            let Some(known) = self.children.get_mut(id) else {
                if self.unknown.contains(id) && child(id).is_some() {
                    return None;
                }
                continue;
            };
            let (old, mut new) = (&known.child, child(id)?);
            let same = old.name == new.name
                && old.document_type == new.document_type
                && new.renames.starts_with(&old.renames)
                && (old.deleted.is_none() || old.deleted == new.deleted);
            if !same {
                return None;
            }
            for (at, event) in new.events(old.renames.len(), old.deleted.is_some()) {
                if at <= self.row.max(self.event) {
                    return None;
                }
                events.push((at, id.to_owned(), event));
            }
            new.linked = old.linked;
            known.child = new;
            self.touched
                .extend(self.children.get_key_value(id).map(|(id, _)| id.clone()));
        }
        if rows.iter().any(|row| row.at < self.event) {
            return None;
        }
        for id in rows.iter().filter_map(Row::file) {
            if self.children.contains_key(id) || self.unknown.contains(id) {
                continue;
            }
            // No earlier row names this file, so the order of its names among
            // them is of no importance.
            if let Some(child) = child(id) {
                let new = child.events(0, false);
                events.extend(new.map(|(at, event)| (at, id.to_owned(), event)));
                self.children.insert(id.into(), Known::new(child));
            }
        }
        self.advance(events, rows);
        for id in rows.iter().filter_map(Row::file) {
            if let Some(known) = self.children.get_mut(id) {
                known.child.linked = known.edges != 0;
            }
        }
        Some(std::mem::take(&mut self.touched))
    }
    fn advance(&mut self, mut events: Vec<(i64, String, Event)>, rows: &[Row]) {
        events.sort_by_key(|(at, ..)| *at);
        self.event = events
            .last()
            .map_or(self.event, |(at, ..)| self.event.max(*at));
        let mut events = events.into_iter().peekable();
        let ends = rows.iter().map(|row| (row.at, Some(row)));
        for (until, row) in ends.chain([(i64::MAX, None)]) {
            while let Some((_, id, event)) = events.next_if(|(at, ..)| *at <= until) {
                match event {
                    Event::Name(name) => self.rename(&id, name),
                    Event::Deleted => {
                        if let Some(known) = self.children.get_mut(id.as_str()) {
                            known.name.clear();
                        }
                        self.remove(&id);
                    }
                }
            }
            if let Some(row) = row {
                self.row = self.row.max(row.at);
                self.apply(row);
            }
        }
    }

    /// A node of the drive. A file needs a relationship and a document.
    pub fn node(&self, id: &str) -> Option<Node> {
        let (id, entry) = self.nodes.get_key_value(id)?;
        let known = self.children.get(id).filter(|_| entry.kind == Kind::File);
        if entry.kind == Kind::File && !known?.child.linked {
            return None;
        }
        Some(Node {
            id: id.to_string(),
            name: entry.name.to_string(),
            drive_id: self.drive.clone(),
            kind: entry.kind,
            parent_folder: entry.parent.as_deref().map(str::to_owned),
            document_type: known.map(|known| known.child.document_type.clone()),
            created: entry.created,
        })
    }
    /// The IDs of all nodes, also of files without a relationship.
    pub fn ids(&self) -> impl Iterator<Item = &str> {
        self.nodes.keys().map(|id| &**id)
    }
    /// The IDs in a folder, or in the drive itself.
    pub fn inside(&self, folder: Option<&str>) -> impl Iterator<Item = &str> {
        let folder: Option<Arc<str>> = folder.map(Into::into);
        let start = (folder.clone(), Arc::from(""));
        let ids = self.inside.range(start..);
        ids.take_while(move |(parent, _)| *parent == folder)
            .map(|(_, id)| &**id)
    }

    /// The number of files directly in a folder.
    pub fn files(&self, folder: &str) -> usize {
        self.files.get(folder).copied().unwrap_or_default()
    }
    /// A file with a relationship came to this folder or left it. The folder
    /// is different then too.
    fn count(&mut self, folder: Option<&Arc<str>>, came: bool) {
        let Some(folder) = folder else { return };
        let files = self.files.entry(folder.clone()).or_default();
        *files = if came { *files + 1 } else { *files - 1 };
        if *files == 0 {
            self.files.remove(folder);
        }
        self.touched.insert(folder.clone());
    }

    fn rename(&mut self, id: &str, name: String) {
        if self
            .nodes
            .get(id)
            .is_some_and(|entry| entry.kind == Kind::File)
        {
            self.update(id, Some(&name), None);
        }
        if let Some(known) = self.children.get_mut(id) {
            known.name = name;
        }
    }

    fn remove(&mut self, id: &str) -> Option<Entry> {
        let (id, entry) = self.nodes.remove_entry(id)?;
        self.taken
            .remove(&(entry.parent.clone(), entry.name.clone()));
        self.inside.remove(&(entry.parent.clone(), id.clone()));
        self.touched.insert(id);
        if entry.edges != 0 {
            self.count(entry.parent.as_ref(), false);
        }
        if !self.numbers.is_empty() {
            let name = &*entry.name;
            let numbered = name.strip_suffix(')').and_then(|s| s.rsplit_once(" ("));
            let numbered = numbered.and_then(|(base, n)| Some((base, n.parse().ok()?)));
            for (base, number) in numbered.into_iter().chain([(name, 1)]) {
                if let Some(numbers) = self.numbers.get_mut(&(entry.parent.clone(), base.into()))
                    && number < numbers.next
                {
                    numbers.freed.insert(number);
                }
            }
        }
        Some(entry)
    }

    /// Add or replace a node. A replaced node keeps its place in the order.
    fn put(&mut self, at: i64, id: &str, kind: Kind, requested: &str, parent: Option<Arc<str>>) {
        let previous = self.remove(id);
        let requested: Arc<str> = requested.into();
        let mut slot = (parent, requested.clone());
        let label = slot.clone();
        if self.taken.contains(&slot) || self.numbers.contains_key(&label) {
            let numbers = self.numbers.entry(label).or_insert_with(|| Numbers {
                next: 2,
                freed: BTreeSet::new(),
            });
            loop {
                // Another node can have asked for a name that ends in a number.
                let number = numbers.freed.pop_first().unwrap_or_else(|| {
                    numbers.next += 1;
                    numbers.next - 1
                });
                slot.1 = match number {
                    1 => requested.clone(),
                    n => format!("{requested} ({n})").into(),
                };
                if !self.taken.contains(&slot) {
                    break;
                }
            }
        }
        let (parent, name) = slot.clone();
        self.taken.insert(slot);
        let id: Arc<str> = id.into();
        self.inside.insert((parent.clone(), id.clone()));
        self.touched.insert(id.clone());
        let edges = previous.as_ref().map_or(0, |entry| entry.edges);
        if edges != 0 {
            self.count(parent.as_ref(), true);
        }
        let entry = Entry {
            kind,
            name,
            requested,
            parent,
            created: previous.as_ref().map_or(at, |entry| entry.created),
            edges,
        };
        self.nodes.insert(id, entry);
    }

    /// Change the requested name, the folder or both. The number is chosen
    /// again, also when nothing changed.
    fn update(&mut self, id: &str, name: Option<&str>, parent: Option<Option<&str>>) {
        let Some(entry) = self.nodes.get(id) else {
            return;
        };
        let name = name.unwrap_or(&entry.requested).to_owned();
        let parent = match parent {
            Some(parent) => parent.map(Into::into),
            None => entry.parent.clone(),
        };
        self.put(entry.created, id, entry.kind, &name, parent);
    }

    /// The node and everything below it.
    fn subtree(&self, id: &str) -> BTreeSet<Arc<str>> {
        let mut found = BTreeSet::new();
        let mut next: Vec<_> = self.nodes.get_key_value(id).into_iter().collect();
        while let Some((id, _)) = next.pop() {
            if found.insert(id.clone()) {
                next.extend(
                    self.inside(Some(id))
                        .filter_map(|id| self.nodes.get_key_value(id)),
                );
            }
        }
        found
    }
    /// The node is the ancestor of a node, or that node itself.
    fn contains(&self, ancestor: &str, id: &str) -> bool {
        let mut seen = BTreeSet::new();
        let mut next = self.nodes.get_key_value(id);
        while let Some((id, entry)) = next {
            if &**id == ancestor {
                return true;
            }
            if !seen.insert(id) {
                return false;
            }
            let parent = entry.parent.as_ref();
            next = parent.and_then(|parent| self.nodes.get_key_value(parent));
        }
        false
    }

    /// Whether a row can add this file.
    fn file(&mut self, at: i64, id: &str) -> bool {
        let Some(known) = self.children.get(id) else {
            self.unknown.insert(id.into());
            return false;
        };
        known.child.deleted.is_none_or(|deleted| at < deleted)
    }

    fn apply(&mut self, row: &Row) {
        let Row { at, kind, input } = row;
        let at = *at;
        match kind.as_str() {
            "ADD_FOLDER" => {
                let (id, parent) = match filled(input, "folderId") {
                    Some(id) => (id, text(input, "parentFolderId")),
                    None => match filled(input, "id") {
                        Some(id) => (id, text(input, "parentFolder")),
                        None => return,
                    },
                };
                let name = text(input, "name").unwrap_or_default();
                self.put(at, id, Kind::Folder, name, parent.map(Into::into));
            }
            "UPDATE_FOLDER" => {
                if let Some(id) = filled(input, "folderId") {
                    let parent = input.get("parentFolderId").map(Value::as_str);
                    self.update(id, text(input, "name"), parent);
                }
            }
            "REMOVE_FOLDER" => {
                if let Some(id) = filled(input, "folderId") {
                    self.remove(id);
                }
            }
            "ADD_RELATIONSHIP" | "REMOVE_RELATIONSHIP" => {
                let (Some(id), Some(edge)) =
                    (filled(input, "targetId"), text(input, "relationshipType"))
                else {
                    return;
                };
                let Some(edge) = self.edges.iter().position(|known| *known == edge) else {
                    return;
                };
                let edge = 1 << edge;
                let removed = kind == "REMOVE_RELATIONSHIP";
                if let Some(known) = self.children.get_mut(id) {
                    known.edges = known.edges & !edge | if removed { 0 } else { edge };
                }
                if removed {
                    if let Some(entry) = self.nodes.get_mut(id) {
                        if entry.edges & !edge == 0 {
                            self.remove(id);
                        } else {
                            entry.edges &= !edge;
                        }
                    }
                } else if self.file(at, id) {
                    let metadata = &input["metadata"];
                    let known = self.children.get(id).map(|known| &*known.name);
                    let name = filled(metadata, "name").or(known);
                    let name = name.unwrap_or_default().to_owned();
                    let parent = text(metadata, "parentFolderId").map(Into::into);
                    self.put(at, id, Kind::File, &name, parent);
                    if let Some(entry) = self.nodes.get_mut(id) {
                        let first = entry.edges == 0;
                        entry.edges |= edge;
                        let parent = entry.parent.clone();
                        if first {
                            self.count(parent.as_ref(), true);
                        }
                    }
                }
            }
            "ADD_FILE" => {
                if let (Some(id), Some(_)) = (filled(input, "id"), filled(input, "documentType"))
                    && self.file(at, id)
                {
                    let name = text(input, "name").unwrap_or_default();
                    let parent = text(input, "parentFolder").map(Into::into);
                    self.put(at, id, Kind::File, name, parent);
                }
            }
            "UPDATE_FILE" | "UPDATE_NODE" => {
                if let Some(id) = filled(input, "id") {
                    // Only an explicit null moves a node, and only to the root.
                    let root =
                        kind == "UPDATE_NODE" && input.get("parentFolder") == Some(&Value::Null);
                    self.update(id, text(input, "name"), root.then_some(None));
                }
            }
            "MOVE_NODE" => {
                let target = text(input, "targetParentFolder");
                let Some(id) = filled(input, "srcFolder").filter(|id| Some(*id) != target) else {
                    return;
                };
                let target = target.filter(|id| !id.is_empty());
                let folder = |entry: &Entry| entry.kind == Kind::Folder;
                if let Some(target) = target
                    && self.nodes.get(id).is_some_and(folder)
                    && self.contains(id, target)
                {
                    return;
                }
                self.update(id, None, Some(target));
            }
            "COPY_NODE" => {
                let (Some(source), Some(id)) = (filled(input, "srcId"), filled(input, "targetId"))
                else {
                    return;
                };
                let Some(entry) = self.nodes.get(source) else {
                    return;
                };
                let kind = entry.kind;
                let name = filled(input, "targetName").unwrap_or(&entry.requested);
                let (name, parent) = (name.to_owned(), filled(input, "targetParentFolder"));
                if kind == Kind::Folder || self.file(at, id) {
                    self.put(at, id, kind, &name, parent.map(Into::into));
                }
            }
            "DELETE_NODE" => {
                if let Some(id) = filled(input, "id") {
                    for id in self.subtree(id) {
                        self.remove(&id);
                    }
                }
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::Result;

    #[derive(Default)]
    struct Drive {
        tree: Tree,
        children: BTreeMap<String, Child>,
        now: i64,
    }
    impl Drive {
        fn link(&mut self, kind: &str, id: &str, parent: &Value) {
            self.children.get_mut(id).unwrap().linked = kind == "ADD_RELATIONSHIP";
            let metadata =
                json!({"kind":"file","parentFolderId":parent,"documentType":"lab/sprint"});
            let input = json!({"targetId":id,"relationshipType":crate::CHILD,"metadata":metadata});
            self.tree.push(self.now, kind, input);
        }
        /// The steps that `interop/drive-cases.mjs` runs on a TypeScript Reactor.
        fn step(&mut self, step: &Value) {
            self.now += 1;
            let name = || step["name"].as_str().unwrap().to_owned();
            if let Some(kind) = step["type"].as_str() {
                self.tree.push(self.now, kind, step["input"].clone());
            } else if let Some(id) = step["file"].as_str() {
                let child = Child {
                    name: name(),
                    document_type: "lab/sprint".into(),
                    ..Child::default()
                };
                self.children.insert(id.into(), child);
                self.link("ADD_RELATIONSHIP", id, &step["parent"]);
            } else if let Some(id) = step["rename"].as_str() {
                let child = self.children.get_mut(id).unwrap();
                child.renames.push((self.now, name()));
            } else if let Some(id) = step["move"].as_str() {
                self.link("REMOVE_RELATIONSHIP", id, &Value::Null);
                self.link("ADD_RELATIONSHIP", id, &step["parent"]);
            } else if let Some(id) = step["unlink"].as_str() {
                self.link("REMOVE_RELATIONSHIP", id, &Value::Null);
            } else {
                let id = step["remove"].as_str().unwrap();
                self.link("REMOVE_RELATIONSHIP", id, &Value::Null);
                self.children.get_mut(id).unwrap().deleted = Some(self.now);
            }
        }
        fn listing(&self) -> Listing {
            self.tree
                .listing("drive", &[crate::CHILD], self.children.clone())
        }
    }

    #[test]
    fn every_recorded_step_gives_the_typescript_listing() -> Result<()> {
        let cases: Value = serde_json::from_str(include_str!("../../../interop/drive-cases.json"))?;
        for history in cases["reactorDrive"].as_array().unwrap() {
            let mut drive = Drive::default();
            let steps = history["steps"].as_array().unwrap();
            for (index, step) in steps.iter().enumerate() {
                // These rows name files that have no document.
                if step["type"] == "ADD_FILE" || step["type"] == "COPY_NODE" {
                    let id = step["input"]["id"]
                        .as_str()
                        .or(step["input"]["targetId"].as_str());
                    let child = Child {
                        linked: true,
                        ..Child::default()
                    };
                    drive.children.insert(id.unwrap_or_default().into(), child);
                }
                drive.step(step);
                let nodes = drive.listing().nodes;
                let nodes: Vec<_> = nodes
                    .iter()
                    .map(|n| json!({"id":n.id,"name":n.name,"kind":n.kind,"parentFolder":n.parent_folder}))
                    .collect();
                assert_eq!(
                    json!(nodes),
                    history["listings"][index],
                    "{} after step {index}: {step}",
                    history["name"]
                );
            }
        }
        Ok(())
    }

    /// Take steps by chance and compare the tree that continues with a new one.
    #[test]
    fn a_tree_that_continues_equals_a_new_one() {
        let mut seed = 7u64;
        let mut pick = |below: u64| {
            seed = seed
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (seed >> 33) % below
        };
        let mut continued = 0;
        for _ in 0..60 {
            let mut drive = Drive::default();
            let mut live = Tree::default().live("drive", &[crate::CHILD], BTreeMap::new());
            let (mut hidden, mut read) = (BTreeSet::new(), 0);
            for _ in 0..120 {
                let (id, other) = (format!("f{}", pick(12)), format!("d{}", pick(4)));
                let name = ["Docs", "Docs (2)", "Plan"][pick(3) as usize];
                let parent = match pick(3) {
                    0 => Value::Null,
                    _ => json!(format!("d{}", pick(4))),
                };
                let exists = drive.children.contains_key(&id);
                let step = match pick(9) {
                    _ if !exists => json!({"file":id,"name":name,"parent":parent}),
                    0 => json!({"rename":id,"name":name}),
                    1 | 2 => json!({"move":id,"parent":parent}),
                    3 => json!({"unlink":id}),
                    4 if pick(4) == 0 => json!({"remove":id}),
                    5 | 6 => json!({"type":"ADD_FOLDER",
                        "input":{"folderId":other,"name":name,"parentFolderId":parent}}),
                    7 => json!({"type":"REMOVE_FOLDER","input":{"folderId":other}}),
                    8 => json!({"type":"DELETE_NODE","input":{"id":other}}),
                    _ => json!({"type":"UPDATE_FOLDER","input":{"folderId":other,"name":name}}),
                };
                drive.step(&step);
                match pick(40) {
                    0 => drop(hidden.insert(id.clone())),
                    1 => hidden.clear(),
                    // A peer whose clock is late.
                    2 => drive.now -= 3,
                    _ => {}
                }
                if pick(3) == 0 {
                    continue;
                }
                let all: Vec<_> = (0..12).map(|n| format!("f{n}")).collect();
                let visible = |id: &str| drive.children.get(id).filter(|_| !hidden.contains(id));
                let new = drive.tree.live("drive", &[crate::CHILD], {
                    let shown = all
                        .iter()
                        .filter_map(|id| Some((id.clone(), visible(id)?.clone())));
                    shown.collect()
                });
                let rows = &drive.tree.0[std::mem::replace(&mut read, drive.tree.0.len())..];
                let before: BTreeMap<_, _> = live
                    .ids()
                    .map(|id| (id.to_owned(), format!("{:?}", live.node(id))))
                    .collect();
                let followed = live.follow(all.iter().map(String::as_str), rows, |id| {
                    visible(id).cloned()
                });
                let Some(touched) = followed else {
                    live = new;
                    continue;
                };
                continued += 1;
                let nodes = |live: &Live| -> BTreeMap<_, _> {
                    live.ids()
                        .map(|id| (id.to_owned(), format!("{:?}", live.node(id))))
                        .collect()
                };
                let after = nodes(&live);
                assert_eq!(after, nodes(&new), "{step}");
                for folder in (0..4).map(|n| format!("d{n}")) {
                    let files = live.inside(Some(&folder));
                    let files = files.filter(|id| id.starts_with('f')).count();
                    assert_eq!(live.files(&folder), files, "{step}");
                }
                for (id, node) in before.iter().chain(&after) {
                    let changed = before.get(id) != after.get(id);
                    assert!(
                        !changed || touched.contains(&**id),
                        "{id} {node} after {step}"
                    );
                }
            }
        }
        assert!(continued > 1000, "{continued}");
    }

    #[test]
    fn a_hidden_file_leaves_no_trace_in_other_names() {
        let mut drive = Drive::default();
        drive.step(&json!({"file":"secret","name":"Docs","parent":null}));
        drive.step(&json!({"type":"ADD_FOLDER","input":{"folderId":"a","name":"Docs"}}));
        assert_eq!(drive.listing().get("a").unwrap().name, "Docs (2)");
        drive.children.clear();
        let listing = drive.listing();
        assert_eq!(listing.get("a").unwrap().name, "Docs");
        assert_eq!(listing.list(None, None).len(), 1);
    }

    #[test]
    fn many_equal_names_reuse_the_lowest_free_number() {
        let mut drive = Drive::default();
        let folder = |id: u32| json!({"type":"ADD_FOLDER","input":{"folderId":id.to_string(),"name":"Docs"}});
        for id in 1..=20_000 {
            drive.step(&folder(id));
        }
        for id in [7, 1, 300] {
            drive.step(&json!({"type":"REMOVE_FOLDER","input":{"folderId":id.to_string()}}));
        }
        for id in 20_001..=20_004 {
            drive.step(&folder(id));
        }
        let listing = drive.listing();
        let names: Vec<_> = (20_001..=20_004)
            .map(|id| listing.get(&id.to_string()).unwrap().name.as_str())
            .collect();
        assert_eq!(names, ["Docs", "Docs (7)", "Docs (300)", "Docs (20001)"]);
        // Freeing the first name again and again must not start a new search.
        for id in 30_001..=50_000 {
            drive.step(&json!({"type":"REMOVE_FOLDER","input":{"folderId":"20001"}}));
            drive.step(&folder(20_001));
            drive.step(&folder(id));
        }
        let listing = drive.listing();
        assert_eq!(listing.get("20001").unwrap().name, "Docs");
        assert_eq!(listing.get("50000").unwrap().name, "Docs (40001)");
    }

    #[test]
    fn folders_that_an_earlier_version_stored_still_load() -> Result<()> {
        let node =
            json!({"id":"a","name":"Docs","driveId":"d","kind":"folder","parentFolder":null});
        let tree: Tree = serde_json::from_value(json!({"a":node}))?;
        assert_eq!(
            tree.listing("d", &[], BTreeMap::new())
                .get("a")
                .unwrap()
                .name,
            "Docs"
        );
        let empty: Tree = serde_json::from_value(json!({}))?;
        assert_eq!(empty, Tree::default());
        assert_eq!(serde_json::from_value::<Tree>(json!(tree))?, tree);
        Ok(())
    }
}
