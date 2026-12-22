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
use std::collections::{BTreeMap, BTreeSet};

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
#[derive(Clone, Debug, Default)]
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

fn text<'a>(input: &'a Value, key: &str) -> Option<&'a str> {
    input[key].as_str()
}
fn filled<'a>(input: &'a Value, key: &str) -> Option<&'a str> {
    text(input, key).filter(|id| !id.is_empty())
}
fn owned(value: Option<&str>) -> Option<String> {
    value.map(str::to_owned)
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
        self.0.retain(|row| {
            let key = match row.kind.as_str() {
                "ADD_RELATIONSHIP" | "REMOVE_RELATIONSHIP" | "COPY_NODE" => "targetId",
                "ADD_FILE" => "id",
                _ => return true,
            };
            filled(&row.input, key).is_none_or(&keep)
        });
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
        edges: &[&str],
        children: &BTreeMap<String, Child>,
    ) -> Listing {
        enum Event<'a> {
            Name(&'a str),
            Deleted,
        }
        let mut events: Vec<_> = children
            .iter()
            .flat_map(|(id, child)| {
                let names = child
                    .renames
                    .iter()
                    .map(|(at, name)| (*at, Event::Name(name)));
                let deleted = child.deleted.map(|at| (at, Event::Deleted));
                names.chain(deleted).map(move |(at, event)| (at, id, event))
            })
            .collect();
        events.sort_by_key(|(at, ..)| *at);
        let mut events = events.into_iter().peekable();
        let mut fold = Fold {
            drive,
            edges,
            children,
            names: children
                .iter()
                .map(|(id, child)| (id.as_str(), child.name.as_str()))
                .collect(),
            nodes: BTreeMap::new(),
            children_of: BTreeSet::new(),
            taken: BTreeSet::new(),
            numbers: BTreeMap::new(),
        };
        let ends = self.0.iter().map(|row| (row.at, Some(row)));
        for (until, row) in ends.chain([(i64::MAX, None)]) {
            while let Some((_, id, event)) = events.next_if(|(at, ..)| *at <= until) {
                match event {
                    Event::Name(name) => fold.rename(id, name),
                    Event::Deleted => {
                        fold.names.remove(id.as_str());
                        fold.remove(id);
                    }
                }
            }
            if let Some(row) = row {
                fold.apply(row);
            }
        }
        let linked = |node: &Node| {
            node.kind == Kind::Folder || children.get(&node.id).is_some_and(|child| child.linked)
        };
        let nodes = fold.nodes.into_values().map(|entry| entry.node);
        nodes.filter(linked).collect()
    }
}

struct Entry {
    node: Node,
    /// The name before a number was added.
    requested: String,
    edges: BTreeSet<String>,
}

type Label = (Option<String>, String);

struct Fold<'a> {
    drive: &'a str,
    edges: &'a [&'a str],
    children: &'a BTreeMap<String, Child>,
    names: BTreeMap<&'a str, &'a str>,
    nodes: BTreeMap<String, Entry>,
    /// The parent and id of every node that has a parent.
    children_of: BTreeSet<(String, String)>,
    taken: BTreeSet<Label>,
    numbers: BTreeMap<Label, Numbers>,
}

/// The numbers of one requested name in one folder. A peer chooses the rows,
/// and every listing applies them, so a search must not start at 1 each time.
#[derive(Default)]
struct Numbers {
    /// Numbers from here on were never tried.
    next: u64,
    /// Smaller numbers that a node gave back.
    freed: BTreeSet<u64>,
}

impl<'a> Fold<'a> {
    fn rename(&mut self, id: &'a str, name: &'a str) {
        self.names.insert(id, name);
        if self
            .nodes
            .get(id)
            .is_some_and(|entry| entry.node.kind == Kind::File)
        {
            self.update(id, Some(name), None);
        }
    }

    fn remove(&mut self, id: &str) -> Option<Entry> {
        let entry = self.nodes.remove(id)?;
        let label = (entry.node.parent_folder.clone(), entry.node.name.clone());
        self.taken.remove(&label);
        let (parent, name) = label;
        if let Some(parent) = &parent {
            self.children_of.remove(&(parent.clone(), id.to_owned()));
        }
        let numbered = name.strip_suffix(')').and_then(|s| s.rsplit_once(" ("));
        let numbered = numbered.and_then(|(base, n)| Some((base.to_owned(), n.parse().ok()?)));
        for (base, number) in numbered.into_iter().chain([(name, 1)]) {
            if let Some(numbers) = self.numbers.get_mut(&(parent.clone(), base))
                && number < numbers.next
            {
                numbers.freed.insert(number);
            }
        }
        Some(entry)
    }

    /// Add or replace a node. A replaced node keeps its place in the order.
    fn put(&mut self, at: i64, id: &str, kind: Kind, requested: &str, parent: Option<String>) {
        let previous = self.remove(id);
        let numbers = self.numbers.entry((parent.clone(), requested.to_owned()));
        let numbers = numbers.or_default();
        let mut slot = (parent, String::new());
        loop {
            // Another node can have asked for a name that ends in a number.
            let number = numbers.freed.pop_first().unwrap_or_else(|| {
                numbers.next = numbers.next.max(1) + 1;
                numbers.next - 1
            });
            slot.1 = match number {
                1 => requested.to_owned(),
                n => format!("{requested} ({n})"),
            };
            if !self.taken.contains(&slot) {
                break;
            }
        }
        let (parent_folder, name) = slot.clone();
        self.taken.insert(slot);
        if let Some(parent) = &parent_folder {
            self.children_of.insert((parent.clone(), id.to_owned()));
        }
        let document_type = (kind == Kind::File)
            .then(|| {
                self.children
                    .get(id)
                    .map(|child| child.document_type.clone())
            })
            .flatten();
        let node = Node {
            id: id.into(),
            name,
            drive_id: self.drive.into(),
            kind,
            parent_folder,
            document_type,
            created: previous.as_ref().map_or(at, |entry| entry.node.created),
        };
        self.nodes.insert(
            id.into(),
            Entry {
                node,
                requested: requested.into(),
                edges: previous.map(|entry| entry.edges).unwrap_or_default(),
            },
        );
    }

    /// Change the requested name, the folder or both. The number is chosen
    /// again, also when nothing changed.
    fn update(&mut self, id: &str, name: Option<&str>, parent: Option<Option<&str>>) {
        let Some(entry) = self.nodes.get(id) else {
            return;
        };
        let name = name.unwrap_or(&entry.requested).to_owned();
        let parent = match parent {
            Some(parent) => owned(parent),
            None => entry.node.parent_folder.clone(),
        };
        self.put(entry.node.created, id, entry.node.kind, &name, parent);
    }

    /// The node and everything below it.
    fn subtree(&self, id: &str) -> BTreeSet<String> {
        let mut found = BTreeSet::new();
        let mut next: Vec<_> = self.nodes.get_key_value(id).into_iter().collect();
        while let Some((id, _)) = next.pop() {
            if found.insert(id.clone()) {
                let below = self.children_of.range((id.clone(), String::new())..);
                let below = below.take_while(|(parent, _)| parent == id);
                next.extend(below.filter_map(|(_, child)| self.nodes.get_key_value(child)));
            }
        }
        found
    }
    /// The node is the ancestor of a node, or that node itself.
    fn contains(&self, ancestor: &str, id: &str) -> bool {
        let mut seen = BTreeSet::new();
        let mut next = self.nodes.get_key_value(id);
        while let Some((id, entry)) = next {
            if id == ancestor {
                return true;
            }
            if !seen.insert(id) {
                return false;
            }
            let parent = entry.node.parent_folder.as_ref();
            next = parent.and_then(|parent| self.nodes.get_key_value(parent));
        }
        false
    }

    fn file(&self, at: i64, id: &str) -> bool {
        self.children
            .get(id)
            .is_some_and(|child| child.deleted.is_none_or(|deleted| at < deleted))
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
                self.put(at, id, Kind::Folder, name, owned(parent));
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
                if !self.edges.contains(&edge) {
                    return;
                }
                if kind == "REMOVE_RELATIONSHIP" {
                    if let Some(entry) = self.nodes.get_mut(id) {
                        entry.edges.remove(edge);
                        if entry.edges.is_empty() {
                            self.remove(id);
                        }
                    }
                } else if self.file(at, id) {
                    let metadata = &input["metadata"];
                    let name = filled(metadata, "name")
                        .or(self.names.get(id).copied())
                        .unwrap_or_default()
                        .to_owned();
                    let parent = owned(text(metadata, "parentFolderId"));
                    self.put(at, id, Kind::File, &name, parent);
                    if let Some(entry) = self.nodes.get_mut(id) {
                        entry.edges.insert(edge.into());
                    }
                }
            }
            "ADD_FILE" => {
                if let (Some(id), Some(_)) = (filled(input, "id"), filled(input, "documentType"))
                    && self.file(at, id)
                {
                    let name = text(input, "name").unwrap_or_default();
                    let parent = owned(text(input, "parentFolder"));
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
                let folder = |entry: &Entry| entry.node.kind == Kind::Folder;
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
                let kind = entry.node.kind;
                let name = filled(input, "targetName").unwrap_or(&entry.requested);
                let (name, parent) = (name.to_owned(), filled(input, "targetParentFolder"));
                if kind == Kind::Folder || self.file(at, id) {
                    self.put(at, id, kind, &name, owned(parent));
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
            self.tree.listing("drive", &[crate::CHILD], &self.children)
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
            tree.listing("d", &[], &BTreeMap::new())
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
