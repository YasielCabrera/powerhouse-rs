//! Which documents each drive contains. A pass keeps this for the next one
//! and reads only what the rows in between can have changed.
use crate::Result;
use ph_drive::CHILD;
use ph_sdk::{
    Document, DocumentKey,
    reactor::{Reactor, Row},
};
use ph_wire::{AUTH, DOCUMENT};
use std::collections::{BTreeMap, BTreeSet};

pub(crate) fn is_child(kind: &str) -> bool {
    matches!(kind, "child" | CHILD)
}

#[derive(Default)]
pub(crate) struct Members {
    /// `Reactor::rebuilds` when this was read.
    pub rebuilds: u64,
    pub branches: BTreeMap<String, Branch>,
}

struct Known {
    /// Without its relationships.
    document: Document,
    children: BTreeSet<String>,
}
impl Known {
    fn new(document: &Document) -> Self {
        let edges = document.relationships.iter();
        Self {
            children: edges
                .filter(|edge| is_child(&edge.relationship_type))
                .map(|edge| edge.target_id.clone())
                .collect(),
            document: document.without_links(),
        }
    }
}

/// The drives of one branch, and every document that each of them contains.
#[derive(Default)]
pub(crate) struct Branch {
    drives: BTreeMap<String, Known>,
    pub members: BTreeMap<String, BTreeSet<String>>,
    /// The drives that contain a document. The reverse of `members`.
    pub owners: BTreeMap<String, BTreeSet<String>>,
}
impl Branch {
    pub fn new(drives: Vec<Document>) -> Self {
        let known = drives
            .iter()
            .map(|doc| (doc.header.id.clone(), Known::new(doc)));
        let mut branch = Self {
            drives: known.collect(),
            ..Default::default()
        };
        for id in branch.drives.keys().cloned().collect::<Vec<_>>() {
            branch.walk(&id);
        }
        branch
    }
    /// Follow the children of a drive again.
    fn walk(&mut self, id: &str) {
        let children = |id: &str| {
            let known = self.drives.get(id);
            known.into_iter().flat_map(|known| known.children.iter())
        };
        let mut seen = BTreeSet::from([id.to_owned()]);
        let mut pending: Vec<_> = children(id).collect();
        while let Some(next) = pending.pop() {
            if !seen.contains(next) && self.expands(next) {
                pending.extend(children(next));
            }
            seen.insert(next.clone());
        }
        let old = self.members.insert(id.to_owned(), seen.clone());
        for gone in old.iter().flatten().filter(|id| !seen.contains(*id)) {
            if let Some(owners) = self.owners.get_mut(gone) {
                owners.remove(id);
                if owners.is_empty() {
                    self.owners.remove(gone);
                }
            }
        }
        for member in seen {
            self.owners.entry(member).or_default().insert(id.to_owned());
        }
    }
    fn expands(&self, id: &str) -> bool {
        let known = self.drives.get(id);
        known.is_none_or(|known| !known.document.deleted())
    }
    /// The drives that contain this one, and itself.
    fn containing(&self, id: &str) -> BTreeSet<String> {
        let mut owners = self.owners.get(id).cloned().unwrap_or_default();
        owners.insert(id.to_owned());
        owners.retain(|id| self.drives.contains_key(id));
        owners
    }
}

/// What the rows of a page can have changed in one drive.
#[derive(Default)]
pub(crate) struct Change {
    /// Read every relationship again.
    all: bool,
    targets: BTreeSet<String>,
}
impl Change {
    pub fn add(&mut self, row: &Row) {
        let action = &row.operation.action;
        match (action.scope.as_str(), action.kind.as_str()) {
            (DOCUMENT, "ADD_RELATIONSHIP" | "UPDATE_RELATIONSHIP" | "REMOVE_RELATIONSHIP") => {
                self.targets
                    .extend(action.input["targetId"].as_str().map(str::to_owned));
            }
            // A permission can also deny a relationship that was there.
            (DOCUMENT | AUTH, _) => self.all = true,
            _ => (),
        }
    }
}

impl Members {
    pub fn document(&self, key: &DocumentKey) -> Option<&Document> {
        let known = self.branches.get(&key.branch)?.drives.get(&key.document_id);
        known.map(|known| &known.document)
    }
    /// Read a drive after a change. The processors of a server belong to the
    /// server itself, so no permission hides a part of it.
    pub async fn refresh(
        &mut self,
        reactor: &Reactor,
        key: &DocumentKey,
        change: Change,
    ) -> Result<Option<Document>> {
        let view = reactor.local().unrestricted();
        let branch = self.branches.entry(key.branch.clone()).or_default();
        let id = &key.document_id;
        let all = change.all || !branch.drives.contains_key(id);
        let read = if all {
            view.get_scopes(key, None, true).await?
        } else {
            view.bare(key, true).await?
        };
        let Some(document) = read else {
            return Ok(None);
        };
        let found = document.without_links();
        if all {
            let known = Known::new(&document);
            let old = branch.drives.insert(id.clone(), known);
            let new = &branch.drives[id];
            let same = old.is_some_and(|old| {
                old.children == new.children && old.document.deleted() == new.document.deleted()
            });
            if !same {
                for id in branch.containing(id) {
                    branch.walk(&id);
                }
            }
            return Ok(Some(found));
        }
        let known = branch.drives.get_mut(id).expect("known drive");
        known.document = document;
        for target in change.targets {
            let child = DocumentKey::new(&target, &key.branch);
            let edges = view.sources(&child, None).await?;
            let linked = edges
                .iter()
                .any(|edge| edge.source_id == *id && is_child(&edge.relationship_type));
            let known = branch.drives.get_mut(id).expect("known drive");
            if linked == known.children.contains(&target) {
                continue;
            }
            if linked {
                known.children.insert(target.clone());
            } else {
                known.children.remove(&target);
            }
            for owner in branch.containing(id) {
                if !linked || branch.drives.contains_key(&target) {
                    branch.walk(&owner);
                } else if owner == *id || branch.expands(id) {
                    // Nothing is below a document that is not a drive.
                    let members = branch.members.entry(owner.clone()).or_default();
                    members.insert(target.clone());
                    branch
                        .owners
                        .entry(target.clone())
                        .or_default()
                        .insert(owner);
                }
            }
        }
        Ok(Some(found))
    }
}
