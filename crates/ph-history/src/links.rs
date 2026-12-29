//! The links of a document, one entry for each accepted operation that
//! changed them. A store keeps the entries apart from the document, so that
//! one more child does not rewrite the others.
use crate::{Apart, Contents, Document, Edge, Header};
use anyhow::{Result, bail};
use ph_drive::{Row, Tree, document_drive::NodeChange};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, HashMap};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum EdgeChange {
    Added(Edge),
    Changed(Edge),
    Removed(Edge),
}
impl EdgeChange {
    pub fn edge(&self) -> &Edge {
        match self {
            Self::Added(edge) | Self::Changed(edge) | Self::Removed(edge) => edge,
        }
    }
    /// The relationship after this change.
    pub fn present(&self) -> Option<&Edge> {
        match self {
            Self::Added(edge) | Self::Changed(edge) => Some(edge),
            Self::Removed(_) => None,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Link {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub edge: Option<EdgeChange>,
    /// What the listing of a drive needs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub row: Option<Row>,
    /// What the row did to the nodes of a document-drive.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nodes: Option<NodeChange>,
}
impl Link {
    pub(crate) fn of(edge: Option<EdgeChange>, row: Option<Row>) -> Option<Self> {
        (edge.is_some() || row.is_some()).then_some(Self {
            edge,
            row,
            nodes: None,
        })
    }
    pub(crate) fn nodes(change: NodeChange) -> Self {
        Self {
            nodes: Some(change),
            ..Self::default()
        }
    }
}

impl Document {
    /// Replace the links with the result of these entries, oldest first.
    pub fn set_links(&mut self, links: impl IntoIterator<Item = Link>) {
        let mut edges: Vec<Option<Edge>> = Vec::new();
        let mut at = HashMap::new();
        let mut folders = Tree::default();
        let mut contents = Contents::default();
        for link in links {
            folders.extend(link.row);
            if let Some(change) = &link.nodes {
                contents.follow(change);
            }
            let Some(change) = link.edge else { continue };
            let edge = change.edge();
            let pair = (edge.target_id.clone(), edge.relationship_type.clone());
            match change {
                EdgeChange::Removed(_) => {
                    if let Some(index) = at.remove(&pair) {
                        edges[index] = None;
                    }
                }
                EdgeChange::Added(edge) | EdgeChange::Changed(edge) => {
                    let index = *at.entry(pair).or_insert(edges.len());
                    if index == edges.len() {
                        edges.push(None);
                    }
                    edges[index] = Some(edge);
                }
            }
        }
        self.relationships = edges.into_iter().flatten().collect();
        self.folders = folders;
        self.set_contents(contents);
    }
    /// Take the links of a document whose operations are not at hand.
    pub fn take_links(&mut self) -> Vec<Link> {
        let nodes = self.listed_nodes(false);
        self.apart = self.apart.place();
        let edges = std::mem::take(&mut self.relationships);
        let rows = std::mem::take(&mut self.folders).into_rows();
        let edges = edges
            .into_iter()
            .map(|edge| Link::of(Some(EdgeChange::Added(edge)), None));
        let rows = rows.into_iter().map(|row| Link::of(None, Some(row)));
        edges.chain(rows).flatten().chain(nodes).collect()
    }
    pub fn has_links(&self) -> bool {
        !self.relationships.is_empty()
            || self.folders != Tree::default()
            || self.contents().is_some()
    }
    /// The document apart from its links. Their number does not change the
    /// size of this copy.
    pub fn without_links(&self) -> Self {
        Self {
            header: self.header.clone(),
            state: self.state.clone(),
            initial_state: self.initial_state.clone(),
            revisions: self.revisions.clone(),
            hashes: self.hashes.clone(),
            relationships: vec![],
            folders: Tree::default(),
            renames: self.renames.clone(),
            keep_slug: self.keep_slug,
            apart: self.apart.place(),
        }
    }
    /// Like `without_links`, and the states move out of this document.
    pub fn take_without_links(&mut self) -> Self {
        let state = std::mem::take(&mut self.state);
        let initial_state = std::mem::take(&mut self.initial_state);
        Self {
            state,
            initial_state,
            ..self.without_links()
        }
    }
    /// The JSON of `without_links`, without the empty fields of the links and
    /// without a copy of the states.
    pub fn bare(&self) -> impl Serialize + '_ {
        let Self {
            header,
            state,
            initial_state,
            revisions,
            hashes,
            relationships: _,
            folders: _,
            renames,
            keep_slug,
            apart,
        } = self;
        Bare {
            header,
            state,
            initial_state,
            revisions,
            hashes,
            renames,
            keep_slug: *keep_slug,
            apart: apart.place(),
        }
    }
    /// The parts of the JSON that are small. The states are not among them.
    pub(crate) fn frame(&self, links: bool) -> Result<Map<String, Value>> {
        let (relationships, folders) = match links {
            true => (self.relationships.clone(), self.folders.clone()),
            false => Default::default(),
        };
        let frame = serde_json::to_value(Self {
            header: self.header.clone(),
            state: Value::Null,
            initial_state: Value::Null,
            revisions: self.revisions.clone(),
            hashes: self.hashes.clone(),
            relationships,
            folders,
            renames: self.renames.clone(),
            keep_slug: self.keep_slug,
            apart: self.apart.place(),
        })?;
        let Value::Object(mut frame) = frame else {
            bail!("a document must be an object");
        };
        frame.retain(|name, _| name != STATE && name != INITIAL_STATE);
        Ok(frame)
    }
}
pub(crate) const STATE: &str = "state";
pub(crate) const INITIAL_STATE: &str = "initialState";

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Bare<'a> {
    header: &'a Header,
    state: &'a Value,
    initial_state: &'a Value,
    revisions: &'a BTreeMap<String, u32>,
    hashes: &'a BTreeMap<String, String>,
    #[serde(skip_serializing_if = "<[_]>::is_empty")]
    renames: &'a [(i64, String)],
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    keep_slug: bool,
    #[serde(skip_serializing_if = "Apart::is_no")]
    apart: Apart,
}
