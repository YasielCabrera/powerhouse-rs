//! The nodes of a document-drive, apart from its state. A drive can have
//! thousands of them, and a row changes few. So a store keeps what each row
//! did to them in the links, and only the rows of the global scope need them.
//! The state with its nodes stays the one that every reader and the hash see.
use crate::{Document, Link};
use anyhow::{Context, Result, ensure};
use ph_drive::document_drive::{self, NodeChange, Nodes};
use ph_model::Registry;
use ph_wire::{GLOBAL, state_hash, state_hash_with};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;
use std::fmt::Write;

/// The key of the list in the state.
const NODES: &str = "nodes";

/// The present nodes, and those of the initial state.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Contents {
    pub nodes: Nodes,
    pub first: Nodes,
}
impl Contents {
    pub fn follow(&mut self, change: &NodeChange) {
        if let NodeChange::List { initial: true, .. } = change {
            self.first.apply(change);
        }
        self.nodes.apply(change);
    }
    /// The changes that make these contents, out of others with `again`.
    fn listed(&self, again: bool) -> Vec<NodeChange> {
        let mut changes = self.first.listed(again, true);
        changes.extend(self.nodes.since(&self.first));
        changes
    }
    /// About how much memory they need.
    pub fn bytes(&self) -> usize {
        self.nodes.bytes() + self.first.bytes()
    }
}

/// Where the nodes of a document-drive are. A stored document only says
/// whether its state has them.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum Apart {
    /// In the state, as in every other model.
    #[default]
    No,
    /// The links have them.
    Elsewhere,
    Here(Contents),
}
impl Apart {
    pub(crate) fn is_no(&self) -> bool {
        *self == Self::No
    }
    /// The same place, without the nodes.
    pub(crate) fn place(&self) -> Self {
        match self {
            Self::No => Self::No,
            _ => Self::Elsewhere,
        }
    }
}
impl Serialize for Apart {
    fn serialize<S: Serializer>(&self, to: S) -> std::result::Result<S::Ok, S::Error> {
        (!self.is_no()).serialize(to)
    }
}
impl<'de> Deserialize<'de> for Apart {
    fn deserialize<D: Deserializer<'de>>(from: D) -> std::result::Result<Self, D::Error> {
        Ok(match bool::deserialize(from)? {
            true => Self::Elsewhere,
            false => Self::No,
        })
    }
}

fn list(state: &Value) -> Option<&Vec<Value>> {
    state[GLOBAL].get(NODES)?.as_array()
}
/// Whether the reducer of these drives can work on nodes that are apart. A
/// package can replace the model, and its reducer needs the complete state.
pub fn runs_apart(models: &Registry, document_type: &str) -> bool {
    document_type == document_drive::ID
        && models
            .latest(document_type)
            .is_some_and(document_drive::is_native)
}

impl Document {
    /// Whether the nodes are apart from the state, here or elsewhere.
    pub fn is_apart(&self) -> bool {
        !self.apart.is_no()
    }
    /// The nodes that are apart, when this document has them.
    pub fn contents(&self) -> Option<&Contents> {
        match &self.apart {
            Apart::Here(contents) => Some(contents),
            _ => None,
        }
    }
    /// Whether the nodes are missing here.
    pub fn lacks_nodes(&self) -> bool {
        self.apart == Apart::Elsewhere
    }
    /// Supply the nodes that an earlier reader of the links has.
    pub fn set_contents(&mut self, contents: Contents) {
        if self.is_apart() {
            self.apart = Apart::Here(contents);
        }
    }
    /// Whether a row can continue from this document: its nodes are where the
    /// reducer of the present model expects them.
    pub fn fits(&self, models: &Registry) -> bool {
        let lists = || list(&self.state).is_some() && list(&self.initial_state).is_some();
        match runs_apart(models, &self.header.document_type) {
            true => self.is_apart() || !lists(),
            false => !self.is_apart(),
        }
    }
    /// Take the nodes out of the state of a document-drive. A state without
    /// a list of nodes stays as it is, and so does every other model.
    pub fn split(&mut self, models: &Registry) -> Result<()> {
        if self.is_apart() || !runs_apart(models, &self.header.document_type) {
            return Ok(());
        }
        let (Some(nodes), Some(first)) = (list(&self.state), list(&self.initial_state)) else {
            return Ok(());
        };
        let first = Nodes::new(first)?;
        let nodes = Nodes::new(nodes)?;
        for state in [&mut self.state, &mut self.initial_state] {
            if let Some(global) = state[GLOBAL].as_object_mut() {
                global.remove(NODES);
            }
        }
        // Equal lists share their memory.
        let nodes = if nodes == first { first.clone() } else { nodes };
        self.apart = Apart::Here(Contents { nodes, first });
        Ok(())
    }
    /// Put the nodes back, for a reader of the complete state. A scope that
    /// the reader may not see stays away.
    pub fn join(&mut self) -> Result<()> {
        let contents = match std::mem::take(&mut self.apart) {
            Apart::No => return Ok(()),
            Apart::Here(contents) => contents,
            // This reader has no global scope that could miss them.
            Apart::Elsewhere if self.state.get(GLOBAL).is_none() => return Ok(()),
            Apart::Elsewhere => {
                self.apart = Apart::Elsewhere;
                anyhow::bail!("the nodes of drive {} are missing", self.header.id);
            }
        };
        let states = [
            (&mut self.state, contents.nodes),
            (&mut self.initial_state, contents.first),
        ];
        for (state, nodes) in states {
            if let Some(global) = state.get_mut(GLOBAL).and_then(Value::as_object_mut) {
                global.insert(NODES.into(), nodes.values()?);
            }
        }
        Ok(())
    }
    pub fn joined(mut self) -> Result<Self> {
        self.join()?;
        Ok(self)
    }
    /// The JSON of the complete state, for a caller that sends it as text. The
    /// nodes that are here already have their text.
    pub fn state_text(&self) -> Result<String> {
        let (Some(contents), Some(global)) = (self.contents(), self.state[GLOBAL].as_object())
        else {
            ensure!(
                !self.lacks_nodes() || self.state.get(GLOBAL).is_none(),
                "the nodes of drive {} are missing",
                self.header.id
            );
            return Ok(self.state.to_string());
        };
        let scopes = self.state.as_object().context("expected a state")?;
        let mut text = String::with_capacity(contents.nodes.bytes());
        text.push('{');
        for (scope, state) in scopes.iter().filter(|(scope, _)| *scope != GLOBAL) {
            write!(text, "{}:{state},", Value::from(scope.as_str()))?;
        }
        write!(text, r#""{GLOBAL}":{{"#)?;
        for (field, value) in global {
            write!(text, "{}:{value},", Value::from(field.as_str()))?;
        }
        write!(text, r#""{NODES}":["#)?;
        for (n, node) in contents.nodes.iter().enumerate() {
            text.push_str(if n == 0 { "" } else { "," });
            text.push_str(node.json());
        }
        text.push_str("]}}");
        Ok(text)
    }
    /// The hash of a scope as it is now.
    pub fn scope_hash(&self, scope: &str) -> Result<String> {
        let state = &self.state[scope];
        match &self.apart {
            Apart::No => state_hash(state),
            _ if scope != GLOBAL => state_hash(state),
            Apart::Elsewhere => anyhow::bail!("the nodes of drive {} are missing", self.header.id),
            Apart::Here(contents) => {
                let rest = state.as_object().context("expected a global state")?;
                state_hash_with(rest, NODES, contents.nodes.iter().map(|node| node.json()))
            }
        }
    }
    /// The entries that bring the nodes of a document whose operations are not
    /// at hand. With `again`, earlier entries brought other nodes.
    pub fn listed_nodes(&self, again: bool) -> Vec<Link> {
        let changes = self.contents().map(|contents| contents.listed(again));
        changes.into_iter().flatten().map(Link::nodes).collect()
    }
}
