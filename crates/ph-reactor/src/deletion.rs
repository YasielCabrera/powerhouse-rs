//! Discover the documents affected by a delete. The topology must include
//! unreadable parents. A filtered listing can turn a shared file into an
//! apparent orphan. Only authorized endpoints leave this module.
use crate::{Document, DocumentKey, HEAD, MAX_TRIES, View, over_limit};
use anyhow::{Context, Result, ensure};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Propagation {
    Orphan,
    /// Follow "child" edges to documents with no other incoming references.
    Cascade,
    /// Native opt-in for applications that also own drive file placements.
    CascadeFiles,
}

#[derive(Debug)]
pub struct DeleteTarget {
    pub key: DocumentKey,
    pub incoming: Vec<(DocumentKey, String)>,
}

#[derive(Default)]
struct Topology {
    live: BTreeSet<DocumentKey>,
    incoming: BTreeMap<DocumentKey, Vec<(DocumentKey, String)>>,
    children: BTreeMap<DocumentKey, BTreeSet<DocumentKey>>,
}
impl Topology {
    fn index(&mut self, doc: Document, mode: Propagation) {
        let source = doc.key();
        if !doc.deleted() && doc.ready() {
            self.live.insert(source.clone());
        }
        for edge in doc.relationships {
            let child = DocumentKey::new(&edge.target_id, &source.branch);
            if mode != Propagation::Orphan
                && (edge.relationship_type == "child"
                    || mode == Propagation::CascadeFiles
                        && edge.relationship_type == ph_drive::CHILD)
            {
                self.children
                    .entry(source.clone())
                    .or_default()
                    .insert(child.clone());
            }
            self.incoming
                .entry(child)
                .or_default()
                .push((source.clone(), edge.relationship_type));
        }
    }
    /// Count *all* incoming edge kinds, even a non-child edge from a
    /// different source. Reconsider diamonds once their last parent joins.
    fn expand(&self, roots: Vec<DocumentKey>) -> Vec<DocumentKey> {
        let mut order = roots;
        let mut selected: BTreeSet<_> = order.iter().cloned().collect();
        let mut pending = BTreeSet::new();
        let mut start = 0;
        while start < order.len() {
            for parent in &order[start..] {
                if let Some(children) = self.children.get(parent) {
                    pending.extend(
                        children
                            .iter()
                            .filter(|k| !selected.contains(*k) && self.live.contains(*k))
                            .cloned(),
                    );
                }
            }
            let ready: Vec<_> = pending
                .iter()
                .filter(|candidate| {
                    self.incoming[*candidate]
                        .iter()
                        .all(|(from, _)| selected.contains(from))
                })
                .cloned()
                .collect();
            start = order.len();
            for next in ready {
                pending.remove(&next);
                selected.insert(next.clone());
                order.push(next);
            }
        }
        order
    }
}
impl View {
    /// Return parent-first targets and the source and kind of each incoming
    /// edge. Metadata and excluded parent IDs are not exposed. These are a
    /// read snapshot. Write admission is still required for every job.
    pub async fn deletion_targets(
        &self,
        roots: &[DocumentKey],
        mode: Propagation,
    ) -> Result<Vec<DeleteTarget>> {
        if roots.is_empty() {
            return Ok(Vec::new());
        }
        let branch = &roots[0].branch;
        for _ in 0..MAX_TRIES {
            let store = self.reactor.store();
            let head = store.head().await?;
            let mut ids = vec![];
            for key in roots {
                ensure!(
                    key.branch == *branch,
                    "one deletion batch requires one branch"
                );
                let key = self.require(key).await?.key();
                if !ids.contains(&key) {
                    ids.push(key)
                }
            }
            let mut topology = Topology::default();
            let mut after = None;
            loop {
                let page = store.scan(HEAD, "", after.as_deref(), 128).await?;
                let last = page.len() < 128;
                for mut entry in page {
                    after = Some(entry.key);
                    let doc: Document = serde_json::from_value(entry.value["document"].take())?;
                    if doc.header.branch == *branch {
                        topology.index(doc, mode)
                    }
                }
                if last {
                    break;
                }
            }
            let mut result = vec![];
            let mut checked = BTreeSet::new();
            for key in topology.expand(ids) {
                ensure!(topology.live.contains(&key), "DocumentNotFoundError");
                let mut incoming = topology.incoming.remove(&key).unwrap_or_default();
                incoming.retain(|(source, _)| topology.live.contains(source));
                for k in std::iter::once(&key).chain(incoming.iter().map(|(k, _)| k)) {
                    if checked.insert(k.clone()) {
                        self.get(k)
                            .await?
                            .filter(|d| d.state.get(ph_wire::DOCUMENT).is_some())
                            .context("DocumentNotFoundError")?;
                    }
                }
                result.push(DeleteTarget { key, incoming });
            }
            if store.head().await? == head {
                return Ok(result);
            }
        }
        Err(over_limit())
    }
}
