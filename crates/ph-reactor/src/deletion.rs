//! Discover the documents affected by a delete. The topology must include
//! unreadable parents. A filtered listing can turn a shared file into an
//! apparent orphan. Only authorized endpoints leave this module.
use crate::{
    DocumentKey, HEAD, MAX_TRIES, Reactor, View, damage::parse, execution::Head, links::Linked,
    over_limit,
};
use anyhow::{Context, Result, ensure};
use ph_wire::Fault;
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

/// The part of the graph that a deletion reaches, read from the write heads
/// and the index of the relationships by target.
struct Topology<'a> {
    reactor: &'a Reactor,
    mode: Propagation,
    live: BTreeMap<DocumentKey, bool>,
    incoming: BTreeMap<DocumentKey, Vec<(DocumentKey, String)>>,
    /// The state of the relationships whose children were read.
    outgoing: BTreeMap<DocumentKey, Linked>,
}
impl Topology<'_> {
    /// Read which of these documents exist and are not deleted.
    async fn check(&mut self, keys: impl IntoIterator<Item = DocumentKey>) -> Result<()> {
        let mut keys: Vec<_> = keys.into_iter().collect();
        keys.retain(|key| !self.live.contains_key(key));
        for chunk in keys.chunks(64) {
            let names: Vec<_> = chunk.iter().map(DocumentKey::storage_key).collect();
            let names: Vec<_> = names.iter().map(String::as_str).collect();
            self.live
                .extend(chunk.iter().map(|key| (key.clone(), false)));
            for row in self.reactor.store().lookup(HEAD, &names).await? {
                let head: Head = parse(HEAD, &row.key, row.revision, row.value)?;
                let live = !head.document.deleted() && head.document.ready();
                self.live.insert(head.document.key(), live);
            }
        }
        Ok(())
    }
    async fn incoming(&mut self, key: &DocumentKey) -> Result<&Vec<(DocumentKey, String)>> {
        if !self.incoming.contains_key(key) {
            let links = self.stored_incoming(key).await?;
            self.incoming.insert(key.clone(), links);
        }
        Ok(&self.incoming[key])
    }
    async fn stored_incoming(&self, key: &DocumentKey) -> Result<Vec<(DocumentKey, String)>> {
        let mut links = self.reactor.incoming(key).await?;
        links.retain(|link| link.edge.is_some());
        // The deletion removes them in this order.
        links.sort_by_cached_key(|link| {
            let created = link.edge.as_ref().map(|edge| edge.created_at.clone());
            (link.source.storage_key(), created)
        });
        let links = links.into_iter().map(|link| (link.source, link.kind));
        Ok(links.collect())
    }
    /// Whether a document that this deletes got or lost a relationship while
    /// others were read. Edits of other documents do not matter.
    async fn is_current(&self, targets: &[DocumentKey]) -> Result<bool> {
        let parents: Vec<_> = self.outgoing.keys().cloned().collect();
        let heads = self.reactor.heads_at(&parents).await?;
        let links = |(_, head): &(u64, Head)| (head.document.key(), head.links);
        if self.outgoing != heads.iter().map(links).collect() {
            return Ok(false);
        }
        for key in targets {
            if self.incoming.get(key) != Some(&self.stored_incoming(key).await?) {
                return Ok(false);
            }
        }
        Ok(true)
    }
    async fn children(&mut self, parent: &DocumentKey) -> Result<BTreeSet<DocumentKey>> {
        let (_, head) = self.reactor.linked_head(parent).await?;
        if let Some(head) = &head {
            self.outgoing.insert(parent.clone(), head.links);
        }
        let edges = head.map(|head| head.document.relationships);
        let edges = edges.into_iter().flatten().filter(|edge| {
            edge.relationship_type == "child"
                || self.mode == Propagation::CascadeFiles
                    && edge.relationship_type == ph_drive::CHILD
        });
        Ok(edges
            .map(|edge| DocumentKey::new(edge.target_id, &parent.branch))
            .collect())
    }
    /// Count *all* incoming edge kinds, even a non-child edge from a
    /// different source. Reconsider diamonds once their last parent joins.
    async fn expand(&mut self, roots: Vec<DocumentKey>) -> Result<Vec<DocumentKey>> {
        self.check(roots.iter().cloned()).await?;
        let mut order = roots;
        if self.mode == Propagation::Orphan {
            return Ok(order);
        }
        let mut selected: BTreeSet<_> = order.iter().cloned().collect();
        let mut pending = BTreeSet::new();
        let mut start = 0;
        while start < order.len() {
            for parent in &order[start..] {
                let mut children = self.children(parent).await?;
                children.retain(|key| !selected.contains(key));
                self.check(children.iter().cloned()).await?;
                pending.extend(children.into_iter().filter(|key| self.live[key]));
            }
            let mut ready = Vec::new();
            for candidate in &pending {
                let links = self.incoming(candidate).await?;
                if links.iter().all(|(from, _)| selected.contains(from)) {
                    ready.push(candidate.clone());
                }
            }
            start = order.len();
            for next in ready {
                pending.remove(&next);
                selected.insert(next.clone());
                order.push(next);
            }
        }
        Ok(order)
    }
}
impl View {
    /// Return parent-first targets and the source and kind of each incoming
    /// edge. Metadata and excluded parent IDs are not exposed. Later changes are
    /// not in them, and write admission is still required for every job.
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
            let mut ids = vec![];
            for key in roots {
                ensure!(
                    key.branch == *branch,
                    "one deletion batch requires one branch"
                );
                let key = self.outline(key, false).await?;
                let key = key.context(Fault::DOCUMENT_NOT_FOUND)?.key();
                if !ids.contains(&key) {
                    ids.push(key)
                }
            }
            let mut topology = Topology {
                reactor: &self.reactor,
                mode,
                live: BTreeMap::new(),
                incoming: BTreeMap::new(),
                outgoing: BTreeMap::new(),
            };
            let mut result = vec![];
            let mut checked = BTreeSet::new();
            let targets = topology.expand(ids).await?;
            for key in targets.iter().cloned() {
                ensure!(topology.live[&key], Fault::DOCUMENT_NOT_FOUND);
                let mut incoming = topology.incoming(&key).await?.clone();
                let sources = incoming.iter().map(|(source, _)| source.clone());
                topology.check(sources.collect::<Vec<_>>()).await?;
                incoming.retain(|(source, _)| topology.live[source]);
                for k in std::iter::once(&key).chain(incoming.iter().map(|(k, _)| k)) {
                    if checked.insert(k.clone()) {
                        self.outline(k, false)
                            .await?
                            .filter(|d| d.state.get(ph_wire::DOCUMENT).is_some())
                            .context(Fault::DOCUMENT_NOT_FOUND)?;
                    }
                }
                result.push(DeleteTarget { key, incoming });
            }
            if topology.is_current(&targets).await? {
                return Ok(result);
            }
        }
        Err(over_limit())
    }
}
