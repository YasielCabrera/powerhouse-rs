//! What an erasure must know about a document and the documents around it. All
//! of it comes from the keys of these documents, because a store can have many
//! others.
use crate::{
    DocumentKey, HEAD, PurgeCandidate, Reactor,
    damage::parse,
    execution::{Head, reference_key},
    links::{INCOMING, Incoming, Linked, is_child},
    members::OTHER_REFERENCES,
};
use anyhow::Result;
use ph_policy::GROUP_DOCUMENT_TYPE;
use ph_store::{Keys, scan_around};
use std::collections::{BTreeMap, BTreeSet};

/// How many keys or ranges one read asks for. A document can be large.
const PAGE: usize = 64;

/// A document over all of its branches.
#[derive(Default)]
struct Kin {
    document_type: String,
    operations: u64,
    live: bool,
    /// The branches that have relationships to others, and if they are live.
    sources: Vec<(DocumentKey, Linked, bool)>,
    /// The live documents that have it as a child.
    parents: BTreeSet<String>,
}

/// Trusted administrative metadata, independent of the caller's read view. It
/// keeps what it read, so use a new one after a change.
pub struct Inventory {
    reactor: Reactor,
    branches: Option<Vec<String>>,
    /// `None` for a document that is not here.
    kin: BTreeMap<String, Option<Kin>>,
    /// Whether a document is live on one branch.
    live: BTreeMap<DocumentKey, bool>,
    candidates: BTreeMap<String, PurgeCandidate>,
}
impl Inventory {
    /// A document that [`Inventory::read`] found.
    pub fn get(&self, id: &str) -> Option<&PurgeCandidate> {
        self.candidates.get(id)
    }
    /// The live documents that have this one as a child, for a document that
    /// was read or that is a child of one.
    pub fn parents(&self, id: &str) -> impl Iterator<Item = &String> {
        let kin = self.kin.get(id).and_then(Option::as_ref);
        kin.into_iter().flat_map(|kin| &kin.parents)
    }
    /// Read these documents, except those that it already has.
    pub async fn read(&mut self, ids: impl IntoIterator<Item = &String>) -> Result<()> {
        let mut ids: Vec<_> = ids.into_iter().cloned().collect();
        ids.retain(|id| !self.candidates.contains_key(id));
        self.meet(&ids).await?;
        for id in ids {
            let Some(Some(kin)) = self.kin.get(&id) else {
                continue;
            };
            let mut found = PurgeCandidate {
                document_type: kin.document_type.clone(),
                operation_count: kin.operations,
                live: kin.live,
                parents: kin.parents.clone(),
                ..PurgeCandidate::default()
            };
            // The value tells if the relationship exists. A tombstone retains
            // its outgoing edges for replay. They are evidence for a later
            // erasure, never live ownership of a file the caller deliberately
            // orphaned.
            let mut children = BTreeMap::<String, bool>::new();
            for (key, links, live) in kin.sources.clone() {
                for (_, link) in self.reactor.outgoing(&key, links).await? {
                    if is_child(&link.kind) {
                        *children.entry(link.target).or_default() |= live && link.edge.is_some();
                    }
                }
            }
            let names: Vec<_> = children.keys().cloned().collect();
            self.meet(&names).await?;
            children.retain(|child, owned| {
                let kin = self.kin.get(child).and_then(Option::as_ref);
                kin.is_some_and(|kin| *owned || !kin.live && kin.parents.is_empty())
            });
            found.children = children.into_keys().collect();
            if found.document_type == GROUP_DOCUMENT_TYPE {
                found.group_referencers = self.reactor.referencers(&id, false).await?;
            }
            self.candidates.insert(id, found);
        }
        Ok(())
    }
    /// Read the heads of these documents and who has them as a child.
    async fn meet(&mut self, ids: &[String]) -> Result<()> {
        let branches = match &self.branches {
            Some(branches) => branches.clone(),
            None => self.reactor.branches().await?,
        };
        self.branches = Some(branches.clone());
        let new: Vec<_> = ids
            .iter()
            .filter(|id| !self.kin.contains_key(*id))
            .collect();
        for ids in new.chunks((PAGE / branches.len().max(1)).max(1)) {
            let mut found = BTreeMap::<String, Kin>::new();
            for (_, head) in self.reactor.heads(ids, &branches).await? {
                let (doc, key) = (&head.document, head.document.key());
                let kin = found.entry(key.document_id.clone()).or_default();
                kin.document_type.clone_from(&doc.header.document_type);
                kin.live |= !doc.deleted();
                kin.operations += doc.revisions.values().map(|v| u64::from(*v)).sum::<u64>();
                self.live.insert(key.clone(), !doc.deleted());
                if head.links.count > 0 {
                    kin.sources.push((key, head.links, !doc.deleted()));
                }
            }
            let links = self.reactor.parents_of(ids, &branches).await?;
            let links: Vec<_> = links.into_iter().filter(|l| l.edge.is_some()).collect();
            let sources: BTreeSet<_> = links.iter().map(|link| &link.source).collect();
            let sources: Vec<_> = sources
                .into_iter()
                .filter(|source| !self.live.contains_key(*source))
                .cloned()
                .collect();
            for keys in sources.chunks(PAGE) {
                self.live
                    .extend(keys.iter().map(|key| (key.clone(), false)));
                for (_, head) in self.reactor.heads_at(keys).await? {
                    self.live
                        .insert(head.document.key(), !head.document.deleted());
                }
            }
            for link in links {
                if let Some(kin) = found.get_mut(&link.target)
                    && self.live[&link.source]
                {
                    kin.parents.insert(link.source.document_id);
                }
            }
            for id in ids {
                self.kin.insert((*id).clone(), found.remove(*id));
            }
        }
        Ok(())
    }
}

impl Reactor {
    /// Look at documents before their erasure, see [`Inventory::read`].
    pub fn inventory(&self) -> Inventory {
        Inventory {
            reactor: self.clone(),
            branches: None,
            kin: BTreeMap::new(),
            live: BTreeMap::new(),
            candidates: BTreeMap::new(),
        }
    }
    /// The branches that have a document. This reads one document of each.
    pub(crate) async fn branches(&self) -> Result<Vec<String>> {
        self.verify_profile().await?;
        let (mut found, mut after) = (vec![], None::<String>);
        loop {
            // A damaged document has a branch too.
            let store = self.store().as_ref();
            let page = scan_around(store, HEAD, "", after.as_deref(), 1).await?;
            let Some(key) = page.next else {
                return Ok(found);
            };
            let branch = DocumentKey::from_storage_key(&key)?.branch;
            // This sorts after every character of a key.
            let last = DocumentKey::new("", &branch).storage_key() + "~";
            after = Some(last);
            found.push(branch);
        }
    }
    /// The heads of these documents on all branches, with their revisions.
    pub(crate) async fn heads(
        &self,
        ids: &[&String],
        branches: &[String],
    ) -> Result<Vec<(u64, Head)>> {
        let keys = |id| branches.iter().map(move |b| DocumentKey::new(id, b));
        let keys: Vec<_> = ids.iter().copied().flat_map(keys).collect();
        self.heads_at(&keys).await
    }
    pub(crate) async fn heads_at(&self, keys: &[DocumentKey]) -> Result<Vec<(u64, Head)>> {
        let mut heads = vec![];
        for keys in keys.chunks(PAGE) {
            let names: Vec<_> = keys.iter().map(DocumentKey::storage_key).collect();
            let names: Vec<_> = names.iter().map(String::as_str).collect();
            for row in self.store().lookup(HEAD, &names).await? {
                let head = parse(HEAD, &row.key, row.revision, row.value)?;
                heads.push((row.revision, head));
            }
        }
        Ok(heads)
    }
    /// The relationships that have, or once had, one of these as a child.
    async fn parents_of(&self, ids: &[&String], branches: &[String]) -> Result<Vec<Incoming>> {
        let mut found = vec![];
        for ids in ids.chunks(PAGE) {
            let keys = ids.iter().flat_map(|id| {
                let names = branches.iter().map(|b| DocumentKey::new(*id, b));
                names.map(|key| key.storage_key())
            });
            let ranges: Vec<_> = keys
                .map(|key| Keys {
                    namespace: INCOMING,
                    start: format!("{key}:"),
                    end: format!("{key};"),
                })
                .collect();
            let mut rows = vec![];
            self.store()
                .visit(&ranges, &mut |_, row| rows.push(row))
                .await?;
            for row in rows {
                let link: Incoming = parse(INCOMING, &row.key, row.revision, row.value)?;
                if is_child(&link.kind) {
                    found.push(link);
                }
            }
        }
        Ok(found)
    }
    /// A document, and every collection that it was in. A parent can detach its
    /// child in the same operation group that requested the deletion.
    pub(crate) async fn collections(
        &self,
        id: &str,
        branches: &[String],
    ) -> Result<BTreeSet<String>> {
        let mut found = BTreeSet::from([id.to_owned()]);
        let mut next = vec![id.to_owned()];
        while !next.is_empty() {
            let ids: Vec<_> = next.iter().collect();
            let links = self.parents_of(&ids, branches).await?;
            let mut sources: Vec<_> = links.into_iter().map(|l| l.source.document_id).collect();
            sources.retain(|source| found.insert(source.clone()));
            next = sources;
        }
        Ok(found)
    }
    /// Whether this store has the document in any branch.
    pub(crate) async fn has_document(&self, id: &str, branches: &[String]) -> Result<bool> {
        Ok(!self.heads(&[&id.to_owned()], branches).await?.is_empty())
    }
    /// The other documents whose policy names this group, or just one of them.
    pub(crate) async fn referencers(&self, group: &str, one: bool) -> Result<BTreeSet<String>> {
        let prefix = reference_key(group, "");
        let mut found = BTreeSet::new();
        for namespace in [crate::REFERENCES, OTHER_REFERENCES] {
            let mut after: Option<String> = None;
            loop {
                let page = self
                    .store()
                    .scan(namespace, &prefix, after.as_deref(), PAGE as u32)
                    .await?;
                let Some(last) = page.last() else { break };
                after = Some(last.key.clone());
                let names = page.iter().filter_map(|row| row.value.as_str());
                let keys: Vec<_> = names
                    .filter_map(|name| match namespace {
                        OTHER_REFERENCES => DocumentKey::from_storage_key(name).ok(),
                        _ => Some(DocumentKey::main(name)),
                    })
                    .collect();
                for (_, head) in self.heads_at(&keys).await? {
                    let id = head.document.header.id;
                    if id != group && head.groups.contains(group) {
                        found.insert(id);
                    }
                }
                if one && !found.is_empty() {
                    return Ok(found);
                }
            }
        }
        Ok(found)
    }
}
