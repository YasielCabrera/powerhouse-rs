//! Live parent links for hosts that inherit grants through `child`. Derive
//! from the committed main branch, never from a caller's filtered projection.
//! Registration is optional. A local-only Reactor pays no indexing cost.
use crate::{HEAD, MAX_TRIES, Reactor, execution::Head, links};
use ph_store::{Commit, Receipt, StoreError};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, RwLock, RwLockWriteGuard},
};

type Links = BTreeMap<String, BTreeSet<String>>;
#[derive(Default)]
struct Image {
    revision: u64,
    /// The replay that the targets come from.
    generation: u64,
    id: String,
    /// Only a live document on the main branch passes grants on.
    live: bool,
    targets: BTreeSet<String>,
}
impl Image {
    /// The image of a head. Its targets are stored apart from it.
    fn from_head(value: Option<&Value>) -> Self {
        let Some(head) = value else {
            return Self::default();
        };
        let doc = &head["document"];
        if doc["header"]["branch"] != "main" {
            return Self::default();
        }
        let live = doc["state"]["document"]["isDeleted"] != true
            && doc["state"]["document"]["version"].as_u64().unwrap_or(0) > 0;
        Self {
            generation: head["links"]["generation"].as_u64().unwrap_or_default(),
            id: if live {
                doc["header"]["id"].as_str().unwrap_or_default().to_owned()
            } else {
                String::new()
            },
            live,
            ..Default::default()
        }
    }
    fn children(&self) -> impl Iterator<Item = &String> {
        self.targets.iter().filter(|_| self.live)
    }
}
#[derive(Default)]
struct State {
    sources: BTreeMap<String, Image>,
    links: Links,
    pending: BTreeMap<String, usize>,
    /// Moves with `links` and `pending`. Most commits change neither.
    version: u64,
}
impl State {
    fn install(&mut self, key: String, revision: u64, mut next: Image) {
        if self
            .sources
            .get(&key)
            .is_some_and(|old| old.revision >= revision)
        {
            return;
        }
        let old = self.sources.remove(&key).unwrap_or_default();
        if !old.children().eq(next.children()) || (old.id != next.id && !next.targets.is_empty()) {
            self.version += 1;
            for child in old.children() {
                self.unlink(child, &old.id);
            }
            for child in next.children() {
                let parents = self.links.entry(child.clone()).or_default();
                parents.insert(next.id.clone());
            }
        }
        next.revision = revision;
        self.sources.insert(key, next);
    }
    fn unlink(&mut self, child: &str, parent: &str) {
        if let Some(parents) = self.links.get_mut(child) {
            parents.remove(parent);
            if parents.is_empty() {
                self.links.remove(child);
            }
        }
    }
    /// Apply an append to the image of the head before it. False if the image
    /// is of another head, and must be read again.
    fn extend(&mut self, key: &str, from: u64, revision: u64, step: &Step) -> bool {
        let Some(mut image) = self.sources.remove(key) else {
            return false;
        };
        let known = image.revision == from && step.extends(&image);
        if known {
            for (child, present) in &step.changes {
                if *present {
                    image.targets.insert(child.clone());
                    let parents = self.links.entry(child.clone()).or_default();
                    parents.insert(image.id.clone());
                } else {
                    image.targets.remove(child);
                    self.unlink(child, &image.id);
                }
                self.version += 1;
            }
            image.revision = revision;
        }
        self.sources.insert(key.to_owned(), image);
        known
    }
    fn blocked(&self, id: &str) -> bool {
        if self.pending.is_empty() {
            return false;
        }
        let mut todo = vec![id];
        let mut done = BTreeSet::new();
        while let Some(next) = todo.pop() {
            if self.pending.contains_key(next) {
                return true;
            }
            if done.insert(next)
                && let Some(parents) = self.links.get(next)
            {
                todo.extend(parents.iter().map(String::as_str));
            }
        }
        false
    }
}

/// A read-only, live view of the canonical inheritance graph.
#[derive(Clone, Default)]
pub struct ParentIndex(Arc<RwLock<State>>);
impl ParentIndex {
    fn edit(&self) -> ph_store::Result<RwLockWriteGuard<'_, State>> {
        self.0.write().map_err(|_| unavailable())
    }
    /// A commit no longer changes the parents of these documents.
    fn release(&self, touched: &BTreeSet<String>) -> ph_store::Result<()> {
        let mut state = self.edit()?;
        for child in touched {
            state.version += 1;
            if let Some(count) = state.pending.get_mut(child) {
                *count -= 1;
                if *count == 0 {
                    state.pending.remove(child);
                }
            }
        }
        Ok(())
    }
    /// This number moves with each change that can affect a decision.
    pub fn version(&self) -> anyhow::Result<u64> {
        Ok(self.0.read().map_err(|_| unavailable())?.version)
    }
    /// Decisions fail closed for a target or ancestor changing parents until
    /// storage reports whether its transaction was durable.
    pub fn check(&self, id: &str, decision: impl FnOnce(&Links) -> bool) -> bool {
        self.0
            .read()
            .is_ok_and(|s| !s.blocked(id) && decision(&s.links))
    }
    /// Like `check`, but tells a refusal from a question that cannot be
    /// answered yet. `None` means that a commit is changing the parents.
    pub fn decide(
        &self,
        id: &str,
        decision: impl FnOnce(&Links) -> bool,
    ) -> anyhow::Result<Option<bool>> {
        let state = self.0.read().map_err(|_| unavailable())?;
        Ok((!state.blocked(id)).then(|| decision(&state.links)))
    }
    /// Whether a document already names this one as its child.
    pub fn has_parents(&self, id: &str) -> anyhow::Result<bool> {
        let state = self.0.read().map_err(|_| unavailable())?;
        Ok(state.links.contains_key(id))
    }
    /// Every document that exists on the main branch.
    pub fn documents(&self) -> anyhow::Result<Vec<String>> {
        let state = self.0.read().map_err(|_| unavailable())?;
        let ids = state.sources.values().map(|image| &image.id);
        Ok(ids.filter(|id| !id.is_empty()).cloned().collect())
    }
    pub fn snapshot(&self) -> anyhow::Result<Links> {
        self.0
            .read()
            .map(|s| s.links.clone())
            .map_err(|_| anyhow::anyhow!("parent index unavailable"))
    }
}
fn unavailable() -> StoreError {
    StoreError::Backend("parent index unavailable".into())
}
impl Reactor {
    pub fn parent_index(&self) -> ParentIndex {
        self.0.parents.get_or_init(Default::default).clone()
    }
    /// Call during startup, after installing the observer and before serving.
    /// Version checks also cover a recovery writer racing with the scan.
    pub async fn load_parents(&self) -> anyhow::Result<()> {
        let Some(index) = self.0.parents.get() else {
            return Ok(());
        };
        self.verify_profile().await?;
        let mut after = None;
        loop {
            let rows = self.store().scan(HEAD, "", after.as_deref(), 256).await?;
            if rows.is_empty() {
                break;
            }
            after = rows.last().map(|e| e.key.clone());
            for row in rows {
                let (revision, image) =
                    self.parent_image(&row.key, row.revision, row.value).await?;
                let mut state = index.edit()?;
                state.install(row.key, revision, image);
            }
        }
        Ok(())
    }
    /// The image of a head with its targets. It can be of a later head than
    /// the one that the caller read.
    async fn parent_image(
        &self,
        name: &str,
        revision: u64,
        value: Value,
    ) -> anyhow::Result<(u64, Image)> {
        let mut image = Image::from_head(Some(&value));
        if value["document"]["header"]["branch"] != "main" || value["links"]["count"] == 0 {
            return Ok((revision, image));
        }
        let mut head: Head = serde_json::from_value(value)?;
        let mut revision = revision;
        for _ in 0..MAX_TRIES {
            if self.link(&mut head.document, head.links).await? {
                let edges = head.document.relationships.into_iter();
                image.targets = edges
                    .filter(|edge| edge.relationship_type == "child")
                    .map(|edge| edge.target_id)
                    .collect();
                return Ok((revision, image));
            }
            let record = self.store().get(HEAD, name).await?;
            revision = record.revision;
            image = Image::from_head(record.value.as_ref());
            let Some(value) = record.value else {
                return Ok((revision, image));
            };
            head = serde_json::from_value(value)?;
        }
        Err(crate::over_limit())
    }
    async fn reload_parents(&self, index: &ParentIndex, keys: &[String]) -> anyhow::Result<()> {
        for key in keys {
            let record = self.store().get(HEAD, key).await?;
            let (revision, image) = match record.value {
                Some(value) => self.parent_image(key, record.revision, value).await?,
                None => (record.revision, Image::default()),
            };
            let mut state = index.edit()?;
            state.install(key.clone(), revision, image);
        }
        Ok(())
    }
    /// The write is durable, but its parents could not be read. The children
    /// stay blocked until they can, so that no grant that ended still passes.
    fn reload_later(&self, index: ParentIndex, stale: Vec<String>, touched: BTreeSet<String>) {
        // The retry must not keep a closed Reactor alive.
        let (reactor, author) = (Arc::downgrade(&self.0), self.1.clone());
        let retry = async move {
            loop {
                crate::wait(1000).await;
                let Some(inner) = reactor.upgrade() else {
                    return;
                };
                let reactor = Reactor(inner, author.clone(), crate::State::Durable);
                match reactor.reload_parents(&index, &stale).await {
                    Ok(()) => {
                        let _ = index.release(&touched);
                        return;
                    }
                    Err(error) => tracing::warn!("the parent index still waits: {error:#}"),
                }
            }
        };
        #[cfg(not(target_arch = "wasm32"))]
        tokio::spawn(retry);
        #[cfg(target_arch = "wasm32")]
        wasm_bindgen_futures::spawn_local(retry);
    }
    pub(crate) async fn commit_heads(&self, batch: Commit) -> ph_store::Result<Receipt> {
        let Some(index) = self.0.parents.get().cloned() else {
            return self.store().commit(batch).await;
        };
        let mut children = links::inherited(&batch);
        let steps = batch
            .changes
            .iter()
            .enumerate()
            .filter(|(_, (ns, _, _))| ns == HEAD)
            .map(|(position, (_, key, value))| Step {
                position,
                from: batch
                    .guards
                    .iter()
                    .find(|(ns, name, _)| ns == HEAD && name == key)
                    .map(|(_, _, revision)| *revision),
                changes: children.remove(key).unwrap_or_default(),
                next: Image::from_head(value.as_ref()),
                key: key.clone(),
            })
            .collect::<Vec<_>>();
        if steps.is_empty() {
            return self.store().commit(batch).await;
        }
        let reactor = self.clone();
        let apply = async move {
            let touched = {
                let mut state = index.edit()?;
                let mut touched = BTreeSet::new();
                for step in &steps {
                    touched.extend(step.changes.keys().cloned());
                    // Every other child can change its parents too.
                    if let Some(old) = state.sources.get(&step.key)
                        && !step.extends(old)
                    {
                        touched.extend(old.targets.iter().cloned());
                    }
                }
                for child in &touched {
                    state.version += 1;
                    *state.pending.entry(child.clone()).or_default() += 1;
                }
                touched
            };
            let result = reactor.store().commit(batch).await;
            let mut stale = Vec::new();
            if let Ok(receipt) = &result {
                let mut state = index.edit()?;
                for step in steps {
                    let revision = receipt.revisions[step.position];
                    let from = step.from.unwrap_or_default();
                    if from == 0 && step.next.generation == 0 {
                        let mut image = step.next;
                        let added = step.changes.into_iter().filter(|(_, present)| *present);
                        image.targets = added.map(|(child, _)| child).collect();
                        state.install(step.key, revision, image);
                    } else if !state.extend(&step.key, from, revision, &step) {
                        stale.push(step.key);
                    }
                }
            }
            if let Err(error) = reactor.reload_parents(&index, &stale).await {
                tracing::error!("the parent index is not up to date: {error:#}");
                reactor.reload_later(index, stale, touched);
                return result;
            }
            index.release(&touched)?;
            result
        };
        // Caller cancellation must not split the durable change and cache
        // publication. The authorized host registers the index on native.
        #[cfg(not(target_arch = "wasm32"))]
        {
            tokio::spawn(apply).await.map_err(|_| unavailable())?
        }
        #[cfg(target_arch = "wasm32")]
        {
            let (tx, rx) = tokio::sync::oneshot::channel();
            wasm_bindgen_futures::spawn_local(async move {
                let _ = tx.send(apply.await);
            });
            rx.await.map_err(|_| unavailable())?
        }
    }
}

/// What one commit does to the parents of one head.
struct Step {
    position: usize,
    key: String,
    /// The revision of the head that the commit replaces.
    from: Option<u64>,
    changes: BTreeMap<String, bool>,
    next: Image,
}
impl Step {
    /// Whether `changes` is all that this commit does to these parents.
    fn extends(&self, old: &Image) -> bool {
        self.next.live
            && old.live
            && self.next.generation == old.generation
            && self.next.id == old.id
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_question_during_a_commit_has_no_answer_yet() -> anyhow::Result<()> {
        let index = ParentIndex::default();
        let image = |id: &str, child: &str| Image {
            id: id.into(),
            live: true,
            targets: BTreeSet::from([child.to_owned()]),
            ..Default::default()
        };
        {
            let mut state = index.0.write().unwrap();
            state.install("a".into(), 1, image("root", "child"));
            state.install("b".into(), 1, image("child", "leaf"));
            state.pending.insert("child".into(), 1);
        }
        // An ancestor of the leaf changes, so the leaf waits too.
        assert_eq!(index.decide("leaf", |_| true)?, None);
        assert_eq!(index.decide("root", |_| false)?, Some(false));
        index.0.write().unwrap().pending.clear();
        assert_eq!(
            index.decide("leaf", |links| links.contains_key("leaf"))?,
            Some(true)
        );
        assert_eq!(index.documents()?, ["root", "child"]);
        Ok(())
    }
}
