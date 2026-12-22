//! Live parent links for hosts that inherit grants through `child`. Derive
//! from the committed main branch, never from a caller's filtered projection.
//! Registration is optional. A local-only Reactor pays no indexing cost.
use crate::{HEAD, Reactor};
use ph_store::{Commit, Receipt, StoreError};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, RwLock},
};

type Links = BTreeMap<String, BTreeSet<String>>;
#[derive(Default)]
struct Image {
    revision: u64,
    id: String,
    targets: BTreeSet<String>,
}
impl Image {
    fn from_head(value: Option<&Value>) -> Self {
        let Some(head) = value else {
            return Self::default();
        };
        let doc = &head["document"];
        if doc["header"]["branch"] != "main"
            || doc["state"]["document"]["isDeleted"] == true
            || doc["state"]["document"]["version"].as_u64().unwrap_or(0) == 0
        {
            return Self::default();
        }
        Self {
            revision: 0,
            id: doc["header"]["id"].as_str().unwrap_or_default().to_owned(),
            targets: doc["relationships"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|v| v["relationshipType"] == "child")
                .filter_map(|v| v["targetId"].as_str().map(str::to_owned))
                .collect(),
        }
    }
}
#[derive(Default)]
struct State {
    sources: BTreeMap<String, Image>,
    links: Links,
    pending: BTreeMap<String, usize>,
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
        if let Some(old) = self.sources.remove(&key) {
            for child in old.targets {
                if let Some(parents) = self.links.get_mut(&child) {
                    parents.remove(&old.id);
                    if parents.is_empty() {
                        self.links.remove(&child);
                    }
                }
            }
        }
        for child in &next.targets {
            self.links
                .entry(child.clone())
                .or_default()
                .insert(next.id.clone());
        }
        next.revision = revision;
        self.sources.insert(key, next);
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
        let mut after = None;
        loop {
            let rows = self.store().scan(HEAD, "", after.as_deref(), 256).await?;
            if rows.is_empty() {
                break;
            }
            after = rows.last().map(|e| e.key.clone());
            let mut links = index.0.write().map_err(|_| unavailable())?;
            for row in rows {
                links.install(row.key, row.revision, Image::from_head(Some(&row.value)));
            }
        }
        Ok(())
    }
    pub(crate) async fn commit_heads(&self, batch: Commit) -> ph_store::Result<Receipt> {
        let Some(index) = self.0.parents.get().cloned() else {
            return self.store().commit(batch).await;
        };
        let changes = batch
            .changes
            .iter()
            .enumerate()
            .filter(|(_, (ns, _, _))| ns == HEAD)
            .map(|(i, (_, k, v))| (i, k.clone(), Image::from_head(v.as_ref())))
            .collect::<Vec<_>>();
        if changes.is_empty() {
            return self.store().commit(batch).await;
        }
        let store = self.store().clone();
        let apply = async move {
            let touched = {
                let mut state = index.0.write().map_err(|_| unavailable())?;
                let mut touched = BTreeSet::new();
                for (_, key, next) in &changes {
                    if let Some(old) = state.sources.get(key) {
                        touched.extend(old.targets.symmetric_difference(&next.targets).cloned());
                    } else {
                        touched.extend(next.targets.iter().cloned());
                    }
                }
                for child in &touched {
                    *state.pending.entry(child.clone()).or_default() += 1;
                }
                touched
            };
            let result = store.commit(batch).await;
            let mut state = index.0.write().map_err(|_| unavailable())?;
            if let Ok(receipt) = &result {
                for (i, key, image) in changes {
                    state.install(key, receipt.revisions[i], image)
                }
            }
            for child in touched {
                if let Some(count) = state.pending.get_mut(&child) {
                    *count -= 1;
                    if *count == 0 {
                        state.pending.remove(&child);
                    }
                }
            }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_question_during_a_commit_has_no_answer_yet() -> anyhow::Result<()> {
        let index = ParentIndex::default();
        let image = |id: &str, child: &str| Image {
            revision: 0,
            id: id.into(),
            targets: BTreeSet::from([child.to_owned()]),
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
