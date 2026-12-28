//! Model publication is rare. Clone one immutable snapshot per execution and
//! never hold a synchronous lock around a reducer, import, or network call.
use crate::{QUEUE, Reactor, Registry, State};
use anyhow::{Result, ensure};
use ph_history::Projection;
use ph_wire::DocumentKey;
use std::sync::{Arc, LazyLock};

static EARLIER_GROUPS: LazyLock<Arc<Registry>> = LazyLock::new(|| {
    let mut registry = Registry::new();
    let group = ph_system_models::group_without_rules();
    let added = group.and_then(|group| registry.register(group));
    added.expect("a valid model");
    Arc::new(registry)
});

pub struct ModelUpdate<'a> {
    owner: &'a Reactor,
    _guard: tokio::sync::RwLockWriteGuard<'a, ()>,
}
impl Reactor {
    pub fn registry(&self) -> Arc<Registry> {
        if self.2 == State::EarlierGroups {
            return EARLIER_GROUPS.clone();
        }
        self.0
            .registry
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
    pub(crate) fn with_earlier_groups(&self) -> Self {
        let (inner, author) = (self.0.clone(), self.1.clone());
        Self(inner, author, State::EarlierGroups, None)
    }
    /// The replay of a group as in a version without the rules of the group
    /// model, whose log has other hashes. `None` for any other document.
    pub async fn replay_earlier_group(&self, key: &DocumentKey) -> Result<Option<Projection>> {
        let (_, head) = self.head(key).await?;
        let kind = head.map(|head| head.document.header.document_type);
        if kind.as_deref() != Some(ph_policy::GROUP_DOCUMENT_TYPE) {
            return Ok(None);
        }
        self.with_earlier_groups().replay(key).await.map(Some)
    }
    /// Existing jobs may finish. A removal requires a drained input queue
    /// and a history check against the candidate registry before publication.
    pub async fn model_update(
        &self,
        previous: &Arc<Registry>,
        removing: bool,
    ) -> Result<ModelUpdate<'_>> {
        let guard = self.0.model_gate.write().await;
        ensure!(
            Arc::ptr_eq(previous, &self.registry()),
            "model registry changed while staging"
        );
        if removing {
            ensure!(
                self.store().scan(QUEUE, "", None, 1).await?.is_empty(),
                "pending jobs still use the registry"
            );
        }
        Ok(ModelUpdate {
            owner: self,
            _guard: guard,
        })
    }
}
impl ModelUpdate<'_> {
    /// Caller owns the durable configuration and verified history pins. Keep
    /// the admission barrier until matching subgraphs have been published.
    pub fn publish(&mut self, registry: Arc<Registry>) {
        *self
            .owner
            .0
            .registry
            .write()
            .unwrap_or_else(|e| e.into_inner()) = registry;
        self.owner.0.states.clear();
    }
}
