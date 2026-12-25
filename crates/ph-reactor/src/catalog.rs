//! Model publication is rare. Clone one immutable snapshot per execution and
//! never hold a synchronous lock around a reducer, import, or network call.
use crate::{QUEUE, Reactor, Registry};
use anyhow::{Result, ensure};
use std::sync::Arc;

pub struct ModelUpdate<'a> {
    owner: &'a Reactor,
    _guard: tokio::sync::RwLockWriteGuard<'a, ()>,
}
impl Reactor {
    pub fn registry(&self) -> Arc<Registry> {
        self.0
            .registry
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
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
