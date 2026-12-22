//! Maintenance of the processors that a stopped host left in its store. Their
//! code is not loaded, so they can be moved but not cleared.
use crate::{
    Commit, Delivery, DriveFactory, FactoryHost, Processor, Result, Runner, Value, async_trait,
    processor::{CHECKPOINTS, Checkpoint},
};
use anyhow::bail;
use ph_sdk::{Document, DocumentKey, Filter, OperationFilter, Reactor, reactor::Row};
use std::time::Duration;

struct Stored {
    name: String,
    revision: String,
    factory: Option<DriveFactory>,
}
const STOPPED: &str = "the processor is not running";

/// The processors that have a stored position. Use them only while no host
/// runs them, to inspect, retry or rewind.
pub async fn stored_processors(reactor: &Reactor) -> Result<Vec<Runner>> {
    let mut runners = Vec::new();
    let mut after = None;
    loop {
        let page = reactor
            .store()
            .scan(CHECKPOINTS, "", after.as_deref(), 256)
            .await?;
        let Some(last) = page.last() else {
            return Ok(runners);
        };
        after = Some(last.key.clone());
        for entry in page {
            let checkpoint: Checkpoint = serde_json::from_value(entry.value)?;
            let factory = checkpoint.state["installedAt"].is_u64();
            let stored = Stored {
                name: entry.key,
                revision: checkpoint.revision,
                factory: factory
                    .then(|| DriveFactory::new(&Value::Null))
                    .transpose()?,
            };
            runners.push(Runner::new(reactor.clone(), stored)?);
        }
    }
}

#[cfg_attr(target_arch="wasm32",async_trait(?Send))]
#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
impl Processor for Stored {
    fn name(&self) -> &str {
        &self.name
    }
    fn revision(&self) -> &str {
        &self.revision
    }
    async fn prepare(&self) -> Result<()> {
        bail!(STOPPED)
    }
    async fn process(&self, _: &Delivery, _: &mut Value, _: &mut Commit) -> Result<()> {
        bail!(STOPPED)
    }
    fn factory(&self) -> Result<Option<Box<dyn FactoryHost + '_>>> {
        Ok(self.factory.as_ref().map(|f| Box::new(Idle(f)) as _))
    }
}
struct Idle<'a>(&'a DriveFactory);
#[cfg_attr(target_arch="wasm32",async_trait(?Send))]
#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
impl FactoryHost for Idle<'_> {
    fn factory(&self) -> &DriveFactory {
        self.0
    }
    fn describe(&self) -> Result<Value> {
        bail!(STOPPED)
    }
    async fn find(&self, _: &Filter) -> Result<Vec<Document>> {
        bail!(STOPPED)
    }
    async fn get(&self, _: &DocumentKey) -> Result<Option<Document>> {
        bail!(STOPPED)
    }
    async fn operations(&self, _: &DocumentKey, _: &OperationFilter) -> Result<Vec<Row>> {
        bail!(STOPPED)
    }
    async fn request(&self, _: Value, _: Duration) -> Result<Value> {
        bail!(STOPPED)
    }
}
