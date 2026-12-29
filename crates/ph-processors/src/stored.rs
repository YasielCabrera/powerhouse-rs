//! Maintenance of the processors that a stopped host left in its store. Their
//! code is not loaded, so they can be moved but not cleared.
use crate::{
    Commit, Delivery, DriveFactory, FactoryHost, Processor, Result, Runner, Value,
    processor::{CHECKPOINTS, Checkpoint},
};
use anyhow::bail;
use ph_rt::async_trait;
use ph_sdk::Reactor;
use ph_store::{StoreError, scan_around};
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
        let store = reactor.store().as_ref();
        let page = scan_around(store, CHECKPOINTS, "", after.as_deref(), 256).await?;
        // A command about another processor does not need this one.
        for damage in &page.damaged {
            reactor.leave_out(damage);
        }
        for entry in page.entries {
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
        after = page.next;
        if after.is_none() {
            return Ok(runners);
        }
    }
}
/// Forget a position that nobody can read, so that the next start delivers all
/// operations again. False if somebody can read it.
pub async fn forget_damaged(reactor: &Reactor, name: &str) -> Result<bool> {
    let store = reactor.store();
    let Err(StoreError::Damaged(damage)) = store.get(CHECKPOINTS, name).await else {
        return Ok(false);
    };
    let mut batch = Commit::default();
    batch
        .guard(CHECKPOINTS, name, damage.revision)
        .delete(CHECKPOINTS, name);
    store.commit(batch).await?;
    Ok(true)
}

#[async_trait]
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
#[async_trait]
impl FactoryHost for Idle<'_> {
    fn factory(&self) -> &DriveFactory {
        self.0
    }
    fn describe(&self) -> Result<Value> {
        bail!(STOPPED)
    }
    async fn request(&self, _: Value, _: Duration) -> Result<Value> {
        bail!(STOPPED)
    }
}
