//! Durable processor execution for native and browser Reactors. The host
//! provides a processor and controls which services it is allowed to call.
mod air;
mod drives;
#[cfg(test)]
extern crate self as ph_processors;
mod earlier;
#[cfg(test)]
#[path = "../tests/common/every.rs"]
mod every;
pub use drives::RecordStatus;
mod factory;
pub use factory::{DriveFactory, FactoryHost, GuestEnded, HandlerFailed, TablesConflict};
mod handover;
pub use handover::{Handover, Installation, Succession};
mod hold;
mod inspection;
pub use inspection::inspect_processors;
mod moves;
pub use moves::{Arrival, DrivePlace};
mod priority;
mod processor;
mod projection;
mod records;
mod stored;
pub use stored::{forget_damaged, stored_processors};
mod timing;
pub use anyhow::Result;
pub use async_trait::async_trait;
use ph_rt::duty::{Changes, Duty};
pub use ph_sdk::CancellationToken;
pub use ph_store::Commit;
pub use priority::{Load, Priority, Settings};
pub use processor::{Checkpoint, Delivery, Processor, Runner};
pub use projection::{Projection, ProjectionRecord};
pub use serde_json::{Value, json};
use std::sync::Arc;

#[ph_rt::async_trait]
pub trait Task: Send + Sync + 'static {
    fn name(&self) -> &str;
    async fn run(&self, stop: CancellationToken) -> Result<()>;
    /// The same work in passes, for a host that calls them itself and does not
    /// use [`Task::run`]. The host asks once and keeps them, because they
    /// remember where they were. Empty for work that only a running program has.
    fn duties(&self) -> Vec<Arc<dyn Duty>> {
        vec![]
    }
}

/// Duties that a program shows and restarts as one task.
pub struct Duties {
    name: String,
    changes: Changes,
    duties: Vec<Arc<dyn Duty>>,
}
impl Duties {
    /// `changes` are those of the store that the duties work with.
    pub fn new(name: impl Into<String>, changes: &Changes, duties: Vec<Arc<dyn Duty>>) -> Self {
        Self {
            name: name.into(),
            changes: changes.clone(),
            duties,
        }
    }
    /// A task with the name of its only duty.
    pub fn one(duty: impl Duty, changes: &Changes) -> Self {
        Self::new(duty.name().to_owned(), changes, vec![Arc::new(duty)])
    }
}
#[ph_rt::async_trait]
impl Task for Duties {
    fn name(&self) -> &str {
        &self.name
    }
    async fn run(&self, stop: CancellationToken) -> Result<()> {
        ph_rt::duty::run_all(&self.duties, &self.changes, &stop).await
    }
    fn duties(&self) -> Vec<Arc<dyn Duty>> {
        self.duties.clone()
    }
}

async fn deadline<T>(duration: std::time::Duration, run: impl Future<Output = T>) -> Option<T> {
    tokio::select! {
        biased;
        value=run=>Some(value),
        _=ph_rt::time::sleep(duration)=>None,
    }
}

/// Format a permitted document for the TypeScript ProcessorRecord host. A
/// state that cannot be rebuilt, for example without its model, is left out.
/// The operation itself still has to arrive.
pub fn resulting_state(document: Result<Option<ph_sdk::Document>>) -> Result<Value> {
    let mut document = match document {
        Ok(Some(document)) => document,
        Ok(None) => return Ok(Value::Null),
        Err(error) if ph_sdk::reactor::is_outage(&error) => return Err(error),
        Err(error) => {
            tracing::warn!(%error, "delivering an operation without its resulting state");
            return Ok(Value::Null);
        }
    };
    let header = document.header_snapshot();
    document.state["header"] = header;
    // A processor gets text. So the way there does not take a large state apart
    // and build it again.
    Ok(json!({"state":document.state_text()?,"indexes":document.revisions}))
}
