//! Durable processor execution for native and browser Reactors. The host
//! provides a processor and controls which services it is allowed to call.
mod drives;
#[cfg(test)]
extern crate self as ph_processors;
mod earlier;
#[cfg(test)]
#[path = "../tests/common/every.rs"]
mod every;
pub use drives::RecordStatus;
mod factory;
pub use factory::{DriveFactory, FactoryHost, HandlerFailed};
mod inspection;
pub use inspection::inspect_processors;
mod priority;
mod processor;
mod projection;
mod records;
mod stored;
pub use stored::stored_processors;
mod timing;
pub use anyhow::Result;
pub use async_trait::async_trait;
pub use ph_sdk::CancellationToken;
pub use ph_store::Commit;
pub use priority::{Load, Priority, Settings};
pub use processor::{Checkpoint, Delivery, Processor, Runner};
pub use projection::{Projection, ProjectionRecord};
pub use serde_json::{Value, json};

#[cfg_attr(target_arch="wasm32",async_trait(?Send))]
#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
pub trait Task: Send + Sync + 'static {
    fn name(&self) -> &str;
    async fn run(&self, stop: CancellationToken) -> Result<()>;
}

async fn pause(duration: std::time::Duration) {
    #[cfg(not(target_arch = "wasm32"))]
    tokio::time::sleep(duration).await;
    #[cfg(target_arch = "wasm32")]
    gloo_timers::future::TimeoutFuture::new(duration.as_millis().min(i32::MAX as u128) as u32)
        .await;
}

async fn deadline<T>(duration: std::time::Duration, run: impl Future<Output = T>) -> Option<T> {
    tokio::select! {
        biased;
        value=run=>Some(value),
        _=pause(duration)=>None,
    }
}

/// Format a permitted document for the TypeScript ProcessorRecord host. A
/// state that cannot be rebuilt, for example without its model, is left out.
/// The operation itself still has to arrive.
pub fn resulting_state(document: Result<Option<ph_sdk::Document>>) -> Result<Value> {
    let document = match document {
        Ok(Some(document)) => document,
        Ok(None) => return Ok(Value::Null),
        Err(error) if ph_sdk::reactor::is_outage(&error) => return Err(error),
        Err(error) => {
            tracing::warn!(%error, "delivering an operation without its resulting state");
            return Ok(Value::Null);
        }
    };
    let header = document.header_snapshot();
    let mut state = document.state;
    state["header"] = header;
    // A processor gets text. So the way there does not take a large state apart
    // and build it again.
    Ok(json!({"state":state.to_string(),"indexes":document.revisions}))
}
