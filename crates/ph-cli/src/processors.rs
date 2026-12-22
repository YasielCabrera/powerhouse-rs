//! Offline maintenance of stored processor positions.
use anyhow::Result;
use clap::Subcommand;
use ph_processors::{Runner, Value, inspect_processors, json, stored_processors};
use ph_sdk::Reactor;

#[derive(Subcommand)]
pub enum Processors {
    /// Show the position and the last error of every processor.
    List,
    /// Clear the error, so that the next start delivers the failed batch again.
    Retry {
        /// Processor ID, or the name of a factory for all its processors.
        id: String,
    },
    /// Deliver earlier operations again when the server starts.
    Replay {
        /// Processor ID, or the name of a factory for all its processors.
        id: String,
        /// Start after this ordinal. The default is the first operation.
        #[arg(long)]
        from: Option<u64>,
    },
}
impl Processors {
    pub async fn run(self, reactor: &Reactor) -> Result<Value> {
        let runners = stored_processors(reactor).await?;
        let owner = match &self {
            Self::List => None,
            Self::Retry { id } | Self::Replay { id, .. } => {
                Some((Runner::owner_of(&runners, id).await?, id))
            }
        };
        if let Some((runner, id)) = owner {
            if let Self::Replay { from, .. } = &self {
                let first = runner.first_ordinal(id).await?;
                runner.rerun(id, from.unwrap_or(first), false).await?;
            } else {
                runner.retry(id).await?;
            }
        }
        let head = reactor.store().head().await?;
        let mut all = inspect_processors("processors", "host", head, &runners, |_| false).await?;
        for processor in all.as_array_mut().into_iter().flatten() {
            // Only the running code knows whether it has a clear().
            if let Some(fields) = processor.as_object_mut() {
                fields.remove("clearable");
            }
        }
        Ok(json!({"head":head,"processors":all}))
    }
}
