//! The positions of processors, in a stored database or in a running server.
use crate::online::Server;
use anyhow::{Context, Result};
use clap::Subcommand;
use ph_processors::{Runner, Value, forget_damaged, inspect_processors, json, stored_processors};
use ph_sdk::Reactor;

#[derive(Subcommand)]
pub enum Processors {
    /// Show the position and the last error of every processor.
    List,
    /// Clear the error, and deliver the failed batch again. Without `--url`, the
    /// next start of the server delivers it.
    Retry {
        /// Processor ID, or the name of a factory for all its processors.
        id: String,
    },
    /// Deliver earlier operations again. Without `--url`, the next start of the
    /// server delivers them.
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
        // Without its position, the processor can only start from the first
        // operation.
        let forgotten = match &self {
            Self::Replay { id, from: None } => forget_damaged(reactor, id).await?,
            _ => false,
        };
        let runners = stored_processors(reactor).await?;
        let owner = match &self {
            _ if forgotten => None,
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
        sort(&mut all);
        Ok(json!({"head":head,"processors":all}))
    }
    /// The same on a running server, which does not wait for a start.
    pub async fn online(&self, server: &Server) -> Result<Value> {
        let inspection = server.inspection()?;
        let list = || inspection.ask("query", "inspection", "", LIST);
        match self {
            Self::List => {}
            Self::Retry { id } => {
                let call = "mutation($id: String!) { inspectionRetryProcessor(processorId: $id) }";
                let field = "inspectionRetryProcessor";
                server.admin()?.send(call, json!({"id":id}), field).await?;
            }
            Self::Replay { id, from } => {
                let from = match from {
                    Some(from) => json!(from),
                    None => {
                        let all = list().await?;
                        let mut all = all["processors"].as_array().into_iter().flatten();
                        let named = all.find(|processor| processor["processorId"] == json!(id));
                        named.map_or(json!(0), |processor| processor["floor"].clone())
                    }
                };
                let call = "mutation($id: String!, $from: Float!) { inspectionRerunProcessor(processorId: $id, clear: false, fromOrdinal: $from) }";
                let field = "inspectionRerunProcessor";
                let variables = json!({"id":id,"from":from});
                server.admin()?.send(call, variables, field).await?;
            }
        }
        let mut found = list().await?;
        sort(&mut found["processors"]);
        let head = found["processorTiming"]["head"].as_f64();
        Ok(json!({
            "head": head.context("the server gave no position of its log")? as u64,
            "processors": found["processors"].take(),
        }))
    }
}
/// A server lists what it runs in the order of its packages.
fn sort(processors: &mut Value) {
    if let Some(list) = processors.as_array_mut() {
        list.sort_by_key(|processor| processor["processorId"].to_string());
    }
}
const LIST: &str = "{ processorTiming { head } processors {
    processorId factoryId driveId processorIndex lastOrdinal status lastError
    lastErrorTimestampUtcMs floor runFrom phase
} }";
