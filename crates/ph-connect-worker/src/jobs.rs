use anyhow::{Context, Result};
use ph_sdk::{DocumentKey, WriteHandle, WriteSet};
use serde_json::{Value, json};

pub(crate) use ph_sdk::job_info as job;

fn wire(key: &DocumentKey, jobs: &[&str]) -> Value {
    json!({"kind":"write-handle","jobId":jobs.first().copied().unwrap_or_default(),
        "jobIds":jobs,"documentId":key.document_id,"branch":key.branch})
}
pub(crate) fn handle(h: &WriteHandle) -> Value {
    wire(&h.key, &[&h.id])
}
pub(crate) fn group(set: &WriteSet) -> Value {
    wire(
        &set.primary.key,
        &set.handles().map(|h| h.id.as_str()).collect::<Vec<_>>(),
    )
}
pub(crate) fn settled(key: &DocumentKey) -> Value {
    wire(key, &[])
}
pub(crate) async fn delivered(h: &WriteHandle) -> Result<Value> {
    let written = h.readable().await?;
    let value = job(&written);
    if value["result"]["allApplied"] == false {
        let rejected = value["result"]["actions"]
            .as_array()
            .context("missing results")?
            .iter()
            .filter(|a| a["kind"] != "applied")
            .collect::<Vec<_>>();
        anyhow::bail!("OperationRejectedError: {}", json!(rejected))
    }
    Ok(h.document().await?.as_ph_document())
}
