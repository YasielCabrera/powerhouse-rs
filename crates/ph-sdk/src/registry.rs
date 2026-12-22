use anyhow::{Context, Result, ensure};
use ph_model::Registry;
use ph_store::{Commit, Store};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;

/// Check the version chain before recovering pending writes. Pin only the
/// specific version in use so later additions to a model family do not
/// invalidate a previous version. A new reducer is still subject to the
/// application's behavior suite. A definition digest cannot prove behavior.
pub async fn validate_history(store: &dyn Store, catalog: &Registry) -> Result<()> {
    let batch = history_pins(store, catalog).await?;
    if !batch.changes.is_empty() {
        store.commit(batch).await?;
    }
    Ok(())
}

/// Stage the history checks alongside a durable package activation so no
/// crash can leave package references and their definition pins out of sync.
pub async fn history_pins(store: &dyn Store, catalog: &Registry) -> Result<Commit> {
    const PINS: &str = "runtime.definitions";
    let mut required = BTreeSet::new();
    let mut after = 0;
    loop {
        let items = store.feed(after, 1024).await?;
        let done = items.len() < 1024;
        for item in items {
            after = item.ordinal;
            if item.stream.scope != crate::DOCUMENT {
                continue;
            }
            let ty = item.payload["documentType"]
                .as_str()
                .context("missing document type")?;
            let op = &item.payload["operation"];
            if op["action"]["type"] == "CREATE_DOCUMENT" {
                ensure!(catalog.latest(ty).is_some(), "ModelUnavailable: {ty}");
            }
            if op["action"]["type"] == "UPGRADE_DOCUMENT"
                && op["error"].is_null()
                && op["deniedReason"].is_null()
            {
                let version = u32::try_from(
                    op["action"]["input"]["toVersion"]
                        .as_u64()
                        .context("missing model version")?,
                )?;
                required.insert((ty.to_string(), version));
            }
        }
        if done {
            break;
        }
    }
    let mut batch = Commit::default();
    for m in catalog.iter() {
        let id = m.id();
        let version = m.version();
        let key = json!([id, version]).to_string();
        let digest = hex::encode(Sha256::digest(serde_json_canonicalizer::to_vec(&json!([
            m.definition()["model"],
            m.specification()
        ]))?));
        let record = store.get(PINS, &key).await?;
        if let Some(old) = record.value
            && old != digest
        {
            ensure!(
                !required.contains(&(id.to_owned(), version)),
                "ModelDefinitionMismatch: {id} v{version}"
            );
        }
        batch
            .guard(PINS, &key, record.revision)
            .put(PINS, &key, json!(digest));
        required.remove(&(id.to_owned(), version));
    }
    ensure!(
        required.is_empty(),
        "ModelUnavailable: missing required model versions {required:?}"
    );
    Ok(batch)
}
