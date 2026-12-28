//! Offline, all-or-nothing migration of a signed operation log. No code is
//! selected from the source. Installed model pins and trust come from Config.
use crate::shared::{self, uses};
use anyhow::{Context, Result, ensure};
use clap::Subcommand;
use ph_runtime::{Builder, Config, Runtime};
use ph_sdk::reactor::event_row;
use ph_store::{MemoryStore, Store};
use ph_store_hypercore::Reader;
use ph_wire::Row;
use serde_json::{Value, json};
use std::{collections::BTreeSet, path::PathBuf, sync::Arc};

#[derive(Subcommand)]
pub enum Command {
    /// Import a complete signed operation log. No attachments or peer cursors.
    #[command(args = uses(shared::PERSISTENT))]
    Import { source: PathBuf },
    /// Validate and replay the log without opening a destination database.
    #[command(args = uses(shared::REPLAY))]
    Check { source: PathBuf },
}

impl Command {
    pub async fn run(&self, config: Config) -> Result<Value> {
        let publish = matches!(self, Self::Import { .. });
        ensure!(
            !publish || !config.memory,
            "import requires a persistent destination"
        );
        let source = match self {
            Self::Check { source } | Self::Import { source } => source,
        };
        ensure!(
            source.is_dir() && source.read_dir()?.next().is_some(),
            "missing or empty Hypercore source"
        );
        let mut reader = Reader::open(source)?;
        let stage = Arc::new(MemoryStore::default());
        let trial = Builder::new(config.clone())
            .store(stage.clone())
            .open()
            .await?;
        let replay = verify(&mut reader, &trial).await;
        let done = reader.close().await;
        let drained = trial.close().await;
        let count = replay?;
        done?;
        drained?;
        let state = stage.export().await?;
        state.validate()?;
        let rows = state.head;
        if publish {
            let db = config.database().await?;
            let result = db.restore(state).await;
            let closed = db.close().await;
            result?;
            closed?;
        }
        Ok(json!({"documents":count,"operations":rows,"imported":publish}))
    }
}

async fn verify(reader: &mut Reader, trial: &Runtime) -> Result<usize> {
    let r = trial.reactor();
    let mut seen = 0u64;
    let mut docs = BTreeSet::new();
    loop {
        let page = reader.page(seen.checked_sub(1), 128).await?;
        for row in page.rows {
            ensure!(
                row.context.ordinal == seen,
                "source operation gap at ordinal {seen}"
            );
            ensure!(
                row.operation.action.kind != "PURGE_DOCUMENT",
                "use an authorized sync channel for purge markers"
            );
            docs.insert(row.context.key());
            // One admission can generate multiple rows on rebase. Match its
            // entire physical output before admitting another source action.
            if r.store().head().await? == seen {
                r.ingest("hypercore-local", std::slice::from_ref(&row))
                    .await
                    .with_context(|| format!("admission failed at ordinal {seen}"))?
                    .ensure_success()?;
            }
            let events = r.store().feed(seen, 1).await?;
            let mut actual = event_row(
                events
                    .first()
                    .context("import row did not produce an operation")?,
            )?;
            actual.context.ordinal = seen;
            let mut same = equivalent(actual.clone(), row.clone());
            // An earlier version wrote a group without the rules of today, and
            // the documents that name it with the decisions of that group.
            if !same && let Some(earlier) = r.replay_with_earlier_groups(&row.context.key()).await?
            {
                let mut rows = earlier.rows.into_iter();
                if let Some(operation) = rows.find(|op| op.id == row.operation.id) {
                    actual.operation = operation;
                    same = equivalent(actual, row);
                }
            }
            ensure!(same, "replay differs from source at ordinal {seen}");
            seen += 1;
        }
        if !page.more {
            break;
        }
    }
    ensure!(
        seen > 0 && r.store().head().await? == seen,
        "empty or incomplete source"
    );
    r.recover().await?;
    ensure!(
        r.verify_projections().await? == docs.len(),
        "incomplete document set"
    );
    Ok(docs.len())
}

fn equivalent(mut actual: Row, mut source: Row) -> bool {
    // Original GraphQL exports sometimes omit the extended error class.
    if source.operation.error_code.is_none() {
        actual.operation.error_code = None;
    }
    // An earlier version of this port stored the message as the name.
    if source.operation.error_name.is_none()
        || source.operation.error_name == source.operation.error
    {
        source.operation.error_name = None;
        actual.operation.error_name = None;
    }
    if source.operation.lacks_hash() {
        actual.operation.hash.clear();
    }
    // ISO-8601 or decimal milliseconds both validate against the signed action.
    source
        .operation
        .timestamp_utc_ms
        .clone_from(&actual.operation.timestamp_utc_ms);
    source == actual
}

#[cfg(test)]
mod tests {
    use super::*;
    use ph_sdk::{Action, DocumentKey};
    use ph_wire::{Coordinates, DOCUMENT, GLOBAL, Operation};

    /// An earlier version wrote a log without the hashes of this scope.
    #[test]
    fn a_log_without_the_hashes_of_the_document_scope_is_the_same() {
        let row = |scope: &str, hash: &str| {
            let key = DocumentKey::new("drive", "main");
            let action = Action::scoped(scope, "ADD_FOLDER", json!({"folderId":"a","name":"A"}));
            let mut operation = Operation::new(&key, action);
            operation.id = "same".into();
            operation.action.id = "same".into();
            operation.action.timestamp_utc_ms = "0".into();
            operation.hash = hash.into();
            Row {
                context: Coordinates {
                    document_id: key.document_id,
                    document_type: "powerhouse/reactor-drive".into(),
                    scope: scope.into(),
                    branch: key.branch,
                    ordinal: 1,
                },
                operation,
            }
        };
        assert!(equivalent(row(DOCUMENT, "new"), row(DOCUMENT, "")));
        assert!(!equivalent(row(DOCUMENT, "new"), row(DOCUMENT, "bad")));
        assert!(!equivalent(row(GLOBAL, "new"), row(GLOBAL, "")));
    }
}
