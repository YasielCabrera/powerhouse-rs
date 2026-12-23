//! Model upgrades are conditional on the exact state seen when they were
//! signed. On a conflict, derive a new operation from the latest revision.
use crate::{Action, Client, DOCUMENT, Document, DocumentKey, Registry, WriteHandle};
use anyhow::{Context, Result, ensure};
use ph_wire::Fault;
use serde::{Deserialize, Serialize};
use serde_json::json;

/// How to upgrade a document.
#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub struct UpgradeOptions {
    /// How often to try again after another write came first.
    pub max_conflict_retries: u32,
}
impl Default for UpgradeOptions {
    fn default() -> Self {
        Self {
            max_conflict_retries: 3,
        }
    }
}

/// The result of an upgrade.
pub enum Upgrade {
    /// The document has the version already.
    Unchanged(DocumentKey),
    /// The document changed.
    Applied(WriteHandle),
}
impl Upgrade {
    /// The ID and the branch of the document.
    pub fn key(&self) -> &DocumentKey {
        match self {
            Self::Unchanged(key) => key,
            Self::Applied(handle) => &handle.key,
        }
    }
}

/// Supply the same authorized read and submit functions as for a normal
/// edit. A retry always uses the resolved ID even if its old slug changes.
pub async fn upgrade_with<R, S>(
    key: &DocumentKey,
    registry: &Registry,
    version: Option<u32>,
    options: UpgradeOptions,
    mut read: impl FnMut(DocumentKey) -> R,
    mut submit: impl FnMut(DocumentKey, Action) -> S,
) -> Result<Upgrade>
where
    R: Future<Output = Result<Document>>,
    S: Future<Output = Result<WriteHandle>>,
{
    let mut key = key.clone();
    let mut remaining = options.max_conflict_retries;
    loop {
        let doc = read(key).await?;
        key = doc.key();
        let model = &doc.header.document_type;
        let current = doc.version();
        let to = match version {
            Some(to) => to,
            None => registry
                .latest(model)
                .context(Fault::MODEL_UNAVAILABLE)?
                .version(),
        };
        if current == to {
            return Ok(Upgrade::Unchanged(key));
        }
        ensure!(to > current, Fault::DOWNGRADE_NOT_SUPPORTED);
        ensure!(
            registry.has_upgrade_path(model, current, to),
            "missing upgrade path"
        );
        let action = Action::scoped(
            DOCUMENT,
            "UPGRADE_DOCUMENT",
            json!({
                "documentId":key.document_id,"model":model,"fromVersion":current,
                "toVersion":to,"revision":doc.revisions,
            }),
        );
        let handle = submit(key.clone(), action).await?;
        let job = handle.wait_status(true).await?;
        if job.error_name.as_deref() == Some("UpgradePreconditionFailedError") && remaining > 0 {
            remaining -= 1;
            continue;
        }
        job.ensure_applied()?;
        return Ok(Upgrade::Applied(handle));
    }
}

impl Client {
    /// Upgrade to a version, or to the latest one.
    pub async fn upgrade_document(
        &self,
        key: &DocumentKey,
        version: Option<u32>,
        options: UpgradeOptions,
    ) -> Result<Upgrade> {
        upgrade_with(
            key,
            &self.reactor().registry(),
            version,
            options,
            |k| async move { self.read().require(&k).await },
            |k, a| async move { self.execute(&k, vec![a]).await },
        )
        .await
    }
    /// Upgrade to a version and read the document.
    pub async fn upgrade(&self, key: &DocumentKey, to: u32) -> Result<Document> {
        let result = self
            .upgrade_document(key, Some(to), UpgradeOptions::default())
            .await?;
        self.read().require(result.key()).await
    }
}
