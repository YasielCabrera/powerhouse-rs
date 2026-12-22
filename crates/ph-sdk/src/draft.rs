use crate::{Action, Client, Creation, DocumentKey, WriteHandle};
use anyhow::{Context, Result, ensure};
use ph_wire::Fault;
use serde_json::Value;

impl Client {
    /// Mint a correct header and initial state without storing a document.
    pub fn new_document(&self, ty: &str, version: Option<u32>, options: Creation) -> Result<Value> {
        let registry = self.reactor.registry();
        let model = match version {
            Some(n) => registry.get(ty, n),
            None => registry.latest(ty),
        }
        .with_context(|| Fault::MODEL_UNAVAILABLE.because(ty))?;
        options.draft(model, self.reactor.identity().public_jwk())
    }
    /// Admit the previously minted draft. Existing history must be imported
    /// through the signed archive or synchronization paths.
    pub async fn create_document(&self, draft: &Value) -> Result<WriteHandle> {
        let (key, actions) = self.prepare_document(draft)?;
        self.reactor.submit_creation(&key, actions).await
    }

    /// Validate a local draft without submitting its write. Hosts can
    /// combine this preparation with their durable creation receipt.
    pub fn prepare_document(&self, draft: &Value) -> Result<(DocumentKey, Vec<Action>)> {
        let created = ph_reactor::Created::from_draft(draft)?;
        let ty = draft["header"]["documentType"]
            .as_str()
            .context("document type missing")?;
        let version = draft["state"]["document"]["version"]
            .as_u64()
            .context("version missing")?;
        ensure!(
            self.reactor
                .registry()
                .get(ty, u32::try_from(version)?)
                .is_some(),
            Fault::MODEL_UNAVAILABLE
        );
        Ok((created.key, created.actions))
    }
}
