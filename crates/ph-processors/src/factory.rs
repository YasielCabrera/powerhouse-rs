//! What a TypeScript processor factory needs from its host. A factory makes
//! one set of processors per drive. Rust keeps their membership, filters,
//! positions and failures, and asks the guest only to run a handler.
use crate::{Result, Value, async_trait, json};
use anyhow::ensure;
use ph_drive::DRIVE;
use ph_sdk::{Document, DocumentKey, Filter, OperationFilter, reactor::Row};
use std::{collections::BTreeSet, time::Duration};

/// Documents and handlers of one factory. Package code is trusted, so the
/// reads are not limited to what some user may see. A handler that throws is an answer,
/// `{"error": message}`. An `Err` means that the host cannot run it now: the
/// record is not parked, and the delivery is tried again.
#[cfg_attr(target_arch="wasm32",async_trait(?Send))]
#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
pub trait FactoryHost: Send + Sync {
    fn factory(&self) -> &DriveFactory;
    /// The `host` that a processor module sees: key, address, requiresPerson.
    fn describe(&self) -> Result<Value>;
    /// The longest time that a handler may take for one operation.
    fn timeout(&self) -> Duration {
        Duration::MAX
    }
    /// The largest batch that the guest can receive.
    fn batch_bytes(&self) -> usize {
        usize::MAX
    }
    /// Fails while the guest cannot run at all, which is not the fault of a
    /// handler.
    async fn ready(&self) -> Result<()> {
        Ok(())
    }
    async fn find(&self, filter: &Filter) -> Result<Vec<Document>>;
    async fn get(&self, key: &DocumentKey) -> Result<Option<Document>>;
    async fn operations(&self, key: &DocumentKey, filter: &OperationFilter) -> Result<Vec<Row>>;
    async fn request(&self, payload: Value, limit: Duration) -> Result<Value>;
}

/// The handler broke the guest instead of throwing. That parks its record.
#[derive(Debug)]
pub struct HandlerFailed(pub String);
impl std::fmt::Display for HandlerFailed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for HandlerFailed {}

pub struct DriveFactory {
    pub(crate) types: BTreeSet<String>,
    pub(crate) opened: u64,
    pub(crate) app: String,
}
impl DriveFactory {
    pub fn new(options: &Value) -> Result<Self> {
        let types = options
            .get("driveTypes")
            .map(|v| serde_json::from_value(v.clone()))
            .transpose()?
            .unwrap_or_else(|| {
                BTreeSet::from([
                    DRIVE.to_owned(),
                    ph_sdk::system_models::document_drive::ID.to_owned(),
                ])
            });
        let app = options["processorApp"].as_str().unwrap_or("switchboard");
        ensure!(
            matches!(app, "connect" | "switchboard") && !types.is_empty(),
            "invalid processor host"
        );
        Ok(Self {
            types,
            opened: 0,
            app: app.into(),
        })
    }
    pub fn installed_at(&mut self, ordinal: u64) {
        self.opened = ordinal;
    }
    pub fn initial(&self) -> Value {
        json!({"installedAt":self.opened})
    }
}
