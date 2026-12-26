//! One export of a package that the operator approved.
use crate::{Database, Result, Value, json, node::SharedProcess};
use anyhow::{Context, ensure};
use ph_packages::VerifiedPackage;
use std::{sync::Arc, time::Duration};

/// An operator-approved entrypoint. Reverify immutable artifacts before
/// every cold worker start, including restarts caused by a trapped extension.
#[derive(Clone)]
pub struct PackageEntry {
    pub(crate) specifier: String,
    pub(crate) export: String,
    pub(crate) kind: String,
    pub(crate) options: Value,
    pub(crate) package: Option<Arc<VerifiedPackage>>,
    pub(crate) database: Option<Arc<Database>>,
    pub(crate) shared: Option<Arc<SharedProcess>>,
}
impl PackageEntry {
    pub fn approved(package: Arc<VerifiedPackage>, index: usize) -> Result<Self> {
        let entry = package
            .extensions
            .get(index)
            .context("missing package extension")?;
        Ok(Self {
            specifier: entry
                .path
                .to_str()
                .context("invalid extension path")?
                .to_owned(),
            export: entry.export.clone(),
            kind: entry.kind.clone(),
            options: entry.options.clone(),
            package: Some(package),
            database: None,
            shared: None,
        })
    }
    /// Set a host-controlled option on top of the package's own.
    pub fn option(mut self, name: &str, value: Value) -> Self {
        if !self.options.is_object() {
            self.options = json!({});
        }
        self.options[name] = value;
        self
    }
    /// The default database, for an entry that has no other one.
    pub fn database(mut self, database: Arc<Database>) -> Self {
        self.database = Some(database);
        self
    }
    /// Run in one process with the other exports of the package.
    pub fn shared(mut self, process: Arc<SharedProcess>) -> Self {
        self.shared = Some(process);
        self
    }
    /// Explicit development use only. No path in a received document is
    /// ever passed here. Importing JavaScript executes trusted application code.
    pub fn trusted(specifier: &str, export: &str, kind: &str, options: Value) -> Self {
        Self {
            specifier: specifier.to_owned(),
            export: export.to_owned(),
            kind: kind.to_owned(),
            options,
            package: None,
            database: None,
            shared: None,
        }
    }
    pub fn kind(&self) -> &str {
        &self.kind
    }
    pub fn options(&self) -> &Value {
        &self.options
    }
    /// Override only the settings passed to the plugin factory. Execution
    /// capabilities come from the approved manifest itself.
    pub fn plugin_config(mut self, config: &serde_json::Map<String, Value>) -> Result<Self> {
        ensure!(self.kind == "plugin", "expected a plugin export");
        if self.options.is_null() {
            self.options = json!({});
        }
        ensure!(self.options.is_object(), "invalid plugin options");
        self.options["config"] = json!(config);
        Ok(self)
    }
    pub fn export(&self) -> &str {
        &self.export
    }
    pub fn specifier(&self) -> &str {
        &self.specifier
    }
    /// The name that a log shows.
    pub(crate) fn owner(&self) -> &str {
        self.package.as_ref().map_or(&self.specifier, |p| &p.name)
    }
    pub(crate) fn overdue(&self, action: &str, limit: Duration) -> anyhow::Error {
        let (package, extension) = (self.owner(), self.export());
        let seconds = limit.as_secs_f64();
        let message = format!("{package} did not {action} in {seconds} seconds");
        tracing::warn!(target: ph_model_js::LOG_TARGET, package, extension, "{message}");
        ph_api::Refusal::timeout(message).into()
    }
}
