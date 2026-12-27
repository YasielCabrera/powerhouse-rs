//! One export of a package that the operator approved.
#[cfg(feature = "native")]
use crate::{Database, node::SharedProcess};
use crate::{Hosts, PackageHost, Result, Value, json};
use anyhow::{Context, ensure};
use ph_packages::VerifiedPackage;
use serde::Serialize;
use std::sync::Arc;

/// Where a host without Node has the tables of a package. The platform knows
/// the address, and the code never gets it.
#[derive(Clone, Debug, Serialize)]
pub struct Tables {
    /// The name of the binding with the database.
    pub binding: String,
    /// The setting that names it, for the text of an error.
    pub setting: &'static str,
    /// Only this package has the database user, so nothing else may be open to
    /// it.
    pub own: bool,
    /// Everything of the package is in this schema, or in one below its name.
    pub schema: String,
}

const NO_TABLES: &str = "This server has no database for the tables of packages.";

/// An operator-approved entrypoint. Reverify immutable artifacts before
/// every cold worker start, including restarts caused by a trapped extension.
#[derive(Clone)]
pub struct PackageEntry {
    pub(crate) specifier: String,
    pub(crate) export: String,
    pub(crate) kind: String,
    pub(crate) options: Value,
    pub(crate) package: Option<Arc<VerifiedPackage>>,
    /// Without it, the code can reach each host that the server can.
    pub(crate) network: Option<Hosts>,
    /// Without one, a native server starts a process.
    pub(crate) host: Option<Arc<dyn PackageHost>>,
    /// Only for a host without Node: its tables, or why it has none.
    pub(crate) tables: std::result::Result<Tables, String>,
    #[cfg(feature = "native")]
    pub(crate) database: Option<Arc<Database>>,
    #[cfg(feature = "native")]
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
            network: None,
            host: None,
            tables: Err(NO_TABLES.into()),
            #[cfg(feature = "native")]
            database: None,
            #[cfg(feature = "native")]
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
    /// Permit only these hosts to the package. A process follows this for the
    /// requests of Node, but its code can go around it. An isolate cannot.
    pub fn network(mut self, hosts: Hosts) -> Self {
        self.network = Some(hosts);
        self
    }
    /// Run on this host.
    pub fn on(mut self, host: Arc<dyn PackageHost>) -> Self {
        self.host = Some(host);
        self
    }
    /// The tables on a host without Node, or why the package has none.
    pub fn tables(mut self, tables: std::result::Result<Tables, String>) -> Self {
        self.tables = tables;
        self
    }
    /// The default database, for an entry that has no other one.
    #[cfg(feature = "native")]
    pub fn database(mut self, database: Arc<Database>) -> Self {
        self.database = Some(database);
        self
    }
    /// Run in one process with the other exports of the package.
    #[cfg(feature = "native")]
    pub fn shared(mut self, process: Arc<SharedProcess>) -> Self {
        self.shared = Some(process);
        self
    }
    /// The approved package. An entry for development has none.
    pub fn package(&self) -> Option<&Arc<VerifiedPackage>> {
        self.package.as_ref()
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
            network: None,
            host: None,
            tables: Err(NO_TABLES.into()),
            #[cfg(feature = "native")]
            database: None,
            #[cfg(feature = "native")]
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
    pub(crate) fn overdue(&self, action: &str, limit: std::time::Duration) -> anyhow::Error {
        let (package, extension) = (self.owner(), self.export());
        let seconds = limit.as_secs_f64();
        let message = format!("{package} did not {action} in {seconds} seconds");
        tracing::warn!(target: ph_model_js::LOG_TARGET, package, extension, "{message}");
        ph_api::Refusal::timeout(message).into()
    }
}
