//! The packages that a person installs and removes while the app runs. The
//! configuration of the app decides which ones: the app never downloads one.
use crate::{Workspace, work::Finished};
use anyhow::{Context, Result};
use futures::future::BoxFuture;
use ph_packages::VerifiedPackage;
use ph_runtime::{Installed, PackageManager};
use std::sync::Arc;

/// What a person does with a package.
#[derive(Clone, Debug)]
pub enum Change {
    /// Install a package that the configuration approves, or replace the files
    /// of the one that runs by the approved ones.
    Install {
        name: String,
        /// Where the person saw that the package comes from.
        registry: String,
    },
    Uninstall(String),
}
impl Change {
    fn name(&self) -> &str {
        match self {
            Self::Install { name, .. } | Self::Uninstall(name) => name,
        }
    }
    /// What the window shows while this runs.
    pub(crate) fn job(&self) -> String {
        match self {
            Self::Install { name, .. } => format!("Installing {name}"),
            Self::Uninstall(name) => format!("Uninstalling {name}"),
        }
    }
    /// The messages of Connect.
    fn told(&self) -> String {
        let end = match self {
            Self::Install { .. } => "installed",
            Self::Uninstall(_) => "uninstalled",
        };
        format!("Package \"{}\" {end} successfully", self.name())
    }
    fn failed(&self) -> String {
        let action = match self {
            Self::Install { .. } => "install",
            Self::Uninstall(_) => "uninstall",
        };
        format!("Couldn't {action} \"{}\"", self.name())
    }
    /// Check and compile the package. Nothing changes before `Workspace::finish`.
    pub(crate) fn prepare(self, ws: &Workspace) -> BoxFuture<'static, Result<Finished>> {
        let (manager, reactor) = (ws.runtime.manager.clone(), ws.runtime.reactor().clone());
        Box::pin(async move {
            let failed = self.failed();
            let change = match &self {
                Self::Install { name, registry } => {
                    manager
                        .install(&reactor, name, Some(registry), |_| Ok(()))
                        .await
                }
                Self::Uninstall(name) => manager.uninstall(&reactor, name).await,
            };
            let change = change.map_err(|error| explained(&error)).context(failed)?;
            // A build without web editors refuses a package that has one.
            crate::web::approved(&change.new.iter().cloned().collect())?;
            Ok(Finished::Package(Box::new((change, self.told()))))
        })
    }
}
/// The errors of the package rules start with a name for programs.
fn explained(error: &anyhow::Error) -> anyhow::Error {
    let text = format!("{error:#}");
    let (name, rest) = text.split_once(": ").unwrap_or_default();
    let coded = name.ends_with("Error") && !name.contains(' ');
    anyhow::anyhow!("{}", if coded { rest } else { &text })
}

/// What the page of the packages shows about one of them.
#[derive(Clone, Debug)]
pub(crate) struct Entry {
    pub name: String,
    pub version: Option<String>,
    pub registry: String,
    /// The label and the text of each line.
    pub details: Vec<(&'static str, String)>,
    /// The page of its publisher.
    pub page: Option<String>,
    /// The person can remove it here. The app loads the others at each start.
    pub managed: bool,
    /// The configuration approves other files than the ones that run. This is
    /// their version.
    pub update: Option<Option<String>>,
}
#[derive(Clone, Debug, Default)]
pub(crate) struct List {
    pub installed: Vec<Entry>,
    pub available: Vec<Entry>,
}
impl List {
    pub fn read(manager: &PackageManager) -> Self {
        let running = manager.packages();
        let approved = manager.offered();
        let installed = manager.installed().into_iter().map(|record| {
            let package = running.iter().find(|package| package.name == record.name);
            let mut other = approved.iter().filter(|item| !item.installed);
            let update = other.find(|item| record.managed && item.package.name == record.name);
            Entry {
                update: update.map(|item| item.package.version.clone()),
                ..Entry::new(record, package)
            }
        });
        let installed: Vec<_> = installed.collect();
        let known = |name: &str| installed.iter().any(|entry| entry.name == name);
        let available = approved.iter().filter(|item| !known(&item.package.name));
        let available = available.map(|item| {
            let files = manager.approved(&item.package.name);
            Entry::new(item.package.clone(), files.as_ref())
        });
        Self {
            available: available.collect(),
            installed,
        }
    }
}
impl Entry {
    fn new(record: Installed, package: Option<&Arc<VerifiedPackage>>) -> Self {
        let about = package.and_then(|package| package.bytes("package.json").ok());
        let about = about.and_then(|bytes| serde_json::from_slice(&bytes).ok());
        let about: serde_json::Value = about.unwrap_or_default();
        let text = |value: &serde_json::Value| {
            let text = value.as_str().map(str::trim);
            text.filter(|text| !text.is_empty()).map(str::to_owned)
        };
        let publisher = ["publisher", "author"].map(|name| &about[name]);
        let first = |of: fn(&serde_json::Value) -> &serde_json::Value| {
            publisher.into_iter().find_map(|value| text(of(value)))
        };
        let name = |value: &serde_json::Value| text(&value["name"]).or_else(|| text(value));
        let page = first(|value| &value["url"]);
        let models = package.into_iter().flat_map(|package| package.models());
        let models: Vec<_> = models
            .map(|model| format!("{} (version {})", model.id, model.version))
            .collect();
        let extensions = package.into_iter().flat_map(|package| &package.extensions);
        let editors = extensions.filter(|item| item.kind == "editor");
        let editors: Vec<_> = editors
            .map(|item| item.options["editorId"].as_str().unwrap_or(&item.export))
            .collect();
        let details = [
            ("Description", text(&about["description"])),
            ("Category", text(&about["category"])),
            ("Publisher", publisher.into_iter().find_map(name)),
            ("Publisher URL", page.clone()),
            // Connect does not show these.
            ("Document types", text(&models.join(", ").into())),
            ("Editors", text(&editors.join(", ").into())),
        ];
        let details = details.into_iter();
        Self {
            name: record.name,
            version: record.version,
            registry: record.registry_url,
            managed: record.managed,
            details: details
                .filter_map(|(name, text)| Some((name, text?)))
                .collect(),
            page,
            update: None,
        }
    }
}
