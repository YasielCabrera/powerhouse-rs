//! The packages, or parts of them, that a server runs without.
use serde::Serialize;
use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex, MutexGuard},
};

/// The longest reason. The log of the package has the whole error.
const REASON: usize = 500;

#[derive(Clone, Debug, Serialize)]
pub struct Omission {
    pub package: String,
    /// The kind of the export, such as `subgraph`. Without an export, `code`
    /// is everything except the models, and `package` is all of it.
    pub part: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub export: Option<String>,
    pub reason: String,
}
impl Omission {
    fn new(package: &str, part: &str, export: Option<&str>, error: &anyhow::Error) -> Self {
        let reason = format!("{error:#}");
        let reason = reason.split_whitespace().collect::<Vec<_>>().join(" ");
        Self {
            package: package.into(),
            part: part.into(),
            export: export.map(Into::into),
            reason: reason.chars().take(REASON).collect(),
        }
    }
    /// The rest of the package runs.
    pub fn export(package: &str, kind: &str, export: &str, error: &anyhow::Error) -> Self {
        Self::new(package, kind, Some(export), error)
    }
    /// Only the models of the package work.
    pub fn code(package: &str, error: &anyhow::Error) -> Self {
        Self::new(package, "code", None, error)
    }
    /// The documents of the package are read only.
    pub fn package(package: &str, error: &anyhow::Error) -> Self {
        Self::new(package, "package", None, error)
    }
    /// The same as in the log, without the reason. Everybody can read it.
    pub fn public(&self) -> String {
        let Self { package, part, .. } = self;
        match &self.export {
            Some(export) => format!("{part} {export} of {package} is left out"),
            None if part == "code" => format!("the code of {package} is set aside"),
            None => format!("the {part} {package} is set aside"),
        }
    }
}
impl std::fmt::Display for Omission {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.public(), self.reason)
    }
}

#[derive(Default)]
struct Lists {
    omissions: Vec<Omission>,
    waiting: BTreeSet<String>,
}
#[derive(Clone, Default)]
pub struct Omitted(Arc<Mutex<Lists>>);
impl Omitted {
    fn lock(&self) -> MutexGuard<'_, Lists> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }
    pub fn add(&self, omission: Omission) {
        self.lock().omissions.push(omission);
    }
    /// The code of this package starts after the server.
    pub fn wait(&self, package: &str) {
        self.lock().waiting.insert(package.into());
    }
    /// The code started, or nobody tries it again.
    pub fn settle(&self, package: &str) {
        self.lock().waiting.remove(package);
    }
    /// This export of a package runs after all.
    pub fn restore(&self, package: &str, part: &str, export: &str) {
        self.lock().omissions.retain(|o| {
            (o.package.as_str(), o.part.as_str(), o.export.as_deref())
                != (package, part, Some(export))
        });
    }
    /// The package is no longer installed.
    pub fn forget(&self, package: &str) {
        let mut lists = self.lock();
        lists.omissions.retain(|o| o.package != package);
        lists.waiting.remove(package);
    }
    pub fn list(&self) -> Vec<Omission> {
        self.lock().omissions.clone()
    }
    /// The packages whose code starts later.
    pub fn waiting(&self) -> Vec<String> {
        self.lock().waiting.iter().cloned().collect()
    }
}
