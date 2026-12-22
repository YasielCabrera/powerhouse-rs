//! The subgraphs of packages that a server runs without.
use serde::Serialize;
use std::sync::{Arc, Mutex, MutexGuard};

/// The longest reason. The log of the package has the whole error.
const REASON: usize = 500;

#[derive(Clone, Debug, Serialize)]
pub struct Omission {
    pub package: String,
    pub export: String,
    pub reason: String,
}
impl Omission {
    pub fn new(package: &str, export: &str, error: &anyhow::Error) -> Self {
        let reason = format!("{error:#}");
        let reason = reason.split_whitespace().collect::<Vec<_>>().join(" ");
        Self {
            package: package.into(),
            export: export.into(),
            reason: reason.chars().take(REASON).collect(),
        }
    }
}
impl std::fmt::Display for Omission {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self {
            package,
            export,
            reason,
        } = self;
        write!(f, "subgraph {export} of {package} is left out: {reason}")
    }
}

#[derive(Clone, Default)]
pub struct Omitted(Arc<Mutex<Vec<Omission>>>);
impl Omitted {
    fn lock(&self) -> MutexGuard<'_, Vec<Omission>> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }
    pub fn add(&self, omission: Omission) {
        self.lock().push(omission);
    }
    /// The package is no longer installed.
    pub fn forget(&self, package: &str) {
        self.lock().retain(|omission| omission.package != package);
    }
    pub fn list(&self) -> Vec<Omission> {
        self.lock().clone()
    }
}
