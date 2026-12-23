//! The files in which the operator approves packages. `ph-rs package add`
//! writes them, and a running server reads them again when an administrator
//! asks for it. Only their lists of approved packages can change then.
use super::Config;
use anyhow::{Context, Result};
use ph_runtime::{Approval, Approved};
use serde::Deserialize;
use serde_json::Value;
use std::{
    io::ErrorKind,
    path::{Path, PathBuf},
};

/// The folder with the approved packages of a project, next to its files.
pub const FOLDER: &str = "ph-packages";
const FILE: &str = "catalog.json";

/// The approved packages of a project, for a server without a settings file.
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Project {
    /// Like `node.packages`.
    packages: Vec<PathBuf>,
    /// Like `node.catalog`.
    catalog: Vec<Approved>,
}

#[derive(Clone, Debug, Default)]
pub struct Approvals {
    /// A settings file, and where the settings of the runtime are in it.
    settings: Option<(PathBuf, &'static str)>,
    /// This file can appear later.
    project: Option<PathBuf>,
}
impl Approvals {
    pub(super) fn settings(path: &Path, node: &'static str) -> Self {
        Self {
            settings: Some((path.to_owned(), node)),
            project: None,
        }
    }
    pub(crate) fn exist(&self) -> bool {
        self.settings.is_some() || self.project.is_some()
    }
    /// What the files approve now. None for a server without these files.
    pub(crate) fn read(&self) -> Result<Option<Approval>> {
        if !self.exist() {
            return Ok(None);
        }
        let mut approved = Approval::default();
        let mut add = |project: Project| {
            approved.catalog.extend(project.catalog);
            approved.packages.extend(project.packages);
        };
        if let Some((path, node)) = &self.settings {
            let name = path.display();
            let bytes = std::fs::read(path).with_context(|| format!("read {name}"))?;
            let value: Value =
                serde_json::from_slice(&bytes).with_context(|| format!("{name} is not valid"))?;
            let list = |key: &str| {
                let list = value.pointer(&format!("{node}/{key}"));
                list.cloned().unwrap_or_else(|| Value::Array(vec![]))
            };
            let invalid = || format!("invalid packages in {name}");
            let project = Project {
                packages: serde_json::from_value(list("packages")).with_context(invalid)?,
                catalog: serde_json::from_value(list("catalog")).with_context(invalid)?,
            };
            add(project.resolve(path)?);
        }
        if let Some(path) = &self.project {
            add(Project::read(path)?);
        }
        Ok(Some(approved))
    }
}
impl Project {
    fn read(path: &Path) -> Result<Self> {
        let name = path.display();
        let bytes = match std::fs::read(path) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == ErrorKind::NotFound && !path.is_symlink() => {
                return Ok(Self::default());
            }
            Err(e) => return Err(e).with_context(|| format!("read {name}")),
        };
        let project: Self =
            serde_json::from_slice(&bytes).with_context(|| format!("{name} is not valid"))?;
        project.resolve(path)
    }
    /// The paths are relative to the file.
    fn resolve(mut self, file: &Path) -> Result<Self> {
        let folder = dunce::canonicalize(file)?;
        let folder = folder.parent().context("missing folder")?;
        let catalog = self.catalog.iter_mut().map(|entry| &mut entry.manifest);
        for manifest in catalog.chain(&mut self.packages) {
            *manifest = folder.join(&*manifest);
        }
        Ok(self)
    }
}

/// The file with the approved packages of the project in this folder.
pub fn project_catalog(folder: &Path) -> PathBuf {
    folder.join(FOLDER).join(FILE)
}
impl Config {
    /// Add the packages that `ph-rs install` and `ph-rs package add` approved for the project in
    /// this folder. The settings file can name more.
    pub fn approve_project(&mut self, folder: &Path) -> Result<()> {
        // The server can change its folder, and a later reload must not.
        let path = std::path::absolute(project_catalog(folder))?;
        let project = Project::read(&path)?;
        self.node.packages.extend(project.packages);
        self.node.catalog.extend(project.catalog);
        self.approvals.project = Some(path);
        Ok(())
    }
}
