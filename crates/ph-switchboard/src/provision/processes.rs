//! The processes and the databases of packages on this computer.
use super::{DATABASE_URL, is_postgres};
use crate::{Config, place::Variables};
use anyhow::{Context, Result, ensure};
use ph_extensions::{Database, Modules, NodeOptions, PackageEntry, SharedProcess, Storage};
use ph_packages::VerifiedPackage;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    ffi::OsStr,
    path::PathBuf,
    sync::{Arc, Mutex, Weak},
};

/// One build of a package, with the process of its exports.
type Build = (Weak<VerifiedPackage>, Arc<SharedProcess>);
/// Where packages without a database of their own have their tables.
#[derive(Clone)]
enum Tables {
    Memory,
    /// One PGlite directory per package below this one.
    Directory(PathBuf),
    /// One schema per package in the database of this variable.
    Postgres {
        variable: String,
        url: String,
    },
}
impl Tables {
    /// Follow the Reactor, unless the operator names another database.
    fn new(config: &Config, variables: &Variables) -> Result<Self> {
        let node = &config.node;
        let shared = config.extension_database.as_ref();
        if let Some(variable) = shared.or(node.postgres_env.as_ref()) {
            let url = variables.text(variable).with_context(|| {
                format!("the tables of packages need {variable}, but it is not set")
            })?;
            ensure!(is_postgres(&url), "{variable} must have a PostgreSQL URL");
            let variable = variable.clone();
            return Ok(Self::Postgres { variable, url });
        }
        if node.memory {
            return Ok(Self::Memory);
        }
        let folder = std::path::absolute(&node.data_dir)?;
        Ok(Self::Directory(folder.join("package-databases")))
    }
    fn storage(&self, package: &str) -> Storage {
        // Two names can have the same letters, so the hash decides.
        let letters = package.replace(|c: char| !c.is_ascii_alphanumeric(), "_");
        let mut letters = letters.trim_matches('_').to_ascii_lowercase();
        letters.truncate(28);
        let hash = hex::encode(Sha256::digest(package));
        let name = format!("{letters}_{}", &hash[..8]);
        match self {
            Self::Memory => Storage::Memory,
            Self::Directory(folder) => Storage::Directory(folder.join(name)),
            Self::Postgres { variable, url } => Storage::Postgres {
                variable: variable.clone(),
                url: url.clone(),
                schema: format!("package_{name}"),
            },
        }
    }
}

#[derive(Clone)]
pub(super) struct Processes {
    tables: Tables,
    /// The databases in use. The processes of a package share one.
    open: Arc<Mutex<BTreeMap<String, Weak<Database>>>>,
    /// The process of each package that runs. An update has its own.
    processes: Arc<Mutex<BTreeMap<String, Build>>>,
}
impl Processes {
    pub fn new(config: &Config, variables: &Variables) -> Result<Self> {
        Ok(Self {
            tables: Tables::new(config, variables)?,
            open: Default::default(),
            processes: Default::default(),
        })
    }
    pub fn entry(
        &self,
        mut entry: PackageEntry,
        package: &Arc<VerifiedPackage>,
        options: &NodeOptions,
        base: &NodeOptions,
    ) -> PackageEntry {
        let own = options.environment.contains_key(OsStr::new(DATABASE_URL))
            || entry.options()["database"] == "memory";
        if !own && matches!(entry.kind(), "subgraph" | "processor" | "plugin") {
            entry = entry.database(self.database(package, base));
        }
        entry.shared(self.process(package))
    }
    fn process(&self, package: &Arc<VerifiedPackage>) -> Arc<SharedProcess> {
        let mut processes = self.processes.lock().unwrap_or_else(|e| e.into_inner());
        let build = Arc::downgrade(package);
        let known = processes.get(&package.name);
        if let Some((_, process)) = known.filter(|(known, _)| known.ptr_eq(&build)) {
            return process.clone();
        }
        let process = SharedProcess::new(package);
        processes.insert(package.name.clone(), (build, process.clone()));
        process
    }
    fn database(&self, package: &Arc<VerifiedPackage>, base: &NodeOptions) -> Arc<Database> {
        let mut open = self.open.lock().unwrap_or_else(|e| e.into_inner());
        let modules = Modules::Package(package.clone());
        if let Some(database) = open.get(&package.name).and_then(Weak::upgrade) {
            database.update(modules);
            return database;
        }
        let storage = self.tables.storage(&package.name);
        let database = Database::new(&package.name, modules, storage, base.clone());
        open.insert(package.name.clone(), Arc::downgrade(&database));
        database
    }
    /// The database takes its modules from this build again, because a newer
    /// one did not start.
    pub fn keep(&self, package: &Arc<VerifiedPackage>) {
        let open = self.open.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(database) = open.get(&package.name).and_then(Weak::upgrade) {
            database.update(Modules::Package(package.clone()));
        }
    }
    /// The databases of all packages that run.
    pub fn databases(&self) -> Vec<Arc<Database>> {
        let open = self.open.lock().unwrap_or_else(|e| e.into_inner());
        open.values().filter_map(Weak::upgrade).collect()
    }
}
