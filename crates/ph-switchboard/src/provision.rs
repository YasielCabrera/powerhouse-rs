//! What the operator gives to the processes of package code. A process starts
//! without any variable of this server, and only the settings add to it.
use crate::{Config, dotenv};
use anyhow::{Context, Result, ensure};
use ph_extensions::NodeOptions;
use std::{collections::BTreeMap, ffi::OsString};

/// The host sets these itself, or they change how it starts the process.
const RESERVED: [&str; 3] = ["PATH", "NODE_OPTIONS", DATABASE_URL];
const DATABASE_URL: &str = "PH_EXTENSION_DATABASE_URL";

type Variables = BTreeMap<OsString, OsString>;

#[derive(Clone)]
pub(crate) struct Provision {
    base: NodeOptions,
    environment: BTreeMap<String, Variables>,
    databases: BTreeMap<String, String>,
}
impl Provision {
    /// Read the listed variables. A missing one stops the start, because the
    /// package would otherwise fail later or take the wrong branch.
    pub fn new(config: &Config, mut base: NodeOptions) -> Result<Self> {
        if let Some(node) = &config.node.node_binary {
            base.node = node.as_os_str().to_owned();
        }
        let mut environment = BTreeMap::new();
        for (package, names) in &config.extension_environment {
            let mut variables = Variables::new();
            for name in names {
                let value = dotenv::variable(name).with_context(|| {
                    format!("extensionEnvironment gives {name} to {package}, but {name} is not set")
                })?;
                variables.insert(name.into(), value.into());
            }
            environment.insert(package.clone(), variables);
        }
        Ok(Self {
            base,
            environment,
            databases: config.extension_databases.clone(),
        })
    }
    /// The settings of every process of one package.
    pub fn options(&self, package: &str) -> Result<NodeOptions> {
        let mut options = self.base.clone();
        if let Some(variables) = self.environment.get(package) {
            options.environment.extend(variables.clone());
        }
        if let Some(variable) = self.databases.get(package) {
            let dsn = std::env::var(variable)
                .with_context(|| format!("missing database environment for {package}"))?;
            ensure!(
                dsn.starts_with("postgres://") || dsn.starts_with("postgresql://"),
                "invalid package database URI for {package}"
            );
            options.environment.insert(DATABASE_URL.into(), dsn.into());
        }
        Ok(options)
    }
    /// Report the settings of packages that this server does not have. The
    /// name may have a typing error, and the package then misses a value.
    pub fn check_names(&self, known: impl Fn(&str) -> bool) {
        for package in self.environment.keys().filter(|name| !known(name)) {
            tracing::warn!(
                "extensionEnvironment names {package}, but this server has no such package"
            );
        }
    }
}

pub(crate) fn validate(config: &Config) -> Result<()> {
    for (package, names) in &config.extension_environment {
        ensure!(
            !package.is_empty(),
            "extensionEnvironment needs the name of a package"
        );
        for name in names {
            ensure!(
                !name.is_empty()
                    && !name.starts_with(|c: char| c.is_ascii_digit())
                    && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_'),
                "extensionEnvironment of {package} takes names of variables, not {name:?}"
            );
            ensure!(
                !RESERVED.contains(&name.as_str()),
                "extensionEnvironment cannot give {name} to {package}, because the server sets it"
            );
        }
    }
    Ok(())
}
