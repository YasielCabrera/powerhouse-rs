//! What the operator gives to the processes of package code. A process starts
//! without any variable of this server, and only the settings add to it.
use crate::{
    Config,
    pieces::Pieces,
    place::{Code, Databases, Place, Variables},
};
use anyhow::{Context, Result, bail, ensure};
use ph_extensions::{Background, Hosts, NodeOptions, PackageEntry, Tables};
use ph_packages::VerifiedPackage;
use ph_sdk::Fault;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    ffi::OsString,
    sync::Arc,
    time::Duration,
};

/// The host sets these itself, or they change how it starts the process.
const RESERVED: [&str; 3] = ["PATH", "NODE_OPTIONS", DATABASE_URL];
const DATABASE_URL: &str = "PH_EXTENSION_DATABASE_URL";

/// Processors keep a lease for this time and a little longer, so a server that
/// restarts after a crash waits for it.
const PROCESSOR_TIME: Duration = Duration::from_secs(20);

/// Where the code of packages runs in a Worker. A native server starts processes
/// of Node, and needs nothing of this.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct Extensions {
    /// Run the code that needs Node itself, and the host plugins, in a companion, which is another program with Node beside the Worker. Without it, a Worker refuses such code. It runs only while something calls it. With `"always"`, the plugins also run in between. Only a server in a Worker reads this.
    pub companion: Companion,
}
/// When the companion of a Worker runs.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Companion {
    #[default]
    Off,
    /// While something calls its code.
    On,
    /// The host plugins never stop, because they work without a call.
    Always,
}
impl Companion {
    pub fn on(self) -> bool {
        self != Self::Off
    }
}
impl Serialize for Companion {
    fn serialize<S: serde::Serializer>(&self, to: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Off => to.serialize_bool(false),
            Self::On => to.serialize_bool(true),
            Self::Always => to.serialize_str("always"),
        }
    }
}
impl<'de> Deserialize<'de> for Companion {
    fn deserialize<D: serde::Deserializer<'de>>(from: D) -> Result<Self, D::Error> {
        match Value::deserialize(from)? {
            Value::Bool(false) => Ok(Self::Off),
            Value::Bool(true) => Ok(Self::On),
            Value::String(text) if text == "always" => Ok(Self::Always),
            _ => Err(serde::de::Error::custom(
                "extensions.companion is true, false or \"always\"",
            )),
        }
    }
}

/// What a process of package code can use. An absent value has a default.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct ExtensionLimits {
    /// One call of a resolver, a route, a hook or a piece, or one run of a job.
    pub call_seconds: Option<u64>,
    /// One operation in a processor.
    pub processor_seconds: Option<u64>,
    /// The JavaScript heap for each export of a package in MiB.
    pub worker_memory_mb: Option<u32>,
    /// One message between the server and the process, in each direction.
    pub max_message_bytes: Option<usize>,
    /// How long a process without work stays. 300 by default, and `0` keeps each process. The next call starts it again.
    pub idle_seconds: Option<u64>,
}
impl ExtensionLimits {
    fn validate(&self) -> Result<()> {
        for (name, seconds) in [
            ("callSeconds", self.call_seconds),
            ("processorSeconds", self.processor_seconds),
        ] {
            ensure!(
                seconds.is_none_or(|n| (1..=3600).contains(&n)),
                "extensionLimits.{name} must be between 1 and 3600"
            );
        }
        // The packages of the TypeScript host do not load with less.
        ensure!(
            self.worker_memory_mb
                .is_none_or(|n| (128..=65_536).contains(&n)),
            "extensionLimits.workerMemoryMb must be between 128 and 65536"
        );
        ensure!(
            self.max_message_bytes
                .is_none_or(|n| (1 << 20..=256 << 20).contains(&n)),
            "extensionLimits.maxMessageBytes must be between 1048576 and 268435456"
        );
        ensure!(
            self.idle_seconds.is_none_or(|n| n <= 86_400),
            "extensionLimits.idleSeconds must be between 0 and 86400"
        );
        Ok(())
    }
}

/// How long a process without work stays.
const IDLE: u64 = 300;
impl ExtensionLimits {
    /// None keeps each process.
    pub(crate) fn idle(&self) -> Option<Duration> {
        let seconds = self.idle_seconds.unwrap_or(IDLE);
        (seconds > 0).then(|| Duration::from_secs(seconds))
    }
}

const ANALYTICS_OFF: &str = "analytics is off on this server. Remove `\"analytics\": false` from its settings, or set PH_ANALYTICS_ENABLED=true, and restart it";
/// Answers in place of the analytics that the operator turned off.
pub(crate) struct NoAnalytics;
#[ph_api::async_trait]
impl ph_api::PackageService for NoAnalytics {
    async fn call(
        &self,
        _: &ph_api::RequestContext,
        _: &str,
        _: ph_api::Value,
        _: bool,
    ) -> Result<ph_api::Value> {
        bail!(Fault::INTERNAL.because(ANALYTICS_OFF))
    }
}

#[cfg(feature = "native")]
mod processes;
#[cfg(feature = "native")]
use processes::Processes;

/// A server without a host for the code of packages.
struct Nobody;
#[ph_api::async_trait]
impl ph_extensions::PackageHost for Nobody {
    async fn start(
        &self,
        entry: &PackageEntry,
        _: &NodeOptions,
        _: Option<&ph_api::Host>,
    ) -> Result<Arc<dyn ph_extensions::Code>> {
        bail!(
            "this server cannot run the code of packages, such as {}",
            entry.export()
        )
    }
}

type Environment = BTreeMap<OsString, OsString>;

#[derive(Clone)]
pub(crate) struct Provision {
    base: NodeOptions,
    environment: BTreeMap<String, Environment>,
    network: BTreeMap<String, Hosts>,
    analytics: bool,
    databases: BTreeMap<String, String>,
    /// For all packages that `databases` does not name.
    shared_database: Option<String>,
    /// Whether the deployment of a hosted server has the binding with this name.
    bindings: Option<Databases>,
    processor_time: Duration,
    variables: Variables,
    code: Code,
    /// Who does the work of the packages.
    pub background: Background,
    /// The packages whose plugins the pipeline of the host cares for.
    pub plugins: BTreeSet<String>,
    /// Only on a host without processes, and with the workflow runtime.
    pub pieces: Option<Pieces>,
    /// What the processes of this computer share.
    #[cfg(feature = "native")]
    processes: Option<Processes>,
}
/// The name of a package in a database. Two names can have the same letters, so
/// the hash decides.
fn database_name(package: &str) -> String {
    let letters = package.replace(|c: char| !c.is_ascii_alphanumeric(), "_");
    let mut letters = letters.trim_matches('_').to_ascii_lowercase();
    letters.truncate(28);
    let hash = hex::encode(Sha256::digest(package));
    format!("{letters}_{}", &hash[..8])
}
/// A bundled package has this file if its own code uses `relationalDb`.
pub(crate) const TABLES_LIBRARY: &str = "library/kysely.js";
pub(crate) fn is_postgres(url: &str) -> bool {
    url.starts_with("postgres://") || url.starts_with("postgresql://")
}
impl Provision {
    /// Read the listed variables. A missing one stops the start, because the
    /// package would otherwise fail later or take the wrong branch.
    pub fn new(config: &Config, mut base: NodeOptions, place: &Place) -> Result<Self> {
        if let Some(node) = &config.node.node_binary {
            base.node = node.as_os_str().to_owned();
        }
        let limits = &config.extension_limits;
        if let Some(seconds) = limits.call_seconds {
            base.timeout = Duration::from_secs(seconds);
        }
        let processor_time = match limits.processor_seconds {
            Some(seconds) => Duration::from_secs(seconds),
            None => PROCESSOR_TIME.min(base.timeout),
        };
        if let Some(megabytes) = limits.worker_memory_mb {
            base.heap_mb = megabytes;
        }
        if let Some(bytes) = limits.max_message_bytes {
            base.max_frame_bytes = bytes;
        }
        base.idle = limits.idle();
        let mut environment = BTreeMap::new();
        for (package, names) in &config.extension_environment {
            let mut variables = Environment::new();
            for name in names {
                let value = place.variables.text(name).with_context(|| {
                    format!("extensionEnvironment gives {name} to {package}, but {name} is not set")
                })?;
                variables.insert(name.into(), value.into());
            }
            environment.insert(package.clone(), variables);
        }
        Ok(Self {
            base,
            environment,
            network: network(config)?,
            analytics: config.analytics != Some(false),
            databases: config.extension_databases.clone(),
            shared_database: config.extension_database.clone(),
            bindings: place.databases.clone(),
            processor_time,
            variables: place.variables.clone(),
            code: place.code.clone(),
            background: place.background.clone(),
            plugins: BTreeSet::new(),
            pieces: None,
            #[cfg(feature = "native")]
            processes: match place.code {
                Code::Processes => Some(Processes::new(config, &place.variables)?),
                _ => None,
            },
        })
    }
    /// Name a package that uses the analytics store while it is off. Its code
    /// starts anyway, because the store may be only a part of its work.
    pub fn check_analytics(&self, package: &VerifiedPackage) {
        if !self.analytics && package.mentions("analyticsStore") {
            let package = &package.name;
            tracing::warn!("{package} uses analyticsStore, but {ANALYTICS_OFF}");
        }
    }
    /// One export of a package, with everything that its process gets.
    pub fn entry(
        &self,
        package: &Arc<VerifiedPackage>,
        index: usize,
    ) -> Result<(PackageEntry, NodeOptions)> {
        let mut entry = PackageEntry::approved(package.clone(), index)?;
        if let Some(hosts) = self.network.get(&package.name) {
            entry = entry.network(hosts.clone());
        }
        let options = self.options(&package.name, entry.kind())?;
        let entry = match &self.code {
            Code::Host(host) => {
                let tables = self.tables(&package.name).map_err(|error| error + ".");
                // As in a process, a job has only a database of its own.
                let shared = tables.as_ref().is_ok_and(|tables| !tables.own);
                match shared && entry.kind() == "job" {
                    true => entry,
                    false => entry.tables(tables),
                }
                .on(host.clone())
            }
            Code::Nobody => entry.on(Arc::new(Nobody)),
            #[cfg(feature = "native")]
            Code::Processes => match &self.processes {
                Some(processes) => processes.entry(entry, package, &options, &self.base),
                None => entry,
            },
        };
        Ok((entry, options))
    }
    /// Where a hosted server has the tables of a package, or what is missing.
    fn tables(&self, package: &str) -> Result<Tables, String> {
        let own = self.databases.get(package);
        let Some(binding) = own.or(self.shared_database.as_ref()) else {
            return Err(format!(
                "This server has no database for the tables of {package}. Name a binding with a PostgreSQL database in extensionDatabase, or in extensionDatabases for this package, as docs/worker.md describes"
            ));
        };
        let known = self.bindings.as_ref().map(|look| look(binding));
        if let Some(Err(problem)) = known {
            return Err(problem);
        }
        Ok(Tables {
            binding: binding.clone(),
            setting: match own {
                Some(_) => "extensionDatabases",
                None => "extensionDatabase",
            },
            own: own.is_some(),
            schema: format!("package_{}", database_name(package)),
        })
    }
    /// Refuse a package whose code would fail without tables, before its
    /// installation changes anything.
    pub fn check_tables(&self, package: &VerifiedPackage) -> Result<()> {
        let mut parts = package.extensions.iter();
        let uses = |kind: &str| matches!(kind, "subgraph" | "processor");
        if !self.hosted()
            || !parts.any(|part| uses(&part.kind))
            || package.bytes(TABLES_LIBRARY).is_err()
        {
            return Ok(());
        }
        let refuse =
            |error| Fault::BAD_USER_INPUT.because(format!("PackageNeedsDatabaseError: {error}"));
        self.tables(&package.name).map_err(refuse)?;
        Ok(())
    }
    /// Whether somebody can run the code of packages.
    pub fn runs_code(&self) -> bool {
        !matches!(self.code, Code::Nobody)
    }
    /// Whether the code runs in another place than a process of this computer.
    pub fn hosted(&self) -> bool {
        matches!(self.code, Code::Host(_))
    }
    /// The database takes its modules from this build again, because a newer
    /// one did not start.
    pub fn keep(&self, #[allow(unused_variables)] package: &Arc<VerifiedPackage>) {
        #[cfg(feature = "native")]
        if let Some(processes) = &self.processes {
            processes.keep(package);
        }
    }
    /// The databases of all packages that run. Whoever holds them can still
    /// close them after the packages have stopped.
    #[cfg(feature = "native")]
    pub fn databases(&self) -> Vec<Arc<ph_extensions::Database>> {
        let processes = self.processes.as_ref();
        processes.map(Processes::databases).unwrap_or_default()
    }
    fn options(&self, package: &str, kind: &str) -> Result<NodeOptions> {
        let mut options = self.base.clone();
        if kind == "processor" {
            options.timeout = self.processor_time;
        }
        if let Some(variables) = self.environment.get(package) {
            options.environment.extend(variables.clone());
        }
        // The code on another host never gets the address.
        let own = self.databases.get(package).filter(|_| !self.hosted());
        if let Some(variable) = own {
            let dsn = self
                .variables
                .string(variable)
                .with_context(|| format!("missing database environment for {package}"))?;
            ensure!(
                is_postgres(&dsn),
                "invalid package database URI for {package}"
            );
            options.environment.insert(DATABASE_URL.into(), dsn.into());
        }
        Ok(options)
    }
    /// Report the settings of packages that this server does not have. The
    /// name may have a typing error, and the package then misses a value.
    pub fn check_names(&self, known: impl Fn(&str) -> bool) {
        let environment = self.environment.keys().map(|name| ("Environment", name));
        let network = self.network.keys().map(|name| ("Network", name));
        for (setting, package) in environment.chain(network) {
            if !known(package) {
                tracing::warn!(
                    "extension{setting} names {package}, but this server has no such package"
                );
            }
        }
    }
}

/// The lists of `extensionNetwork`.
fn network(config: &Config) -> Result<BTreeMap<String, Hosts>> {
    let lists = config.extension_network.iter().map(|(package, names)| {
        ensure!(
            !package.is_empty(),
            "extensionNetwork needs the name of a package"
        );
        let hosts = Hosts::new(names);
        let hosts = hosts.with_context(|| format!("extensionNetwork of {package}"))?;
        Ok((package.clone(), hosts))
    });
    lists.collect()
}

pub(crate) fn validate(config: &Config) -> Result<()> {
    config.extension_limits.validate()?;
    network(config)?;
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
