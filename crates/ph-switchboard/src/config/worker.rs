//! The settings of a server in a Worker. They have the names of a settings
//! file, but the platform has no folder, no process and no listener.
//!
//! The same table marks the settings in `docs/settings.md`.
use super::{AccessMode, Config, PRIVACY_SECRET, with_scheme};
use anyhow::{Context, Result, bail};
use ph_identity::AuthorizationPolicy;
use ph_secrets::MASTER_ENV;
use serde::Deserialize;
use serde_json::Value;

/// The largest request body and WebSocket message, if the settings have no
/// other. An object has 128 MB, and a request needs several times the size of
/// its body. So the usual 50 MiB would let one request end the object.
const BODY: usize = 4 * 1024 * 1024;
/// The most actions of one edit. Each one needs about 25 KB of memory.
const ACTIONS: usize = 2048;

/// Why a setting does not work in a Worker.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Mark {
    /// The start goes on without it, with a warning.
    NoMeaning(&'static str),
    /// The server would break a promise without it, so it does not start.
    OtherForm(&'static str),
}
use Mark::*;

const OBJECT: &str = "the documents are in the database of the object";
const ONE_THREAD: &str = "an object has one thread";
const NO_NODE: &str =
    "it needs a process of Node, which a Worker has only with `extensions.companion`";
const MEMORY: &str = "the platform gives 128 MB to each part of a package. This counts only for a companion, see `extensions.companion`";
/// These have a meaning in a companion.
const PROCESSES: [&str; 3] = [
    "hostPlugins",
    "extensionLimits.workerMemoryMb",
    "workflowLimits.workerMemoryMb",
];
const NO_FILES: &str = "a Worker has no files. Upload the package to the server instead";
const BUCKET: &str = "the files are in the R2 bucket with the binding PH_ATTACHMENTS";

/// Every setting that does not work, with the names of `docs/settings.md`. A
/// mark counts for everything below its setting.
const MARKS: &[(&str, Mark)] = &[
    ("node.dataDir", NoMeaning(OBJECT)),
    ("node.postgresEnv", OtherForm(OBJECT)),
    ("node.allowTypescriptDatabase", NoMeaning(OBJECT)),
    ("node.postgresConnections", NoMeaning(OBJECT)),
    ("node.postgresAcquireTimeoutMs", NoMeaning(OBJECT)),
    (
        "node.hypercore",
        OtherForm(
            "the documents are in the database of the object. Only a native server can keep a Hypercore",
        ),
    ),
    (
        "node.memory",
        OtherForm(
            "the object always stores its documents. For a server that you can throw away, set another PH_SWITCHBOARD_NAME",
        ),
    ),
    ("node.packages", OtherForm(NO_FILES)),
    ("node.catalog", OtherForm(NO_FILES)),
    (
        "node.identityStore",
        NoMeaning("the identity is always in the database of the object"),
    ),
    ("node.leaseMs", NoMeaning("only the object can write")),
    ("node.instances", NoMeaning("one object does all the work")),
    ("node.role", NoMeaning("one object does all the work")),
    (
        "node.rebuild",
        OtherForm("the object starts again after each sleep, and would do this each time"),
    ),
    (
        "node.issuedCredentials",
        OtherForm(
            "a Worker has no files. It takes its own credential from the secret PH_ACCOUNT_CREDENTIAL",
        ),
    ),
    ("node.workers", NoMeaning(ONE_THREAD)),
    ("node.projectionWorker", NoMeaning(ONE_THREAD)),
    ("server.host", NoMeaning("the platform has the address")),
    ("server.port", NoMeaning("the platform has the address")),
    (
        "server.trustForwardedHeaders",
        NoMeaning("the Worker in front always writes these headers itself"),
    ),
    (
        "server.clientAddressHeader",
        NoMeaning("the Worker in front always writes the address itself"),
    ),
    (
        "server.metricsAddress",
        OtherForm("a Worker has no other address. Use /metrics with server.metricsTokenEnv"),
    ),
    (
        "server.drainSeconds",
        NoMeaning("the platform ends the object without a word"),
    ),
    ("server.leaseWaitMs", NoMeaning("only the object can write")),
    (
        "server.runDueTokenEnv",
        NoMeaning("the alarm of the object starts the background work"),
    ),
    (
        "server.limits.headerSeconds",
        NoMeaning("the platform has the connections"),
    ),
    (
        "server.limits.connectionSeconds",
        NoMeaning("the platform has the connections"),
    ),
    (
        "server.limits.maxParsedBytes",
        NoMeaning("the room of a Worker belongs to its memory"),
    ),
    (
        "server.limits.platform",
        NoMeaning("a Worker has the limits of its own platform"),
    ),
    (
        "authorization.ownerClaim",
        OtherForm(
            "the first stranger who signs in would own the server. Name the administrators in authorization.admins",
        ),
    ),
    (
        "authorization.offlineCredentials",
        OtherForm("it needs a server that only this computer reaches"),
    ),
    ("attachments.bucket", OtherForm(BUCKET)),
    ("attachments.s3", OtherForm(BUCKET)),
    ("attachments.directory", OtherForm(BUCKET)),
    (
        "attachments.uploadMemoryMb",
        NoMeaning("a Worker keeps at most one part of a file in memory for each upload"),
    ),
    (
        "ai.allowWithoutAuth",
        OtherForm("it needs a server that only this computer reaches"),
    ),
    (
        "ai.demoKeyFile",
        OtherForm(
            "a Worker has no files. Give it the key as a secret, and set `ai.demoKeyEnv` to the name of this secret",
        ),
    ),
    ("hostPlugins", OtherForm(NO_NODE)),
    ("extensionLimits.workerMemoryMb", NoMeaning(MEMORY)),
    (
        "extensionLimits.idleSeconds",
        NoMeaning("the platform ends an idle part of a package"),
    ),
    ("workflowLimits.workerMemoryMb", NoMeaning(MEMORY)),
    (
        "workflowLimits.allowAddresses",
        NoMeaning("a Worker refuses each private address"),
    ),
];

fn exact(name: &str) -> Option<Mark> {
    let found = MARKS.iter().find(|(marked, _)| *marked == name);
    found.map(|(_, mark)| *mark)
}
/// The mark of this setting, or of the nearest one around it.
#[cfg(test)]
pub(super) fn mark(name: &str) -> Option<Mark> {
    let ends = name.match_indices(['.', '[']).map(|(at, _)| at);
    let mut ends: Vec<_> = ends.chain([name.len()]).collect();
    ends.reverse();
    ends.into_iter().find_map(|end| exact(&name[..end]))
}
#[cfg(test)]
pub(super) fn marked() -> impl Iterator<Item = &'static str> {
    MARKS.iter().map(|(name, _)| *name)
}

/// What the settings have that does not work.
#[derive(Default)]
struct Found {
    /// A companion runs some of the packages.
    companion: bool,
    warnings: Vec<String>,
    refused: Vec<String>,
}
impl Found {
    /// Take out what has no effect, and tell whether `value` stays. `usual` is
    /// the default. A setting that has it, or that turns something off, asks
    /// for nothing.
    fn look(&mut self, name: &str, value: &mut Value, usual: Option<&Value>) -> bool {
        let off = match value {
            Value::Null | Value::Bool(false) => true,
            Value::Array(list) => list.is_empty(),
            // Without a default, an empty object turns the part on.
            Value::Object(fields) => fields.is_empty() && usual.is_some_and(Value::is_object),
            _ => false,
        };
        if off || Some(&*value) == usual {
            return true;
        }
        let mark = exact(name).filter(|_| !(self.companion && PROCESSES.contains(&name)));
        match (mark, value) {
            (Some(NoMeaning(why)), _) => {
                let warning = format!("{name} has no effect in a Worker: {why}");
                self.warnings.push(warning);
                return false;
            }
            (Some(OtherForm(why)), _) => self.refused.push(format!("{name}: {why}")),
            (_, Value::Object(fields)) => {
                fields.retain(|field, value| {
                    let name = match name {
                        "" => field.clone(),
                        _ => format!("{name}.{field}"),
                    };
                    self.look(&name, value, usual.and_then(|usual| usual.get(field)))
                });
            }
            (_, Value::Array(list)) => {
                for value in list {
                    self.look(&format!("{name}[]"), value, None);
                }
            }
            _ => {}
        }
        true
    }
}

/// The names of text bindings that win over the settings, as the variables of a
/// native server do. A template can ask for them one by one.
const ADDRESS: &str = "PH_SWITCHBOARD_PUBLIC_URL";
const ADMINS: &str = "ADMINS";

/// What a deployment has to give to the server before it can start. It names
/// bindings and never repeats a value, so everybody may read it.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Missing(pub Vec<&'static str>);
impl std::fmt::Display for Missing {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let lines = self.0.iter().map(|name| match *name {
            ADDRESS => "server.publicUrl is not set. A Worker needs the address that its clients use, such as https://docs.example.org, and refuses requests with another Host".to_owned(),
            ADMINS => "ADMINS has no account. Name the first administrator there, or in authorization.admins of PH_CONFIG".to_owned(),
            secret => format!("the secret {secret} is not set, or it is not a P-256 key pair in the JWK form"),
        });
        f.write_str(&lines.collect::<Vec<_>>().join("\n"))
    }
}
impl std::error::Error for Missing {}

/// The settings of a server in a Worker, and what has no effect there.
pub struct WorkerSettings {
    pub config: Config,
    /// One sentence for each setting that the server ignores.
    pub warnings: Vec<String>,
}
impl Config {
    /// Read the JSON of a settings file for a server in a Worker. It counts as
    /// one with a public address, and needs `server.publicUrl`. `read` gives the
    /// text of a binding. If something is absent, the error is [`Missing`].
    pub fn for_worker(text: &str, read: impl Fn(&str) -> Option<String>) -> Result<WorkerSettings> {
        // This also finds names and values that no server knows.
        let _: Config = serde_json::from_str(text)?;
        let mut given: Value = serde_json::from_str(text)?;
        let mut found = Found {
            companion: match &given["extensions"]["companion"] {
                Value::Bool(on) => *on,
                other => other.is_string(),
            },
            ..Default::default()
        };
        found.look(
            "",
            &mut given,
            Some(&serde_json::to_value(Config::default())?),
        );
        if !found.refused.is_empty() {
            let list = found.refused.join("\n- ");
            bail!("a Worker cannot use these settings:\n- {list}");
        }
        let mut config = Config::deserialize(&given)?;
        let has = |pointer: &str| given.pointer(pointer).is_some_and(|v| !v.is_null());
        if !has("/authorization/policy") {
            config.authorization.policy = AuthorizationPolicy::DocumentPermissions;
        }
        let limits = &mut config.server.limits;
        if !has("/server/limits/maxBodyBytes") {
            // A push goes through the storage, so it keeps its usual limit.
            limits.max_push_bytes = Some(limits.max_body_bytes);
            limits.max_body_bytes = BODY;
        }
        if !has("/server/limits/maxMessageBytes") {
            limits.max_message_bytes = BODY;
        }
        let limits = &mut config.node.limits;
        limits.max_actions.get_or_insert(ACTIONS);
        limits.max_job_bytes.get_or_insert(BODY);
        limits.max_state_bytes.get_or_insert(BODY);
        let server = &mut config.server;
        // The Worker in front overwrites these headers.
        server.trust_forwarded_headers = true;
        let mut missing = vec![];
        let binding = |name: &str| read(name).map(|text| text.trim().to_owned());
        if let Some(address) = binding(ADDRESS).filter(|text| !text.is_empty()) {
            server.public_url = Some(address);
        }
        let address = server.public_url.as_deref().unwrap_or_default();
        if address.is_empty() {
            missing.push(ADDRESS);
        }
        let access = &mut config.authorization;
        if let Some(list) = binding(ADMINS) {
            let accounts = super::environment::items(&list);
            if !accounts.is_empty() {
                access.admins = accounts.iter().map(|a| a.to_ascii_lowercase()).collect();
            } else if access.admins.is_empty() && access.policy != AuthorizationPolicy::Open {
                // The deployment asked for an account and got no answer.
                missing.push(ADMINS);
            }
        }
        if !missing.is_empty() {
            return Err(Missing(missing).into());
        }
        let address = with_scheme(address);
        super::check_origin("server.publicUrl", &address)?;
        if server.allowed_hosts.is_empty() {
            // Without a name in the list, a server with sign-in accepts all.
            let url = url::Url::parse(&address)?;
            let host = url.host_str().context("server.publicUrl has no host")?;
            server.allowed_hosts.push(host.to_owned());
        }
        server.public_url = Some(address);
        // The address for error reports has a key, so it can be a secret.
        config.telemetry_environment(&|name| binding(name).filter(|text| !text.is_empty()))?;
        Ok(WorkerSettings {
            config,
            warnings: found.warnings,
        })
    }
    /// The bindings with the databases for the tables of packages. Each is a
    /// Hyperdrive configuration, or a secret with the URL.
    pub fn database_bindings(&self) -> std::collections::BTreeSet<&str> {
        let named = self.extension_databases.values();
        let all = named.chain(&self.extension_database);
        all.map(String::as_str).collect()
    }
    /// The variables that must have a value. Without one, the server does not
    /// start, or an OAuth app has no client. The signing key is not one of the
    /// settings.
    pub fn needed_variables(&self) -> Vec<&str> {
        let access = &self.authorization.access;
        let gate = (access.mode == AccessMode::Licensed).then_some(&access.gate_token_env);
        let packages = self.extension_environment.values().flatten();
        let gateway = self.ai.as_ref().filter(|_| self.has_gateway());
        let demo = gateway.and_then(|options| options.demo_key_env.as_ref());
        let named = self.server.metrics_token_env.iter().chain(gate).chain(demo);
        let named = named.chain(packages).map(String::as_str);
        // Here the settings of a client name a secret and not a file.
        let apps = self.workflow_oauth.iter().flat_map(|oauth| &oauth.apps);
        let clients = apps.flat_map(|app| app.clients.desktop.iter().chain(&app.clients.web));
        named
            .chain(clients.filter_map(|name| name.to_str()))
            .chain(self.needs_vault().then_some(MASTER_ENV))
            .chain(self.privacy.is_some().then_some(PRIVACY_SECRET))
            .collect()
    }
    /// Whether a server with these settings opens the store of credentials.
    fn needs_vault(&self) -> bool {
        let access = &self.authorization;
        let open = access.policy == AuthorizationPolicy::Open;
        let managed = !open && !access.admins.is_empty();
        !self.workflows.is_empty() || (self.wants_workflows() && managed) || self.has_gateway()
    }
    fn has_gateway(&self) -> bool {
        let open = self.authorization.policy == AuthorizationPolicy::Open;
        let gateway = self.ai.as_ref();
        gateway.is_some_and(|options| !open || options.allow_without_auth)
    }
    /// Whether the settings let nobody become an administrator, not even of a
    /// document. Then only a permission that is in the store already can help.
    ///
    /// Everybody who signs in at a Renown service can create a document under
    /// `DOCUMENT_PERMISSIONS`, and is then its administrator.
    pub fn lacks_administrator(&self) -> bool {
        let access = &self.authorization;
        let signs_in = self.node.renown.is_some() || self.node.renown_directory.is_some();
        access.admins.is_empty()
            && match access.policy {
                AuthorizationPolicy::Open => false,
                AuthorizationPolicy::DocumentPermissions => !signs_in,
                AuthorizationPolicy::AdminOnly => true,
            }
    }
}
