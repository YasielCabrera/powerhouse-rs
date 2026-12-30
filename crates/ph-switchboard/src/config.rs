//! Settings of a server. [`Config::resolve`] combines the layers, and each
//! one wins over the layers before it:
//!
//! 1. the defaults in this file,
//! 2. `powerhouse.config.json` in the working directory,
//! 3. the `--config` file,
//! 4. `.env` in the working directory,
//! 5. the variables of the shell,
//! 6. the command-line options.
//!
//! TypeScript uses the same order for the layers that it has. Conflicting
//! access policies are refused instead of combined.
use crate::place::Variables;
use anyhow::{Context, Result, ensure};
mod approvals;
mod environment;
mod instances;
mod platform;
mod project;
mod worker;
pub use approvals::{Approvals, FOLDER as PACKAGES_FOLDER, project_catalog};
pub(crate) use project::FILE as PROJECT_FILE;
pub use worker::{Missing, WorkerSettings};
#[cfg(test)]
mod reference;
#[cfg(test)]
mod tests;
#[cfg(feature = "native")]
use clap::Parser;
use ph_identity::{Authorization, AuthorizationPolicy, TokenRules};
use ph_runtime::{Config as NodeConfig, Peer};
use serde::{Deserialize, Deserializer, Serialize, de::Error as _};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    net::{IpAddr, Ipv4Addr, SocketAddr},
    path::{Path, PathBuf},
    time::Duration,
};

/// The variable with the key for the names in the records of an erasure.
pub(crate) const PRIVACY_SECRET: &str = "PH_PRIVACY_DEPLOYMENT_SECRET";

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct Config {
    /// The store, the identity and the models. `ph-rs --config` and the desktop
    /// app read this object alone.
    #[serde(deserialize_with = "server_node")]
    pub node: NodeConfig,
    /// The HTTP server.
    pub server: ServerConfig,
    /// Who can use the server.
    pub authorization: Access,
    /// The files of documents.
    pub attachments: Attachments,
    /// The graph that erases documents. It is off without this object, and
    /// needs an administrator.
    pub privacy: Option<ph_privacy::Options>,
    /// The tools for MCP clients at `/mcp`, which a server has unless this is
    /// `false`. `true` takes the defaults of an absent setting.
    #[serde(with = "tools")]
    pub mcp: Option<ph_mcp::Options>,
    /// The analytics graph and the `analyticsStore` of packages, which a
    /// server has unless this is false. `true` also adds a `Count` row for
    /// each document, which TypeScript does not have.
    pub analytics: Option<bool>,
    /// The gateway to a language model. It is off without this object.
    pub ai: Option<ph_ai::Options>,
    /// Send metrics and traces to an OpenTelemetry collector. It is off without
    /// this object.
    pub telemetry: Option<ph_telemetry::Options>,
    /// Report failures to a service that understands the Sentry protocol.
    pub error_reports: Option<ph_telemetry::ErrorReports>,
    /// The lifecycle plugins to run, in this order. Without a list, all
    /// plugins of the packages run.
    pub host_plugins: Option<Vec<ph_host::plugins::Selection>>,
    /// The variable with the PostgreSQL URL for the tables of a package, by
    /// package name. The code of the package can read this URL, but not in a
    /// Worker.
    pub extension_databases: std::collections::BTreeMap<String, String>,
    /// The variable with the PostgreSQL URL for the tables of all packages
    /// that `extension_databases` does not name.
    pub extension_database: Option<String>,
    /// The variables of this server that the code of a package can read, by
    /// package name. This holds names, never values.
    pub extension_environment: std::collections::BTreeMap<String, Vec<String>>,
    /// The hosts that the code of a package may reach, by package name, such as
    /// `api.example.com` or `*.example.com`. An empty list permits none. A
    /// package without a list reaches each host that the server can, and in a
    /// Worker each public one. A native server refuses the usual requests of
    /// Node, but the code can go around this. An isolate of a Worker cannot.
    pub extension_network: std::collections::BTreeMap<String, Vec<String>>,
    /// Stop the start when a package subgraph fails. Without it the server
    /// leaves such a subgraph out.
    pub strict_extensions: bool,
    /// Where the code of packages runs in a Worker.
    pub extensions: crate::Extensions,
    /// Limits of each process of package code.
    pub extension_limits: crate::ExtensionLimits,
    /// Workflow definitions that this server runs.
    pub workflows: Vec<ph_workflow::Workflow>,
    /// Run workflows, also before there is a definition. `false` refuses the
    /// workflows of the settings. Workflows need an administrator.
    pub workflow_runtime: Option<bool>,
    /// Also run the published version of each `powerhouse/workflow` document.
    /// Otherwise a server only stores and syncs these documents.
    /// `workflowRuntime: false` wins.
    pub workflow_documents: bool,
    /// OAuth applications and connections for workflow pieces.
    pub workflow_oauth: Option<ph_workflow::oauth::Settings>,
    /// The other workflows that may use a secret, by the reference of the
    /// secret. The workflow that the secret was created for always may.
    pub workflow_secrets: std::collections::BTreeMap<String, Vec<String>>,
    /// What each workflow can use, by workflow ID.
    pub workflow_access: std::collections::BTreeMap<String, ph_workflow::pieces::Grant>,
    /// Limits of workflow runs.
    pub workflow_limits: ph_workflow::Limits,
    /// Other servers to synchronize with.
    pub peers: Vec<Peer>,
    /// Where an administrator can load newly approved packages from.
    #[serde(skip)]
    pub approvals: Approvals,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            node: NodeConfig {
                app_name: "Switchboard".into(),
                examples: false,
                ..Default::default()
            },
            server: Default::default(),
            authorization: Default::default(),
            attachments: Default::default(),
            privacy: None,
            mcp: Some(Default::default()),
            analytics: None,
            ai: None,
            telemetry: None,
            error_reports: None,
            host_plugins: None,
            extension_databases: Default::default(),
            extension_database: None,
            extension_environment: Default::default(),
            extension_network: Default::default(),
            strict_extensions: false,
            extensions: Default::default(),
            extension_limits: Default::default(),
            workflows: vec![],
            workflow_runtime: None,
            workflow_documents: false,
            workflow_oauth: None,
            workflow_secrets: Default::default(),
            workflow_access: Default::default(),
            workflow_limits: Default::default(),
            peers: vec![],
            approvals: Default::default(),
        }
    }
}
/// MCP settings in a file: `false`, `true` or an object.
mod tools {
    use super::*;
    pub fn serialize<S: serde::Serializer>(
        mcp: &Option<ph_mcp::Options>,
        out: S,
    ) -> Result<S::Ok, S::Error> {
        match mcp {
            Some(options) => options.serialize(out),
            None => out.serialize_bool(false),
        }
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(
        input: D,
    ) -> Result<Option<ph_mcp::Options>, D::Error> {
        match Value::deserialize(input)? {
            // An earlier version wrote null for a server without MCP.
            Value::Bool(false) | Value::Null => Ok(None),
            Value::Bool(true) => Ok(Some(Default::default())),
            value => serde_json::from_value(value)
                .map(Some)
                .map_err(D::Error::custom),
        }
    }
}

/// The example models are for tutorials. A server offers them only on request,
/// so an absent key does not take the default of the local tools.
fn server_node<'de, D: Deserializer<'de>>(input: D) -> Result<NodeConfig, D::Error> {
    let mut node = serde_json::Map::deserialize(input)?;
    node.entry("examples").or_insert(false.into());
    serde_json::from_value(node.into()).map_err(D::Error::custom)
}

/// Accept a bare domain, as hosting platforms provide it.
fn with_scheme(origin: &str) -> String {
    let origin = origin.trim_end_matches('/');
    if origin.starts_with("http://") || origin.starts_with("https://") {
        origin.into()
    } else {
        format!("https://{origin}")
    }
}

fn check_origin(setting: &str, origin: &str) -> Result<()> {
    let url = url::Url::parse(origin)
        .with_context(|| format!("{setting} must be a domain or an HTTP origin"))?;
    ensure!(
        matches!(url.scheme(), "http" | "https")
            && url.host().is_some()
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none()
            && url.path() == "/",
        "{setting} must be an HTTP origin without a path. Set the path with BASE_PATH or server.prefix"
    );
    Ok(())
}

/// A `--config` file. It keeps the JSON next to the typed settings, because a
/// lower layer must know which settings this file decides.
pub struct ConfigFile {
    config: Config,
    json: Value,
}
impl ConfigFile {
    /// Read server settings. Relative paths resolve from the file.
    pub fn read(path: &Path) -> Result<Self> {
        let raw = std::fs::read(path).with_context(|| format!("read config {}", path.display()))?;
        let mut config: Config =
            serde_json::from_slice(&raw).context("invalid Switchboard configuration")?;
        config.approvals = Approvals::settings(&std::path::absolute(path)?, "/node");
        Self::at(path, config, serde_json::from_slice(&raw)?)
    }
    /// Read runtime settings, which are the `node` part of server settings.
    pub fn read_node(path: &Path) -> Result<Self> {
        let raw = std::fs::read(path).with_context(|| format!("read config {}", path.display()))?;
        let mut node = NodeConfig::from_file(&raw).context("invalid runtime configuration")?;
        let json: Value = serde_json::from_slice(&raw)?;
        node.examples &= json.get("examples").is_some();
        let config = Config {
            node,
            approvals: Approvals::settings(&std::path::absolute(path)?, ""),
            ..Default::default()
        };
        Self::at(path, config, serde_json::json!({ "node": json }))
    }
    fn at(path: &Path, mut config: Config, json: Value) -> Result<Self> {
        let base = dunce::canonicalize(path)?
            .parent()
            .context("missing config parent")?
            .to_owned();
        config.node.resolve_paths(&base);
        if let Some(site) = &mut config.server.connect
            && !site.bundle.as_os_str().is_empty()
        {
            site.bundle = base.join(&site.bundle);
        }
        if let Some(oauth) = &mut config.workflow_oauth {
            oauth.resolve_paths(&base);
        }
        if let Some(path) = config.ai.as_mut().and_then(|ai| ai.demo_key_file.as_mut()) {
            *path = base.join(&*path);
        }
        if let Some(path) = &mut config.attachments.directory {
            *path = base.join(&*path)
        }
        let server = &mut config.server;
        for address in [&mut server.public_url, &mut server.sync_url] {
            *address = address.as_deref().map(with_scheme);
        }
        Ok(Self { config, json })
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct ServerConfig {
    /// A public Connect site. GraphiQL remains available at /explorer.
    pub connect: Option<Connect>,
    /// The address to listen on.
    pub host: IpAddr,
    /// The port to listen on. 0 takes a free one.
    pub port: u16,
    /// Accept the policy `OPEN` on a network address. Everybody who reaches it
    /// can then read and write.
    pub allow_public_open: bool,
    /// The origin that clients use, such as `https://docs.example.org`.
    pub public_url: Option<String>,
    /// The address of another server with the same store, for sync, such as
    /// `https://sync.example.org`. Drive links send TypeScript clients there.
    /// A platform with a small limit for requests needs it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sync_url: Option<String>,
    /// Take the client address, host and protocol from the headers of a proxy.
    pub trust_forwarded_headers: bool,
    /// The header in which that proxy writes the address of the client, such as
    /// `Fly-Client-IP`. Without it, this is the last address in
    /// `X-Forwarded-For`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_address_header: Option<String>,
    /// Origins of the web pages that can use this server, or `*` for all.
    pub origins: Vec<String>,
    /// More host names that requests can use, or `*` for all.
    ///
    /// See [`Config::trust`].
    pub allowed_hosts: Vec<String>,
    /// Serve a GraphQL schema for each document model.
    pub model_graphs: bool,
    /// Serve drives as paged trees at `/graphql/reactor-drive-nodes`.
    pub drive_nodes: bool,
    /// Serve `/metrics`.
    pub metrics: bool,
    /// The variable with a token that can read `/metrics` and nothing else.
    /// The default is `PH_METRICS_TOKEN`, which can be missing.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metrics_token_env: Option<String>,
    /// The variable with the token of `/operator/run-due`, for a server with
    /// `node.role` `requests`. The default is `PH_RUN_DUE_TOKEN`. Without it,
    /// the server does not have this route. A server with another role never
    /// has it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run_due_token_env: Option<String>,
    /// Another listener that only serves `/metrics`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metrics_address: Option<SocketAddr>,
    /// Serve the read-only integrity and progress graph.
    pub inspection: bool,
    /// Also serve the inspection calls that change something. They need a
    /// listed administrator.
    pub inspection_admin: bool,
    /// Integrity checks that one caller may start in a minute. They come back
    /// one after the other, and the error `TOO_MANY_REQUESTS` has the time to
    /// wait in `retryAfterMs`. Operators have no limit.
    pub inspection_calls_per_minute: u32,
    /// How long a stop waits for requests in progress.
    pub drain_seconds: u64,
    /// The time for a response to start.
    pub request_seconds: u64,
    /// How long a start waits for another server that has the store. 0 does
    /// not wait. The default is 5 seconds more than `node.leaseMs`, so that
    /// one start after a crash succeeds.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lease_wait_ms: Option<u64>,
    /// What one client can ask for.
    pub limits: ph_api::Limits,
    /// The path below which all routes are, such as `/api`.
    pub prefix: String,
}
impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            connect: None,
            host: IpAddr::V4(Ipv4Addr::LOCALHOST),
            port: 4001,
            allow_public_open: false,
            public_url: None,
            sync_url: None,
            trust_forwarded_headers: false,
            client_address_header: None,
            origins: vec![],
            allowed_hosts: vec![],
            model_graphs: true,
            drive_nodes: false,
            metrics: true,
            metrics_token_env: None,
            run_due_token_env: None,
            metrics_address: None,
            inspection: true,
            inspection_admin: false,
            inspection_calls_per_minute: 6,
            drain_seconds: 30,
            request_seconds: 60,
            lease_wait_ms: None,
            limits: Default::default(),
            prefix: String::new(),
        }
    }
}
impl ServerConfig {
    /// Choose the site. The settings of the deployment stay.
    pub fn select_site(&mut self, bundle: PathBuf, sha256: Option<String>) {
        let connect = self.connect.get_or_insert_default();
        connect.bundle = bundle;
        connect.sha256 = sha256;
    }

    /// The site to serve. An environment that this server shares with a
    /// Connect container has settings for it and no site.
    pub fn site(&self) -> Option<Connect> {
        let site = self.connect.clone()?;
        if site.bundle.as_os_str().is_empty() {
            tracing::warn!(
                "this server has settings for a Connect site and no site. Set server.connect.bundle, PH_CONNECT_BUNDLE or --connect to serve one"
            );
            return None;
        }
        Some(site)
    }
    /// The time for a part of a request that has a better answer than the
    /// timeout of the whole request.
    pub(crate) fn answer_time(&self) -> Duration {
        let request = Duration::from_secs(self.request_seconds);
        (request * 9 / 10).max(request.saturating_sub(Duration::from_secs(1)))
    }
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct Connect {
    /// The ZIP of the site. The command line or the environment can name it
    /// for the other settings.
    pub bundle: PathBuf,
    /// The digest that the ZIP must have.
    pub sha256: Option<String>,
    /// Changes to the public `powerhouse.config.json` of the site for this
    /// deployment, in the shape of the whole file.
    #[serde(skip_serializing_if = "Value::is_null")]
    pub settings: Value,
    /// The Content-Security-Policy of the pages. An object adds sources to the
    /// default, a text replaces it and `false` turns it off.
    #[serde(skip_serializing_if = "Value::is_null")]
    pub content_security_policy: Value,
}
impl Connect {
    const SETTINGS: &str = "PH_CONNECT_CONFIG_JSON";
    const POLICY: &str = "PH_CONNECT_CONTENT_SECURITY_POLICY";
    /// Add the settings of the environment to the ones of the file. The policy
    /// of the environment replaces the one of the file.
    pub fn environment(&mut self, read: &dyn Fn(&str) -> Option<String>) -> Result<()> {
        if let Some(text) = read(Self::SETTINGS) {
            let settings: Value = serde_json::from_str(&text)
                .with_context(|| format!("{} is not valid JSON", Self::SETTINGS))?;
            ensure!(
                settings.is_object(),
                "{} must be a JSON object",
                Self::SETTINGS
            );
            ph_connect::merge(&mut self.settings, &settings);
        }
        if let Some(text) = read(Self::POLICY) {
            let text = text.trim();
            self.content_security_policy = match text {
                "false" => Value::Bool(false),
                _ if text.starts_with('{') => serde_json::from_str(text)
                    .with_context(|| format!("{} is not valid JSON", Self::POLICY))?,
                _ => text.into(),
            };
        }
        Ok(())
    }
    /// Names these settings, so that nobody serves the files of other ones.
    pub fn digest(&self) -> Result<String> {
        let mut all = serde_json::to_value(self)?;
        // Not every build of this library keeps the order of the keys.
        all.sort_all_objects();
        Ok(hex::encode(Sha256::digest(all.to_string())))
    }
    /// Read the site and apply the settings of this deployment.
    #[cfg(feature = "native")]
    pub fn open(&self) -> Result<ph_connect::Bundle> {
        let site = ph_connect::Bundle::open(&self.bundle, self.sha256.as_deref())?;
        let site = site
            .with_policy(&self.content_security_policy)
            .with_context(|| format!("server.connect.contentSecurityPolicy or {}", Self::POLICY))?;
        if self.settings.is_null() {
            return Ok(site);
        }
        site.with_settings(&self.settings)
            .with_context(|| format!("server.connect.settings or {}", Self::SETTINGS))
    }
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AccessMode {
    #[default]
    Open,
    Licensed,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct AccessControl {
    /// `licensed` asks a gate service about each caller.
    pub mode: AccessMode,
    /// The address of the gate service. `licensed` needs it.
    pub gate_url: Option<String>,
    /// The variable with the token for the gate service.
    pub gate_token_env: String,
    /// The ID of this application at the gate service.
    pub app_id: Option<String>,
    /// How long an earlier answer counts while the gate service does not
    /// answer.
    pub grace_ms: u64,
    /// The most answers to keep. The oldest one that nobody uses goes first.
    /// Must be above the number of accounts that the server checks at the
    /// same moment, because it refuses further ones.
    pub cache_entries: usize,
}
impl Default for AccessControl {
    fn default() -> Self {
        Self {
            mode: AccessMode::Open,
            gate_url: None,
            gate_token_env: "VETRA_GATE_TOKEN".into(),
            app_id: None,
            grace_ms: 86_400_000,
            cache_entries: 10_000,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct Access {
    /// Ask an external service who can use this server.
    pub access: AccessControl,
    /// Refuse every request without a valid token.
    pub require_authenticated_caller: bool,
    /// Exact paths that need no token then.
    pub require_authenticated_caller_exempt_paths: Vec<String>,
    /// The `did:key` of each server whose purge messages this one follows. A
    /// purge cannot be undone. The apps of people need no such list.
    pub purge_authorities: Vec<String>,
    /// `OPEN` checks nobody, `ADMIN_ONLY` accepts the administrators, and
    /// `DOCUMENT_PERMISSIONS` follows the grants of each document.
    pub policy: AuthorizationPolicy,
    /// The addresses of the administrators.
    pub admins: Vec<String>,
    /// Refuse callers without a grant on documents that have no permissions of
    /// their own.
    pub protected_by_default: bool,
    /// The name that every token must have as its audience. Without it, a
    /// token without an audience is accepted too, because Connect sends none.
    pub audience: Option<String>,
    /// The longest time that a token can still be valid.
    pub max_token_seconds: u32,
    /// The first verified account becomes the administrator of a server that
    /// has none. Only on a loopback address.
    pub owner_claim: bool,
    /// Keep credentials that Renown confirmed, and accept them until their own
    /// end while it does not answer. Only on a loopback address.
    pub offline_credentials: bool,
    /// Set by `--confirm-open` for one start. A settings file cannot hold it,
    /// because it would then also accept a later mistake.
    #[serde(skip)]
    pub confirm_open: bool,
}
impl Default for Access {
    fn default() -> Self {
        Self {
            policy: AuthorizationPolicy::Open,
            access: Default::default(),
            require_authenticated_caller: false,
            require_authenticated_caller_exempt_paths: vec![],
            purge_authorities: vec![],
            admins: vec![],
            protected_by_default: true,
            audience: None,
            max_token_seconds: TokenRules::DEFAULT_MAX_SECONDS,
            owner_claim: false,
            offline_credentials: false,
            confirm_open: false,
        }
    }
}
impl Access {
    /// With `owner_claim`, the owner of an earlier start is the administrator.
    pub(crate) async fn with_owner(&self, records: &ph_identity::Records) -> Result<Self> {
        let mut settings = self.clone();
        if self.owner_claim && self.admins.is_empty() {
            let owner = records.owner().await.with_context(|| {
                format!("could not read the owner in {}", records.owner_place())
            })?;
            if owner.is_none() {
                tracing::warn!(
                    "this server has no administrator. The first verified account becomes its administrator"
                );
            }
            settings.admins.extend(owner);
        }
        Ok(settings)
    }
    /// The permissions of a store without grants.
    pub fn permissions(&self) -> Authorization {
        Authorization::new(
            self.policy,
            self.admins.iter().cloned(),
            self.protected_by_default,
        )
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct Attachments {
    /// Store and serve files.
    pub enabled: bool,
    /// The S3 bucket for the files.
    pub bucket: Option<String>,
    /// Let clients upload to S3 directly.
    pub s3: Option<ph_attachments::S3Config>,
    /// The folder for the files. The default is `attachments` in
    /// `node.dataDir`.
    pub directory: Option<PathBuf>,
    /// The largest file.
    pub max_bytes: u64,
    /// The variable with the secret that signs download links, at least 32
    /// characters.
    pub signing_secret_env: String,
    /// The longest time that a download link works, and the time of a link for a
    /// client that asks for none. No link works longer than seven days.
    pub download_ttl_seconds: u32,
    /// How long an upload can take to start or, with S3, to finish.
    pub reservation_ttl_seconds: u32,
    /// Reservations that one account can have open. 0 turns the limit off.
    pub max_open_reservations: u32,
    /// Bytes that one account can store. 0 turns the limit off.
    pub max_account_bytes: u64,
    /// Bytes that all callers without an account can store together on an
    /// `OPEN` server. 0 turns the limit off.
    pub max_anonymous_bytes: u64,
    /// Bytes of all files together. 0 turns the limit off.
    pub max_total_bytes: u64,
    /// Megabytes of memory that all uploads through this server to a bucket
    /// share, at least 10. With more, more of them go on at the same time. Up to
    /// 40 more are for the last ones that go on when it is full.
    pub upload_memory_mb: u32,
    /// Remove a file after this many days without a document that uses it.
    /// 0 keeps every file.
    pub unused_days: u32,
}
impl Default for Attachments {
    fn default() -> Self {
        Self {
            enabled: true,
            bucket: None,
            s3: None,
            directory: None,
            max_bytes: 256 * 1024 * 1024,
            signing_secret_env: "PH_ATTACHMENT_URL_SIGNING_SECRET".into(),
            download_ttl_seconds: 300,
            reservation_ttl_seconds: 3600,
            max_open_reservations: 1000,
            max_account_bytes: 0,
            max_anonymous_bytes: ph_attachments::ANONYMOUS_BYTES,
            max_total_bytes: 0,
            upload_memory_mb: ph_attachments::UPLOAD_MEMORY_MB,
            unused_days: 0,
        }
    }
}
impl Config {
    /// How long a start waits for another process that has the store.
    pub fn lease_wait(&self) -> std::time::Duration {
        let default = self.node.lease_ms.saturating_add(5_000);
        std::time::Duration::from_millis(self.server.lease_wait_ms.unwrap_or(default))
    }
    /// Freeze deployment options for a desktop distribution. Resolve project
    /// drive names/icons on the build machine. Installed packages, data and
    /// listeners are assigned by the launcher on the destination machine.
    pub fn desktop_distribution(mut self) -> Result<Self> {
        ensure!(
            self.server.host.is_loopback()
                && self.server.prefix.is_empty()
                && self.server.connect.is_none()
                && self.server.public_url.is_none()
                && self.server.metrics_address.is_none()
                && !self.server.trust_forwarded_headers,
            "desktop services require a local listener without a proxy, prefix or site"
        );
        ensure!(
            self.node.packages.is_empty()
                && self.node.catalog.is_empty()
                && self.node.issued_credentials.is_empty()
                && self.node.hypercore.is_none()
                && self.node.node_binary.is_none()
                && self.attachments.directory.is_none()
                && self.ai.as_ref().is_none_or(|a| a.demo_key_file.is_none())
                && self
                    .workflow_oauth
                    .as_ref()
                    .is_none_or(|o| o
                        .apps
                        .iter()
                        .all(|a| a.clients.web.is_none() && a.clients.desktop.is_none())),
            "desktop distributions cannot reference external files. Include approved packages with --package"
        );
        self.node.drives = self.node.resolve_drives()?;
        self.node.project_root = None;
        self.node.data_dir = "switchboard".into();
        self.server.host = Ipv4Addr::LOCALHOST.into();
        self.server.port = 0;
        self.validate()?;
        Ok(self)
    }

    /// Read a settings file alone, without the other layers.
    pub fn load(path: &Path) -> Result<Self> {
        Ok(ConfigFile::read(path)?.config)
    }
    /// Combine every layer below the command-line options. `folder` is the
    /// project folder, and `environment` already holds its `.env` file: see
    /// [`crate::dotenv::load`].
    pub fn resolve(
        folder: &Path,
        file: Option<ConfigFile>,
        environment: impl Fn(&str) -> Option<String>,
    ) -> Result<Self> {
        let (mut config, json) = file.map_or_else(Default::default, |f| (f.config, f.json));
        let set = |pointer: &str| json.pointer(pointer).is_some_and(|v| !v.is_null());
        config.apply_layers(folder, &set, &environment)?;
        Ok(config)
    }
    /// Apply the project file and the environment to settings from another
    /// source, such as a host export. `set` tells which settings, named by a
    /// JSON pointer, that source decides against the project file.
    pub fn apply_layers(
        &mut self,
        folder: &Path,
        set: &dyn Fn(&str) -> bool,
        environment: &dyn Fn(&str) -> Option<String>,
    ) -> Result<()> {
        for notice in self.layers(folder, set, environment)? {
            tracing::warn!("{notice}");
        }
        Ok(())
    }
    fn layers(
        &mut self,
        folder: &Path,
        set: &dyn Fn(&str) -> bool,
        environment: &dyn Fn(&str) -> Option<String>,
    ) -> Result<Vec<String>> {
        self.approve_project(folder)?;
        let project = project::Project::read(folder)?;
        let read = |name: &str| {
            environment(name).or_else(|| project.as_ref()?.variable(name, set, environment))
        };
        let mut notices = self.environment(&read)?;
        if let Some(project) = &project {
            project.apply(self);
            notices.extend(project.unused(self, set));
            notices.extend(project.opened(self));
        }
        let typescript = ["AUTH_ENABLED", "DOCUMENT_PERMISSIONS_ENABLED"]
            .iter()
            .any(|name| read(name).as_deref() == Some("true"));
        if typescript
            && self.authorization.policy == AuthorizationPolicy::DocumentPermissions
            && !set("/authorization/protectedByDefault")
            && read("DEFAULT_PROTECTION").is_none()
        {
            notices.push(
                "DEFAULT_PROTECTION is not set, so this server refuses callers without a grant on documents that have no permissions of their own. The TypeScript server lets them read and write these documents. Set DEFAULT_PROTECTION to true or false.".into(),
            );
        }
        Ok(notices)
    }
    pub fn address(&self) -> SocketAddr {
        SocketAddr::new(self.server.host, self.server.port)
    }
    /// Which addresses, browsers and proxies this server trusts. A page that
    /// points its own name at a loopback address or at an OPEN server could
    /// act as its user, so those servers accept only names they know. Behind
    /// a sign-in on a network address such a page has the rights of a caller
    /// without a token, and the names of the network are unknown here.
    pub fn trust(&self) -> Result<ph_api::Trust> {
        let s = &self.server;
        let mut trust = ph_api::Trust::default()
            .forwarded_headers(s.trust_forwarded_headers)
            .rpc_path("/mcp");
        if let Some(name) = &s.client_address_header {
            ensure!(
                s.trust_forwarded_headers,
                "server.clientAddressHeader needs server.trustForwardedHeaders"
            );
            trust = trust
                .client_address_header(name)
                .context("invalid server.clientAddressHeader")?;
        }
        if let Some(origin) = &s.public_url {
            trust = trust
                .public_origin(origin)
                .context("invalid server.publicUrl")?;
        }
        for origin in &s.origins {
            trust = trust.allow_origin(origin).with_context(|| {
                format!("server.origins has {origin:?}. Use origins such as https://app.example.org, or * alone")
            })?;
        }
        let tools = self.mcp.iter().flat_map(|mcp| &mcp.allowed_hosts);
        let hosts = s.allowed_hosts.iter().map(|v| ("server.allowedHosts", v));
        for (setting, name) in hosts.chain(tools.map(|v| ("mcp.allowedHosts", v))) {
            // MCP alone must not open the other routes to every name.
            ensure!(
                setting.starts_with("server") || name != ph_api::ANY,
                "{setting} takes names. Leave it empty to follow server.allowedHosts"
            );
            trust = trust.allow_host(name).with_context(|| {
                format!("{setting} has {name:?}. Use names such as docs.example.org")
            })?;
        }
        let exposed =
            s.host.is_loopback() || self.authorization.policy == AuthorizationPolicy::Open;
        if !exposed && s.allowed_hosts.is_empty() {
            trust = trust.allow_host(ph_api::ANY)?;
        }
        Ok(trust)
    }
    /// The MCP settings in use. Without a choice, the tools can write only
    /// where other computers do not reach this server directly.
    pub fn tools(&self) -> Option<ph_mcp::Options> {
        let mut options = self.mcp.clone()?;
        options
            .allow_writes
            .get_or_insert(self.server.host.is_loopback());
        Some(options)
    }
    pub fn drain(&self) -> Duration {
        Duration::from_secs(self.server.drain_seconds)
    }
    /// Whether the settings ask for the workflow runtime without a workflow.
    pub(crate) fn wants_workflows(&self) -> bool {
        self.workflow_runtime.unwrap_or(self.workflow_documents)
    }
    /// Why workflows are refused, and each step until the first one runs.
    pub(crate) fn workflow_setup(&self) -> String {
        let folder = self.node.data_dir.display();
        let policy = match self.authorization.policy {
            AuthorizationPolicy::AdminOnly => "ADMIN_ONLY",
            _ => "DOCUMENT_PERMISSIONS",
        };
        let audience = self.authorization.audience.as_ref();
        let audience = audience.map_or(String::new(), |name| format!(" --audience \"{name}\""));
        let flow = self.workflows.first().map_or("ID", |flow| &flow.id);
        let prefix = &self.server.prefix;
        let memory = if self.node.memory {
            "\nA server with --memory does not know this identity. Start it without that option."
        } else {
            ""
        };
        format!(
            r#"workflows need an administrator and a policy other than OPEN. A server that checks nobody would let every local page and program start them.
1. Create an identity. The first command asks for a new password and prints account.address. The second one lets the server accept it:
   ph-rs --data-dir "{folder}" identity create
   ph-rs --data-dir "{folder}" identity grant
2. Make it the administrator in the settings file of the server:
   "authorization": {{"policy": "{policy}", "admins": ["<account.address>"]}}
   Or set the variables PH_SWITCHBOARD_AUTH_POLICY={policy} and ADMINS=<account.address>.
3. Start the server. Then get a token, which is valid for one hour:
   ph-rs --data-dir "{folder}" access-token --expiry 1h{audience}
4. Send Bearer and the token in the Authorization header of a POST request to {prefix}/graphql. This starts a workflow:
   mutation {{ workflowRuntime {{ fire(workflowId: "{flow}") {{ status error }} }} }}{memory}"#
        )
    }
    pub fn validate(&self) -> Result<()> {
        self.check(&Variables::environment(&self.node))
    }
    /// `variables` are those of the host.
    pub(crate) fn check(&self, variables: &Variables) -> Result<()> {
        if let Some(options) = &self.ai {
            options.validate()?;
            ensure!(
                !options.allow_without_auth || self.server.host.is_loopback(),
                "the unauthenticated AI gateway is limited to a loopback listener"
            );
        }
        if let Some(options) = &self.telemetry {
            options.validate()?;
        }
        if let Some(options) = &self.error_reports {
            options.validate()?;
        }
        let auth = &self.authorization;
        let licensed = auth.access.mode == AccessMode::Licensed;
        if licensed {
            ensure!(
                auth.access
                    .gate_url
                    .as_deref()
                    .is_some_and(|url| !url.is_empty())
                    && !auth.access.gate_token_env.is_empty()
                    && auth
                        .access
                        .gate_token_env
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'_'),
                "ACCESS=licensed requires a gate URL and a gate token environment variable"
            );
        }
        let exempt = &auth.require_authenticated_caller_exempt_paths;
        ensure!(
            exempt.is_empty() || licensed || auth.require_authenticated_caller,
            "authentication exemptions need an enabled caller requirement"
        );
        ensure!(
            exempt
                .iter()
                .all(|p| p.trim().starts_with('/') && !p.contains(['?', '#', '*'])),
            "use exact absolute paths for authentication exemptions"
        );
        let shared = self.extension_database.iter().map(|v| ("all packages", v));
        let named = self
            .extension_databases
            .iter()
            .map(|(k, v)| (k.as_str(), v));
        for (name, variable) in shared.chain(named) {
            ensure!(
                !name.is_empty()
                    && !variable.is_empty()
                    && variable
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'_'),
                "invalid extension database configuration"
            );
        }
        crate::provision::validate(self)?;
        if self.server.inspection_admin {
            ensure!(
                self.authorization.policy != AuthorizationPolicy::Open
                    && !self.authorization.admins.is_empty(),
                "inspection-admin requires an authenticated administrator"
            );
        }
        self.workflow_limits.validate()?;
        if let Some(oauth) = &self.workflow_oauth {
            oauth.validate()?;
        }
        for reference in self.workflow_secrets.keys() {
            ph_secrets::parse_ref(reference)
                .with_context(|| format!("workflowSecrets has \"{reference}\""))?;
        }
        if !self.workflows.is_empty() || self.workflow_oauth.is_some() {
            ensure!(
                self.workflow_runtime != Some(false),
                "workflows configured while workflow runtime is disabled"
            );
            ensure!(
                self.authorization.policy != AuthorizationPolicy::Open
                    && !self.authorization.admins.is_empty(),
                "{}",
                self.workflow_setup()
            );
            for flow in &self.workflows {
                flow.validate()?;
            }
        }
        if self.privacy.is_some() {
            ensure!(
                self.node.hypercore.is_none(),
                "Hypercore retains historical blocks and cannot support erasure"
            );
            ensure!(
                self.authorization.policy != AuthorizationPolicy::Open
                    && !self.authorization.admins.is_empty(),
                "privacy requires an authenticated administrator"
            );
        }
        self.node.validate()?;
        self.check_instances()?;
        self.check_platform()?;
        let s = &self.server;
        ensure!(
            (1..=3600).contains(&s.drain_seconds) && (1..=3600).contains(&s.request_seconds),
            "invalid deadline"
        );
        ensure!(
            s.inspection_calls_per_minute > 0,
            "inspectionCallsPerMinute must be at least 1"
        );
        s.limits.validate()?;
        ensure!(
            s.prefix.is_empty()
                || s.prefix.starts_with('/')
                    && s.prefix.split('/').skip(1).all(|part| !part.is_empty()
                        && part
                            .bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')),
            "invalid route prefix"
        );
        ensure!(
            s.host.is_loopback()
                || self.authorization.policy != AuthorizationPolicy::Open
                || s.allow_public_open,
            "an OPEN server on a network address lets everybody read and write. Turn on sign-in with AUTH_ENABLED=true, or accept this with PH_ALLOW_PUBLIC_OPEN=true or server.allowPublicOpen"
        );
        ensure!(
            s.metrics || s.metrics_address.is_none() && s.metrics_token_env.is_none(),
            "a metrics address or token needs server.metrics"
        );
        if self.authorization.policy == AuthorizationPolicy::AdminOnly {
            ensure!(
                !self.authorization.admins.is_empty() || self.authorization.owner_claim,
                "ADMIN_ONLY needs at least one administrator. Set ADMINS, authorization.admins or auth.admins in powerhouse.config.json"
            )
        }
        if self.authorization.owner_claim {
            // These settings are for a proxy, and it can let anybody in.
            let named = |mcp: &ph_mcp::Options| !mcp.allowed_hosts.is_empty();
            let proxied = s.public_url.is_some()
                || s.trust_forwarded_headers
                || !s.allowed_hosts.is_empty()
                || self.mcp.as_ref().is_some_and(named);
            ensure!(
                s.host.is_loopback() && !proxied,
                "authorization.ownerClaim needs a loopback address, without server.publicUrl, server.trustForwardedHeaders and allowedHosts. The first stranger who signs in would own any other server. Set the administrators instead"
            );
            ensure!(
                self.authorization.policy != AuthorizationPolicy::Open && !self.node.memory,
                "authorization.ownerClaim needs the policy ADMIN_ONLY or DOCUMENT_PERMISSIONS, and a data directory that keeps the owner"
            );
        }
        if self.authorization.offline_credentials {
            ensure!(
                s.host.is_loopback(),
                "authorization.offlineCredentials needs a loopback address, because a server cannot learn about a revoked credential while Renown is away"
            );
            ensure!(
                self.node.renown.is_some() && !self.node.memory,
                "authorization.offlineCredentials needs a remote Renown service (PH_RENOWN_URL or node.renown) and a data directory. A server that hosts its own credentials needs no network to check them"
            );
        }
        for id in &self.authorization.admins {
            ensure!(
                id.starts_with("0x")
                    && id.len() == 42
                    && id.as_bytes()[2..].iter().all(u8::is_ascii_hexdigit),
                "invalid administrator address"
            );
        }
        ensure!(
            self.authorization
                .audience
                .as_deref()
                .is_none_or(|s| !s.is_empty()),
            "empty audience"
        );
        ensure!(
            self.authorization.max_token_seconds >= 60,
            "authorization.maxTokenSeconds must be at least 60"
        );
        if let Some(base) = &s.public_url {
            check_origin("server.publicUrl", base)?;
        }
        self.trust()?;
        let a = &self.attachments;
        if let Some(settings) = &a.s3 {
            settings.validate(
                a.bucket
                    .as_deref()
                    .context("attachments.s3 requires a bucket")?,
            )?;
            ensure!(
                a.reservation_ttl_seconds <= 604800,
                "S3 upload target TTL exceeds 7 days"
            );
        }
        ensure!(
            a.directory.is_none() || a.bucket.is_none(),
            "select one attachment backend"
        );
        ensure!(
            a.max_bytes > 0 && a.download_ttl_seconds > 0 && a.reservation_ttl_seconds > 0,
            "invalid attachment limits"
        );
        ensure!(
            a.upload_memory_mb >= 10,
            "attachments.uploadMemoryMb must be at least 10"
        );
        ensure!(
            !a.signing_secret_env.is_empty()
                && a.signing_secret_env
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_'),
            "invalid secret variable"
        );
        if !s.host.is_loopback()
            && a.enabled
            && a.s3.is_none()
            && variables.raw(&a.signing_secret_env).is_some()
        {
            ensure!(
                s.public_url.is_some(),
                "signed external downloads require a public URL"
            );
        }
        let mut channels = std::collections::BTreeSet::new();
        for peer in &self.peers {
            ensure!(channels.insert(&peer.id), "duplicate peer id");
            peer.check_address()?;
        }
        Ok(())
    }
    /// Apply the environment alone. A program that owns its settings uses
    /// this. A server in a project folder uses [`Config::resolve`].
    pub fn apply_environment(&mut self, read: impl Fn(&str) -> Option<String>) -> Result<()> {
        for notice in self.environment_notices(read)? {
            tracing::warn!("{notice}");
        }
        Ok(())
    }
    /// The same, for a program that reports the notices itself. Each one names
    /// a variable that has no effect.
    pub fn environment_notices(
        &mut self,
        read: impl Fn(&str) -> Option<String>,
    ) -> Result<Vec<String>> {
        self.environment(&read)
    }
    /// Returns a notice for each variable that has no effect here.
    fn environment(&mut self, read: &dyn Fn(&str) -> Option<String>) -> Result<Vec<String>> {
        self.node.protocol = self.node.protocol.with_environment(read)?;
        if let Some(workers) = read("REACTOR_WORKERS") {
            self.node.workers = match workers.trim() {
                "auto" => None,
                n => Some(
                    n.parse()
                        .context("REACTOR_WORKERS must be auto or 0..256")?,
                ),
            };
        }
        if let Some(value) = read("REACTOR_PROJECTION_WORKER") {
            self.node.projection_worker = match value.trim().to_ascii_lowercase().as_str() {
                "1" | "true" | "on" | "yes" => true,
                "0" | "false" | "off" | "no" => false,
                _ => anyhow::bail!("invalid REACTOR_PROJECTION_WORKER"),
            };
        }
        self.telemetry_environment(read)?;
        if let Some(value) = read("PH_SWITCHBOARD_PORT").or_else(|| read("PORT")) {
            self.server.port = value.parse().context("invalid port")?;
        }
        if let Some(value) = read("PH_SWITCHBOARD_HOST") {
            self.server.host = value.parse()?;
        }
        if let Some(value) = read("PH_ALLOW_PUBLIC_OPEN") {
            self.server.allow_public_open = value
                .parse()
                .context("PH_ALLOW_PUBLIC_OPEN must be true or false")?;
        }
        if let Some(value) = read("PH_METRICS_ADDRESS") {
            let address = value.parse();
            self.server.metrics_address = Some(address.context(
                "PH_METRICS_ADDRESS must be an IP address and a port, such as 0.0.0.0:9464",
            )?);
        }
        if let Some(path) = read("PH_USER_DATA_DIR") {
            self.node.data_dir = path.into();
        }
        if let Some(name) = ["PH_REACTOR_DATABASE_URL", "PH_SWITCHBOARD_DATABASE_URL"]
            .into_iter()
            .find(|k| read(k).is_some())
        {
            self.node.postgres_env = Some(name.into());
        }
        if let Some(path) = read("PH_CONNECT_BUNDLE") {
            self.server
                .select_site(path.into(), read("PH_CONNECT_SHA256"));
        }
        if [Connect::SETTINGS, Connect::POLICY]
            .iter()
            .any(|name| read(name).is_some())
        {
            self.server
                .connect
                .get_or_insert_default()
                .environment(read)?;
        }
        let link = environment::positive(read, "ATTACHMENT_DOWNLOAD_TARGET_MAX_TTL_SECONDS")?;
        if let Some(seconds) = link {
            // No link works that long.
            self.attachments.download_ttl_seconds = seconds.try_into().unwrap_or(u32::MAX);
        }
        let auth = &mut self.authorization;
        if let Some(mode) = read("ACCESS") {
            auth.access.mode = serde_json::from_value(mode.trim().to_ascii_lowercase().into())
                .context("ACCESS must be open or licensed")?;
        }
        if let Some(url) = read("VETRA_GATE_URL") {
            auth.access.gate_url = Some(url);
        }
        if let Some(id) = read("VETRA_APP_ID") {
            auth.access.app_id = Some(id);
        }
        if let Some(grace) = read("ACCESS_GATE_GRACE_MS") {
            auth.access.grace_ms = grace.parse()?;
        }
        if let Some(entries) = environment::positive(read, "PH_GATE_CACHE_ENTRIES")? {
            auth.access.cache_entries = entries.try_into()?;
        }
        if let Some(value) = read("REQUIRE_AUTHENTICATED_CALLER") {
            auth.require_authenticated_caller = value
                .parse()
                .context("REQUIRE_AUTHENTICATED_CALLER must be true or false")?;
        }
        if let Some(value) = read("REQUIRE_AUTHENTICATED_CALLER_EXEMPT_PATHS") {
            auth.require_authenticated_caller_exempt_paths = value
                .split(',')
                .map(str::trim)
                .filter(|v| !v.is_empty())
                .map(str::to_owned)
                .collect();
        }
        let rest = read("PH_RENOWN_URL");
        let graphql = read("PH_RENOWN_SWITCHBOARD_URL");
        ensure!(
            rest.is_none() || graphql.is_none(),
            "configure only one Renown authority"
        );
        // The TypeScript names select a source separately from its address.
        let (rest, graphql) = if rest.is_none() && graphql.is_none() {
            environment::renown(read, self.node.renown_directory.is_some())?
        } else {
            (rest, graphql)
        };
        if let Some((url, source)) = rest
            .map(|v| (v, ph_runtime::RenownSource::Rest))
            .or_else(|| graphql.map(|v| (v, ph_runtime::RenownSource::Switchboard)))
        {
            self.node.renown = Some(ph_runtime::Renown::new(source, url));
        }
        if let Some(value) =
            read("PH_RENOWN_CACHE_TTL_MS").or_else(|| read("CREDENTIAL_VERIFICATION_CACHE_TTL_MS"))
            && let Some(options) = &mut self.node.renown
        {
            options.cache_ttl_ms = value.parse()?;
        }
        if let Some(entries) = environment::positive(read, "PH_RENOWN_CACHE_ENTRIES")?
            && let Some(options) = &mut self.node.renown
        {
            options.cache_entries = entries.try_into()?;
        }
        let mut notices = vec![];
        environment::apply(self, read, &mut notices)?;
        notices.extend(
            environment::ignored(read)
                .into_iter()
                .map(|(name, advice)| format!("{name} has no effect on this server: {advice}")),
        );
        Ok(notices)
    }
}

#[cfg(feature = "native")]
#[derive(Parser, Debug)]
#[command(
    version,
    about = "Serve Powerhouse Reactor, application subgraphs and attachments"
)]
pub struct Options {
    /// JSON settings. Relative paths resolve from this file.
    #[arg(short, long, env = "PH_SWITCHBOARD_CONFIG")]
    pub config: Option<PathBuf>,
    /// The address to listen on.
    #[arg(long)]
    pub host: Option<IpAddr>,
    /// The port to listen on. 0 takes a free one.
    #[arg(short, long)]
    pub port: Option<u16>,
    /// The folder of the store, the keys and the attachments.
    #[arg(long)]
    pub data_dir: Option<PathBuf>,
    /// Keep all documents in memory. They are gone after a stop.
    #[arg(long)]
    pub memory: bool,
    /// What this server does among several ones with one store: `all`,
    /// `requests` or `background`.
    #[arg(long)]
    pub role: Option<ph_runtime::Role>,
    /// Serve the example models of the tutorials.
    #[arg(long)]
    pub examples: bool,
    /// Remove the example models that the settings file enables.
    #[arg(long, conflicts_with = "examples")]
    pub no_examples: bool,
    /// Do not store or serve files.
    #[arg(long)]
    pub no_attachments: bool,
    /// Serve the ZIP of a Connect web application at the root of the server.
    #[arg(long)]
    pub connect: Option<PathBuf>,
    /// The digest that the web application must have.
    #[arg(long, requires = "connect")]
    pub connect_sha256: Option<String>,
    /// Apply the stored operations of every document again at the start.
    #[arg(long)]
    pub rebuild: bool,
    /// Accept, for this start, access settings that open documents which were
    /// protected before. Later starts do not need it.
    #[arg(long)]
    pub confirm_open: bool,
    /// The most reducers at the same time. 0 runs one after the other.
    #[arg(long)]
    pub workers: Option<usize>,
    /// Update the read models in a separate task.
    #[arg(long, num_args=0..=1, default_missing_value="true",require_equals=true)]
    pub projection_worker: Option<bool>,
    /// The `powerhouse.json` of a package. Repeat it for more packages.
    #[arg(long)]
    pub package: Vec<PathBuf>,
    /// Prepare the store, models and schemas and exit without listening.
    #[arg(long)]
    pub check: bool,
}
#[cfg(feature = "native")]
impl Options {
    pub fn resolve(&self) -> Result<Config> {
        let file = self.config.as_deref().map(ConfigFile::read).transpose()?;
        let mut cfg = Config::resolve(Path::new("."), file, crate::dotenv::variable)?;
        if let Some(host) = self.host {
            cfg.server.host = host
        }
        if let Some(port) = self.port {
            cfg.server.port = port
        }
        if let Some(workers) = self.workers {
            cfg.node.workers = Some(workers);
        }
        if let Some(role) = self.role {
            cfg.node.role = role;
        }
        if let Some(value) = self.projection_worker {
            cfg.node.projection_worker = value;
        }
        if let Some(dir) = self.data_dir.as_ref() {
            cfg.node.data_dir = dir.clone()
        }
        if self.memory {
            cfg.node.memory = true;
            cfg.node.postgres_env = None;
            cfg.extension_database = None;
        }
        cfg.node.examples = (cfg.node.examples || self.examples) && !self.no_examples;
        if self.no_attachments {
            cfg.attachments.enabled = false;
        }
        if let Some(path) = &self.connect {
            cfg.server
                .select_site(path.clone(), self.connect_sha256.clone());
        }
        cfg.node.rebuild |= self.rebuild;
        cfg.authorization.confirm_open |= self.confirm_open;
        cfg.node.packages.extend(self.package.iter().cloned());
        cfg.validate()?;
        Ok(cfg)
    }
}
