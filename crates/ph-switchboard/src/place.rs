//! What the services take from the place that they run in.
use crate::{Config, services::Setup};
use anyhow::{Context, Result};
use ph_attachments::Service;
#[cfg(feature = "native")]
use ph_connect::Bundle;
use ph_connect::{Catalog, Published};
use ph_extensions::{Background, Output, PackageHost};
use ph_runtime::{Handover, Runtime};
#[cfg(feature = "native")]
use ph_secrets::HostKeys;
use ph_secrets::{MASTER_ENV, MasterKey, NEW_MASTER_ENV, Value, Vault};
use ph_workflow::oauth::ClientSource;
use std::{collections::BTreeMap, env::VarError, ffi::OsString, sync::Arc, time::Duration};

/// The variables with the keys and tokens of one server. An app with
/// [`own_keys`](ph_runtime::Config::own_keys) does not read them.
pub const SERVER_KEYS: &[&str] = &[
    ph_runtime::KEY_ENV,
    ph_runtime::NEXT_KEY_ENV,
    "PH_ACCOUNT_CREDENTIAL",
    MASTER_ENV,
    NEW_MASTER_ENV,
    // The earlier name of the key of the vault. It stops the start of a server.
    "PH_SECRETS_MASTER_KEY",
    "PH_ATTACHMENT_URL_SIGNING_SECRET",
    "PH_METRICS_TOKEN",
    "PH_RUN_DUE_TOKEN",
];

/// The variables of the host, which have the secrets of the server.
#[derive(Clone)]
pub struct Variables(Arc<Read>);
type Read = dyn Fn(&str) -> Option<OsString> + Send + Sync;
impl Variables {
    /// Ask this for each variable. None is a variable that is not set.
    pub fn new(read: impl Fn(&str) -> Option<OsString> + Send + Sync + 'static) -> Self {
        Self(Arc::new(read))
    }
    /// The environment of this program, as far as these settings use it.
    pub(crate) fn environment(node: &ph_runtime::Config) -> Self {
        let own_keys = node.own_keys;
        Self::new(move |name| {
            let hidden = own_keys && SERVER_KEYS.contains(&name);
            if hidden { None } else { std::env::var_os(name) }
        })
    }
    pub(crate) fn raw(&self, name: &str) -> Option<OsString> {
        (self.0)(name)
    }
    pub(crate) fn string(&self, name: &str) -> Result<String, VarError> {
        let value = self.raw(name).ok_or(VarError::NotPresent)?;
        value.into_string().map_err(VarError::NotUnicode)
    }
    /// An empty variable counts as not set.
    pub(crate) fn text(&self, name: &str) -> Option<String> {
        self.string(name).ok().filter(|text| !text.is_empty())
    }
}
/// No variable is set.
impl Default for Variables {
    fn default() -> Self {
        Self::new(|_| None)
    }
}

/// The browser application of a server.
pub enum Site {
    /// The server also answers its files.
    #[cfg(feature = "native")]
    Bundle(Bundle),
    /// The host serves its files. See
    /// [`Embedded::site`](crate::Embedded::site).
    Published(Published),
}
impl Site {
    pub(crate) fn with_drives(self, ids: &BTreeMap<String, String>) -> Result<Self> {
        Ok(match self {
            #[cfg(feature = "native")]
            Self::Bundle(site) => Self::Bundle(site.with_drives(ids)?),
            Self::Published(site) => Self::Published(site.with_drives(ids)?),
        })
    }
    pub(crate) fn models(&self) -> Option<Arc<Catalog>> {
        match self {
            #[cfg(feature = "native")]
            Self::Bundle(site) => site.models.clone(),
            Self::Published(site) => site.models.clone().map(Arc::new),
        }
    }
}

/// Whether a deployment has the database with this name, or what is wrong.
pub type Databases = Arc<dyn Fn(&str) -> Result<(), String> + Send + Sync>;

/// Everything that a server is made of, for a host without a listener, files
/// or processes. See [`Services::build`](crate::Services::build).
///
/// A service whose part is absent is not mounted.
pub struct Parts<'a> {
    /// The parsed settings. `node` has no effect, because the runtime has its
    /// own.
    pub config: Config,
    pub runtime: &'a Runtime,
    /// They have the same names as for the native server, such as
    /// `PH_WORKFLOWS_SECRETS_MASTER_KEY`.
    pub variables: Variables,
    /// The files of documents.
    pub attachments: Option<Service>,
    /// The browser application. The settings cannot name one.
    pub site: Option<Site>,
    /// Runs the code of packages. Without it, a package has only its models.
    pub packages: Option<Arc<dyn PackageHost>>,
    /// Looks at the databases that `extensionDatabase` and `extensionDatabases`
    /// name, for a host that connects to them itself.
    pub databases: Option<Databases>,
    /// Called when a request begins to wait for the background work, such as a
    /// synchronous webhook for its run. The host then does the work beside the
    /// request. This must not wait.
    pub wake: Option<Arc<dyn Fn() + Send + Sync>>,
    /// Starts the server again when it has a quiet moment. A plugin of a host
    /// without processes needs this once, because it can change the settings.
    pub renew: Option<Arc<dyn Fn() + Send + Sync>>,
    /// The longest time for one attempt of a workflow step on this host.
    pub step_limit: Option<Duration>,
    /// Where large request bodies go, for a host with little memory. The
    /// server then also applies a large push in small steps in its background
    /// work, after its answer.
    pub large: Option<ph_api::Large>,
    /// How long the platform can take the database back to an earlier moment.
    /// Nobody can remove an erased document from that, so the answer about the
    /// erasure tells when it ends.
    pub recovery: Option<Duration>,
    /// Sends the metrics, traces and error reports of the settings. The host
    /// also gives its observer to the runtime.
    pub reports: Option<crate::Reports>,
    /// One more line for `/ready`, which answers 200 with it.
    pub notice: Option<ph_api::Notice>,
    /// For a host without a command line and without folders.
    pub platform: Option<crate::archive::Platform>,
    /// Where the console of package code goes.
    pub output: Output,
    /// The key that does not sign, during a change of the signing key. See
    /// [`ph_runtime::SigningKeys`].
    pub other_key: Option<ph_runtime::OtherKey>,
    /// Does the slow changes of the form of the store beside the requests. Only
    /// a test has others than [`crate::maintenance::changes`].
    pub changes: Option<Vec<Arc<dyn crate::maintenance::Kind>>>,
    /// The other objects, if several are one server. The settings went through
    /// [`Config::for_object`].
    pub objects: Option<crate::Objects>,
    pub(crate) setup: Vec<Setup>,
}
impl<'a> Parts<'a> {
    pub fn new(config: Config, runtime: &'a Runtime) -> Self {
        Self {
            config,
            runtime,
            variables: Variables::default(),
            attachments: None,
            site: None,
            packages: None,
            databases: None,
            wake: None,
            renew: None,
            step_limit: None,
            large: None,
            recovery: None,
            reports: None,
            notice: None,
            platform: None,
            output: Output::default(),
            other_key: None,
            changes: None,
            objects: None,
            setup: vec![],
        }
    }
    /// Add subgraphs, processors, tasks and routes of the application.
    #[must_use]
    pub fn setup(
        mut self,
        configure: impl FnOnce(&Runtime, &mut crate::Services<'_>) -> Result<()> + Send + 'static,
    ) -> Self {
        self.setup.push(Box::new(configure));
        self
    }
}

/// Who runs the code of packages.
#[derive(Clone)]
pub(crate) enum Code {
    #[cfg(feature = "native")]
    Processes,
    Host(Arc<dyn PackageHost>),
    Nobody,
}
pub(crate) struct Place {
    pub variables: Variables,
    pub attachments: Option<Service>,
    pub site: Option<Site>,
    pub code: Code,
    pub databases: Option<Databases>,
    pub background: Background,
    pub wake: Option<Arc<dyn Fn() + Send + Sync>>,
    pub renew: Option<Arc<dyn Fn() + Send + Sync>>,
    pub step_limit: Option<Duration>,
    pub large: Option<ph_api::Large>,
    pub recovery: Option<Duration>,
    pub reports: Option<crate::Reports>,
    pub notice: Option<ph_api::Notice>,
    pub platform: Option<crate::archive::Platform>,
    pub other_key: Option<ph_runtime::OtherKey>,
    pub changes: Option<Vec<Arc<dyn crate::maintenance::Kind>>>,
    pub objects: Option<crate::Objects>,
    /// Whether the server connects the drives on other servers. A desktop app
    /// has its own way.
    pub connects: bool,
    /// Whether the platform ends the server when it has nothing to do, and
    /// counts the time until then. A quiet peer then waits longer.
    pub sleeps: bool,
    /// Whether the settings can name files of this computer. What is not there
    /// yet then opens at its turn.
    #[cfg(feature = "native")]
    pub files: bool,
}
impl Place {
    /// A server in a program.
    #[cfg(feature = "native")]
    pub fn computer(node: &ph_runtime::Config) -> Self {
        Self {
            variables: Variables::environment(node),
            attachments: None,
            site: None,
            code: Code::Processes,
            databases: None,
            background: match node.role {
                // Another server does the background work, or `run-due`.
                ph_runtime::Role::Requests => Background::Host(Default::default()),
                _ => Background::Program,
            },
            wake: None,
            renew: None,
            step_limit: None,
            large: None,
            recovery: None,
            reports: None,
            notice: None,
            platform: None,
            other_key: None,
            changes: None,
            connects: true,
            objects: None,
            sleeps: false,
            files: true,
        }
    }
    pub fn attachments(&mut self, config: &Config, runtime: &Runtime) -> Result<Option<Service>> {
        if !config.attachments.enabled {
            return Ok(None);
        }
        let given = self.attachments.take();
        #[cfg(feature = "native")]
        if given.is_none() && self.files {
            return config.attachments.service(runtime).map(Some);
        }
        #[cfg(not(feature = "native"))]
        let _ = runtime;
        Ok(given)
    }
    pub async fn site(&mut self, config: &Config) -> Result<Option<Site>> {
        #[cfg(feature = "native")]
        if self.files
            && let Some(site) = config.server.site()
        {
            let opening = ph_rt::spawn_blocking(move || site.open());
            return opening.await?.map(|site| Some(Site::Bundle(site)));
        }
        #[cfg(not(feature = "native"))]
        let _ = config;
        Ok(self.site.take())
    }
    fn master_key(&self) -> Result<MasterKey> {
        let key = self.variables.text(MASTER_ENV).map(Value::new);
        MasterKey::from_hex(key.with_context(|| format!("set {MASTER_ENV}"))?.expose())
    }
    /// Without files, the settings of an OAuth client name a variable.
    pub fn oauth_clients(&self) -> Option<ClientSource> {
        #[cfg(feature = "native")]
        if self.files {
            return None;
        }
        let variables = self.variables.clone();
        Some(ClientSource(Arc::new(move |name| variables.text(name))))
    }
    #[cfg(feature = "native")]
    fn host_keys(&self) -> Result<HostKeys> {
        HostKeys::read(|name| self.variables.raw(name))
    }
    /// The change of the signing key, if this server has two of them.
    pub fn handover(&self, runtime: &Runtime) -> Option<Handover> {
        let other = self.other_key.as_ref()?;
        Some(Handover::new(runtime, other))
    }
    pub fn has_vault(&self, runtime: &Runtime) -> bool {
        #[cfg(feature = "native")]
        if self.files {
            let node = &runtime.config;
            let key = self.host_keys();
            let key = key.and_then(|keys| MasterKey::load(node.local_keys(), node.memory, &keys));
            return key.is_ok();
        }
        #[cfg(not(feature = "native"))]
        let _ = runtime;
        self.master_key().is_ok()
    }
    /// The store of the credentials, which this variable or a file of this
    /// computer opens.
    pub async fn vault(&self, runtime: &Runtime) -> Result<Vault> {
        let store = runtime.reactor().store().clone();
        #[cfg(feature = "native")]
        if self.files {
            let node = &runtime.config;
            let keys = self.host_keys()?;
            return Vault::load(store, node.local_keys(), node.memory, keys).await;
        }
        let next = self.variables.text(NEW_MASTER_ENV).map(Value::new);
        let next = next.map(|key| MasterKey::from_hex(key.expose()).context(NEW_MASTER_ENV));
        Vault::open_with(store, self.master_key()?, next.transpose()?).await
    }
}
