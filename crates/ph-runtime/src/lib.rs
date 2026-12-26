//! One startup and recovery path for native applications, CLI and Switchboard.
//! Server transport is deliberately outside the embedded runtime.
mod authority;
pub use authority::{Renown, Source as RenownSource};
mod account;
pub mod drives;
pub use drives::{DriveDeclaration, DriveReport, RemoteDrive, SharingType};
mod identity;
pub use identity::IdentityStore;
mod limits;
pub use limits::Limits;
mod management;
pub use ph_identity::{Profile, Wallet, verify_credential, verify_issued_credential};
mod network;
mod owner;
pub use owner::{StoreInUse, Writer};
mod records;
mod registry;
mod rotation;
mod shutdown;
pub use shutdown::{shutdown_signal, unless_stopped};
mod storage;
use anyhow::{Result, ensure};
pub use management::{
    Approval, Approved, Available, Development, Installed, PackageChange, PackageInUse,
    PackageManager,
};
pub use network::{Peer, PeerSession, SyncReport};
pub use ph_attachments::{self as attachments, TransferMode};
pub use ph_identity::{AppKey, Claims, Credentials};
use ph_identity::{IssuedCredentials, private};
pub use ph_packages::{ModelLimits, PackageLimits};
pub use ph_reactor::keyframes::Settings as KeyframeSettings;
pub use ph_sdk::{self as sdk, CancellationToken, Client, Reactor, Registry};
pub use ph_sdk::{FeatureFlags, Protocol, ReplayOptions};
pub use ph_store::{Snapshot, Store};
pub use registry::{Catalog, Packages, load_packages};
pub use rotation::{Rotation, StoppedStore};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    io::{ErrorKind, Write},
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::sync::watch;

/// The key pair that signs for this process, in place of the stored key.
const KEY_ENV: &str = "PH_RENOWN_PRIVATE_KEY";
/// The signed credential of the own account, in place of the stored one.
const ACCOUNT_ENV: &str = "PH_ACCOUNT_CREDENTIAL";

pub fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct Config {
    /// The folder of the store, the keys and the attachments.
    pub data_dir: PathBuf,
    /// Another folder for the SQLite store and the attachments, so that a
    /// profile can have the documents of each account apart. The keys and the
    /// sign-in stay in `data_dir`.
    #[serde(skip)]
    pub documents: Option<PathBuf>,
    #[serde(skip)]
    pub project_root: Option<PathBuf>,
    /// Drives that the first start creates.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub drives: Vec<DriveDeclaration>,
    /// An optional host-selected Node runtime for executable package models.
    #[serde(skip)]
    pub node_binary: Option<PathBuf>,
    /// Name of an environment variable containing a PostgreSQL URL.
    pub postgres_env: Option<String>,
    /// Create the tables of this port in a database that holds a TypeScript
    /// reactor. The documents of that reactor stay unread.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub allow_typescript_database: bool,
    /// Exclusive append-only Hyperbee directory. Requires the Node reference adapter.
    pub hypercore: Option<PathBuf>,
    /// Keep all documents in memory. They are gone after a stop.
    pub memory: bool,
    /// Offer the `lab/*` example models of the tutorials.
    pub examples: bool,
    /// Offer the models of drives and groups.
    pub system_models: bool,
    /// Opt in to the drive that TypeScript's `client.drives.create` and
    /// Connect make. It takes the GraphQL name of the example drive.
    pub document_drive: bool,
    /// Manifests of the model packages to load, `powerhouse.json`.
    pub packages: Vec<PathBuf>,
    /// Optional, operator-approved manifests that are available on demand.
    pub catalog: Vec<Approved>,
    /// Loaded like `packages`, and replaceable while the server runs.
    #[serde(skip)]
    pub development: Option<Development>,
    /// Refuse to start when stored documents need a model that is missing, or
    /// that changed in a way that can change stored results.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub strict_models: bool,
    /// Where the server keeps its account, its owner and the credentials that it
    /// accepts. Without this setting, they are files in `data_dir`. The signing
    /// key and the key of the workflow secrets never get into the store.
    #[serde(skip_serializing_if = "IdentityStore::is_default")]
    pub identity_store: IdentityStore,
    /// The account that the application key acts for. Without proof of a
    /// sign-in, other peers do not accept it.
    pub actor: Option<String>,
    /// The name of this program in the credential of a sign-in.
    pub app_name: String,
    /// The chain of the accounts, as in `eip155:1`.
    pub chain_id: u32,
    /// The namespace of the chain.
    pub network_id: String,
    /// How long the store stays reserved after a process stops without a
    /// release.
    pub lease_ms: u64,
    /// Apply the stored operations of every document again at each start.
    pub rebuild: bool,
    /// The remote service that confirms credentials.
    pub renown: Option<Renown>,
    /// Opt into hosting the SDK's credential and profile API on this node.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub renown_directory: Option<ph_identity::Enrollment>,
    /// Files with signed credentials, for operations of earlier signers.
    pub issued_credentials: Vec<PathBuf>,
    /// Refuse an operation without a credential of its signer.
    pub require_credentials: bool,
    /// Hide documents without permissions of their own from readers who are not
    /// administrators.
    pub withhold_uninitialized: bool,
    /// The replay rules. All peers of a drive need the same ones.
    pub protocol: Protocol,
    /// How often to keep a snapshot in the history of a document.
    pub keyframes: ph_reactor::keyframes::Settings,
    /// The most reducers at the same time, from 0 to 256. The default follows
    /// the number of processors, from 1 to 8.
    ///
    /// Local execution limits do not participate in the replay fingerprint.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub workers: Option<usize>,
    /// Update the read models in a separate task.
    pub projection_worker: bool,
    /// Most PostgreSQL connections this process may hold.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub postgres_connections: Option<u32>,
    /// Longest wait for a free PostgreSQL connection.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub postgres_acquire_timeout_ms: Option<u64>,
    /// Refuse a late edit that would reorder more operations than this.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_rewind: Option<usize>,
    /// What one job can hold, and how many jobs can wait.
    pub limits: Limits,
    /// Limits of the code of model packages.
    pub model_limits: ModelLimits,
    /// Days to keep the receipt of a finished job. 0 keeps every receipt.
    pub job_retention_days: u32,
    /// Minutes to remember the documents of a client after its last exchange.
    /// Its next exchange after that reads the whole drive once. A smaller
    /// number needs less memory when many clients come and go. Only a server
    /// uses it.
    pub channel_cache_minutes: u32,
    /// Megabytes of memory for the document states that wait for the processors
    /// of packages. A larger number helps when a processor is slower than the
    /// edits of large documents. With 0 the server builds every state from the
    /// store.
    pub state_cache_mb: u32,
    /// Megabytes of memory for the records of the store that this server uses
    /// again and again. Only the server that has the writer lease keeps them.
    /// With 0 the server reads every record from the store. Without this
    /// setting it is 32, or 4 in a desktop app.
    pub record_cache_mb: Option<u32>,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            data_dir: ".powerhouse".into(),
            documents: None,
            project_root: None,
            drives: vec![],
            postgres_env: None,
            allow_typescript_database: false,
            node_binary: None,
            hypercore: None,
            memory: false,
            examples: true,
            system_models: true,
            document_drive: false,
            packages: vec![],
            catalog: vec![],
            development: None,
            strict_models: false,
            identity_store: Default::default(),
            actor: None,
            app_name: "Powerhouse".into(),
            chain_id: 1,
            network_id: "eip155".into(),
            lease_ms: 30_000,
            rebuild: false,
            renown: None,
            renown_directory: None,
            issued_credentials: vec![],
            require_credentials: false,
            withhold_uninitialized: false,
            protocol: Protocol::default(),
            keyframes: Default::default(),
            workers: None,
            projection_worker: false,
            postgres_connections: None,
            postgres_acquire_timeout_ms: None,
            max_rewind: None,
            limits: Default::default(),
            model_limits: Default::default(),
            job_retention_days: 7,
            channel_cache_minutes: 10,
            state_cache_mb: 32,
            record_cache_mb: None,
        }
    }
}
impl Config {
    pub fn at(path: impl AsRef<Path>) -> Self {
        Self {
            data_dir: path.as_ref().into(),
            ..Default::default()
        }
    }
    pub fn in_memory() -> Self {
        Self {
            memory: true,
            ..Default::default()
        }
    }
    pub fn resolve_paths(&mut self, base: &Path) {
        self.project_root = Some(dunce::canonicalize(base).unwrap_or_else(|_| base.to_owned()));
        self.data_dir = base.join(&self.data_dir);
        for path in self
            .packages
            .iter_mut()
            .chain(self.catalog.iter_mut().map(|p| &mut p.manifest))
            .chain(self.issued_credentials.iter_mut())
            .chain(self.hypercore.iter_mut())
        {
            *path = base.join(&*path)
        }
    }
    pub fn validate(&self) -> Result<()> {
        ensure!(
            !self.stores_identity() || self.documents.is_none(),
            "a profile with a store for each account needs its identity in files"
        );
        if let Some(directory) = &self.renown_directory {
            directory.validate()?;
            ensure!(
                self.renown.is_none(),
                "choose a remote or local Renown authority"
            );
        }
        self.protocol.resolve()?;
        self.keyframes.validate()?;
        ensure!(
            self.workers.is_none_or(|n| n <= 256),
            "expected 0..256 workers"
        );
        ensure!(
            self.postgres_connections
                .is_none_or(|n| (1..=1024).contains(&n))
                && self.postgres_acquire_timeout_ms.is_none_or(|n| n > 0),
            "expected 1..1024 PostgreSQL connections and a positive wait"
        );
        ensure!(
            self.max_rewind.is_none_or(|n| n > 0),
            "maxRewind must be positive"
        );
        self.limits.validate()?;
        self.model_limits.validate("node.modelLimits")?;
        ensure!(
            [
                self.memory,
                self.postgres_env.is_some(),
                self.hypercore.is_some()
            ]
            .into_iter()
            .filter(|v| *v)
            .count()
                <= 1,
            "select one database"
        );
        ensure!(
            self.hypercore
                .as_ref()
                .is_none_or(|p| !p.as_os_str().is_empty()),
            "missing Hypercore directory"
        );
        ensure!(
            self.postgres_env.as_ref().is_none_or(
                |v| !v.is_empty() && v.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
            ),
            "expected an environment variable name for PostgreSQL"
        );
        ensure!(
            !self.app_name.is_empty()
                && !self.network_id.is_empty()
                && (1..=i32::MAX as u32).contains(&self.chain_id),
            "invalid signer settings"
        );
        ensure!(
            self.actor.as_deref().is_none_or(|s| s.len() == 42
                && s.starts_with("0x")
                && s.as_bytes()[2..].iter().all(u8::is_ascii_hexdigit)),
            "expected a 20-byte account address"
        );
        ensure!(
            !self.data_dir.as_os_str().is_empty(),
            "missing data directory"
        );
        Ok(())
    }
    /// Create the data directory if it is missing. Git ignores a new one,
    /// because it holds signing keys.
    pub fn directory(&self) -> Result<()> {
        self.refuse_foreign_folder()?;
        if !self.memory && !self.data_dir.exists() {
            private::create_folder(&self.data_dir)?;
            match std::fs::File::create_new(self.data_dir.join(".gitignore")) {
                Ok(mut file) => file.write_all(b"*\n")?,
                // Another process created the directory at the same time.
                Err(e) if e.kind() == ErrorKind::AlreadyExists => {}
                Err(e) => return Err(e.into()),
            }
        }
        if let Some(folder) = self.documents.as_ref().filter(|_| !self.memory) {
            private::create_folder(folder)?;
        }
        // The folder of a volume or of a user can belong to somebody else, so
        // its permissions stay.
        if cfg!(windows) && !self.memory {
            private::warn_exposed(&self.data_dir, "the documents");
        }
        Ok(())
    }
    /// The folder with the keys of this server, unless its store can also
    /// serve another folder.
    pub fn local_keys(&self) -> Option<&Path> {
        let shared = self.postgres_env.is_some() || self.hypercore.is_some();
        (!shared && !self.memory).then_some(self.data_dir.as_path())
    }
}
/// The account label of a key without a wallet. It changes with the key.
fn device_address(key: &AppKey) -> String {
    let digest = Sha256::digest(key.did().as_bytes());
    format!("0x{}", hex::encode(&digest[..20]))
}
pub struct Runtime {
    pub client: Client,
    pub drives: DriveReport,
    pub packages: Packages,
    /// Drop these after the other parts of the packages have started. Until
    /// then all of them share the check of their files.
    pub starting: Vec<ph_packages::Starting>,
    pub manager: PackageManager,
    pub credentials: Credentials,
    pub authority: Option<ph_identity::Authority>,
    /// Where the owner and the kept credentials are.
    pub records: ph_identity::Records,
    pub key: AppKey,
    pub account: Claims,
    pub config: Config,
    /// Each function that holds a runtime needs room for it on the stack.
    parts: Box<Parts>,
    owner: owner::Owner,
    session: CancellationToken,
    cleanup: Cleanup,
}

/// What a runtime was built with, to open another store in the same way.
struct Parts {
    config: Config,
    registry: Registry,
    loader: ph_packages::PackageLoader,
    reactor: ph_reactor::Config,
    trust: Option<Arc<dyn ph_sdk::reactor::SignerTrust>>,
}

/// What a server prints when `Runtime::lost` ends it.
pub const LOST: &str = "the writer lease of the store is lost, and another process can have it. The log tells more. Start this server again";

/// Deletes expired job receipts while the runtime is open, and runs the jobs
/// that an outage of the store interrupted. Dropping it asks the task to stop
/// before the next commit, never inside one.
struct Cleanup {
    task: tokio::task::JoinHandle<()>,
    stop: CancellationToken,
}
impl Cleanup {
    const FIRST: Duration = Duration::from_secs(60);
    const INTERVAL: Duration = Duration::from_secs(60 * 60);

    fn start(
        reactor: Reactor,
        mut regained: watch::Receiver<u64>,
        session: &CancellationToken,
    ) -> Self {
        let stop = session.child_token();
        let stopped = stop.clone();
        let task = tokio::spawn(async move {
            let mut next = tokio::time::Instant::now() + Self::FIRST;
            loop {
                tokio::select! {
                    biased;
                    _ = stopped.cancelled() => return,
                    _ = tokio::time::sleep_until(next) => {}
                    Ok(()) = regained.changed() => {
                        if let Err(e) = reactor.recover().await {
                            tracing::warn!("accepted writes still wait after the outage: {e:#}");
                            if ph_sdk::reactor::is_outage(&e) {
                                tokio::time::sleep(Duration::from_secs(1)).await;
                                regained.mark_changed();
                            }
                        }
                        continue;
                    }
                }
                match reactor.prune_receipts(|| stopped.is_cancelled()).await {
                    Ok(0) => {}
                    Ok(count) => tracing::debug!(count, "deleted expired job receipts"),
                    Err(e) => tracing::warn!("expired job receipts were not deleted: {e:#}"),
                }
                next = tokio::time::Instant::now() + Self::INTERVAL;
            }
        });
        Self { task, stop }
    }
}
impl Drop for Cleanup {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}
impl Runtime {
    pub async fn open(config: Config) -> Result<Self> {
        Builder::new(config).open().await
    }
    pub fn reactor(&self) -> &Reactor {
        self.client.reactor()
    }
    pub fn store(&self) -> &Arc<dyn Store> {
        self.reactor().store()
    }
    /// Cancelled when this process may not write any more. An outage of the
    /// store alone does not cancel it: see `Store::writable`.
    pub fn lost(&self) -> CancellationToken {
        self.owner.lost()
    }
    /// Changes after each outage that this process survived. A commit without
    /// an answer can have reached the store, so read caches again.
    pub fn regained(&self) -> watch::Receiver<u64> {
        self.owner.regained()
    }
    /// Changes when this process loses its store or has it again. The last
    /// value stays after [`Self::lost`].
    pub fn writer(&self) -> watch::Receiver<Writer> {
        self.owner.state()
    }
    pub fn bearer(&self, duration: u64, audience: Option<&str>) -> Result<String> {
        self.token_provider(duration, audience.map(str::to_owned))()
    }
    /// Run all accepted writes, and release the store.
    pub async fn close(self) -> Result<()> {
        self.close_within(Duration::MAX).await
    }
    /// As [`Runtime::close`], but leave the accepted writes that need longer
    /// than `limit` in the store. They run at the next start.
    pub async fn close_within(mut self, limit: Duration) -> Result<()> {
        self.session.cancel();
        let _ = (&mut self.cleanup.task).await;
        // Without a store, this would only delay the stop.
        let drained = if self.store().writable() {
            let reactor = self.reactor().clone();
            // A task of its own, because a long reducer does not yield.
            let mut writes = tokio::spawn(async move { reactor.finish().await });
            match tokio::time::timeout(limit, &mut writes).await {
                Ok(count) => count.map_err(Into::into).flatten(),
                Err(_) => {
                    self.reactor().pause_queue();
                    writes.abort();
                    Ok(0)
                }
            }
        } else {
            Ok(0)
        };
        if let Some(authority) = &self.authority {
            authority.flush().await;
        }
        let released = self.owner.close().await;
        drained?;
        released?;
        Ok(())
    }
}
pub struct Builder {
    pub config: Config,
    pub registry: Registry,
    pub loader: ph_packages::PackageLoader,
    pub backend: Option<Arc<dyn Store>>,
    pub reactor: ph_reactor::Config,
    trust: Option<Arc<dyn ph_sdk::reactor::SignerTrust>>,
    wait: owner::Wait,
    /// The installed packages of another store, for this one.
    installed: Option<Value>,
    trial: bool,
}
impl Builder {
    pub fn new(config: Config) -> Self {
        let mut loader = ph_packages::PackageLoader::default();
        if let (Some(runtime), Some(node)) = (&config.node_binary, loader.node.as_mut()) {
            node.node = runtime.as_os_str().to_owned();
        }
        loader.limits = config.model_limits.clone();
        Self {
            config,
            registry: Registry::new(),
            loader,
            backend: None,
            reactor: Default::default(),
            trust: None,
            wait: Default::default(),
            installed: None,
            trial: false,
        }
    }
    /// Decide here which account a key signs for, not with the credentials and
    /// the Renown authority of this runtime. An import uses it to keep the
    /// accounts that the earlier server accepted.
    pub fn trust(mut self, trust: impl ph_sdk::reactor::SignerTrust + 'static) -> Self {
        self.trust = Some(Arc::new(trust));
        self
    }
    /// Open a copy of a store only to check it. An identity in the store stays
    /// out of the trial, and the files of the data folder stay where they are.
    pub fn trial(mut self) -> Self {
        self.trial = true;
        self
    }
    /// Wait this long for another process that has the store. `started` runs
    /// once, when the wait begins. The default is not to wait.
    pub fn wait_for_store(
        mut self,
        time: Duration,
        started: impl FnOnce() + Send + 'static,
    ) -> Self {
        self.wait = owner::Wait {
            time,
            started: Some(Box::new(started)),
        };
        self
    }
    pub fn model(mut self, m: ph_model::Model) -> Result<Self> {
        self.registry.register(m)?;
        Ok(self)
    }
    pub fn store(mut self, store: Arc<dyn Store>) -> Self {
        self.backend = Some(store);
        self
    }
    pub fn catalog(&self) -> Result<Catalog> {
        load_packages(&self.config, self.registry.clone(), &self.loader)
    }
    pub async fn open(self) -> Result<Runtime> {
        // This future is too large for the stack of the caller.
        Box::pin(self.open_now()).await
    }
    async fn open_now(self) -> Result<Runtime> {
        self.config.validate()?;
        let parts = Box::new(Parts {
            config: self.config.clone(),
            registry: self.registry.clone(),
            loader: self.loader.clone(),
            reactor: self.reactor.clone(),
            trust: self.trust.clone(),
        });
        let mut cfg = self.config;
        if self.backend.is_none() {
            cfg.check_storage().await?;
        }
        cfg.drives = cfg.resolve_drives()?;
        cfg.document_drive |= cfg
            .drives
            .iter()
            .any(|d| d.model() == ph_system_models::document_drive::ID);
        let registry = self.registry;
        let loader = self.loader.clone();
        let source = cfg.clone();
        let catalog =
            tokio::task::spawn_blocking(move || load_packages(&source, registry, &loader))
                .await??;
        let key = cfg.signing_key()?;
        // The other form needs the store, and only its writer may use it.
        let local = if self.trial && cfg.stores_identity() {
            let (account, credentials) = cfg.trial_identity(&key)?;
            Some((account, Some(credentials)))
        } else if !cfg.stores_identity() {
            // A folder without files can belong to a server that has its
            // identity in the store. Create no file before that is known.
            let known = self.trial || cfg.memory || cfg.has_identity_files();
            let account = cfg.account(&key)?;
            let credentials = known.then(|| cfg.credentials()).transpose()?;
            Some((account, credentials))
        } else {
            None
        };
        let authority = cfg.renown.as_ref().map(Renown::authority).transpose()?;
        let historical = IssuedCredentials::default();
        for file in &cfg.issued_credentials {
            let json: Value = serde_json::from_slice(&std::fs::read(file)?)?;
            if let Some(items) = json.as_array() {
                for item in items {
                    historical.record(item)?;
                }
            } else {
                historical.record(&json)?;
            }
        }
        // A store in memory has its records there already.
        let megabytes = match &self.backend {
            None if cfg.memory => 0,
            _ => cfg.record_cache_mb.unwrap_or(32),
        };
        let records = (megabytes as usize).saturating_mul(1024 * 1024);
        let (backend, name) = match self.backend {
            Some(store) => (store, "the store".into()),
            None => (cfg.database().await?, cfg.store_name()),
        };
        let owner = owner::Owner::acquire(backend, name, cfg.lease_ms, records, self.wait).await?;
        let session = CancellationToken::new();
        let startup = async {
            let (account, credentials) = match local {
                Some((account, Some(credentials))) => (account, credentials),
                Some((account, None)) => {
                    cfg.not_in(owner.store().as_ref()).await?;
                    (account, cfg.credentials()?)
                }
                None => cfg.stored_identity(&key, owner.store()).await?,
            };
            if let Some(installed) = self.installed {
                management::install(owner.store().as_ref(), installed).await?;
            }
            let (catalog, manager) =
                PackageManager::restore(&cfg, catalog, self.loader, owner.store()).await?;
            // This start could have waited for `identity rotate`.
            ensure!(
                cfg.memory || cfg.signing_key()?.did() == key.did(),
                "the signing key changed during this start. Start again"
            );
            let strict = cfg.require_credentials;
            let mut settings = self.reactor;
            if cfg.protocol.feature_flags.is_some() {
                settings.replay = cfg.protocol.resolve()?;
            }
            settings.keyframes = cfg.keyframes.clone();
            if let Some(workers) = cfg.workers {
                settings.executors = workers.max(1);
            }
            settings.projection_worker |= cfg.projection_worker;
            if let Some(limit) = cfg.max_rewind {
                settings.max_rewind = limit;
            }
            cfg.limits.apply(&mut settings);
            settings.state_cache = (cfg.state_cache_mb as usize).saturating_mul(1024 * 1024);
            settings.job_retention = (cfg.job_retention_days > 0)
                .then(|| Duration::from_secs(u64::from(cfg.job_retention_days) * 24 * 60 * 60));
            settings.withhold_uninitialized |= cfg.withhold_uninitialized;
            let trust: Arc<dyn ph_sdk::reactor::SignerTrust> = self.trust.unwrap_or_else(|| {
                Arc::new(authority::Trust {
                    local: cfg.renown_directory.as_ref().map(|_| credentials.clone()),
                    strict,
                    historical,
                    remote: authority.clone(),
                })
            });
            let reactor = Reactor::builder(catalog.registry)
                .identity(cfg.signing_identity(&key, &account))
                .config(settings)
                .trust(trust)
                .store(owner.store())
                .build()?;
            let reactor = cfg.session(&reactor, &key, &account, &session);
            reactor.verify_profile().await?;
            let policy = ph_sdk::ModelPolicy {
                strict: cfg.strict_models,
                ..Default::default()
            };
            let report = ph_sdk::check_models(&reactor, &policy).await?;
            registry::log_changes(&report);
            registry::log_missing(&report, cfg.examples);
            reactor.recover().await?;
            if cfg.rebuild {
                reactor.rebuild_all().await?;
            }
            manager.check_names(cfg.model_limits.packages.keys());
            let client = Client::new(reactor);
            let drives = cfg.provision(&client).await?;
            let packages = (catalog.packages, catalog.starting);
            let identity = (account, credentials);
            Ok::<_, anyhow::Error>((client, packages, manager, drives, identity))
        }
        .await;
        let (client, (packages, starting), manager, drives, (account, credentials)) = match startup
        {
            Ok(started) => started,
            Err(e) => {
                let _ = owner.close().await;
                return Err(e);
            }
        };
        Ok(Runtime {
            cleanup: Cleanup::start(client.reactor().clone(), owner.regained(), &session),
            records: match cfg.stores_identity() {
                true => ph_identity::Records::Store(owner.store()),
                false => ph_identity::Records::Folder(cfg.data_dir.clone()),
            },
            owner,
            session,
            client,
            drives,
            parts,
            config: cfg,
            key,
            account,
            credentials,
            authority,
            packages,
            starting,
            manager,
        })
    }
}
