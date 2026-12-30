//! One startup and recovery path for native applications, CLI and Switchboard.
//! Server transport is deliberately outside the embedded runtime.
//!
//! A native program starts with `Builder::open`: it reads the files, opens the
//! database and takes the writer lease. Then it calls [`Runtime::assemble`],
//! which is also the start of a host without a disk or processes. Such a host
//! leaves the feature `native` out and makes the [`Parts`] itself.
mod authority;
mod background;
pub use authority::{Renown, Source as RenownSource};
mod account;
mod assemble;
pub use assemble::{Models, Parts};
pub mod drives;
pub use drives::{DriveDeclaration, DriveLink, DriveReport, RemoteDrive, SharingType};
#[cfg(feature = "native")]
mod due;
#[cfg(feature = "native")]
pub use due::{Crew, DutyReport, DutyState, Report};
#[cfg(feature = "native")]
mod fleet;
mod handover;
mod identity;
pub use handover::{Handover, KEY_ENV, Moved, NEXT_KEY_ENV, OtherKey, SigningKeys};
pub use identity::IdentityStore;
mod limits;
#[cfg(feature = "native")]
mod lock;
pub use limits::Limits;
mod instances;
pub use instances::{Instances, Role};
mod management;
#[cfg(feature = "native")]
pub use ph_identity::{Profile, Wallet};
pub use ph_identity::{verify_credential, verify_issued_credential};
mod network;
#[cfg(feature = "native")]
mod open;
#[cfg(feature = "native")]
pub use open::Builder;
#[cfg(feature = "native")]
mod owner;
#[cfg(feature = "native")]
pub use owner::StoreInUse;
#[cfg(feature = "native")]
mod records;
mod registry;
#[cfg(feature = "native")]
mod rotation;
#[cfg(feature = "native")]
mod shutdown;
#[cfg(feature = "native")]
pub use shutdown::{shutdown_signal, unless_stopped};
#[cfg(feature = "native")]
mod storage;
mod uploads;
pub use uploads::Uploads;
mod writer;
use anyhow::{Result, ensure};
pub use management::{
    Approval, Approved, Available, Development, Installed, PACKAGES, PackageChange, PackageInUse,
    PackageManager, first_packages, knows_packages,
};
pub use network::{Peer, PeerSession, SyncReport};
pub use ph_attachment_sync::TransferMode;
pub use ph_attachments as attachments;
pub use ph_identity::{AppKey, Claims, Credentials};
pub use ph_packages::{ModelLimits, PackageLimits, PackageLoader, VerifiedPackage};
pub use ph_reactor::keyframes::Settings as KeyframeSettings;
use ph_rt::{
    duty::Duty,
    time::{SystemTime, UNIX_EPOCH},
};
pub use ph_sdk::{self as sdk, CancellationToken, Client, Reactor, Registry};
pub use ph_sdk::{FeatureFlags, Protocol, ReplayOptions};
pub use ph_store::{Snapshot, Store};
pub use registry::{Aside, Catalog, Packages, load_packages};
#[cfg(feature = "native")]
pub use rotation::{Rotation, StoppedStore};
use serde::{Deserialize, Serialize};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::sync::watch;
pub use writer::Writer;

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
    /// The keys and the account are only those in `data_dir`. An app of a
    /// person sets this, so that it never signs with the key of a server whose
    /// variables are on the same computer.
    #[serde(skip)]
    pub own_keys: bool,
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
    /// How many servers use the store at the same time. With `many`, several
    /// servers with the same settings share one PostgreSQL database.
    #[serde(skip_serializing_if = "Instances::is_default")]
    pub instances: Instances,
    /// What this server does among several ones. `requests` leaves the
    /// background work to the others, and `background` does only that.
    #[serde(skip_serializing_if = "Role::is_default")]
    pub role: Role,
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
    /// the number of processors, from 2 to 8.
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
    /// The part of the settings file that has these settings, for the names in
    /// messages. It is empty if the file has nothing else.
    #[serde(skip)]
    pub place: &'static str,
    /// What one job can hold, and how many jobs can wait.
    pub limits: Limits,
    /// Limits of the code of model packages.
    pub model_limits: ModelLimits,
    /// Days to keep the receipt of a finished job. 0 keeps every receipt.
    pub job_retention_days: u32,
    /// Days to keep the channel of a client that does not synchronize any more.
    /// A client that returns later gets the history of its drive again. 0 keeps
    /// every channel.
    pub channel_retention_days: u32,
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
            own_keys: false,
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
            instances: Default::default(),
            role: Default::default(),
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
            place: "node.",
            limits: Default::default(),
            model_limits: Default::default(),
            job_retention_days: 7,
            channel_retention_days: 90,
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
    /// Read a file that has only these settings. A server has them under `node`.
    pub fn from_file(raw: &[u8]) -> serde_json::Result<Self> {
        Ok(Self {
            place: "",
            ..serde_json::from_slice(raw)?
        })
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
        self.check_instances()?;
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
        self.limits.validate(self.place)?;
        let place = format!("{}modelLimits", self.place);
        self.model_limits.validate(&place)?;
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
    /// The folder with the keys of this server, unless its store can also
    /// serve another folder.
    pub fn local_keys(&self) -> Option<&Path> {
        let shared = self.postgres_env.is_some() || self.hypercore.is_some();
        (!shared && !self.memory).then_some(self.data_dir.as_path())
    }
}
pub struct Runtime {
    pub client: Client,
    pub drives: DriveReport,
    pub packages: Packages,
    /// Drop these after the other parts of the packages have started. Until
    /// then all of them share the check of their files.
    pub starting: Vec<ph_packages::Starting>,
    /// The packages that the host set aside. See [`Models::aside`].
    pub aside: Vec<Aside>,
    pub manager: PackageManager,
    pub credentials: Credentials,
    pub authority: Option<ph_identity::Authority>,
    /// Where the owner and the kept credentials are.
    pub records: ph_identity::Records,
    pub key: AppKey,
    pub account: Claims,
    pub config: Config,
    /// Only `Builder::open` has it. Each function that holds a runtime needs
    /// room for it on the stack.
    #[cfg(feature = "native")]
    native: Option<Box<open::Native>>,
    writing: writer::Writing,
    session: CancellationToken,
    /// The start did not look at the whole log for missing models.
    unchecked: bool,
    duties: Vec<Arc<dyn Duty>>,
}

/// What a server prints when `Runtime::lost` ends it.
pub const LOST: &str = "the writer lease of the store is lost, and another process can have it. The log tells more. Start this server again";

impl Runtime {
    #[cfg(feature = "native")]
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
        self.writing.lost.clone()
    }
    /// The other servers with the same store. None if the role of this one is
    /// not [`Role::Requests`], because it then works with them on its own.
    #[cfg(feature = "native")]
    pub fn crew(&self) -> Option<Crew> {
        self.native.as_ref()?.crew()
    }
    /// Changes after each outage that this process survived. A commit without
    /// an answer can have reached the store, so read caches again.
    pub fn regained(&self) -> watch::Receiver<u64> {
        self.writing.regained.clone()
    }
    /// Changes when this process loses its store or has it again. The last
    /// value stays after [`Self::lost`].
    pub fn writer(&self) -> watch::Receiver<Writer> {
        self.writing.state.clone()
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
    pub async fn close_within(self, limit: Duration) -> Result<()> {
        let Self {
            client,
            authority,
            session,
            #[cfg(feature = "native")]
            native,
            ..
        } = self;
        session.cancel();
        let began = ph_rt::time::Instant::now();
        let reactor = client.reactor();
        #[cfg(feature = "native")]
        let owner = match native {
            Some(native) => Some(native.stop(limit, reactor).await),
            None => None,
        };
        let limit = limit.saturating_sub(began.elapsed());
        // Without a store, this would only delay the stop.
        let drained = if reactor.store().writable() {
            let running = reactor.clone();
            let stop = CancellationToken::new();
            let stopped = stop.clone();
            // A task of its own, because a long reducer does not yield.
            let writes = ph_rt::spawn(async move {
                let writes = stopped.run_until_cancelled(running.finish());
                writes.await.unwrap_or(Ok(0))
            });
            match ph_rt::time::timeout(limit, writes).await {
                Ok(count) => count.map_err(Into::into).flatten(),
                Err(_) => {
                    reactor.pause_queue();
                    stop.cancel();
                    Ok(0)
                }
            }
        } else {
            Ok(0)
        };
        if let Some(authority) = &authority {
            authority.flush().await;
        }
        #[cfg(feature = "native")]
        if let Some(owner) = owner {
            let released = owner.close().await;
            drained?;
            return Ok(released?);
        }
        let released = reactor.store().close().await;
        drained?;
        Ok(released?)
    }
}
