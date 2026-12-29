//! The start of a native program: it reads the files, opens the database, takes
//! the lease, and then assembles the runtime.
use crate::{
    CancellationToken, Catalog, Config, Crew, Instances, Models, Parts, Registry, Role, Runtime,
    Store,
    fleet::{Fleet, LEASE, Shared},
    instances, load_packages, management,
    owner::{self, Sharing},
    writer::Writing,
};
use anyhow::{Result, ensure};
use ph_identity::Records;
use ph_packages::PackageLoader;
use ph_rt::duty::{self, Place};
use ph_sdk::reactor::SignerTrust;
use serde_json::Value;
use std::{sync::Arc, time::Duration};

/// The name in the log, which filters of operators use.
const LOG: &str = "ph_runtime";

/// What a runtime of [`Builder::open`] has besides its parts.
pub(crate) struct Native {
    pub recipe: Recipe,
    owner: owner::Owner,
    background: Background,
    fleet: Option<Watch>,
}
impl Native {
    pub fn crew(&self) -> Option<Crew> {
        self.fleet.as_ref()?.crew.clone()
    }
    /// End the background work, and wait until its last commit is done. A
    /// document with many accepted writes can need longer than `limit`. Then
    /// the queue is paused, and the rest stays for the next start.
    pub async fn stop(mut self, limit: Duration, reactor: &ph_reactor::Reactor) -> owner::Owner {
        self.background.stop.cancel();
        let ended = tokio::time::timeout(limit, &mut self.background.task);
        if ended.await.is_err() {
            reactor.pause_queue();
        }
        // The duties of the server that uses this runtime ended before it.
        self.fleet = None;
        self.owner
    }
}

/// What a runtime was built with, to open another store in the same way.
pub(crate) struct Recipe {
    pub config: Config,
    pub registry: Registry,
    pub loader: PackageLoader,
    pub reactor: ph_reactor::Config,
    pub trust: Option<Arc<dyn SignerTrust>>,
}

/// Runs the duties of the runtime while it is open. A stop ends them before the
/// next commit, never inside one.
struct Background {
    task: tokio::task::JoinHandle<()>,
    stop: CancellationToken,
}
/// Looks after the other instances until it is dropped.
struct Watch {
    stop: CancellationToken,
    crew: Option<Crew>,
}
impl Watch {
    fn start(runtime: &Runtime, owner: &owner::Owner) -> Self {
        let stop = CancellationToken::new();
        let fleet = Fleet::new(owner.guarded());
        let reactor = runtime.reactor();
        let crew = (runtime.config.role == Role::Requests)
            .then(|| Crew::new(fleet.clone(), reactor.clone()));
        if crew.is_none() {
            let turns = Shared(fleet.clone());
            reactor.growth().share(Arc::new(turns));
        }
        tokio::spawn(fleet.run(reactor.clone(), crew.is_none(), stop.clone()));
        Self { stop, crew }
    }
}
impl Drop for Watch {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}
impl Background {
    /// A program with a short life leaves the old receipts alone. A trial does
    /// too, because its store goes away and a page of them can need much memory.
    const FIRST: Duration = Duration::from_secs(60);

    fn start(runtime: &Runtime, trial: bool) -> Self {
        let stop = CancellationToken::new();
        let changes = runtime.reactor().growth().clone();
        let all = runtime.background().into_iter();
        // Those that wait for a call are in `Runtime::duties`.
        let own = all
            .filter(|duty| runtime.config.role != Role::Requests || duty.place() == Place::Process)
            .filter(|duty| !trial || duty.name() != crate::background::RECEIPTS);
        let runs = own.map(|duty| {
            let (stop, changes) = (stop.clone(), changes.clone());
            async move {
                let first = tokio::time::sleep(Self::FIRST);
                let waits = duty.name() == crate::background::RECEIPTS;
                if waits && stop.run_until_cancelled(first).await.is_none() {
                    return;
                }
                if let Err(e) = duty::run(&*duty, &changes, &stop).await {
                    tracing::error!(target: LOG, "{} ended: {e:#}", duty.name());
                }
            }
        });
        let task = futures::future::join_all(runs);
        Self {
            task: tokio::spawn(async { drop(task.await) }),
            stop,
        }
    }
}
impl Drop for Background {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}
pub struct Builder {
    pub config: Config,
    pub registry: Registry,
    pub loader: PackageLoader,
    pub backend: Option<Arc<dyn Store>>,
    pub reactor: ph_reactor::Config,
    pub(crate) trust: Option<Arc<dyn SignerTrust>>,
    pub(crate) wait: owner::Wait,
    /// The installed packages of another store, for this one.
    pub(crate) installed: Option<Value>,
    pub(crate) trial: bool,
}
impl Builder {
    pub fn new(config: Config) -> Self {
        Self {
            registry: Registry::new(),
            loader: config.loader(),
            config,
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
    pub fn trust(mut self, trust: impl SignerTrust + 'static) -> Self {
        self.trust = Some(Arc::new(trust));
        self
    }
    /// Open a copy of a store only to check it. An identity in the store stays
    /// out of the trial, and the files of the data folder stay where they are.
    /// No other server uses the copy.
    pub fn trial(mut self) -> Self {
        self.trial = true;
        self.config.instances = Instances::One;
        self.config.role = Role::All;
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
        let recipe = Recipe {
            config: self.config.clone(),
            registry: self.registry.clone(),
            loader: self.loader.clone(),
            reactor: self.reactor.clone(),
            trust: self.trust.clone(),
        };
        let mut cfg = self.config;
        if self.backend.is_none() {
            ensure!(
                cfg.instances == Instances::One || cfg.postgres_env.is_some(),
                instances::POSTGRES
            );
            cfg.check_storage().await?;
        }
        cfg.prepare_drives()?;
        let models = Models {
            registry: self.registry,
            ..Default::default()
        };
        let models = cfg.models(models, &self.loader).await?;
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
        let (authority, historical) = cfg.signers()?;
        // A store in memory has its records there already.
        let many = cfg.instances == Instances::Many;
        let megabytes = match &self.backend {
            None if cfg.memory => 0,
            // Another server can change every record.
            _ if many => 0,
            _ => cfg.record_cache_mb.unwrap_or(32),
        };
        let records = (megabytes as usize).saturating_mul(1024 * 1024);
        let (backend, place) = match self.backend {
            Some(store) => {
                let name = "the store".into();
                (store, owner::Place { name, lock: None })
            }
            None => (cfg.database().await?, cfg.place()),
        };
        ensure!(!many || backend.takes_many(), instances::POSTGRES);
        let (lease_ms, sharing) = match many {
            // The others go on with the work of this one soon after its end.
            true => {
                let lease_ms = cfg.lease_ms.min(LEASE.as_millis() as u64);
                (lease_ms, Sharing::Many(cfg.role))
            }
            false => (cfg.lease_ms, Sharing::One),
        };
        let trial = self.trial;
        let owner = owner::Owner::acquire(backend, place, lease_ms, records, self.wait, sharing);
        let owner = owner.await?;
        let started = async {
            let (claims, credentials) = match local {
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
            // This start could have waited for `identity rotate`.
            ensure!(
                cfg.memory || cfg.signing_key()?.did() == key.did(),
                "the signing key changed during this start. Start again"
            );
            let records = match cfg.stores_identity() {
                true => Records::Store(owner.store()),
                false => Records::Folder(cfg.data_dir.clone()),
            };
            let runtime = Runtime::assemble(Parts {
                store: owner.store(),
                key,
                claims,
                credentials,
                models,
                loader: self.loader,
                member: cfg.member(),
                settings: cfg,
                reactor: self.reactor,
                authority,
                historical,
                trust: self.trust,
                records,
                restarts: None,
            })
            .await?;
            if many {
                // The news begin here, so a subscriber gets every event after
                // its call, also before the fleet looks for the first time.
                let head = runtime.store().head().await?;
                runtime.reactor().report_news(Some(head)).await?;
            }
            Ok(runtime)
        }
        .await;
        let mut runtime = match started {
            Ok(runtime) => runtime,
            Err(e) => {
                let _ = owner.close().await;
                return Err(e);
            }
        };
        runtime.writing = Writing::with(owner.lost(), owner.regained(), owner.state());
        let role = runtime.config.role;
        let waits = |duty: &Arc<dyn duty::Duty>| duty.place() == Place::Store;
        runtime
            .duties
            .retain(|duty| role == Role::Requests && waits(duty));
        // The duties wait for their turn from the first moment.
        let fleet = many.then(|| Watch::start(&runtime, &owner));
        runtime.native = Some(Box::new(Native {
            fleet,
            background: Background::start(&runtime, trial),
            recipe,
            owner,
        }));
        Ok(runtime)
    }
}
