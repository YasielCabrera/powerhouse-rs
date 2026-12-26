//! The start of a native program: it reads the files, opens the database, takes
//! the lease, and then assembles the runtime.
use crate::{
    CancellationToken, Catalog, Config, Parts, Reactor, Registry, Runtime, Store, load_packages,
    management, owner, writer::Writing,
};
use anyhow::{Result, ensure};
use ph_identity::Records;
use ph_packages::PackageLoader;
use ph_sdk::reactor::SignerTrust;
use serde_json::Value;
use std::{sync::Arc, time::Duration};
use tokio::sync::watch;

/// The name in the log, which filters of operators use.
const LOG: &str = "ph_runtime";

/// What a runtime of [`Builder::open`] has besides its parts.
pub(crate) struct Native {
    pub recipe: Recipe,
    owner: owner::Owner,
    cleanup: Cleanup,
}
impl Native {
    /// Wait until the deletion of receipts ended. The session is over.
    pub async fn stop(mut self) -> owner::Owner {
        let _ = (&mut self.cleanup.task).await;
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
                            tracing::warn!(target: LOG, "accepted writes still wait after the outage: {e:#}");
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
                    Ok(count) => {
                        tracing::debug!(target: LOG, count, "deleted expired job receipts")
                    }
                    Err(e) => {
                        tracing::warn!(target: LOG, "expired job receipts were not deleted: {e:#}")
                    }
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
        let recipe = Recipe {
            config: self.config.clone(),
            registry: self.registry.clone(),
            loader: self.loader.clone(),
            reactor: self.reactor.clone(),
            trust: self.trust.clone(),
        };
        let mut cfg = self.config;
        if self.backend.is_none() {
            cfg.check_storage().await?;
        }
        cfg.prepare_drives()?;
        let models = cfg.models(self.registry, &self.loader).await?;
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
            Runtime::assemble(Parts {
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
            })
            .await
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
        runtime.native = Some(Box::new(Native {
            cleanup: Cleanup::start(
                runtime.reactor().clone(),
                owner.regained(),
                &runtime.session,
            ),
            recipe,
            owner,
        }));
        Ok(runtime)
    }
}
