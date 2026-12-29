//! The part of a start that needs no disk, no process and no lease. A native
//! program does the rest before it, in `Builder::open`.
use crate::{
    AppKey, Aside, CancellationToken, Catalog, Claims, Client, Config, Credentials, DriveReport,
    IdentityStore, Instances, Reactor, Registry, Runtime, Store, authority,
    management::PackageManager, registry, writer::Writing,
};
use anyhow::Result;
use futures::future::join_all;
use ph_identity::{Authority, IssuedCredentials, Records};
use ph_packages::{PackageFiles, PackageLoader, VerifiedPackage};
use ph_sdk::reactor::SignerTrust;
use serde_json::Value;
use std::{path::PathBuf, sync::Arc, time::Duration};

/// What a runtime consists of. The host makes each part in its own way.
pub struct Parts {
    /// The open store. Nobody else may write to it as long as the runtime is
    /// open. `Builder::open` holds a lease for this. A host that never runs
    /// twice at a time, such as a Durable Object, needs none.
    pub store: Arc<dyn Store>,
    /// The key that signs for this server.
    pub key: AppKey,
    /// The account that the key acts for.
    pub claims: Claims,
    /// The credentials of others that this server accepts.
    pub credentials: Credentials,
    pub models: Catalog,
    /// Runs the code of the packages that change while the server runs.
    pub loader: PackageLoader,
    /// What names a database, the lease or the records in memory has no effect
    /// here.
    pub settings: Config,
    /// The settings win over these, where they have a value.
    pub reactor: ph_reactor::Config,
    /// The remote service that confirms credentials.
    pub authority: Option<Authority>,
    /// Credentials for operations of earlier signers.
    pub historical: IssuedCredentials,
    /// Decides which account a key signs for, in place of the credentials and
    /// the authority.
    pub trust: Option<Arc<dyn SignerTrust>>,
    /// Where the owner and the kept credentials are.
    pub records: Records,
    /// For a host where a panic or a full memory ends the whole program. The
    /// reactor then finds the work that does this, and sets it aside.
    pub restarts: Option<Arc<dyn ph_reactor::Restarts>>,
    /// The file of the account, if a change of it ends the session.
    pub(crate) member: Option<PathBuf>,
}

/// The models that a host brings with it.
#[derive(Default)]
pub struct Models {
    /// Models that are compiled into the program.
    pub registry: Registry,
    /// Packages from another storage than a folder.
    pub packages: Vec<VerifiedPackage>,
    /// Without this list, a package that does not fit stops the start. With
    /// it, the server runs without such a package, and the host can begin the
    /// list with the ones that it could not read.
    pub aside: Option<Vec<Aside>>,
    /// Lets administrators upload packages, which then live in this storage.
    /// Only for a host that runs their code apart from the server. One that
    /// could not be read stays installed, and [`PackageManager::repair`] tries
    /// it again.
    pub files: Option<Arc<dyn PackageFiles>>,
    /// Whether that host has a companion for code that needs Node.
    pub companion: bool,
    /// Runs the code of packages. The settings add their limits.
    pub loader: PackageLoader,
}

impl Parts {
    /// The parts of a server that has everything in this store, except its
    /// secrets. These are the key, see [`AppKey::from_key_pair`], and perhaps
    /// the signed credential of its account. Without `account` the one in the
    /// store counts. `registry` has the models of the host, and the settings
    /// add the bundled ones.
    pub async fn in_store(
        store: Arc<dyn Store>,
        key: AppKey,
        account: Option<Value>,
        registry: Registry,
        settings: Config,
    ) -> Result<Self> {
        let models = Models {
            registry,
            ..Default::default()
        };
        Self::with_models(store, key, account, models, settings).await
    }

    /// The same as [`Parts::in_store`], with packages of the host.
    pub async fn with_models(
        store: Arc<dyn Store>,
        key: AppKey,
        account: Option<Value>,
        models: Models,
        mut settings: Config,
    ) -> Result<Self> {
        settings.identity_store = IdentityStore::Store;
        settings.validate()?;
        settings.prepare_drives()?;
        let loader = settings.adapt(models.loader.clone());
        let models = settings.models(models, &loader).await?;
        let (authority, historical) = settings.signers()?;
        let (claims, credentials) = settings.identity_in(&key, store.clone(), account).await?;
        Ok(Self {
            records: Records::Store(store.clone()),
            store,
            key,
            claims,
            credentials,
            models,
            loader,
            settings,
            reactor: Default::default(),
            authority,
            historical,
            trust: None,
            restarts: None,
            member: None,
        })
    }
}

impl Config {
    /// Resolve the declared drives, and offer the model that they need.
    pub(crate) fn prepare_drives(&mut self) -> Result<()> {
        self.drives = self.resolve_drives()?;
        self.document_drive |= self
            .drives
            .iter()
            .any(|drive| drive.model() == ph_system_models::document_drive::ID);
        Ok(())
    }
    /// What runs the code of packages with these settings.
    #[cfg(feature = "native")]
    pub(crate) fn loader(&self) -> PackageLoader {
        self.adapt(PackageLoader::default())
    }
    /// Give this one the choices of the settings.
    fn adapt(&self, mut loader: PackageLoader) -> PackageLoader {
        if cfg!(not(feature = "native")) {
            // This host starts no process.
            loader.node = None;
        }
        if let (Some(runtime), Some(node)) = (&self.node_binary, loader.node.as_mut()) {
            node.node = runtime.as_os_str().to_owned();
        }
        loader.limits = self.model_limits.clone();
        loader
    }
    pub(crate) async fn models(&self, models: Models, loader: &PackageLoader) -> Result<Catalog> {
        let (settings, loader) = (self.clone(), loader.clone());
        let Models {
            registry,
            packages,
            aside,
            files,
            companion,
            loader: _,
        } = models;
        let packages = packages.into_iter().map(async |package| {
            let package = Arc::new(package);
            let prepared = loader.prepare(&package).await;
            (package, prepared)
        });
        let packages = join_all(packages).await;
        let load = move || registry::load(&settings, registry, packages, aside, &loader);
        let mut catalog = ph_rt::spawn_blocking(load).await??;
        catalog.files = files;
        catalog.companion = companion;
        Ok(catalog)
    }
    /// Who confirms the signers: the remote service, and the credentials for
    /// earlier operations.
    pub(crate) fn signers(&self) -> Result<(Option<Authority>, IssuedCredentials)> {
        let authority = self.renown.as_ref().map(|renown| renown.authority());
        let authority = authority.transpose()?;
        let historical = IssuedCredentials::default();
        for file in &self.issued_credentials {
            let json: Value = serde_json::from_slice(&std::fs::read(file)?)?;
            if let Some(items) = json.as_array() {
                for item in items {
                    historical.record(item)?;
                }
            } else {
                historical.record(&json)?;
            }
        }
        Ok((authority, historical))
    }
    fn reactor(&self, mut settings: ph_reactor::Config) -> Result<ph_reactor::Config> {
        if self.protocol.feature_flags.is_some() {
            settings.replay = self.protocol.resolve()?;
        }
        settings.keyframes = self.keyframes.clone();
        if let Some(workers) = self.workers {
            settings.executors = workers.max(1);
        }
        settings.projection_worker |= self.projection_worker;
        if let Some(limit) = self.max_rewind {
            settings.max_rewind = limit;
        }
        self.limits.apply(&mut settings);
        settings.settings = self.place;
        // A state in memory says nothing about the commits of other servers.
        settings.state_cache = match self.instances {
            Instances::One => (self.state_cache_mb as usize).saturating_mul(1024 * 1024),
            Instances::Many => 0,
        };
        settings.job_retention = (self.job_retention_days > 0)
            .then(|| Duration::from_secs(u64::from(self.job_retention_days) * 24 * 60 * 60));
        settings.withhold_uninitialized |= self.withhold_uninitialized;
        Ok(settings)
    }
}

impl Runtime {
    /// Build the reactor from these parts: check the profile and the models of
    /// the store, run the accepted writes that wait in it, and create the
    /// declared drives. After an error the store is still open, and the reactor
    /// begins no other job.
    ///
    /// This starts no background work, because a serverless host sleeps between
    /// two requests. The host runs [`Runtime::duties`]. A runtime of
    /// `Builder::open` does it by itself.
    pub async fn assemble(parts: Parts) -> Result<Self> {
        // This future is too large for the stack of the caller.
        Box::pin(assemble(parts)).await
    }
}

async fn assemble(parts: Parts) -> Result<Runtime> {
    let Parts {
        store,
        key,
        claims,
        credentials,
        models,
        loader,
        settings: cfg,
        reactor,
        authority,
        historical,
        trust,
        records,
        member,
        restarts,
    } = parts;
    let (catalog, manager) = PackageManager::restore(&cfg, models, loader, store.clone()).await?;
    for aside in &catalog.aside {
        tracing::error!("{aside}");
    }
    let settings = cfg.reactor(reactor)?;
    let trust = trust.unwrap_or_else(|| {
        Arc::new(authority::Trust {
            own: claims.clone(),
            local: cfg.renown_directory.as_ref().map(|_| credentials.clone()),
            strict: cfg.require_credentials,
            enforced: settings.replay.auth_enforcement,
            historical,
            remote: authority.clone(),
        })
    });
    let mut builder = Reactor::builder(catalog.registry)
        .identity(cfg.signing_identity(&key, &claims))
        .config(settings)
        .trust(trust)
        .store(store);
    if let Some(host) = restarts {
        builder = builder.restarts(host);
    }
    let reactor = builder.build()?;
    let session = CancellationToken::new();
    let reactor = cfg.session(&reactor, &key, &claims, &session, member);
    let started = resume(&cfg, &reactor, &manager).await;
    let (client, drives, unchecked) = started.inspect_err(|_| reactor.pause_queue())?;
    let mut runtime = Runtime {
        client,
        drives,
        packages: catalog.packages,
        starting: catalog.starting,
        aside: catalog.aside,
        manager,
        credentials,
        authority,
        records,
        key,
        account: claims,
        config: cfg,
        #[cfg(feature = "native")]
        native: None,
        writing: Writing::alone(),
        session,
        unchecked,
        duties: vec![],
    };
    runtime.duties = runtime.background();
    Ok(runtime)
}

/// How many operations and documents a start reads to find missing models.
const MODEL_ROWS: u32 = 64;

/// Go on with what the store has.
async fn resume(
    cfg: &Config,
    reactor: &Reactor,
    manager: &PackageManager,
) -> Result<(Client, DriveReport, bool)> {
    reactor.verify_profile().await?;
    let policy = ph_sdk::ModelPolicy {
        strict: cfg.strict_models,
        // The duty `Models` reads the rest.
        limit: Some(MODEL_ROWS),
        ..Default::default()
    };
    let report = ph_sdk::check_models(reactor, &policy).await?;
    registry::log_changes(&report);
    registry::log_missing(&report, cfg.examples);
    let closed = reactor.store().moved_to().is_some();
    if !closed {
        reactor.recover_at_start().await?;
    }
    if cfg.rebuild && !closed {
        reactor.recover().await?;
        reactor.rebuild_all().await?;
    }
    let limited = cfg.model_limits.packages.keys();
    manager.check_names(limited).await?;
    let client = Client::new(reactor.clone());
    let drives = cfg.provision(&client).await?;
    Ok((client, drives, report.partial))
}
