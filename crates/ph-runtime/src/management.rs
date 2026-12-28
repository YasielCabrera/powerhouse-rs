//! Runtime package activation. Only deployments in the operator's catalog
//! can be selected by remote name. A browser, peer, or GraphQL mutation cannot
//! inject a filesystem path or cause an unreviewed npm install. A server
//! without folders takes the packages that an administrator uploads instead.
use crate::{
    Aside, Catalog, Config, Packages, Reactor, Registry, Store, registry,
    uploads::{Uploads, version_in},
};
use anyhow::{Context, Result, anyhow, bail, ensure};
use futures::future::join_all;
use ph_packages::{
    PackageLoader, PackageManifest, Prepared, Starting, VerifiedPackage, verify, verify_to_start,
};
use ph_store::{Commit, StoreError};
use ph_wire::Fault;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    sync::{
        Arc, RwLock,
        atomic::{AtomicBool, Ordering::Relaxed},
    },
};
use tokio::sync::{Mutex, OwnedMutexGuard};

pub(crate) const STATE: &str = "runtime.packages";
pub(crate) const KEY: &str = "catalog-v1";
/// The topic of `ph_store::changes` that moves with each change of a package.
pub const PACKAGES: &str = "packages";
/// Give the store this list of installed packages before it starts. It keeps
/// its other ones, because its documents can need them.
#[cfg(feature = "native")]
pub(crate) async fn install(store: &dyn Store, mut installed: serde_json::Value) -> Result<()> {
    loop {
        let before = store.get(STATE, KEY).await?;
        let own = before.value.as_ref().and_then(|value| value.as_object());
        if let (Some(own), Some(installed)) = (own, installed.as_object_mut()) {
            for (name, package) in own {
                installed.entry(name).or_insert_with(|| package.clone());
            }
        }
        if before.value.as_ref() == Some(&installed) {
            return Ok(());
        }
        let mut batch = Commit::default();
        batch
            .guard(STATE, KEY, before.revision)
            .put(STATE, KEY, installed.clone());
        match store.commit(batch).await {
            // Another server that starts was faster.
            Err(error) if error.is_conflict() => {}
            result => return Ok(result.map(drop)?),
        }
    }
}
/// Give a store that never had a package the ones of another server, before its
/// first start. `records` comes from [`PackageManager::records`].
pub async fn first_packages(store: &dyn Store, records: Value) -> Result<()> {
    let before = store.get(STATE, KEY).await?;
    if before.revision == 0 {
        let mut batch = Commit::default();
        batch.guard(STATE, KEY, 0).put(STATE, KEY, records);
        store.commit(batch).await?;
    }
    Ok(())
}
/// Whether this store had its first start with packages.
pub async fn knows_packages(store: &dyn Store) -> Result<bool> {
    Ok(store.get(STATE, KEY).await?.revision > 0)
}
/// The most bytes of all installed packages on a server that keeps them only in
/// its memory. A Worker has 128 MB for everything.
const IN_MEMORY: usize = 32 * 1024 * 1024;

fn local_registry() -> String {
    "ph+local://approved".into()
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Approved {
    /// The `powerhouse.json` of the package.
    pub manifest: PathBuf,
    /// The registry that the package came from.
    #[serde(default = "local_registry")]
    pub registry_url: String,
    /// The version to expect.
    #[serde(default)]
    pub version: Option<String>,
    /// The digest to expect. Another package is refused.
    #[serde(default)]
    pub digest: Option<String>,
}
impl Approved {
    pub fn local(manifest: impl Into<PathBuf>) -> Self {
        Self {
            manifest: manifest.into(),
            registry_url: local_registry(),
            version: None,
            digest: None,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Installed {
    pub name: String,
    pub version: Option<String>,
    pub registry_url: String,
    pub installed_at: String,
    pub document_types: BTreeSet<String>,
    pub digest: String,
    pub managed: bool,
}
impl Installed {
    fn entry(package: &VerifiedPackage, source: Option<&Approved>) -> Result<Self> {
        let version = source.and_then(|s| s.version.clone());
        let version = version.or_else(|| version_in(&package.bytes("package.json").ok()?));
        let registry = source.map(|s| s.registry_url.clone());
        Ok(Self {
            managed: source.is_some(),
            ..Self::of(package.manifest(), version, registry)?
        })
    }
    /// A package that an administrator can install.
    pub(crate) fn of(
        manifest: &PackageManifest,
        version: Option<String>,
        registry: Option<String>,
    ) -> Result<Self> {
        let models = manifest
            .models
            .iter()
            .flat_map(|binding| binding.provides());
        Ok(Self {
            name: manifest.name.clone(),
            version,
            registry_url: registry.unwrap_or_else(local_registry),
            installed_at: ph_wire::timestamp(),
            document_types: models.map(|model| model.id.clone()).collect(),
            digest: manifest.digest()?,
            managed: true,
        })
    }
}
/// The registry of a package is only shown, and everybody can read it.
pub(crate) fn label(registry: &str) -> Result<()> {
    let url = url::Url::parse(registry)?;
    ensure!(
        matches!(url.scheme(), "https" | "http" | "ph+local")
            && url.host_str().is_some()
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none(),
        "use a registry label without credentials or query parameters"
    );
    Ok(())
}
/// Whether npm could have a package with this name.
pub(crate) fn is_name(name: &str) -> bool {
    let plain = |c: char| c.is_ascii_alphanumeric() || "@/._-".contains(c);
    !name.is_empty() && name.len() <= 214 && name.chars().all(plain)
}

/// A package that an administrator can install, for a listing.
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Available {
    #[serde(flatten)]
    pub package: Installed,
    /// Whether exactly these files run now.
    pub installed: bool,
}

/// A package whose source changes while the server runs. The server can
/// replace it, and never records it as an installation of the operator.
#[derive(Clone, Debug)]
pub struct Development {
    pub name: String,
    pub manifest: PathBuf,
}

/// Stored documents, waiting work or another package need what a change takes
/// away. A server that starts with the change can open them again.
#[derive(Debug)]
pub struct PackageInUse(String);
impl std::fmt::Display for PackageInUse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "PackageInUseError: {}", self.0)
    }
}
impl std::error::Error for PackageInUse {}

/// What the operator approves in the files of the server.
#[derive(Clone, Debug, Default)]
pub struct Approval {
    /// An administrator can install these while the server runs.
    pub catalog: Vec<Approved>,
    /// Manifests that the server loads when it starts, and only then.
    pub packages: Vec<PathBuf>,
}

pub(crate) type Records = BTreeMap<String, Installed>;
#[derive(Clone)]
struct Source {
    entry: Installed,
    package: Arc<VerifiedPackage>,
    /// Empty for an upload, which has no folder.
    manifest: PathBuf,
    /// The operator named the digest, so another one is an approved update
    /// and not a file that changed by itself.
    pinned: bool,
}
type Sources = BTreeMap<String, Source>;
#[derive(Clone)]
struct State {
    revision: u64,
    records: Records,
    packages: Packages,
}
#[derive(Clone)]
pub struct PackageManager {
    allowed: Arc<RwLock<Sources>>,
    /// Only on a server without folders.
    uploads: Option<Uploads>,
    /// Packages of the host that this start had to leave out for now.
    later: Arc<Packages>,
    /// Packages that were approved for the next start since this one.
    waiting: Arc<RwLock<BTreeSet<String>>>,
    development: Option<String>,
    current: Arc<RwLock<State>>,
    loader: PackageLoader,
    gate: Arc<Mutex<()>>,
    /// The last commit failed, so `current` can be older than the store, now or
    /// later: the commit can arrive after its error. The next one ends this,
    /// because only one of both can succeed.
    unsure: Arc<AtomicBool>,
    store: Arc<dyn Store>,
    strict: bool,
}
pub struct PackageChange {
    _guard: OwnedMutexGuard<()>,
    manager: PackageManager,
    previous: Arc<Registry>,
    next: State,
    /// Models of the old package are not in the new registry.
    removing: bool,
    pub registry: Arc<Registry>,
    /// What runs until the commit, if this replaces or removes a package.
    pub old: Option<Arc<VerifiedPackage>>,
    /// What runs after the commit. A removal has none.
    pub new: Option<Arc<VerifiedPackage>>,
    pub info: Installed,
    /// The parts of the new package share one check while this change exists.
    _starting: Option<Starting>,
    /// The store has this change already, for example from another server.
    stored: bool,
}

/// TypeScript logs at each start which parts of a package do not load.
fn name_missing(package: &VerifiedPackage) {
    for missing in package.missing() {
        tracing::warn!(
            "the package {} runs without its {}: {}",
            package.name,
            missing.part,
            missing.reason
        );
    }
}

fn sources(approved: Vec<Approved>, fixed: &BTreeSet<String>) -> Result<(Sources, Vec<Starting>)> {
    let mut starting = vec![];
    let mut sources = Sources::new();
    for source in approved {
        label(&source.registry_url)?;
        let (package, checked) = verify_to_start(&source.manifest)
            .with_context(|| format!("could not approve {}", source.manifest.display()))?;
        starting.push(checked);
        let package = Arc::new(package);
        let entry = Installed::entry(&package, Some(&source))?;
        ensure!(
            source.digest.as_ref().is_none_or(|d| d == &entry.digest),
            "package digest mismatch: {}",
            entry.name
        );
        ensure!(
            !fixed.contains(&entry.name),
            "package {} is already pinned by startup configuration",
            entry.name
        );
        let name = entry.name.clone();
        let source = Source {
            entry,
            package,
            pinned: source.digest.is_some(),
            manifest: source.manifest,
        };
        let manifest = source.manifest.clone();
        if let Some(other) = sources.insert(name.clone(), source) {
            bail!(
                "the approved packages list {name} twice, with {} and {}. Remove one of them from node.catalog or from ph-packages/catalog.json",
                other.manifest.display(),
                manifest.display()
            );
        }
    }
    Ok((sources, starting))
}

/// The installed uploads by their names, and why one cannot be read.
type Opened = BTreeMap<String, Result<registry::Ready>>;

/// Install what was active before. `opened` is for a server without folders.
/// Nobody can correct it before it starts, so a package that fails stays in the
/// records, and the server runs without it.
fn reopen(
    mut catalog: Catalog,
    sources: &Sources,
    mut opened: Option<Opened>,
    prior: &Records,
    loader: &PackageLoader,
) -> Result<(Catalog, Records)> {
    let mut records = Records::new();
    for package in catalog.packages.iter().chain(&catalog.later) {
        let mut entry = Installed::entry(package, None)?;
        if let Some(old) = prior.get(&entry.name)
            && old.digest == entry.digest
        {
            entry.installed_at = old.installed_at.clone()
        }
        records.insert(entry.name.clone(), entry);
    }
    let mut pending = BTreeMap::new();
    for (name, old) in prior.iter().filter(|(_, p)| p.managed) {
        if records.contains_key(name) {
            // The operator moved it to the packages of every start.
            continue;
        }
        if let Some(upload) = opened.as_mut().and_then(|all| all.remove(name)) {
            records.insert(name.clone(), old.clone());
            match upload {
                Ok(ready) => drop(pending.insert(name.clone(), ready)),
                Err(reason) => catalog.aside.push(Aside {
                    package: name.clone(),
                    reason: reason.context("its stored files cannot be used"),
                }),
            }
            continue;
        }
        let source = sources
            .get(name)
            .with_context(|| format!("restore approved manifest for active package {name}"))?;
        let mut current = source.entry.clone();
        if current.digest == old.digest {
            current.installed_at = old.installed_at.clone();
        } else {
            tracing::info!("package {name} starts with its newly approved files");
        }
        ensure!(
            &current == old || source.pinned,
            "active package pin changed: {name}. If you changed it yourself, approve it again with its digest"
        );
        records.insert(name.clone(), current);
        let ready = (source.package.clone(), Ok(Prepared::default()));
        pending.insert(name.clone(), ready);
    }
    while !pending.is_empty() {
        let ready = pending.iter().find(|(_, (package, _))| {
            let mut pins = package.requires().iter();
            pins.all(|pin| catalog.registry.get(&pin.id, pin.version).is_some())
        });
        let Some(name) = ready.map(|(name, _)| name.clone()) else {
            const MISSING: &str = "missing dependency for an activated package";
            ensure!(opened.is_some(), MISSING);
            let packages = std::mem::take(&mut pending).into_keys();
            catalog.aside.extend(packages.map(|package| Aside {
                package,
                reason: anyhow!(MISSING),
            }));
            break;
        };
        let Some((package, prepared)) = pending.remove(&name) else {
            break;
        };
        let installed = prepared.and_then(|prepared| {
            // The registry stays as it was after an error.
            Ok(loader.install_prepared(&mut catalog.registry, &package, prepared)?)
        });
        match installed {
            Ok(_) => catalog.packages.push(package),
            Err(error) if opened.is_some() => catalog.aside.push(Aside {
                package: name,
                reason: error,
            }),
            Err(error) => return Err(error),
        }
    }
    Ok((catalog, records))
}

impl PackageManager {
    pub(crate) async fn restore(
        cfg: &Config,
        mut catalog: Catalog,
        loader: PackageLoader,
        store: Arc<dyn Store>,
    ) -> Result<(Catalog, Self)> {
        let uploads = catalog.files.take();
        let uploads = uploads.map(|files| Uploads::new(store.clone(), files, catalog.companion));
        let record = store.get(STATE, KEY).await?;
        let prior: Records = record
            .value
            .map(serde_json::from_value)
            .transpose()?
            .unwrap_or_default();
        let approved = cfg.catalog.clone();
        let opened = if catalog.lenient {
            let own = catalog.packages.iter().chain(&catalog.later);
            let fixed: BTreeSet<_> = own.map(|p| &p.name).collect();
            let packages = prior.values();
            let packages = packages.filter(|p| p.managed && !fixed.contains(&p.name));
            let packages = packages.map(async |package| {
                let opened = match &uploads {
                    Some(uploads) => uploads.open(&package.digest).await,
                    None => Err(anyhow!("this server has no storage for packages")),
                };
                let opened = match opened {
                    Ok(opened) => {
                        let prepared = loader.prepare(&opened).await;
                        Ok((opened, prepared))
                    }
                    Err(error) => Err(error),
                };
                (package.name.clone(), opened)
            });
            Some(join_all(packages).await.into_iter().collect::<Opened>())
        } else {
            None
        };
        let development = cfg.development.as_ref().map(|d| d.name.clone());
        let factory = loader.clone();
        let (allowed, mut catalog, mut records, changed) = ph_rt::spawn_blocking(move || {
            let own = catalog.packages.iter().chain(&catalog.later);
            let fixed = own.map(|p| p.name.clone()).collect();
            let (allowed, starting) = sources(approved, &fixed)?;
            let (mut catalog, records) = reopen(catalog, &allowed, opened, &prior, &factory)?;
            catalog.starting.extend(starting);
            let changed = records != prior;
            Ok::<_, anyhow::Error>((allowed, catalog, records, changed))
        })
        .await??;
        for package in &catalog.packages {
            name_missing(package);
        }
        let mut revision = record.revision;
        if changed {
            let mut batch = Commit::default();
            batch
                .guard(STATE, KEY, revision)
                .put(STATE, KEY, json!(records));
            revision = match store.commit(batch).await {
                // Another server of the group starts with the same settings.
                Err(error) if error.is_conflict() => {
                    let record = store.get(STATE, KEY).await?;
                    let found = record.value.map(serde_json::from_value::<Records>);
                    // Each server noted the time of its own start.
                    let found = found.transpose()?.filter(|found| {
                        let mut found = found.clone();
                        for (name, package) in &mut found {
                            if let Some(own) = records.get(name) {
                                package.installed_at.clone_from(&own.installed_at);
                            }
                        }
                        found == records
                    });
                    records = found.context("another server changed the installed packages during this start. Start again, with the same settings for every server")?;
                    record.revision
                }
                // It only reads, so the packages of the settings hold for this
                // process.
                Err(StoreError::Moved(_)) => revision,
                stored => stored?.revisions[0],
            };
        }
        let later = Arc::new(std::mem::take(&mut catalog.later));
        let state = State {
            revision,
            records,
            packages: catalog.packages.clone(),
        };
        Ok((
            catalog,
            Self {
                allowed: Arc::new(RwLock::new(allowed)),
                uploads,
                later,
                waiting: Default::default(),
                development,
                current: Arc::new(RwLock::new(state)),
                loader,
                gate: Default::default(),
                unsure: Default::default(),
                store,
                strict: cfg.strict_models,
            },
        ))
    }
    fn state(&self) -> State {
        self.current
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
    /// Report limits for packages that this host does not have. The name may
    /// have a typing error, and the package then runs with other limits.
    pub(crate) async fn check_names(&self, limited: impl Iterator<Item = &String>) -> Result<()> {
        let mut known: BTreeSet<_> = self.state().records.into_keys().collect();
        let available = self.available().await?.into_iter();
        known.extend(available.map(|entry| entry.package.name));
        for name in limited {
            if !known.contains(name) {
                tracing::warn!(
                    "node.modelLimits.packages names {name}, but this server has no such package"
                );
            }
        }
        Ok(())
    }
    /// Where an administrator uploads packages, if this server takes them.
    pub fn uploads(&self) -> Option<&Uploads> {
        self.uploads.as_ref()
    }
    pub fn installed(&self) -> Vec<Installed> {
        self.state().records.into_values().collect()
    }
    pub fn get(&self, name: &str) -> Option<Installed> {
        self.state().records.remove(name)
    }
    pub fn packages(&self) -> Packages {
        self.state().packages
    }
    /// What an administrator can install: the uploads, and [`Self::offered`].
    pub async fn available(&self) -> Result<Vec<Available>> {
        let mut entries = match &self.uploads {
            Some(uploads) => self.compare(uploads.available().await?),
            None => vec![],
        };
        entries.extend(self.offered());
        Ok(entries)
    }
    /// What the operator approved in the files of the server.
    pub fn offered(&self) -> Vec<Available> {
        let allowed = self.allowed.read().unwrap_or_else(|e| e.into_inner());
        self.compare(allowed.values().map(|source| source.entry.clone()))
    }
    fn compare(&self, entries: impl IntoIterator<Item = Installed>) -> Vec<Available> {
        let installed = self.state().records;
        let entries = entries.into_iter().map(|package| Available {
            installed: installed
                .get(&package.name)
                .is_some_and(|p| p.digest == package.digest),
            package,
        });
        entries.collect()
    }
    fn source(&self, name: &str) -> Option<Source> {
        let allowed = self.allowed.read().unwrap_or_else(|e| e.into_inner());
        allowed.get(name).cloned()
    }
    /// The files that `installPackage` takes for this name.
    async fn installable(&self, name: &str) -> Result<Option<Source>> {
        if let Some(source) = self.source(name) {
            return Ok(Some(source));
        }
        let Some(uploads) = &self.uploads else {
            return Ok(None);
        };
        let Some(entry) = uploads.latest(name).await? else {
            return Ok(None);
        };
        let package = uploads.open(&entry.digest).await?;
        Ok(Some(Source {
            entry,
            package,
            manifest: PathBuf::new(),
            pinned: true,
        }))
    }
    /// The files that the operator approved under this name.
    pub fn approved(&self, name: &str) -> Option<Arc<VerifiedPackage>> {
        Some(self.source(name)?.package)
    }
    /// Whether the package can change while the server runs. The others are
    /// a part of its start.
    pub fn replaceable(&self, name: &str) -> bool {
        self.development.as_deref() == Some(name) || self.get(name).is_some_and(|p| p.managed)
    }
    /// Take over what the operator approved since the start. Nothing changes
    /// if one of the manifests is not valid, and no package changes by itself.
    pub async fn reload(&self, approval: Approval) -> Result<Vec<Available>> {
        let _guard = self.gate.lock().await;
        let records = self.state().records;
        let fixed = records.values().filter(|p| !p.managed);
        let fixed = fixed.map(|p| p.name.clone()).collect();
        let (next, waiting) = ph_rt::spawn_blocking(move || {
            // The next start checks these files. Here only the names matter.
            let names = approval.packages.iter().filter_map(|path| {
                let bytes = std::fs::read(path).ok()?;
                let manifest: serde_json::Value = serde_json::from_slice(&bytes).ok()?;
                Some(manifest["name"].as_str()?.to_owned())
            });
            let names: BTreeSet<_> = names.collect();
            Ok::<_, anyhow::Error>((sources(approval.catalog, &fixed)?.0, names))
        })
        .await??;
        for name in records.values().filter(|p| p.managed).map(|p| &p.name) {
            // An upload needs no approval in a file.
            if self.uploads.is_none() && !next.contains_key(name) && !waiting.contains(name) {
                tracing::warn!(
                    "{name} runs, but it is not approved any more. Uninstall it, because the next start needs its approval"
                );
            }
        }
        *self.allowed.write().unwrap_or_else(|e| e.into_inner()) = next;
        *self.waiting.write().unwrap_or_else(|e| e.into_inner()) = waiting;
        self.available().await
    }

    /// Install an approved package, or replace the files that run by the ones
    /// that the operator approved since. Nothing changes if `accepts` refuses the
    /// package.
    pub async fn install(
        &self,
        reactor: &Reactor,
        name: &str,
        registry: Option<&str>,
        accepts: impl Fn(&VerifiedPackage) -> Result<()>,
    ) -> Result<PackageChange> {
        let guard = self.gate.clone().lock_owned().await;
        let source = self.installable(name).await?;
        let current = self.get(name);
        let waits = {
            let waiting = self.waiting.read().unwrap_or_else(|e| e.into_inner());
            waiting.contains(name) && current.as_ref().is_none_or(|p| p.managed)
        };
        ensure!(
            source.is_some() || !waits,
            Fault::BAD_USER_INPUT.because(format!(
                "PackageNeedsRestartError: {name} is approved for the start of the server, and not for a change while it runs. Restart the server to load it"
            ))
        );
        if let Some(current) = &current {
            let update = source.as_ref().is_some_and(|source| {
                let new = source.entry.digest != current.digest || !self.runs(name);
                current.managed && source.pinned && new
            });
            ensure!(
                update,
                Fault::BAD_USER_INPUT.because("PackageAlreadyInstalledError")
            );
        }
        let source = source.with_context(|| not_approved(name, self.uploads.is_some()))?;
        let place = &source.entry.registry_url;
        ensure!(
            registry.is_none_or(|url| url.trim_end_matches('/') == place.trim_end_matches('/')),
            Fault::BAD_USER_INPUT.because(format!(
                "PackageNotApprovedError: the operator approved {name} from {place}"
            ))
        );
        self.fits(name, &source.package)?;
        accepts(&source.package)?;
        let mut info = source.entry.clone();
        info.installed_at = ph_wire::timestamp();
        self.stage(guard, reactor, info, Some(source.package)).await
    }
    /// Whether the memory has a place for this package beside the others.
    fn fits(&self, name: &str, package: &VerifiedPackage) -> Result<()> {
        let mut all = self.packages();
        all.retain(|other| other.name != name);
        let bytes: usize = all.iter().map(|other| other.memory()).sum();
        let bytes = bytes + package.memory();
        ensure!(
            bytes <= IN_MEMORY,
            Fault::BAD_USER_INPUT.because(format!(
                "with {name}, the installed packages have {bytes} bytes, and this server has room for {IN_MEMORY}. Uninstall another package first"
            ))
        );
        Ok(())
    }
    fn runs(&self, name: &str) -> bool {
        self.packages().iter().any(|package| package.name == name)
    }
    fn of_host(&self, name: &str) -> Option<&Arc<VerifiedPackage>> {
        self.later.iter().find(|package| package.name == name)
    }
    /// The installed packages that this start runs without, because it could
    /// not read or install them.
    pub fn aside(&self) -> Vec<String> {
        let mut names = self.installed();
        names.retain(|package| {
            let can = package.managed || self.of_host(&package.name).is_some();
            can && !self.runs(&package.name)
        });
        names.into_iter().map(|package| package.name).collect()
    }
    /// Try to run one of [`PackageManager::aside`] after all, for example when
    /// the storage of the files answers again. None if it runs already.
    pub async fn repair(&self, reactor: &Reactor, name: &str) -> Result<Option<PackageChange>> {
        let guard = self.gate.clone().lock_owned().await;
        let (Some(info), false) = (self.get(name), self.runs(name)) else {
            return Ok(None);
        };
        let package = match (self.of_host(name), &self.uploads) {
            (Some(package), _) => package.clone(),
            (None, Some(uploads)) => uploads.open(&info.digest).await?,
            (None, None) => return Ok(None),
        };
        self.fits(name, &package)?;
        let change = self.stage(guard, reactor, info, Some(package)).await?;
        // The store has it already.
        Ok(Some(change.stored()))
    }
    /// The next change that another server with the same store made, or one of
    /// this server without an answer of the store. None if this server has all
    /// of them.
    pub async fn follow(&self, reactor: &Reactor) -> Result<Option<PackageChange>> {
        if reactor.store().shared().is_none() && !self.unsure.load(Relaxed) {
            return Ok(None);
        }
        let guard = self.gate.clone().lock_owned().await;
        let record = self.store.get(STATE, KEY).await?;
        if record.revision == self.state().revision {
            return Ok(None);
        }
        let stored = record.value.map(serde_json::from_value::<Records>);
        let stored = stored.transpose()?.unwrap_or_default();
        if let Some(change) = self.towards(guard, reactor, &stored).await? {
            return Ok(Some(change.stored()));
        }
        let mut current = self.current.write().unwrap_or_else(|e| e.into_inner());
        current.revision = record.revision;
        self.unsure.store(false, Relaxed);
        Ok(None)
    }
    /// What an administrator installed here, for [`Self::take`].
    pub fn records(&self) -> Value {
        let mut records = self.state().records;
        records.retain(|_, package| package.managed);
        json!(records)
    }
    /// The next change that leads to the installed packages of another server,
    /// which has its own store. `records` comes from its [`Self::records`].
    pub async fn take(&self, reactor: &Reactor, records: &Value) -> Result<Option<PackageChange>> {
        let guard = self.gate.clone().lock_owned().await;
        let records = Records::deserialize(records)?;
        self.towards(guard, reactor, &records).await
    }
    async fn towards(
        &self,
        guard: OwnedMutexGuard<()>,
        reactor: &Reactor,
        wanted: &Records,
    ) -> Result<Option<PackageChange>> {
        let own = self.state();
        let mut gone = own.records.values().filter(|p| p.managed);
        if let Some(gone) = gone.find(|p| !wanted.contains_key(&p.name)) {
            let change = self.stage(guard, reactor, gone.clone(), None);
            return change.await.map(Some);
        }
        let news = wanted.values().filter(|p| p.managed);
        for package in news {
            let known = own.records.get(&package.name);
            // One that this server loads when it starts stays as it is.
            if known.is_some_and(|p| !p.managed || p.digest == package.digest) {
                continue;
            }
            let source = self.source(&package.name);
            let source = source.filter(|source| source.entry.digest == package.digest);
            let new = match (source, &self.uploads) {
                (Some(source), _) => source.package,
                (None, Some(uploads)) => uploads.open(&package.digest).await?,
                (None, None) => bail!(
                    "another server installed {}, and this server has no approval for the same files. Approve them here too",
                    package.name
                ),
            };
            let change = self.stage(guard, reactor, package.clone(), Some(new));
            return change.await.map(Some);
        }
        Ok(None)
    }
    /// Whether the store names these files for the package. The batch then only
    /// commits while it does.
    pub async fn is_current(&self, name: &str, digest: &str, batch: &mut Commit) -> Result<bool> {
        let record = self.store.get(STATE, KEY).await?;
        let stored = record.value.map(serde_json::from_value::<Records>);
        let stored = stored.transpose()?.unwrap_or_default();
        batch.guard(STATE, KEY, record.revision);
        Ok(stored.get(name).is_some_and(|p| p.digest == digest))
    }
    pub async fn uninstall(&self, reactor: &Reactor, name: &str) -> Result<PackageChange> {
        let guard = self.gate.clone().lock_owned().await;
        let info = self.get(name).context("PackageNotInstalledError")?;
        ensure!(
            info.managed,
            Fault::BAD_USER_INPUT.because(format!(
                "PackagePinnedError: the server loads {name} when it starts. Remove its manifest from node.packages or from packages in ph-packages/catalog.json, and restart the server"
            ))
        );
        self.stage(guard, reactor, info, None).await
    }
    /// Replace the package that is under development by a new build. None if
    /// the build is the one that runs.
    pub async fn develop(
        &self,
        reactor: &Reactor,
        manifest: &Path,
    ) -> Result<Option<PackageChange>> {
        let guard = self.gate.clone().lock_owned().await;
        let manifest = manifest.to_owned();
        let package = ph_rt::spawn_blocking(move || verify(&manifest)).await??;
        let name = self.development.as_ref();
        ensure!(
            name == Some(&package.name),
            "{} is not the package under development",
            package.name
        );
        let info = Installed::entry(&package, None)?;
        if self
            .get(&package.name)
            .is_some_and(|p| p.digest == info.digest)
        {
            return Ok(None);
        }
        self.stage(guard, reactor, info, Some(Arc::new(package)))
            .await
            .map(Some)
    }
    /// Prepare the registry in which `new` takes the place of the package with
    /// this name. Without `new` the package leaves.
    async fn stage(
        &self,
        guard: OwnedMutexGuard<()>,
        reactor: &Reactor,
        info: Installed,
        new: Option<Arc<VerifiedPackage>>,
    ) -> Result<PackageChange> {
        let mut next = self.state();
        let old = next.packages.iter().position(|p| p.name == info.name);
        let old = old.map(|index| next.packages.remove(index));
        let provided: BTreeSet<_> = new.iter().flat_map(|p| p.models()).collect();
        let lost = old.iter().flat_map(|p| p.models());
        let lost: BTreeSet<_> = lost.filter(|pin| !provided.contains(pin)).collect();
        for p in &next.packages {
            if p.requires().iter().any(|pin| lost.contains(pin)) {
                bail!(PackageInUse(format!("required by {}", p.name)))
            }
        }
        let keys = |package: &Option<Arc<VerifiedPackage>>| -> BTreeSet<(String, u32)> {
            let models = package.iter().flat_map(|p| p.models());
            models.map(|m| (m.id.clone(), m.version)).collect()
        };
        let before = keys(&old);
        let removing = !before.is_subset(&keys(&new));
        let previous = reactor.registry();
        let mut registry = Registry::new();
        registry.register_all(
            previous
                .iter()
                .filter(|m| !before.contains(&(m.id().to_owned(), m.version())))
                .cloned(),
        )?;
        let starting = new.as_ref().map(|package| package.starting());
        if let Some(package) = &new {
            let loader = self.loader.clone();
            let prepared = loader.prepare(package).await?;
            let draft = package.clone();
            registry = ph_rt::spawn_blocking(move || {
                draft.recheck()?;
                loader.install_prepared(&mut registry, &draft, prepared)?;
                Ok::<_, anyhow::Error>(registry)
            })
            .await??;
            name_missing(package);
            next.packages.push(package.clone());
            next.records.insert(info.name.clone(), info.clone());
        } else {
            next.records.remove(&info.name);
        }
        Ok(PackageChange {
            _guard: guard,
            manager: self.clone(),
            previous,
            registry: Arc::new(registry),
            next,
            old,
            new,
            info,
            removing,
            _starting: starting,
            stored: false,
        })
    }
}

/// Say how the operator approves a package.
fn not_approved(name: &str, uploads: bool) -> Fault {
    let name = if is_name(name) { name } else { "NAME" };
    let how = match uploads {
        true => format!(
            "nobody uploaded {name} to this server. Run `ph-rs install {name} --url` with the address of this server"
        ),
        // Only somebody on the machine can do it.
        false => format!(
            "this server never downloads packages. To approve {name}, run `ph-rs package add {name}` on the machine of the server. Then call reloadPackages and install it again"
        ),
    };
    Fault::BAD_USER_INPUT.because(format!("PackageNotApprovedError: {how}"))
}

impl PackageChange {
    pub fn previous(&self) -> &Registry {
        &self.previous
    }
    /// The store has this change already.
    fn stored(mut self) -> Self {
        self.stored = true;
        self
    }
    /// Whether another server made this change.
    pub fn is_stored(&self) -> bool {
        self.stored
    }
    /// Persist pins and membership atomically. The synchronous publication
    /// callback is used by Switchboard to expose precompiled routes immediately
    /// after the durable commit. Recheck caller authorization before committing.
    pub async fn commit(
        self,
        reactor: &Reactor,
        authorize: impl FnOnce() -> Result<()>,
        publish: impl FnOnce(),
    ) -> Result<Installed> {
        let nothing = async { Ok(Commit::default()) };
        self.commit_with(reactor, nothing, authorize, publish).await
    }
    /// The same, and `more` changes other records with it. A change that the
    /// store has already does not ask for them.
    pub async fn commit_with(
        mut self,
        reactor: &Reactor,
        more: impl Future<Output = Result<Commit>>,
        authorize: impl FnOnce() -> Result<()>,
        publish: impl FnOnce(),
    ) -> Result<Installed> {
        ensure!(
            Arc::ptr_eq(reactor.store(), &self.manager.store),
            "different deployment owner"
        );
        let lock = reactor.model_update(&self.previous, self.removing).await;
        let mut lock = lock.context(PackageInUse("it cannot change now".into()))?;
        if self.stored {
            authorize()?;
            lock.publish(self.registry);
            let current = self.manager.current.write();
            *current.unwrap_or_else(|e| e.into_inner()) = self.next;
            publish();
            warn_of_held(reactor);
            return Ok(self.info);
        }
        // The operator of a server with folders takes a used package away by a
        // start without it. A server without folders has only this way, and an
        // administrator can install the upload again.
        let leaves = self.new.is_none() && self.manager.uploads.is_some();
        let policy = ph_sdk::ModelPolicy {
            strict: self.manager.strict,
            previous: match leaves {
                true => Default::default(),
                false => ph_sdk::model_set(&self.previous),
            },
            limit: None,
        };
        let (mut batch, report) =
            ph_sdk::compare_models(self.manager.store.as_ref(), &self.registry, &policy)
                .await
                .context(PackageInUse("history must stay replayable".into()))?;
        batch
            .guard(STATE, KEY, self.next.revision)
            .put(STATE, KEY, json!(self.next.records));
        let place = batch.changes.len() - 1;
        batch.with_records(more.await?);
        authorize()?;
        let store = self.manager.store.as_ref();
        let committed = match store.shared() {
            Some(_) => {
                let news = [(PACKAGES, json!(self.info.name))];
                ph_store::changes::commit(store, batch, &news).await
            }
            None => store.commit(batch).await,
        };
        // The store can have this change without an answer, or an earlier one.
        self.manager.unsure.store(committed.is_err(), Relaxed);
        self.next.revision = committed?.revisions[place];
        lock.publish(self.registry);
        *self
            .manager
            .current
            .write()
            .unwrap_or_else(|e| e.into_inner()) = self.next;
        publish();
        crate::registry::log_changes(&report);
        warn_of_held(reactor);
        Ok(self.info)
    }
}
/// Only a start can run these writes, in the order in which they came.
fn warn_of_held(reactor: &Reactor) {
    let held = reactor.held_writes();
    if held > 0 {
        tracing::warn!(
            held,
            "accepted writes still wait for a missing model. Restart the server after its package is installed"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn another_store_keeps_the_packages_that_its_documents_need() -> Result<()> {
        let store = ph_store::MemoryStore::default();
        install(&store, json!({"notes": 1, "plans": 1})).await?;
        install(&store, json!({"plans": 2, "tasks": 1})).await?;
        let found = store.get(STATE, KEY).await?.value;
        assert_eq!(found, Some(json!({"notes": 1, "plans": 2, "tasks": 1})));
        Ok(())
    }
}
