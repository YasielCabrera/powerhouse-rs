//! Runtime package activation. Only deployments in the operator's catalog
//! can be selected by remote name. A browser, peer, or GraphQL mutation cannot
//! inject a filesystem path or cause an unreviewed npm install.
use crate::{Catalog, Config, Packages, Reactor, Registry, Store};
use anyhow::{Context, Result, bail, ensure};
use ph_packages::{PackageLoader, Starting, VerifiedPackage, verify, verify_to_start};
use ph_store::Commit;
use ph_wire::Fault;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    sync::{Arc, RwLock},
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
        let version = source.and_then(|s| s.version.clone()).or_else(|| {
            let data: serde_json::Value =
                serde_json::from_slice(package.bytes("package.json").ok()?).ok()?;
            data["version"].as_str().map(str::to_owned)
        });
        Ok(Self {
            name: package.name.clone(),
            version,
            registry_url: source.map_or_else(local_registry, |s| s.registry_url.clone()),
            installed_at: ph_wire::timestamp(),
            document_types: package.models().map(|m| m.id.clone()).collect(),
            digest: package.digest()?,
            managed: source.is_some(),
        })
    }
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

type Records = BTreeMap<String, Installed>;
#[derive(Clone)]
struct Source {
    entry: Installed,
    package: Arc<VerifiedPackage>,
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
    /// Packages that were approved for the next start since this one.
    waiting: Arc<RwLock<BTreeSet<String>>>,
    development: Option<String>,
    current: Arc<RwLock<State>>,
    loader: PackageLoader,
    gate: Arc<Mutex<()>>,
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
    /// Another server stored this change already.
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
        let url = url::Url::parse(&source.registry_url)?;
        ensure!(
            matches!(url.scheme(), "https" | "http" | "ph+local")
                && url.host_str().is_some()
                && url.username().is_empty()
                && url.password().is_none()
                && url.query().is_none()
                && url.fragment().is_none(),
            "use a registry label without credentials or query parameters"
        );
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

fn reopen(
    mut catalog: Catalog,
    sources: &Sources,
    prior: &Records,
    loader: &PackageLoader,
) -> Result<(Catalog, Records)> {
    let mut records = Records::new();
    for package in &catalog.packages {
        let mut entry = Installed::entry(package, None)?;
        if let Some(old) = prior.get(&entry.name)
            && old.digest == entry.digest
        {
            entry.installed_at = old.installed_at.clone()
        }
        records.insert(entry.name.clone(), entry);
    }
    let mut pending = BTreeSet::new();
    for (name, old) in prior.iter().filter(|(_, p)| p.managed) {
        if records.contains_key(name) {
            // The operator moved it to the packages of every start.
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
        pending.insert(name.clone());
    }
    while !pending.is_empty() {
        let name = pending
            .iter()
            .find(|n| {
                sources[*n]
                    .package
                    .requires()
                    .iter()
                    .all(|pin| catalog.registry.get(&pin.id, pin.version).is_some())
            })
            .cloned()
            .context("missing dependency for an activated package")?;
        let pkg = &sources[&name].package;
        loader.install_verified(&mut catalog.registry, pkg)?;
        catalog.packages.push(pkg.clone());
        pending.remove(&name);
    }
    Ok((catalog, records))
}

impl PackageManager {
    pub(crate) async fn restore(
        cfg: &Config,
        catalog: Catalog,
        loader: PackageLoader,
        store: Arc<dyn Store>,
    ) -> Result<(Catalog, Self)> {
        let record = store.get(STATE, KEY).await?;
        let prior: Records = record
            .value
            .map(serde_json::from_value)
            .transpose()?
            .unwrap_or_default();
        let approved = cfg.catalog.clone();
        let development = cfg.development.as_ref().map(|d| d.name.clone());
        let factory = loader.clone();
        let (allowed, catalog, mut records, changed) = ph_rt::spawn_blocking(move || {
            let fixed = catalog.packages.iter().map(|p| p.name.clone()).collect();
            let (allowed, starting) = sources(approved, &fixed)?;
            let (mut catalog, records) = reopen(catalog, &allowed, &prior, &factory)?;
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
                stored => stored?.revisions[0],
            };
        }
        let state = State {
            revision,
            records,
            packages: catalog.packages.clone(),
        };
        Ok((
            catalog,
            Self {
                allowed: Arc::new(RwLock::new(allowed)),
                waiting: Default::default(),
                development,
                current: Arc::new(RwLock::new(state)),
                loader,
                gate: Default::default(),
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
    pub(crate) fn check_names<'a>(&self, limited: impl Iterator<Item = &'a String>) {
        let installed = self.state().records;
        for name in limited {
            if !installed.contains_key(name) && self.source(name).is_none() {
                tracing::warn!(
                    "node.modelLimits.packages names {name}, but this server has no such package"
                );
            }
        }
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
    pub fn available(&self) -> Vec<Available> {
        let installed = self.state().records;
        let allowed = self.allowed.read().unwrap_or_else(|e| e.into_inner());
        let entries = allowed.values().map(|source| {
            let package = source.entry.clone();
            let current = installed.get(&package.name);
            Available {
                installed: current.is_some_and(|p| p.digest == package.digest),
                package,
            }
        });
        entries.collect()
    }
    fn source(&self, name: &str) -> Option<Source> {
        let allowed = self.allowed.read().unwrap_or_else(|e| e.into_inner());
        allowed.get(name).cloned()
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
            if !next.contains_key(name) && !waiting.contains(name) {
                tracing::warn!(
                    "{name} runs, but it is not approved any more. Uninstall it, because the next start needs its approval"
                );
            }
        }
        *self.allowed.write().unwrap_or_else(|e| e.into_inner()) = next;
        *self.waiting.write().unwrap_or_else(|e| e.into_inner()) = waiting;
        Ok(self.available())
    }

    /// Install an approved package, or replace the files that run by the ones
    /// that the operator approved since.
    pub async fn install(
        &self,
        reactor: &Reactor,
        name: &str,
        registry: Option<&str>,
    ) -> Result<PackageChange> {
        let guard = self.gate.clone().lock_owned().await;
        let source = self.source(name);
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
                current.managed && source.pinned && source.entry.digest != current.digest
            });
            ensure!(
                update,
                Fault::BAD_USER_INPUT.because("PackageAlreadyInstalledError")
            );
        }
        let source = source.with_context(|| not_approved(name))?;
        let place = &source.entry.registry_url;
        ensure!(
            registry.is_none_or(|url| url.trim_end_matches('/') == place.trim_end_matches('/')),
            Fault::BAD_USER_INPUT.because(format!(
                "PackageNotApprovedError: the operator approved {name} from {place}"
            ))
        );
        let mut info = source.entry.clone();
        info.installed_at = ph_wire::timestamp();
        self.stage(guard, reactor, info, Some(source.package)).await
    }
    /// The next change that another server with the same store made. None if
    /// this server has all of them.
    pub async fn follow(&self, reactor: &Reactor) -> Result<Option<PackageChange>> {
        if reactor.store().shared().is_none() {
            return Ok(None);
        }
        let guard = self.gate.clone().lock_owned().await;
        let record = self.store.get(STATE, KEY).await?;
        let own = self.state();
        if record.revision == own.revision {
            return Ok(None);
        }
        let stored = record.value.map(serde_json::from_value::<Records>);
        let stored = stored.transpose()?.unwrap_or_default();
        let gone = own.records.values().filter(|p| p.managed);
        if let Some(gone) = gone.into_iter().find(|p| !stored.contains_key(&p.name)) {
            let mut change = self.stage(guard, reactor, gone.clone(), None).await?;
            change.stored = true;
            return Ok(Some(change));
        }
        let news = stored.values().filter(|p| p.managed);
        for package in news {
            let known = own.records.get(&package.name);
            // One that this server loads when it starts stays as it is.
            if known.is_some_and(|p| !p.managed || p.digest == package.digest) {
                continue;
            }
            let source = self.source(&package.name);
            let source = source.filter(|source| source.entry.digest == package.digest);
            let source = source.with_context(|| {
                format!(
                    "another server installed {}, and this server has no approval for the same files. Approve them here too",
                    package.name
                )
            })?;
            let new = Some(source.package);
            let mut change = self.stage(guard, reactor, package.clone(), new).await?;
            change.stored = true;
            return Ok(Some(change));
        }
        let mut current = self.current.write().unwrap_or_else(|e| e.into_inner());
        current.revision = record.revision;
        Ok(None)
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
            let draft = package.clone();
            registry = ph_rt::spawn_blocking(move || {
                draft.recheck()?;
                loader.install_verified(&mut registry, &draft)?;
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

/// Only the operator of the machine can approve a package, so say how.
fn not_approved(name: &str) -> Fault {
    let plain = |c: char| c.is_ascii_alphanumeric() || "@/._-".contains(c);
    let known = !name.is_empty() && name.len() <= 214 && name.chars().all(plain);
    let name = if known { name } else { "NAME" };
    Fault::BAD_USER_INPUT.because(format!(
        "PackageNotApprovedError: this server never downloads packages. To approve {name}, run `ph-rs package add {name}` on the machine of the server. Then call reloadPackages and install it again"
    ))
}

impl PackageChange {
    pub fn previous(&self) -> &Registry {
        &self.previous
    }
    /// Persist pins and membership atomically. The synchronous publication
    /// callback is used by Switchboard to expose precompiled routes immediately
    /// after the durable commit. Recheck caller authorization before committing.
    pub async fn commit(
        mut self,
        reactor: &Reactor,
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
            return Ok(self.info);
        }
        let policy = ph_sdk::ModelPolicy {
            strict: self.manager.strict,
            previous: ph_sdk::model_set(&self.previous),
        };
        let (mut batch, report) =
            ph_sdk::compare_models(self.manager.store.as_ref(), &self.registry, &policy)
                .await
                .context(PackageInUse("history must stay replayable".into()))?;
        batch
            .guard(STATE, KEY, self.next.revision)
            .put(STATE, KEY, json!(self.next.records));
        authorize()?;
        let place = batch.changes.len() - 1;
        let store = self.manager.store.as_ref();
        let receipt = match store.shared() {
            Some(_) => {
                let news = [(PACKAGES, json!(self.info.name))];
                ph_store::changes::commit(store, batch, &news).await?
            }
            None => store.commit(batch).await?,
        };
        self.next.revision = receipt.revisions[place];
        lock.publish(self.registry);
        *self
            .manager
            .current
            .write()
            .unwrap_or_else(|e| e.into_inner()) = self.next;
        publish();
        crate::registry::log_changes(&report);
        let held = reactor.held_writes();
        if held > 0 {
            tracing::warn!(
                held,
                "accepted writes still wait for a missing model. Restart the server after its package is installed"
            );
        }
        Ok(self.info)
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
