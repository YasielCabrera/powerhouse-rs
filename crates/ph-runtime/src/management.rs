//! Runtime package activation. Only deployments in the operator's catalog
//! can be selected by remote name. A browser, peer, or GraphQL mutation cannot
//! inject a filesystem path or cause an unreviewed npm install.
use crate::{Catalog, Config, Packages, Reactor, Registry, Store};
use anyhow::{Context, Result, bail, ensure};
use ph_packages::{PackageLoader, VerifiedPackage, verify};
use ph_store::Commit;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    sync::{Arc, RwLock},
};
use tokio::sync::{Mutex, OwnedMutexGuard};

const STATE: &str = "runtime.packages";
const KEY: &str = "catalog-v1";
fn local_registry() -> String {
    "ph+local://approved".into()
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Approved {
    pub manifest: PathBuf,
    #[serde(default = "local_registry")]
    pub registry_url: String,
    #[serde(default)]
    pub version: Option<String>,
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

type Records = BTreeMap<String, Installed>;
struct Source {
    entry: Installed,
    package: Arc<VerifiedPackage>,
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
    allowed: Arc<Sources>,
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
    removing: bool,
    pub registry: Arc<Registry>,
    pub package: Arc<VerifiedPackage>,
    pub info: Installed,
}

fn sources(approved: Vec<Approved>, catalog: &Catalog) -> Result<Sources> {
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
        let package = Arc::new(verify(&source.manifest)?);
        let entry = Installed::entry(&package, Some(&source))?;
        ensure!(
            source.digest.as_ref().is_none_or(|d| d == &entry.digest),
            "package digest mismatch: {}",
            entry.name
        );
        ensure!(
            !catalog.packages.iter().any(|p| p.name == entry.name),
            "package {} is already pinned by startup configuration",
            entry.name
        );
        ensure!(
            sources
                .insert(entry.name.clone(), Source { entry, package })
                .is_none(),
            "duplicate approved package name"
        );
    }
    Ok(sources)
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
        let source = sources
            .get(name)
            .with_context(|| format!("restore approved manifest for active package {name}"))?;
        let mut expected = source.entry.clone();
        expected.installed_at = old.installed_at.clone();
        ensure!(&expected == old, "active package pin changed: {name}");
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
        records.insert(name.clone(), prior[&name].clone());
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
        let factory = loader.clone();
        let (allowed, catalog, records, changed) = tokio::task::spawn_blocking(move || {
            let allowed = sources(approved, &catalog)?;
            let (catalog, records) = reopen(catalog, &allowed, &prior, &factory)?;
            let changed = records != prior;
            Ok::<_, anyhow::Error>((allowed, catalog, records, changed))
        })
        .await??;
        let mut revision = record.revision;
        if changed {
            let mut batch = Commit::default();
            batch
                .guard(STATE, KEY, revision)
                .put(STATE, KEY, json!(records));
            revision = store.commit(batch).await?.revisions[0];
        }
        let state = State {
            revision,
            records,
            packages: catalog.packages.clone(),
        };
        Ok((
            catalog,
            Self {
                allowed: Arc::new(allowed),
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
            if !installed.contains_key(name) && !self.allowed.contains_key(name) {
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
    pub fn available(&self) -> Vec<String> {
        self.allowed.keys().cloned().collect()
    }

    pub async fn install(
        &self,
        reactor: &Reactor,
        name: &str,
        registry: Option<&str>,
    ) -> Result<PackageChange> {
        let guard = self.gate.clone().lock_owned().await;
        let mut next = self.state();
        ensure!(
            !next.records.contains_key(name),
            "PackageAlreadyInstalledError"
        );
        let source = self.allowed.get(name).context("PackageNotApprovedError")?;
        ensure!(
            registry.is_none_or(|url| url == source.entry.registry_url),
            "PackageNotApprovedError"
        );
        let mut info = source.entry.clone();
        info.installed_at = ph_wire::timestamp();
        let previous = reactor.registry();
        let mut candidate = (*previous).clone();
        let loader = self.loader.clone();
        let package = source.package.clone();
        let draft = package.clone();
        let registry = tokio::task::spawn_blocking(move || {
            draft.recheck()?;
            loader.install_verified(&mut candidate, &draft)?;
            Ok::<_, anyhow::Error>(Arc::new(candidate))
        })
        .await??;
        next.packages.push(package.clone());
        next.records.insert(name.to_owned(), info.clone());
        Ok(PackageChange {
            _guard: guard,
            manager: self.clone(),
            previous,
            registry,
            next,
            package,
            info,
            removing: false,
        })
    }
    pub async fn uninstall(&self, reactor: &Reactor, name: &str) -> Result<PackageChange> {
        let guard = self.gate.clone().lock_owned().await;
        let mut next = self.state();
        let info = next
            .records
            .remove(name)
            .context("PackageNotInstalledError")?;
        ensure!(
            info.managed,
            "PackagePinnedError: edit the startup configuration"
        );
        let package = self
            .allowed
            .get(name)
            .context("PackageNotApprovedError")?
            .package
            .clone();
        let removed: BTreeSet<_> = package
            .models()
            .map(|m| (m.id.as_str(), m.version))
            .collect();
        next.packages.retain(|p| p.name != name);
        for p in &next.packages {
            if p.requires()
                .iter()
                .any(|d| removed.contains(&(d.id.as_str(), d.version)))
            {
                bail!("PackageInUseError: required by {}", p.name)
            }
        }
        let previous = reactor.registry();
        let mut registry = Registry::new();
        registry.register_all(
            previous
                .iter()
                .filter(|m| !removed.contains(&(m.id(), m.version())))
                .cloned(),
        )?;
        Ok(PackageChange {
            _guard: guard,
            manager: self.clone(),
            previous,
            registry: Arc::new(registry),
            next,
            package,
            info,
            removing: true,
        })
    }
}

impl PackageChange {
    pub fn previous(&self) -> &Registry {
        &self.previous
    }
    pub fn removing(&self) -> bool {
        self.removing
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
        let mut lock = reactor.model_update(&self.previous, self.removing).await?;
        let policy = ph_sdk::ModelPolicy {
            strict: self.manager.strict,
            previous: ph_sdk::model_set(&self.previous),
        };
        let (mut batch, report) =
            ph_sdk::compare_models(self.manager.store.as_ref(), &self.registry, &policy)
                .await
                .context("PackageInUseError: history must stay replayable")?;
        batch
            .guard(STATE, KEY, self.next.revision)
            .put(STATE, KEY, json!(self.next.records));
        authorize()?;
        let receipt = self.manager.store.commit(batch).await?;
        self.next.revision = *receipt.revisions.last().expect("package receipt");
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
