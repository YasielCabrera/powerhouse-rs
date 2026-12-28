//! Locally approved, digest-pinned model packages.
//!
//! The deployment manifest and its directory are operator-controlled. Never
//! install paths named by remote documents. Node packages and their imported
//! dependencies run as trusted code. Deploy their complete dependency tree
//! read-only and pin relevant files (including the lockfile) as artifacts.
pub mod archive;
pub mod bundle;
mod capture;
mod checks;
mod files;
mod limits;
mod manifest;
mod node_tree;
pub use node_tree::NodeTree;
pub mod npm;
pub use capture::Capture;
pub use checks::Starting;
pub use files::{Folder, PackageFiles, StoredFiles, verify_stored};
pub use limits::{ModelLimits, PackageLimits};
mod remote;
pub use remote::{ModelCompanion, ModelExport, NotYet, Prepared, RemoteModels};
mod verify;
pub use manifest::{
    Artifact, Binding, Bundle, ExtensionEntry, MissingPart, ModelPin, PackageManifest, Runs, sha256,
};
pub use verify::{Extension, VerifiedPackage, verify, verify_files, verify_to_start};

use ph_model::{Model, ModelError, Registry, Result};
use ph_model_js::{NodeOptions, Recheck};
use ph_model_wasm::WasmOptions;
use serde::Serialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    sync::Arc,
};

#[derive(Clone, Debug, Serialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct InstalledModel {
    pub id: String,
    pub version: u32,
}

type Factory = Arc<dyn Fn() -> Result<Vec<Model>> + Send + Sync>;

#[derive(Clone)]
pub struct PackageLoader {
    /// Set to None to disallow Node execution.
    pub node: Option<NodeOptions>,
    /// Runs the models that need Node if `node` is None.
    pub companion: ModelCompanion,
    /// Set to None to disallow Wasm execution.
    pub wasm: Option<WasmOptions>,
    #[cfg(feature = "quickjs")]
    pub quickjs: Option<ph_model_js::QuickJsOptions>,
    /// The choices of the operator. They win over the options of each host.
    pub limits: ModelLimits,
    /// The most memory for one model on this host in WebAssembly or QuickJS.
    /// The limits cannot raise it.
    pub max_memory_bytes: Option<usize>,
    factories: BTreeMap<String, Factory>,
}

impl Default for PackageLoader {
    fn default() -> Self {
        Self {
            node: Some(NodeOptions::default()),
            companion: ModelCompanion::Off,
            wasm: Some(WasmOptions::default()),
            #[cfg(feature = "quickjs")]
            quickjs: Some(ph_model_js::QuickJsOptions::default()),
            limits: ModelLimits::default(),
            max_memory_bytes: None,
            factories: BTreeMap::new(),
        }
    }
}

impl PackageLoader {
    /// Bind compiled application code by name. An executable path in a
    /// manifest can never load a native shared library.
    pub fn register_native(
        &mut self,
        name: impl Into<String>,
        factory: impl Fn() -> Result<Vec<Model>> + Send + Sync + 'static,
    ) -> Result<()> {
        let name = name.into();
        if name.trim().is_empty() || self.factories.contains_key(&name) {
            return Err(ModelError::Invalid(format!(
                "invalid or duplicate native factory {name}"
            )));
        }
        self.factories.insert(name, Arc::new(factory));
        Ok(())
    }

    pub fn install(
        &self,
        registry: &mut Registry,
        manifest_path: &Path,
    ) -> Result<Vec<InstalledModel>> {
        self.install_verified(registry, &verify(manifest_path)?)
    }

    /// Stage every model, dependency and upgrade check against a clone. No
    /// failed installation publishes partial registry changes.
    pub fn install_verified(
        &self,
        registry: &mut Registry,
        package: &VerifiedPackage,
    ) -> Result<Vec<InstalledModel>> {
        self.install_prepared(registry, package, Prepared::default())
    }

    /// The same with the models that [`PackageLoader::prepare`] found.
    pub fn install_prepared(
        &self,
        registry: &mut Registry,
        package: &VerifiedPackage,
        mut prepared: Prepared,
    ) -> Result<Vec<InstalledModel>> {
        for pin in package.requires() {
            let required = registry.get(&pin.id, pin.version).ok_or_else(|| {
                ModelError::Unavailable(format!("missing dependency {} v{}", pin.id, pin.version))
            })?;
            if &ModelPin::new(required)? != pin {
                return Err(ModelError::Invalid(format!(
                    "dependency mismatch for {} v{}",
                    pin.id, pin.version
                )));
            }
        }
        for pin in package.models() {
            if registry.get(&pin.id, pin.version).is_some() {
                return Err(ModelError::Invalid(format!(
                    "duplicate {} v{}",
                    pin.id, pin.version
                )));
            }
        }
        package.recheck()?;
        let mut draft = registry.clone();
        let mut installed = Vec::new();
        for (index, binding) in package.manifest.models.iter().enumerate() {
            let models = match prepared.0.remove(&index) {
                Some(models) => models,
                None => self.bind(package, binding)?,
            };
            let actual = models
                .iter()
                .map(ModelPin::new)
                .collect::<Result<BTreeSet<_>>>()?;
            let pins = binding.provides().iter().cloned().collect::<BTreeSet<_>>();
            if actual != pins || models.len() != pins.len() {
                return Err(ModelError::Invalid(format!(
                    "loaded model identities or definitions differ from approval, expected {pins:?}, received {actual:?}"
                )));
            }
            for model in models {
                installed.push(InstalledModel {
                    id: model.id().to_owned(),
                    version: model.version(),
                });
                draft.register(model)?;
            }
        }
        let affected = installed
            .iter()
            .map(|item| item.id.as_str())
            .collect::<BTreeSet<_>>();
        let mut previous = BTreeMap::new();
        for model in draft.iter().filter(|model| affected.contains(model.id())) {
            let predecessor = previous.insert(model.id(), model.version());
            if model.upgrade_from() != predecessor
                || predecessor.is_some_and(|v| v + 1 != model.version())
            {
                return Err(ModelError::Unavailable(format!(
                    "incomplete upgrade chain at {} v{}",
                    model.id(),
                    model.version()
                )));
            }
        }
        package.recheck()?;
        installed.sort();
        *registry = draft;
        Ok(installed)
    }

    fn cap(&self, bytes: &mut usize) {
        *bytes = (*bytes).min(self.max_memory_bytes.unwrap_or(usize::MAX));
    }

    fn bind(&self, package: &VerifiedPackage, binding: &Binding) -> Result<Vec<Model>> {
        let limits = self.limits.of(&package.name);
        match binding {
            Binding::Node {
                path, export, args, ..
            } => {
                let mut node = self
                    .node
                    .clone()
                    .ok_or_else(|| {
                        ModelError::Unavailable(format!(
                            "the models of the package {} need Node, and this server runs without it. {}",
                            package.name,
                            self.companion.advice()
                        ))
                    })?;
                limits.node(&mut node);
                node.project_root = package.root.clone();
                node.package = Some(package.name.clone());
                node.approved_sources = Some(package.approved_paths());
                let checks = package.checks.clone();
                node.recheck = Some(Recheck::new(move || checks.check()));
                node.load_with(&format!("./{path}"), export, args)
            }
            Binding::Wasm {
                path, definition, ..
            } => {
                let mut wasm = self
                    .wasm
                    .clone()
                    .ok_or_else(|| ModelError::Unavailable("Wasm host disabled".into()))?;
                limits.wasm(&mut wasm);
                self.cap(&mut wasm.max_memory_bytes);
                let bytes = package.bytes(path)?;
                match definition {
                    Some(file) => {
                        let definition =
                            serde_json::from_slice(&package.bytes(file)?).map_err(|e| {
                                ModelError::Invalid(format!("invalid approved definition: {e}"))
                            })?;
                        Ok(vec![wasm.load(&bytes, definition)?])
                    }
                    None => wasm.load_all(&bytes),
                }
            }
            #[cfg(feature = "quickjs")]
            Binding::QuickJs { path, .. } => {
                let mut quickjs = self
                    .quickjs
                    .clone()
                    .ok_or_else(|| ModelError::Unavailable("QuickJS host disabled".into()))?;
                limits.quickjs(&mut quickjs);
                self.cap(&mut quickjs.max_heap_bytes);
                let bundle = package.bytes(path)?;
                let bundle = std::str::from_utf8(&bundle)
                    .map_err(|e| ModelError::Invalid(format!("invalid JavaScript bundle: {e}")))?;
                quickjs.load(bundle)
            }
            #[cfg(not(feature = "quickjs"))]
            Binding::QuickJs { .. } => Err(ModelError::Unavailable("QuickJS host disabled".into())),
            Binding::Native { factory, .. } => {
                let factory = self.factories.get(factory).ok_or_else(|| {
                    ModelError::Unavailable(format!("unregistered native factory {factory}"))
                })?;
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| factory()))
                    .map_err(|_| ModelError::Host("native factory panicked".into()))?
            }
        }
    }
}

/// Install a manifest explicitly trusted by the caller. Use `PackageLoader`
/// to disable individual hosts or supply compiled Rust factories.
pub fn install(registry: &mut Registry, manifest_path: &Path) -> Result<Vec<InstalledModel>> {
    PackageLoader::default().install(registry, manifest_path)
}
