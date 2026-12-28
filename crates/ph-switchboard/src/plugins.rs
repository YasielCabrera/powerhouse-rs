//! Switchboard host plugins share one ordered startup. Only a manifest
//! approved in the local deployment can introduce executable code.
use crate::{
    Config, Host, Runtime, Services, config, place::Place, provision::Provision, stopping::Deadline,
};
use anyhow::{Context, Result, anyhow, ensure};
use ph_api::async_trait;
use ph_extensions::{NodeOptions, NodePlugin, PackageEntry, PluginServices};
pub use ph_host::plugins::{
    Composition, Contribution, Contributions, Manifest, Order, Provenance, Source,
};
use ph_packages::VerifiedPackage;
use ph_runtime::drives::ResolveDrive;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

/// How long the plugins of a failed start have for their last hook.
const ABANDON: Duration = Duration::from_secs(30);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum Hook {
    OnReadModelsRegistering,
    OnHttpMounting,
    OnReactorReady,
    OnSubgraphsRegistering,
    OnDrivesReady,
    OnShutdown,
}

/// The public subset of StartServerOptions. An unrecognized change is a
/// boot error. A package cannot transform store credentials or trust roots.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Options {
    pub port: u16,
    pub enable_document_model_subgraphs: bool,
    pub mcp: bool,
    pub inspection: bool,
    pub metrics: bool,
    pub analytics: bool,
    pub packages: Vec<String>,
    /// The project file, which need not exist. A plugin finds the project by
    /// it, because its own process runs in the folder of its package.
    pub config_file: PathBuf,
}

impl Options {
    fn of(config: &Config, digests: &BTreeMap<String, String>) -> Result<Self> {
        Ok(Self {
            port: config.server.port,
            mcp: config.mcp.is_some(),
            enable_document_model_subgraphs: config.server.model_graphs,
            inspection: config.server.inspection_admin,
            metrics: config.server.metrics,
            analytics: config.analytics != Some(false),
            packages: digests.keys().cloned().collect(),
            config_file: project_file()?,
        })
    }
}

pub struct ContextView<'a> {
    pub options: &'a Options,
    pub contributions: &'a Contributions,
    pub host: Option<&'a Host>,
}

/// Native plugins can register the same graphs, workers and routes as a
/// Builder. Use setup for registration and observe for lifecycle effects.
#[async_trait]
pub trait Plugin: Send + Sync + 'static {
    fn manifest(&self) -> Manifest;
    async fn transform(&self, _: &mut Options, _: &Contributions) -> Result<()> {
        Ok(())
    }
    fn setup(&self, _: &Runtime, _: &mut Services<'_>) -> Result<()> {
        Ok(())
    }
    async fn observe(&self, _: Hook, _: &ContextView<'_>) -> Result<()> {
        Ok(())
    }
}

mod remote;
use remote::{Answers, Remote};

enum Implementation {
    BuiltIn,
    Native(Arc<dyn Plugin>),
    Node(NodePlugin),
    /// Its process starts for a call, and the server knows its answers.
    Remote(NodePlugin, Box<Answers>),
}
/// An approved plugin that the server has to load.
#[derive(Clone)]
struct Module {
    name: String,
    entry: PackageEntry,
    options: NodeOptions,
}
struct Entry {
    name: String,
    /// The module of a package.
    module: String,
    code: Implementation,
    initialized: AtomicBool,
}
/// What the start of the plugins needs.
#[derive(Clone, Copy)]
struct Start<'a> {
    plugins: &'a [Arc<dyn Plugin>],
    digests: &'a BTreeMap<String, String>,
    /// An application owns the runtime.
    owned: bool,
    variables: &'a crate::place::Variables,
}
pub(super) struct Pipeline {
    entries: Vec<Entry>,
    composition: Composition,
    options: Options,
    settings: Value,
    server: Value,
    host: OnceLock<Host>,
    closed: AtomicBool,
    digests: BTreeMap<String, String>,
    /// What the plugins of the packages answered in this run.
    answers: std::sync::Mutex<BTreeMap<String, Answers>>,
    /// Only on a host without processes, if it has plugins.
    remote: Option<Arc<Remote>>,
}
fn project_file() -> Result<std::path::PathBuf> {
    match std::env::current_dir() {
        Ok(folder) => Ok(folder.join(config::PROJECT_FILE)),
        // A host without folders.
        Err(error) if error.kind() == std::io::ErrorKind::Unsupported => {
            Ok(config::PROJECT_FILE.into())
        }
        Err(error) => Err(error.into()),
    }
}
impl Pipeline {
    pub async fn prepare(
        config: &mut Config,
        provision: &Provision,
        plugins: &[Arc<dyn Plugin>],
        embedded: Option<&Runtime>,
        place: &Place,
    ) -> Result<Arc<Self>> {
        let mut digests = BTreeMap::new();
        let mut available = BTreeMap::new();
        let mut starting = vec![];
        let mut defaults = vec![];
        let mut offer = |package: &Arc<VerifiedPackage>| -> Result<()> {
            let plugins = package.extensions.iter().enumerate();
            for (i, ext) in plugins.filter(|(_, ext)| ext.kind == "plugin") {
                let module = match ext.options.get("module") {
                    Some(value) => value
                        .as_str()
                        .context("plugin module must be a string")?
                        .to_owned(),
                    None if ext.export == "default" => package.name.clone(),
                    None => format!("{}/{}", package.name, ext.export),
                };
                ensure!(
                    !module.is_empty()
                        && available
                            .insert(module.clone(), (package.clone(), i))
                            .is_none(),
                    "ambiguous plugin module {module}"
                );
                defaults.push((module, None));
            }
            Ok(())
        };
        for manifest in &config.node.packages {
            let path = manifest.clone();
            let (name, digest, package) = ph_rt::spawn_blocking(move || -> Result<_> {
                let meta = ph_packages::PackageManifest::read(&path)?;
                let digest = meta.digest()?;
                let package = if meta.extensions.iter().any(|e| e.kind == "plugin") {
                    let (package, checked) = ph_packages::verify_to_start(&path)?;
                    ensure!(
                        package.digest()? == digest,
                        "manifest changed during plugin discovery"
                    );
                    Some((Arc::new(package), checked))
                } else {
                    None
                };
                Ok((meta.name, digest, package))
            })
            .await??;
            ensure!(
                digests.insert(name.clone(), digest).is_none(),
                "duplicate package {name}"
            );
            let Some((package, checked)) = package else {
                continue;
            };
            starting.push(checked);
            offer(&package)?;
        }
        // The packages that come with the deployment of a host without folders.
        let remote = provision.hosted() && config.extensions.companion.on();
        let runtime = embedded.filter(|_| remote);
        for package in runtime.iter().flat_map(|runtime| &runtime.packages) {
            let fixed = !runtime.is_some_and(|r| r.manager.replaceable(&package.name));
            if fixed && package.in_memory() {
                digests.insert(package.name.clone(), package.digest()?);
                offer(package)?;
            }
        }
        // A Worker without the binding for the code of packages, or one that
        // waits for its archive.
        let nobody = config.extensions.companion.on() && !provision.runs_code();
        let selected = match &config.host_plugins {
            Some(_) if nobody => {
                tracing::warn!("this server cannot run code, so it leaves out hostPlugins");
                vec![]
            }
            None => defaults,
            Some(entries) => entries
                .iter()
                .map(|e| (e.module.clone(), Some(&e.config)))
                .collect(),
        };
        let mut modules = vec![];
        let mut seen = BTreeSet::new();
        for (module, settings) in &selected {
            ensure!(seen.insert(module), "duplicate plugin module {module}");
            let (package, index) = available
                .get(module)
                .with_context(|| format!("missing approved plugin module {module}"))?;
            let (mut entry, options) = provision.entry(package, *index)?;
            if let Some(settings) = settings {
                entry = entry.plugin_config(settings)?;
            }
            modules.push(Module {
                name: module.clone(),
                entry,
                options,
            });
        }
        let start = Start {
            plugins,
            digests: &digests,
            owned: embedded.is_some(),
            variables: &place.variables,
        };
        if remote && !modules.is_empty() {
            let store = runtime.context("no runtime")?.reactor().store().clone();
            let base = Options::of(config, &digests)?;
            let remote = Remote::new(modules, config, &digests, base, place, store)?;
            return Remote::start(remote, config, start).await;
        }
        let mut loaded = vec![];
        for module in modules {
            let plugin = NodePlugin::open(module.entry, module.options)
                .await
                .with_context(|| format!("loading plugin {}", module.name))?;
            loaded.push((module.name, Implementation::Node(plugin)));
        }
        drop(starting);
        Ok(Arc::new(Self::assemble(config, start, loaded).await?))
    }

    /// Run the hooks before the server.
    async fn assemble(
        config: &mut Config,
        start: Start<'_>,
        modules: Vec<(String, Implementation)>,
    ) -> Result<Self> {
        let Start {
            plugins,
            digests,
            owned,
            variables,
        } = start;
        let mut declarations = vec![];
        let mut entries = vec![];
        let mut add = |source, manifest: Manifest, code| {
            entries.push(Entry {
                name: manifest.name.clone(),
                module: String::new(),
                code,
                initialized: AtomicBool::new(false),
            });
            declarations.push((source, manifest));
        };
        for (name, enabled) in [
            ("switchboard-mcp", config.mcp.is_some()),
            ("switchboard-attachments", config.attachments.enabled),
            ("switchboard-privacy", config.privacy.is_some()),
            (
                "switchboard-workflows",
                !config.workflows.is_empty() || config.workflow_runtime == Some(true),
            ),
            ("switchboard-ai", config.ai.is_some()),
        ] {
            if enabled {
                add(
                    Provenance::BuiltIn,
                    Manifest::new(name),
                    Implementation::BuiltIn,
                );
            }
        }
        for plugin in plugins {
            add(
                Provenance::Local,
                plugin.manifest(),
                Implementation::Native(plugin.clone()),
            );
        }

        for (module, code) in modules {
            let (Implementation::Node(plugin) | Implementation::Remote(plugin, _)) = &code else {
                continue;
            };
            let manifest: Manifest = serde_json::from_value(plugin.description().clone())?;
            entries.push(Entry {
                name: manifest.name.clone(),
                module,
                code,
                initialized: AtomicBool::new(false),
            });
            declarations.push((Provenance::Dependency, manifest));
        }
        let composition = Composition::new("switchboard", &declarations)?;
        let options = Options::of(config, digests)?;
        let mut pipeline = Self {
            entries,
            composition,
            options,
            digests: digests.clone(),
            settings: json!({"features":{"pluginHost":true}}),
            server: json!({"prefix":config.server.prefix,"port":config.server.port,"publicOrigin":config.server.public_url}),
            host: OnceLock::new(),
            closed: AtomicBool::new(false),
            answers: Default::default(),
            remote: None,
        };
        let result = async {
            pipeline.transform(config, owned).await?;
            config.check(variables)?;
            pipeline.observe(Hook::OnReadModelsRegistering).await
        }
        .await;
        if let Err(error) = result {
            let _ = pipeline.close().await;
            return Err(error);
        }
        Ok(pipeline)
    }

    /// The packages whose plugins this pipeline cares for. The settings can
    /// leave a plugin out.
    pub fn packages(&self) -> BTreeSet<String> {
        self.digests.keys().cloned().collect()
    }
    pub fn names(&self) -> Vec<&str> {
        self.ordered().map(|entry| entry.name.as_str()).collect()
    }
    fn ordered(&self) -> impl Iterator<Item = &Entry> {
        self.composition.order.iter().map(|i| &self.entries[*i])
    }
    async fn transform(&mut self, config: &mut Config, owned: bool) -> Result<()> {
        let before = self.options.clone();
        for index in &self.composition.order {
            let entry = &self.entries[*index];
            entry.initialized.store(true, Ordering::Release);
            match &entry.code {
                Implementation::BuiltIn => (),
                Implementation::Native(plugin) => plugin
                    .transform(&mut self.options, &self.composition.contributions)
                    .await
                    .with_context(|| format!("transformServerOptions for {}", entry.name))?,
                Implementation::Node(plugin) => {
                    let transformed = plugin
                        .hook(self.question(&self.options), None)
                        .await
                        .with_context(|| format!("transformServerOptions for {}", entry.name))?;
                    let options: Options =
                        serde_json::from_value(transformed).with_context(|| {
                            format!("unsupported server option from {}", entry.name)
                        })?;
                    let given = std::mem::replace(&mut self.options, options.clone());
                    let answers = Answers::new(given, options);
                    self.answers().insert(entry.module.clone(), answers);
                }
                Implementation::Remote(_, answers) => {
                    ensure!(
                        answers.given == self.options,
                        "{} answered for other options",
                        entry.name
                    );
                    self.options = answers.options.clone();
                }
            }
        }
        ensure!(
            self.options.packages == before.packages,
            "plugins may only use previously approved packages"
        );
        ensure!(
            self.options.config_file == before.config_file,
            "plugins cannot change the project file"
        );
        self.server["port"] = json!(self.options.port);
        config.server.port = self.options.port;
        config.server.model_graphs = self.options.enable_document_model_subgraphs;
        config.server.inspection_admin = self.options.inspection;
        config.server.metrics = self.options.metrics;
        if self.options.analytics != (config.analytics != Some(false)) {
            config.analytics = Some(self.options.analytics);
        }
        if self.options.mcp {
            config.mcp.get_or_insert_with(Default::default);
        } else {
            config.mcp = None;
        }
        for contribution in self
            .composition
            .contributions
            .get("packages")
            .into_iter()
            .flatten()
        {
            let package = contribution
                .value
                .as_str()
                .context("invalid plugin package")?;
            ensure!(
                self.digests.contains_key(package),
                "plugin {} requires an approved package {package}",
                contribution.source.plugin_name
            );
        }
        for contribution in self
            .composition
            .contributions
            .get("drives")
            .into_iter()
            .flatten()
        {
            let decl: ph_runtime::DriveDeclaration =
                serde_json::from_value(contribution.value.clone()).with_context(|| {
                    format!("invalid drive from {}", contribution.source.plugin_name)
                })?;
            let root = config.node.project_root.as_deref();
            let served = decl.resolve(root.unwrap_or(Path::new(".")))?.slug;
            let mut drives = config.node.resolve_drives()?.into_iter();
            if drives.any(|drive| drive.slug == served) {
                continue;
            }
            ensure!(
                !owned,
                "the owning application must declare plugin drive {}",
                decl.slug
            );
            ensure!(
                decl.remote.is_none(),
                "declare remote drives explicitly in the deployment"
            );
            config.node.drives.push(decl);
        }
        Ok(())
    }

    pub fn setup(&self, runtime: &Runtime, services: &mut Services<'_>) -> Result<()> {
        for package in &runtime.packages {
            // The pipeline has read only the packages in folders. The others
            // are left out by the start of the exports.
            if package.in_memory() {
                continue;
            }
            if runtime.manager.replaceable(&package.name) {
                ensure!(
                    package.extensions.iter().all(|e| e.kind != "plugin"),
                    "lifecycle plugins require a fixed deployment"
                );
                continue;
            }
            ensure!(
                self.digests.get(&package.name) == Some(&package.digest()?),
                "package changed during host setup"
            );
        }
        for entry in self.ordered() {
            if let Implementation::Native(plugin) = &entry.code {
                plugin.setup(runtime, services)?;
            }
        }
        Ok(())
    }
    pub async fn ready(&self, host: &Host) -> Result<Vec<PluginServices>> {
        // The hooks from here on can read the authorization settings.
        self.host
            .set(host.clone())
            .map_err(|_| anyhow::anyhow!("plugin host already running"))?;
        self.observe(Hook::OnHttpMounting).await?;
        self.observe(Hook::OnReactorReady).await?;
        self.observe(Hook::OnSubgraphsRegistering).await?;
        let mut services = Vec::new();
        for entry in self.ordered() {
            match &entry.code {
                Implementation::Node(plugin) => {
                    let inventory = plugin.inventory().await?;
                    services.push(plugin.offer(&inventory)?);
                    if let Some(answers) = self.answers().get_mut(&entry.module) {
                        answers.inventory = inventory;
                    }
                }
                Implementation::Remote(plugin, answers) => {
                    services.push(self.replay(plugin, answers, host)?);
                }
                Implementation::BuiltIn | Implementation::Native(_) => {}
            }
        }
        Ok(services)
    }
    /// The request for `transformServerOptions`.
    fn question(&self, options: &Options) -> Value {
        json!({
            "hook":"transformServerOptions",
            "options":options,
            "contributions":self.composition.contributions,
            "settings":self.settings
        })
    }
    /// The request for another hook.
    fn call(&self, hook: Hook, host: Option<&Host>) -> Value {
        json!({
            "hook":hook,
            "options":self.options,
            "server":self.server,
            "requireAuthenticatedCaller":host.map(Host::requires_identity)
        })
    }
    fn answers(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, Answers>> {
        self.answers.lock().unwrap_or_else(|e| e.into_inner())
    }
    async fn run(&self, hook: Hook, entry: &Entry) -> Result<()> {
        if !entry.initialized.load(Ordering::Acquire) {
            return Ok(());
        }
        let host = self.host.get();
        let view = ContextView {
            host,
            options: &self.options,
            contributions: &self.composition.contributions,
        };
        match &entry.code {
            // Each process of a remote one runs its hooks itself.
            Implementation::BuiltIn | Implementation::Remote(..) => Ok(()),
            Implementation::Native(plugin) => plugin.observe(hook, &view).await,
            Implementation::Node(plugin) => {
                let context = host.map(|h| h.request(Default::default()));
                let call = plugin.hook(self.call(hook, host), context.as_ref());
                call.await.map(|_| ())
            }
        }
        .with_context(|| format!("{hook:?} for plugin {}", entry.name))
    }
    pub async fn observe(&self, hook: Hook) -> Result<()> {
        match hook {
            Hook::OnShutdown => {
                let mut result = Ok(());
                for entry in self.ordered() {
                    result = result.and(self.run(hook, entry).await);
                }
                result
            }
            Hook::OnSubgraphsRegistering => {
                for entry in self.ordered() {
                    self.run(hook, entry).await?;
                }
                Ok(())
            }
            _ => {
                // Let sibling hooks settle before unwinding startup.
                for result in
                    futures::future::join_all(self.ordered().map(|e| self.run(hook, e))).await
                {
                    result?
                }
                Ok(())
            }
        }
    }
    /// End the plugins of a server that did not start.
    pub async fn close(&self) -> Result<()> {
        self.close_until(&Deadline::after(ABANDON)).await
    }
    pub(crate) async fn close_until(&self, deadline: &Deadline) -> Result<()> {
        if self.closed.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        let hooks = self.observe(Hook::OnShutdown);
        let hooks = ph_rt::time::timeout(deadline.work(), hooks).await;
        let result = hooks.unwrap_or_else(|_| Err(anyhow!("a plugin did not stop in time")));
        let plugins: Vec<_> = self
            .ordered()
            .filter_map(|entry| match &entry.code {
                Implementation::Node(plugin) | Implementation::Remote(plugin, _) => {
                    Some(plugin.close())
                }
                _ => None,
            })
            .collect();
        result.and(deadline.all("a plugin", plugins).await)
    }
}
