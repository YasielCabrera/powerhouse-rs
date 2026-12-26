//! A native Switchboard can be embedded in a Rust application or started
//! with the bundled binary. Use the same runtime for server and desktop.
mod background;
mod config;
pub mod dotenv;
mod exports;
mod failures;
mod inspection;
mod metrics;
mod package_http;
mod packages;
pub mod plugins;
mod provision;
use exports::Export;
use failures::Failures;
use plugins::{Hook, Pipeline};
pub use provision::ExtensionLimits;
use provision::Provision;
mod remotes;
mod renown;
mod workflows;
use anyhow::{Context, Result, ensure};
use axum::{
    Router,
    body::Body,
    extract::Request,
    http::{Method, StatusCode, header},
    middleware::{self, Next},
    response::IntoResponse,
};
pub use config::{
    Access, AccessControl, AccessMode, Approvals, Attachments, Config, ConfigFile, Connect,
    Options, PACKAGES_FOLDER, ServerConfig, project_catalog,
};
pub use package_http::Scope;
pub use packages::starts_live;
pub use ph_ai as ai;
pub use ph_analytics as analytics;
use ph_analytics::Analytics;
pub use ph_api::{self as api, Api, Host, ModelGraph, Subgraph};
use ph_attachments::{DownloadSigner, Progress, Routes, Service};
pub use ph_extensions::{self as extensions, Processor, Task};
use ph_extensions::{Crashed, Duties, Node, NodeGraph, NodeOptions, Runner, Supervisor};
pub use ph_mcp as mcp;
pub use ph_privacy as privacy;
use ph_rt::duty::Duty;
pub use ph_runtime::{self as runtime, Runtime, shutdown_signal, unless_stopped};
pub use ph_sdk as sdk;
use ph_sdk::CancellationToken;
use ph_sdk::reactor::Observer;
pub use ph_secrets as secrets;
use ph_telemetry::Reporter;
pub use ph_workflow as workflow;
use serde_json::{Value, json};
use std::{collections::BTreeMap, net::SocketAddr, sync::Arc, time::Duration};

/// Write the log to stderr. `RUST_LOG` selects levels per module, `LOG_LEVEL`
/// is the TypeScript name, and `default` applies when neither is set.
pub fn log(default: &str) {
    use tracing_subscriber::EnvFilter;
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| {
        match std::env::var("LOG_LEVEL").as_deref() {
            Ok("verbose") => "trace",
            Ok(level @ ("debug" | "info" | "warn" | "error")) => level,
            _ => default,
        }
        .into()
    });
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(filter)
        .init();
}

type WorkflowSetup =
    Box<dyn FnOnce(workflow::Builder, &Runtime) -> Result<workflow::Builder> + Send>;
type Setup = Box<dyn FnOnce(&Runtime, &mut Services<'_>) -> Result<()> + Send>;

/// Register components that need a live Reactor, such as a subgraph backed
/// by a projection. Setup finishes before schema qualification or listening.
pub struct Services<'a> {
    scopes: &'a mut Vec<Scope>,
    graphs: &'a mut Vec<Arc<dyn Subgraph>>,
    processors: &'a mut Vec<Arc<dyn Processor>>,
    tasks: &'a mut Vec<Arc<dyn Task>>,
}
impl Services<'_> {
    pub fn scope(&mut self, scope: Scope) {
        self.scopes.push(scope)
    }
    pub fn graph(&mut self, graph: impl Subgraph) {
        self.graphs.push(Arc::new(graph))
    }
    pub fn processor(&mut self, processor: impl Processor) {
        self.processors.push(Arc::new(processor))
    }
    pub fn task(&mut self, task: impl Task) {
        self.tasks.push(Arc::new(task))
    }
}
pub struct Builder {
    plugins: Vec<Arc<dyn plugins::Plugin>>,
    setup: Vec<Setup>,
    scopes: Vec<Scope>,
    config: Config,
    workflows: Option<WorkflowSetup>,
    pub runtime: runtime::Builder,
    graphs: Vec<Arc<dyn Subgraph>>,
    processors: Vec<Arc<dyn Processor>>,
    tasks: Vec<Arc<dyn Task>>,
    pub javascript: NodeOptions,
    /// Wait for another server that has the store.
    waits: bool,
    metrics: Option<metrics::Counts>,
}
/// Open the store. While another server has it, answer health checks.
async fn open_or_wait(
    builder: runtime::Builder,
    config: &Config,
) -> Result<(Runtime, Option<api::Waiting>)> {
    let held = Arc::new(tokio::sync::Notify::new());
    let notice = held.clone();
    let builder = builder.wait_for_store(config.lease_wait(), move || notice.notify_one());
    let mut opening = std::pin::pin!(builder.open());
    tokio::select! {
        runtime = &mut opening => return Ok((runtime?, None)),
        _ = held.notified() => {}
    }
    let (address, server) = (config.address(), &config.server);
    let waiting = api::Waiting::serve(&server.prefix, address, &server.limits)
        .await
        // The other server can be on the same address. It then has to stop first.
        .inspect_err(|e| tracing::warn!("no health checks on {address} during the wait: {e:#}"))
        .ok();
    Ok((opening.await?, waiting))
}
impl Builder {
    pub fn new(config: Config) -> Self {
        // A resolver has almost as long as the request that needs it. Its own
        // limit comes first, because that one names the package.
        let javascript = NodeOptions {
            timeout: config.server.answer_time(),
            ..Default::default()
        };
        Self {
            runtime: runtime::Builder::new(config.node.clone()),
            plugins: vec![],
            setup: vec![],
            scopes: vec![],
            config,
            workflows: None,
            graphs: vec![],
            processors: vec![],
            tasks: vec![],
            javascript,
            waits: false,
            metrics: None,
        }
    }
    pub fn plugin(mut self, plugin: impl plugins::Plugin) -> Self {
        self.plugins.push(Arc::new(plugin));
        self
    }
    pub fn scope(mut self, scope: Scope) -> Self {
        self.scopes.push(scope);
        self
    }
    pub fn model(mut self, model: ph_sdk::model::Model) -> Result<Self> {
        self.runtime.registry.register(model)?;
        Ok(self)
    }
    pub fn setup(
        mut self,
        configure: impl FnOnce(&Runtime, &mut Services<'_>) -> Result<()> + Send + 'static,
    ) -> Self {
        self.setup.push(Box::new(configure));
        self
    }
    pub fn graph(mut self, graph: impl Subgraph) -> Self {
        self.graphs.push(Arc::new(graph));
        self
    }
    pub fn processor(mut self, processor: impl Processor) -> Self {
        self.processors.push(Arc::new(processor));
        self
    }
    pub fn task(mut self, task: impl Task) -> Self {
        self.tasks.push(Arc::new(task));
        self
    }
    /// Register trusted native and Node blocks against this server's store.
    pub fn workflows(
        mut self,
        setup: impl FnOnce(workflow::Builder, &Runtime) -> Result<workflow::Builder> + Send + 'static,
    ) -> Self {
        self.workflows = Some(Box::new(setup));
        self
    }
    pub async fn prepare(self) -> Result<App> {
        Ok(*Box::pin(Box::new(self).prepare_boxed()).await?)
    }
    /// A builder and an application take kilobytes, and each function that
    /// holds one adds to the stack of the caller. So both stay on the heap.
    async fn prepare_boxed(mut self: Box<Self>) -> Result<Box<App>> {
        self.config.node = self.runtime.config.clone();
        self.config.validate()?;
        if self.runtime.backend.is_none() {
            // Plugins can already create tables.
            self.config.node.check_storage().await?;
        }
        if let Some(node) = &mut self.runtime.loader.node {
            // The desktop app has its own time.
            node.idle = node.idle.or(self.config.extension_limits.idle());
        }
        let reporter = match self.config.error_reports.clone() {
            Some(options) => Some(ph_telemetry::Reporter::open(options).await?),
            None => None,
        };
        if let Some(reporter) = reporter.clone() {
            let crashed = Crashed::new(move |package, part| reporter.worker(package, part));
            if let Some(node) = &mut self.runtime.loader.node {
                node.crashed = Some(crashed.clone());
            }
            self.javascript.crashed = Some(crashed);
        }
        let result = Box::pin(self.prepare_reported(reporter.clone())).await;
        if result.is_err()
            && let Some(reporter) = reporter
        {
            reporter.start_failed();
            let _ = reporter.close().await;
        }
        result
    }
    async fn prepare_reported(mut self: Box<Self>, reporter: Option<Reporter>) -> Result<Box<App>> {
        let provision = Provision::new(&self.config, self.javascript.clone())?;
        let pipeline = Pipeline::prepare(&mut self.config, &provision, &self.plugins, None).await?;
        self.runtime.config = self.config.node.clone();
        let result = Box::pin(self.prepare_with(pipeline.clone(), provision, reporter)).await;
        if result.is_err() {
            let _ = pipeline.close().await;
        }
        result
    }
    async fn prepare_with(
        mut self: Box<Self>,
        pipeline: Arc<Pipeline>,
        provision: Provision,
        reporter: Option<Reporter>,
    ) -> Result<Box<App>> {
        let mut observers: Vec<Arc<dyn Observer>> = vec![];
        observers.extend(self.runtime.reactor.observer.take());
        let telemetry = match self.config.telemetry.clone() {
            Some(options) => Some(ph_telemetry::Telemetry::open(options).await?),
            None => None,
        };
        observers.extend(telemetry.iter().map(|t| t.observer()));
        observers.extend(reporter.iter().map(|r| Arc::new(r.clone()) as _));
        if self.config.server.metrics {
            let counts = metrics::Counts::default();
            self.metrics = Some(counts.clone());
            observers.push(Arc::new(counts));
        }
        if !observers.is_empty() {
            self.runtime.reactor.observer = Some(Arc::new(observers));
        }
        let mut result = Box::pin(self.assemble(telemetry.clone(), pipeline, provision)).await;
        if let Ok(app) = &mut result {
            app.reporter = reporter;
        } else if let Some(exporter) = telemetry {
            let _ = exporter.close().await;
        }
        result
    }
    fn split(self) -> (runtime::Builder, Config, Installation) {
        (
            self.runtime,
            self.config,
            Installation {
                setup: self.setup,
                scopes: self.scopes,
                workflows: self.workflows,
                graphs: self.graphs,
                processors: self.processors,
                tasks: self.tasks,
                javascript: self.javascript,
                metrics: self.metrics,
            },
        )
    }

    /// Install the host on a running application. The caller owns the
    /// database, profile, peer connections and attachment cache. No socket
    /// is opened. Close the host before changing that profile or releasing
    /// the runtime. Install models on the original runtime builder.
    pub async fn mount(mut self, runtime: &Runtime, cache: &Service) -> Result<Embedded> {
        let plugins = std::mem::take(&mut self.plugins);
        let (builder, mut config, installation) = self.split();
        ensure!(
            builder.registry.iter().next().is_none() && builder.backend.is_none(),
            "install models and storage on the owning application"
        );
        ensure!(
            config.peers.is_empty(),
            "the owning application manages peers"
        );
        ensure!(
            config.telemetry.is_none() && config.error_reports.is_none(),
            "configure telemetry when creating the runtime"
        );
        ensure!(
            config.server.metrics_address.is_none(),
            "an embedded host has no metrics address of its own"
        );
        ensure!(
            config.attachments.directory.is_none() && config.attachments.bucket.is_none(),
            "the owning application provides its attachment cache"
        );
        config.node = runtime.config.clone();
        config.validate()?;
        let provision = Provision::new(&config, installation.javascript.clone())?;
        let pipeline = Pipeline::prepare(&mut config, &provision, &plugins, Some(runtime)).await?;
        let mut embedded = match Box::pin(installation.configure(
            &config,
            runtime,
            Some(cache),
            pipeline.clone(),
            provision,
        ))
        .await
        {
            Ok(services) => services,
            Err(error) => {
                let _ = pipeline.close().await;
                return Err(error);
            }
        };
        if let Err(error) = embedded.activate().await {
            let _ = embedded.close().await;
            return Err(error);
        }
        Ok(embedded)
    }

    async fn assemble(
        self: Box<Self>,
        telemetry: Option<ph_telemetry::Telemetry>,
        pipeline: Arc<Pipeline>,
        provision: Provision,
    ) -> Result<Box<App>> {
        let waits = self.waits;
        let (builder, config, installation) = self.split();
        let (mut runtime, waiting) = if waits {
            Box::pin(open_or_wait(builder, &config)).await?
        } else {
            (builder.open().await?, None)
        };
        let mut composition = match Box::pin(installation.configure(
            &config,
            &runtime,
            None,
            pipeline.clone(),
            provision,
        ))
        .await
        {
            Ok(c) => {
                // All parts of the packages run now.
                runtime.starting.clear();
                c
            }
            Err(error) => {
                let _ = pipeline.close().await;
                let _ = runtime.close().await;
                return Err(error);
            }
        };
        if let Some(t) = &telemetry {
            let live = composition.managed.clone();
            let fixed = composition.processors.clone();
            let runners = move || fixed.iter().cloned().chain(live.runners()).collect();
            let workflows = composition.workflow_engine.clone();
            let sampler = t.sampler(runtime.reactor().clone(), runners, workflows);
            composition.tasks.push(Arc::new(sampler));
            let exporter = t.clone();
            composition.router =
                composition
                    .router
                    .layer(middleware::from_fn(move |req: Request, next: Next| {
                        let exporter = exporter.clone();
                        async move {
                            let method = req.method().clone();
                            let mut headers = axum::http::HeaderMap::new();
                            if let Some(parent) = req.headers().get("traceparent") {
                                headers.insert("traceparent", parent.clone());
                            }
                            exporter.request(&method, &headers, next.run(req)).await
                        }
                    }));
        }
        Ok(Box::new(App {
            waiting,
            telemetry,
            reporter: None,
            runtime,
            config,
            services: composition,
        }))
    }
    /// Prepare the application and serve it. If another server has the store,
    /// wait for the time in `server.leaseWaitMs`. `prepare` alone never waits.
    pub async fn start(mut self) -> Result<Switchboard> {
        self.waits = true;
        let app = Box::pin(Box::new(self).prepare_boxed()).await?;
        Box::pin(app.serve()).await
    }
}

struct Installation {
    setup: Vec<Setup>,
    scopes: Vec<Scope>,
    workflows: Option<WorkflowSetup>,
    graphs: Vec<Arc<dyn Subgraph>>,
    processors: Vec<Arc<dyn Processor>>,
    tasks: Vec<Arc<dyn Task>>,
    javascript: NodeOptions,
    metrics: Option<metrics::Counts>,
}

/// A running set of Switchboard services without a listener or a second
/// database owner. The application can execute GraphQL in process.
pub struct Embedded {
    plugins: Arc<Pipeline>,
    request_timeout: Duration,
    pub connect: Option<ph_connect::Inventory>,
    pub api: Api,
    pub attachments: Option<Service>,
    pub processors: Vec<Runner>,
    graphs: Vec<NodeGraph>,
    nodes: Vec<Node>,
    tasks: Vec<Arc<dyn Task>>,
    router: Router,
    /// Only `/metrics`, for `server.metricsAddress`.
    scrape_router: Option<Router>,
    /// Absent in a desktop app.
    remotes: Option<Arc<remotes::RemoteDrives>>,
    workers: Supervisor,
    managed: packages::Packages,
    provision: Provision,
    drain: Duration,
    workflow_engine: Option<workflow::Engine>,
}
impl Installation {
    async fn configure(
        mut self,
        config: &Config,
        runtime: &Runtime,
        desktop: Option<&Service>,
        plugins: Arc<Pipeline>,
        provision: Provision,
    ) -> Result<Embedded> {
        plugins.setup(
            runtime,
            &mut Services {
                scopes: &mut self.scopes,
                graphs: &mut self.graphs,
                processors: &mut self.processors,
                tasks: &mut self.tasks,
            },
        )?;
        for setup in self.setup {
            setup(
                runtime,
                &mut Services {
                    scopes: &mut self.scopes,
                    graphs: &mut self.graphs,
                    processors: &mut self.processors,
                    tasks: &mut self.tasks,
                },
            )?;
        }
        let Self {
            graphs,
            mut processors,
            mut tasks,
            mut scopes,
            workflows,
            ..
        } = self;
        let records = &runtime.records;
        let settings = &config.authorization.with_owner(records).await?;
        let reactor = runtime.reactor().clone();
        let changes = reactor.growth();
        let mut host = Host::new(
            reactor.clone(),
            settings.permissions(),
            runtime.credentials.clone(),
        );
        host.confirm_open = settings.confirm_open;
        host.authority = runtime.authority.clone();
        host.owner_claim = settings.owner_claim.then_some(ph_api::OwnerClaim {
            records: records.clone(),
            bound: config.server.host,
        });
        match &runtime.authority {
            Some(authority) if settings.offline_credentials => authority
                .keep_offline(records)
                .await
                .context("could not read the credentials that this server kept for an outage")?,
            // This server will not notice revocations for it any more.
            _ if !runtime.config.memory => records.forget_offline().await?,
            _ => {}
        }
        host.sync = host
            .sync
            .with_purge_authorities(settings.purge_authorities.clone())?
            .with_max_push(config.server.limits.max_push_operations)
            .with_channel_cache(std::time::Duration::from_secs(
                u64::from(runtime.config.channel_cache_minutes) * 60,
            ));
        host.require_authenticated = settings.require_authenticated_caller;
        host.auth_exempt_paths = settings
            .require_authenticated_caller_exempt_paths
            .iter()
            .map(|p| p.trim().trim_end_matches('/').to_owned())
            .collect();
        if settings.access.mode == AccessMode::Licensed {
            let cfg = &settings.access;
            let token =
                std::env::var(&cfg.gate_token_env).context("missing Vetra licence gate token")?;
            host.access_gate = Some(Arc::new(ph_api::gate::VetraGate::new(
                cfg.gate_url
                    .as_deref()
                    .context("missing Vetra licence gate URL")?,
                &token,
                ph_api::gate::Options {
                    app_id: cfg.app_id.clone(),
                    grace: std::time::Duration::from_millis(cfg.grace_ms),
                    max_entries: cfg.cache_entries,
                    ..Default::default()
                },
            )?));
        }
        host.trust = config.trust()?;
        host.prefix = config.server.prefix.clone();
        host.tokens = ph_identity::TokenRules {
            audience: settings.audience.clone(),
            address: host
                .trust
                .public()
                .map(|origin| format!("{origin}{}", host.prefix)),
            max_seconds: settings.max_token_seconds,
        };
        host.limits = Arc::new(config.server.limits.clone());
        host.request_timeout = Some(Duration::from_secs(config.server.request_seconds));
        let hooks = package_http::WebhookStore::new(&host);
        host.provide("webhooks", hooks.clone())?;
        host.recover().await?;
        let analytics = match config.analytics {
            Some(false) => None,
            Some(true) => Some(Analytics::document_counts(reactor.clone())),
            None => Some(Analytics::new(reactor.clone())),
        };
        if let Some(service) = &analytics {
            Box::pin(service.prepare()).await?;
            host.provide("analytics", service.clone())?;
        } else {
            host.provide("analytics", provision::NoAnalytics)?;
        }
        let cache = if !config.attachments.enabled {
            None
        } else if let Some(service) = desktop {
            Some(service.clone())
        } else {
            Some(config.attachments.service(runtime)?)
        };
        let attachment_routes = if let Some(service) = &cache {
            let mut routes = Routes::new(host.clone(), service.clone());
            routes.max_ttl_seconds = config.attachments.download_ttl_seconds;
            let secret = std::env::var_os(&config.attachments.signing_secret_env);
            let signer = if let Some(secret) = secret {
                let s = secret.to_str().context("invalid signing secret encoding")?;
                ensure!(
                    s == s.trim() && s.chars().count() >= 32,
                    "invalid attachment signing secret"
                );
                Some(DownloadSigner::new(s)?)
            } else if config.server.host.is_loopback() {
                Some(DownloadSigner::ephemeral())
            } else {
                None
            };
            if let Some(signer) = signer {
                let public = host.trust.public();
                let root = public.map(|base| format!("{base}{}/", config.server.prefix));
                routes = routes.signed(signer, root.as_deref())?;
            }
            host.provide(
                "attachments",
                ph_attachments::PackageAttachments::new(routes.clone()),
            )?;
            Some(routes)
        } else {
            None
        };
        let mut builder = api::ApiBuilder::new(host.clone());
        if config.node.renown_directory.is_some() {
            builder.mount(Arc::new(renown::Directory(runtime.credentials.clone())))?;
        }
        if config.node.stores_identity() && runtime.authority.is_none() {
            let credentials = runtime.credentials.clone();
            builder.mount(Arc::new(inspection::IdentityAdmin(credentials)))?;
        }
        let mut workflow_routes = None;
        let mut workflow_engine = None;
        let mut workflow_tools = None;
        let piece_access = workflow::pieces::Access::new(
            config.workflow_access.clone(),
            runtime.token_provider(60, host.tokens.audience.clone()),
        );
        let ai_config = config.ai.as_ref().filter(|opts| {
            if settings.policy == ph_identity::AuthorizationPolicy::Open && !opts.allow_without_auth
            {
                tracing::warn!("skipping AI gateway on open host");
                false
            } else {
                true
            }
        });
        let available = runtime.manager.available();
        provision.check_names(|name| {
            available.iter().any(|known| known.package.name == name)
                || runtime.packages.iter().any(|package| package.name == name)
        });
        let mut pieces = vec![];
        for package in &runtime.packages {
            for (i, entry) in package.extensions.iter().enumerate() {
                // Without the runtime, nothing can call a piece.
                if entry.kind == "piece" && config.workflow_runtime != Some(false) {
                    ensure!(
                        !runtime.manager.replaceable(&package.name),
                        "workflow pieces require a fixed deployment"
                    );
                    pieces.push(provision.entry(package, i)?);
                }
            }
        }
        let configured = !config.workflows.is_empty() || workflows.is_some() || !pieces.is_empty();
        ensure!(
            !configured || config.workflow_runtime != Some(false),
            "workflow registrations require the workflow runtime"
        );
        let managed = settings.policy != ph_identity::AuthorizationPolicy::Open
            && !settings.admins.is_empty();
        let mut has_flows = configured || (config.wants_workflows() && managed);
        let node = &config.node;
        let local = node.local_keys();
        if !has_flows
            && config.workflow_runtime.is_none()
            && workflow::unfinished_runs(reactor.store().as_ref()).await?
        {
            // Without the runtime, nobody could see or cancel them.
            has_flows = managed && secrets::MasterKey::load(local, node.memory).is_ok();
            if !has_flows {
                tracing::warn!(
                    "runs of removed workflows are unfinished. To cancel them, start the workflow runtime with an administrator and the workflow secrets key"
                );
            }
        }
        if !has_flows && config.wants_workflows() {
            if config.workflow_runtime == Some(true) {
                tracing::warn!("{}", config.workflow_setup());
            } else {
                // A new project starts like this.
                tracing::info!(
                    "workflow documents are stored and do not run. That needs an administrator and a policy other than OPEN"
                );
            }
        }
        ensure!(
            has_flows || config.workflow_oauth.is_none(),
            "OAuth requires a registered workflow"
        );
        let vault = if has_flows || ai_config.is_some() {
            let open = secrets::Vault::load(reactor.store().clone(), local, node.memory);
            Some(Box::pin(open).await?)
        } else {
            None
        };
        if let Some(options) = ai_config {
            let gateway = ai::router(
                options.clone(),
                vault.clone().context("missing AI credential store")?,
            )?;
            scopes.push(Scope::new(ai::PACKAGE, gateway));
        }
        let mut workflow_nodes = vec![];
        if has_flows {
            ensure!(
                !host.authorization()?.is_supreme_admin(None) && !settings.admins.is_empty(),
                "{}",
                config.workflow_setup()
            );
            let vault = vault.context("missing workflow credential store")?;
            let limits = config.workflow_limits.clone();
            let max_bytes = limits.file_bytes as u64;
            let mut setup = workflow::Builder::new(reactor.store().clone())
                .secrets(workflow::SharedSecrets::new(
                    vault.clone(),
                    config.workflow_secrets.clone(),
                ))
                .limits(limits);
            if let Some(origin) = host.trust.public() {
                setup = setup.public_url(&format!("{origin}{}", config.server.prefix))?;
            }
            if let Some(attachments) = &cache {
                setup = setup.files(workflows::RunFiles {
                    attachments: attachments.clone(),
                    account: ph_sdk::Subject {
                        address: Some(runtime.account.address.clone()),
                        key: Some(runtime.key.did().to_owned()),
                    },
                    max_bytes,
                });
            }
            if config.workflow_documents {
                setup = setup.documents(host.clone());
            }
            for (entry, options) in pieces {
                setup = setup.piece(entry, options, piece_access.clone()).await?;
            }
            for flow in &config.workflows {
                setup = setup.workflow(flow.clone())?;
            }
            if let Some(configure) = workflows {
                setup = configure(setup, runtime)?;
            }
            // A connection document can sign in without an app of the server.
            if config.workflow_oauth.is_some() || config.workflow_documents {
                let mut settings = config.workflow_oauth.clone().unwrap_or_default();
                settings.keep_clients = config.node.stores_identity();
                let manager = workflow::oauth::Manager::open(
                    settings,
                    reactor.store().clone(),
                    vault.clone(),
                    host.trust.public(),
                    &config.server.prefix,
                );
                setup = setup.oauth(manager.await?);
            }
            let engine = setup.observer(reactor.config().observer.clone()).build()?;
            for id in config.workflow_secrets.values().flatten() {
                engine.workflow(id).ok().with_context(|| {
                    format!(
                        "workflowSecrets names the workflow \"{id}\", which the settings do not have"
                    )
                })?;
            }
            workflow_engine = Some(engine.clone());
            workflow_nodes.extend(engine.piece_workers());
            processors.extend(engine.document_triggers().await?);
            let graph = workflow::RuntimeGraph::new(
                engine.clone(),
                vault,
                workflow::RuntimeOptions {
                    auth_enforcement: reactor.config().replay.auth_enforcement,
                    auth_conditions: reactor.config().replay.auth_conditions,
                    identity: Some((
                        Some(runtime.account.address.clone()),
                        runtime.key.did().to_owned(),
                    )),
                    public_url: host.trust.public().map(str::to_owned),
                    prefix: config.server.prefix.clone(),
                    wait_limit: Some(config.server.answer_time()),
                    shutdown: host.shutdown.clone(),
                },
            );
            let tools = workflows::Tools(graph.clone());
            workflow_tools = Some(Arc::new(tools) as Arc<dyn mcp::Workflows>);
            builder.mount(Arc::new(graph))?;
            let routes = workflow::webhooks(engine.clone());
            let callback = workflow::oauth::router(engine.clone());
            workflow_routes = Some(routes.merge(callback));
            builder.mount(Arc::new(engine.clone()))?;
            tasks.push(Arc::new(engine));
        }
        if let Some(options) = &config.privacy {
            let secret = std::env::var("PH_PRIVACY_DEPLOYMENT_SECRET")
                .context("privacy requires PH_PRIVACY_DEPLOYMENT_SECRET")?;
            let service = ph_privacy::Privacy::new(
                host.clone(),
                ph_privacy::Secret::new(secret)?,
                options.clone(),
            )?;
            builder.mount(Arc::new(service.clone()))?;
            tasks.push(Arc::new(service));
        }
        if config.server.model_graphs {
            for model in reactor.registry().iter() {
                if reactor
                    .registry()
                    .latest(model.id())
                    .is_some_and(|m| m.version() == model.version())
                {
                    builder.mount(Arc::new(ModelGraph::new(model)?))?;
                }
            }
        }
        if config.server.drive_nodes {
            builder.mount(Arc::new(ph_api::DriveGraph))?;
        }
        for graph in graphs {
            builder.mount(graph)?;
        }
        let contributed = plugins.ready(&host).await?;
        for group in &contributed {
            for graph in &group.graphs {
                builder.mount(Arc::new(graph.clone()))?;
            }
        }
        let failures = Failures::new(config.strict_extensions, host.omitted.clone());
        let mut graphs = vec![];
        let mut nodes = workflow_nodes;
        let mut runners = processors
            .into_iter()
            .map(|p| Runner::shared(reactor.clone(), p))
            .collect::<Result<Vec<_>>>()?;
        if let Some(analytics) = analytics {
            if let Some(projection) = analytics.processor() {
                runners.push(Runner::new(reactor.clone(), projection)?);
            }
            builder.mount(Arc::new(analytics))?;
        }
        let fixed = runtime.packages.iter();
        let fixed = fixed.filter(|package| !runtime.manager.replaceable(&package.name));
        let fixed = fixed.cloned().collect();
        for (package, started) in Box::pin(exports::start_all(&provision, &host, fixed)).await? {
            for export in started {
                match export {
                    Export::Graph(_, Ok(graph)) => graphs.push(graph),
                    Export::Graph(export, Err(e)) => {
                        failures.leave_out(&package.name, &export, e)?;
                    }
                    Export::Processor(processor, timeout) => {
                        nodes.push(processor.node());
                        let mut runner = Runner::new(reactor.clone(), *processor)?;
                        runner.timeout = timeout;
                        runners.push(runner);
                    }
                    Export::Job(task) => tasks.push(Arc::new(task)),
                }
            }
        }
        let workers = Supervisor::default();
        let priority = extensions::Priority::default();
        // Later packages can also have processors.
        if !runners.is_empty()
            || config.approvals.exist()
            || !config.node.catalog.is_empty()
            || config.node.development.is_some()
        {
            tasks.push(Arc::new(priority.clone()));
            runners = runners
                .into_iter()
                .map(|r| r.controlled_by(priority.clone()))
                .collect();
        }
        let site = if let Some(site) = config.server.site() {
            let bundle = tokio::task::spawn_blocking(move || site.open()).await??;
            let bundle = bundle.with_drives(&runtime.drives.ids)?;
            if let Some(catalog) = &bundle.models {
                if let Some(browser) = &catalog.replay_fingerprint {
                    let server = reactor.config().replay.fingerprint();
                    ensure!(
                        browser == &server,
                        "Connect and Switchboard disagree on replay settings (browser={browser:?}, server={server:?})"
                    );
                }
                catalog.check(&reactor.registry())?;
            }
            Some(bundle)
        } else {
            None
        };
        let managed = packages::Packages::new(
            config,
            runtime,
            provision.clone(),
            priority.clone(),
            host.clone(),
            site.as_ref().and_then(|s| s.models.clone()),
            failures.clone(),
        );
        let max_body = host.limits.max_body_bytes;
        let (mut graphs, fixed) = failures
            .routes(&nodes, graphs, &contributed, max_body)
            .await?;
        managed.reserve_http(fixed.owners(&scopes))?;
        let count = graphs.len();
        graphs.extend(managed.restore().await?);
        builder.mount(Arc::new(managed.clone()))?;
        let inspection = inspection::Inspector::new(
            config,
            workflow_routes.is_some(),
            &host,
            &runners,
            cache.clone(),
            workers.monitor(),
            managed.clone(),
        );
        if config.server.inspection {
            builder.mount(Arc::new(inspection.clone()))?;
        }
        let connections = Arc::new(std::sync::OnceLock::new());
        if config.server.inspection_admin {
            tasks.push(Arc::new(Duties::one(inspection.memory.clone(), changes)));
            tasks.push(Arc::new(Duties::one(inspection.keyframes.clone(), changes)));
            builder.mount(Arc::new(inspection::SyncAdmin {
                host: host.clone(),
                remotes: connections.clone(),
            }))?;
            builder.mount(Arc::new(inspection::Admin(inspection)))?;
        }
        // The order of the packages in the settings decides a conflict. The
        // graphs of this server and of its plugins come before all of them.
        let optional = graphs
            .iter()
            .map(|g| Arc::new(g.clone()) as Arc<dyn Subgraph>);
        let (api, refused) = builder.build_with(&optional.collect::<Vec<_>>())?;
        let mut refused = refused.into_iter().collect::<BTreeMap<_, _>>();
        let mut fits = vec![];
        let mut added = vec![];
        for (index, graph) in graphs.into_iter().enumerate() {
            match refused.remove(&index) {
                Some(error) => failures.close(&graph, error).await?,
                None if index < count => fits.push(graph),
                None => added.push(graph),
            }
        }
        let graphs = fits;
        let fixed = package_http::Catalog::with_plugins(&nodes, &graphs, &contributed, max_body)?;
        managed.serve(added)?;
        piece_access.attach(&api)?;
        let mut router = ph_api::router(api.clone()).merge(package_http::router(
            &host,
            fixed,
            managed.clone(),
            hooks,
            scopes,
        )?);
        if let Some(hooks) = workflow_routes {
            router = router.merge(hooks);
        }
        let attachments = if let Some(routes) = attachment_routes {
            let service = routes.service.clone();
            router = router.merge(ph_attachments::router(routes));
            let name = "powerhouse/attachments";
            tasks.push(Arc::new(Duties::new(name, changes, service.duties())));
            Some(service)
        } else {
            None
        };
        let declared = if desktop.is_none() {
            runtime.declared_peers().await?
        } else {
            vec![]
        };
        let mut ids = std::collections::BTreeSet::new();
        for peer in config.peers.iter().chain(&declared) {
            ensure!(ids.insert(&peer.id), "duplicate peer id");
            let session = peer.session(runtime, &host.sync, attachments.as_ref())?;
            host.sync
                .register(
                    &session.remote,
                    ph_sync::Transport::source(&session.transport),
                )
                .await?;
            let follower = background::Follower {
                session,
                interval: Duration::from_millis(peer.interval_ms),
            };
            tasks.push(Arc::new(Duties::one(follower, changes)));
        }
        // A desktop app has its own way to connect a drive.
        let remotes = if desktop.is_none() {
            let peers = config.peers.iter().chain(&declared);
            let whole = peers.filter(|peer| peer.branch == "main" && peer.documents.is_empty());
            let configured = whole.map(|peer| peer.drive.clone()).collect();
            let store = reactor.store().clone();
            let sync = host.sync.clone();
            let remotes = remotes::RemoteDrives::load(
                runtime.client.clone(),
                sync,
                store,
                attachments.clone(),
                configured,
            )
            .await?;
            let remotes = Arc::new(remotes);
            let _ = connections.set(remotes.clone());
            Some(remotes)
        } else {
            None
        };
        if let Some(options) = config.tools() {
            let remotes = remotes.clone().map(|drives| mcp::Remotes {
                drives,
                local: config.server.host.is_loopback(),
            });
            router = router.merge(mcp::router(host.clone(), options, remotes, workflow_tools));
        }
        tasks.push(Arc::new(background::Resume {
            host: host.clone(),
            regained: runtime.regained(),
        }));
        for proc in &runners {
            proc.checkpoint().await?;
        }
        let mut names = std::collections::BTreeSet::new();
        for name in tasks
            .iter()
            .map(|t| t.name())
            .chain(runners.iter().map(Runner::name))
        {
            ensure!(
                !name.is_empty() && names.insert(name),
                "invalid or duplicate worker {name}"
            );
        }
        managed.bind(&api, names.into_iter().map(str::to_owned).collect())?;
        let mut scrape_router = None;
        if config.server.metrics {
            let sources = metrics::Sources {
                api: api.clone(),
                processors: runners.clone(),
                local: config.server.host.is_loopback(),
                workers: workers.monitor(),
                runtime,
                managed: managed.clone(),
                attachments: cache.clone(),
                workflows: workflow_engine.clone(),
                token: metrics::Token::read(&config.server)?,
                counts: self.metrics,
            };
            let (complete, scrape) = metrics::mount(router, sources);
            router = complete;
            scrape_router = Some(api.host.trust.protect(scrape));
        }
        let connect = if let Some(bundle) = site {
            let inventory = bundle.inventory.clone();
            router = ph_connect::mount(router, bundle);
            Some(inventory)
        } else {
            None
        };
        let lost = runtime.lost();
        let cancelled = host.shutdown.clone();
        let store = reactor.store().clone();
        let timeout = Duration::from_secs(config.server.request_seconds);
        router = router.layer(middleware::from_fn(move |req: Request, next: Next| {
            let unavailable = lost.is_cancelled() || cancelled.is_cancelled();
            let controller = priority.clone();
            let path = req.uri().path();
            // GraphQL and MCP also read with POST. They refuse each write.
            let mixed = path.starts_with("/graphql") || path == "/mcp";
            let writes = !mixed && !req.method().is_safe();
            let answers = !mixed && path != "/ready";
            let store = store.clone();
            async move {
                let refuse = || {
                    let status = StatusCode::SERVICE_UNAVAILABLE;
                    api::failure(status, api::STORE_UNAVAILABLE, api::NOT_WRITABLE)
                };
                if unavailable && req.uri().path() != "/health" {
                    return (StatusCode::SERVICE_UNAVAILABLE, "starting").into_response();
                }
                if writes && !store.writable() {
                    return refuse();
                }
                let started = std::time::Instant::now();
                let progress = Progress::default();
                // An upload may take as long as its bytes keep coming.
                let uploads = req.method() == Method::PUT && path_of_upload(req.uri().path());
                let req = match uploads {
                    true => {
                        req.map(|body| Body::from_stream(progress.follow(body.into_data_stream())))
                    }
                    false => req,
                };
                let result = match progress.watch(timeout, next.run(req)).await {
                    Some(response) if plain_too_large(&response) => api::failure(
                        StatusCode::PAYLOAD_TOO_LARGE,
                        "PAYLOAD_TOO_LARGE",
                        "The request body is too large.",
                    ),
                    Some(response) => response,
                    None => api::failure(
                        StatusCode::GATEWAY_TIMEOUT,
                        "REQUEST_TIMEOUT",
                        &api::too_slow(timeout),
                    ),
                };
                controller.request(started.elapsed());
                // Without the lease nobody knows what this caller may do, so an
                // answer such as "not found" is not final.
                let status = result.status();
                let failed = status.is_client_error() || status.is_server_error();
                if answers && failed && !store.writable() {
                    return refuse();
                }
                result
            }
        }));
        router = host.trust.protect(router);
        if !config.server.prefix.is_empty() {
            router = Router::new().nest(&config.server.prefix, router);
        }
        Ok(Embedded {
            provision,
            plugins,
            request_timeout: Duration::from_secs(config.server.request_seconds),
            drain: config.drain(),
            connect,
            api,
            remotes,
            workers,
            managed,
            attachments,
            graphs,
            nodes,
            processors: runners,
            tasks,
            router,
            scrape_router,
            workflow_engine,
        })
    }
}
/// Axum refuses a large body with a line of text.
fn plain_too_large(response: &axum::response::Response) -> bool {
    response.status() == StatusCode::PAYLOAD_TOO_LARGE
        && response
            .headers()
            .get(header::CONTENT_TYPE)
            .is_none_or(|kind| kind.as_bytes().starts_with(b"text/plain"))
}
fn path_of_upload(path: &str) -> bool {
    path.starts_with("/attachments/reservations/")
}
impl Attachments {
    /// Open the same content store for HTTP, peer sync and offline recovery.
    pub fn service(&self, runtime: &Runtime) -> Result<Service> {
        let a = self;
        ensure!(
            a.bucket.is_none() || a.directory.is_none(),
            "select one attachment backend"
        );
        let r = runtime.reactor().clone();
        let mut service = if let Some(bucket) = &a.bucket {
            #[cfg(feature = "s3")]
            {
                if let Some(config) = &a.s3 {
                    Service::s3_with_config(r, bucket, config)?
                } else {
                    Service::s3(r, bucket)?
                }
            }
            #[cfg(not(feature = "s3"))]
            anyhow::bail!("rebuild with s3 to use bucket {bucket}")
        } else if runtime.config.memory && a.directory.is_none() {
            Service::memory(r)
        } else {
            Service::filesystem(
                r,
                a.directory
                    .clone()
                    .unwrap_or_else(|| runtime.config.data_dir.join("attachments")),
            )?
        };
        service.max_bytes = a.max_bytes;
        service.ttl_seconds = a.reservation_ttl_seconds;
        service.max_open_reservations = a.max_open_reservations;
        service.max_account_bytes = a.max_account_bytes;
        service.max_total_bytes = a.max_total_bytes;
        service.unused_days = a.unused_days;
        Ok(service)
    }
}
impl Embedded {
    /// Replace the package of `node.development` by the build with this
    /// manifest, as [`packages::Packages::develop`] does.
    pub async fn develop(&self, manifest: &std::path::Path) -> Result<bool> {
        self.managed.develop(manifest).await
    }
    pub fn plugin_names(&self) -> Vec<&str> {
        self.plugins.names()
    }
    pub fn request_timeout(&self) -> Duration {
        self.request_timeout
    }
    pub fn router(&self) -> Router {
        self.router.clone()
    }
    pub fn monitor(&self) -> extensions::Monitor {
        self.workers.monitor()
    }
    /// The background work in passes, for a host that calls them itself and
    /// starts no server. It has no work of packages that an operator installed
    /// and of drives that `addRemoteDrive` connected.
    pub fn duties(&self) -> Vec<Arc<dyn Duty>> {
        let processors = self.processors.iter().flat_map(Task::duties);
        let tasks = self.tasks.iter().flat_map(|task| task.duties());
        processors.chain(tasks).collect()
    }
    async fn activate(&mut self) -> Result<()> {
        self.plugins.observe(Hook::OnDrivesReady).await?;
        for runner in &self.processors {
            runner.catch_up().await?;
            self.workers.start(runner.clone())?;
        }
        for task in &self.tasks {
            self.workers.mount(task.clone())?;
        }
        if let Some(remotes) = &self.remotes {
            remotes.start(self.workers.monitor()).await?;
        }
        self.managed.start();
        Ok(())
    }
    pub async fn close(mut self) -> Result<()> {
        // The processes of the packages need these until they end.
        let databases = self.provision.databases();
        let mut result = self.plugins.close().await;
        self.api.host.shutdown.cancel();
        result = result.and(self.managed.stop().await);
        if let Some(remotes) = &self.remotes {
            result = result.and(remotes.stop(self.drain).await);
        }
        result = result.and(self.workers.stop(self.drain).await);
        for graph in self.graphs {
            result = result.and(graph.close().await);
        }
        for node in self.nodes {
            result = result.and(node.close().await);
        }
        let closed = futures::future::join_all(databases.iter().map(|d| d.close())).await;
        result.and(closed.into_iter().collect())
    }
}

pub struct App {
    /// The listener of a start that had to wait.
    waiting: Option<api::Waiting>,
    pub telemetry: Option<ph_telemetry::Telemetry>,
    reporter: Option<Reporter>,
    pub runtime: Runtime,
    pub config: Config,
    pub services: Embedded,
}
impl std::ops::Deref for App {
    type Target = Embedded;
    fn deref(&self) -> &Self::Target {
        &self.services
    }
}
impl std::ops::DerefMut for App {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.services
    }
}
impl App {
    pub fn status(&self) -> Value {
        let mut workers = self.workers.status();
        workers.extend(self.managed.workers());
        let replay = self.runtime.reactor().config().replay;
        json!({"appKey":self.runtime.key.did(),"subgraphs":self.api.routes(),"omittedSubgraphs":self.api.host.omitted.list(),"workers":workers,"connect":self.connect,
            "plugins":self.plugin_names(),
            "workflowRuntime":if self.api.routes().iter().any(|name|name=="workflow-runtime") {"active"}
                else if self.config.workflow_runtime==Some(true) {"requires-administrator"} else {"disabled"},
            "execution":self.runtime.reactor().worker_stats(),
            "drives":self.runtime.drives,
            "featureFlags":ph_runtime::FeatureFlags::from(replay),"replayFingerprint":replay.fingerprint(),
            "packages":self.runtime.manager.packages().iter().map(|p|&p.name).collect::<Vec<_>>(),
            "readOnlyModels":self.runtime.reactor().read_only_models(),
            "models":self.runtime.reactor().registry().iter().map(|m|json!({"id":m.id(),"version":m.version()})).collect::<Vec<_>>()})
    }
    pub async fn start(self) -> Result<Switchboard> {
        Box::pin(Box::new(self).serve()).await
    }
    async fn serve(mut self: Box<Self>) -> Result<Switchboard> {
        if !self.api.host.trust.is_shared() {
            // `ph-rs` shows warnings only.
            tracing::warn!(
                "Web pages from another origin cannot use this server. To allow them, list their origins in server.origins or PH_SWITCHBOARD_ORIGINS."
            );
        }
        let starting = async {
            self.services.activate().await?;
            let limits = &self.config.server.limits;
            let metrics = match (self.config.server.metrics_address, &self.scrape_router) {
                (Some(address), Some(router)) => {
                    Some(api::serve_metrics(router.clone(), address, limits).await?)
                }
                _ => None,
            };
            let server = match self.waiting.take() {
                Some(waiting) => waiting.complete(self.router()),
                None => api::serve_with(self.router(), self.config.address(), limits).await?,
            };
            anyhow::Ok((server, metrics))
        }
        .await;
        match starting {
            Ok((server, metrics)) => Ok(Switchboard {
                app: self,
                server,
                metrics,
            }),
            Err(e) => {
                if let Some(reporter) = &self.reporter {
                    reporter.start_failed();
                }
                let _ = self.close().await;
                Err(e)
            }
        }
    }
    pub async fn close(self) -> Result<()> {
        let mut result = self.services.close().await;
        result = result.and(self.runtime.close().await);
        // A collector that is away must not make a complete stop a failure.
        if let Some(exporter) = self.telemetry
            && let Err(error) = exporter.close().await
        {
            tracing::warn!("the last metrics and traces were not sent: {error:#}");
        }
        if let Some(reporter) = self.reporter {
            result = result.and(reporter.close().await);
        }
        result
    }
}
pub struct Switchboard {
    /// On the heap, see `prepare_boxed`.
    pub app: Box<App>,
    server: api::Server,
    metrics: Option<api::Server>,
}
impl Switchboard {
    pub async fn start(config: Config) -> Result<Self> {
        Builder::new(config).start().await
    }
    pub fn address(&self) -> SocketAddr {
        self.server.address
    }
    pub fn url(&self) -> String {
        format!("http://{}{}", self.address(), self.app.config.server.prefix)
    }
    /// The listener of `server.metricsAddress`.
    pub fn metrics_address(&self) -> Option<SocketAddr> {
        self.metrics.as_ref().map(|server| server.address)
    }
    pub fn lost(&self) -> CancellationToken {
        self.app.runtime.lost()
    }
    pub async fn stop(self) -> Result<()> {
        self.app.api.host.shutdown.cancel();
        let server = tokio::time::timeout(self.app.config.drain(), self.server.stop())
            .await
            .context("HTTP drain timed out")
            .and_then(|v| v);
        if let Some(metrics) = self.metrics {
            // A scrape is short, and nobody waits for its end.
            let _ = tokio::time::timeout(Duration::from_secs(1), metrics.stop()).await;
        }
        server.and(self.app.close().await)
    }
}
