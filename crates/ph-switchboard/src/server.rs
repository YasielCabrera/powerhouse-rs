//! The server as a program: its log, its start, its listener and its stop.
use crate::{
    Config, Embedded, Scope, Services, metrics,
    place::Place,
    plugins::{self, Pipeline},
    provision::Provision,
    services::{Installation, Setup, WorkflowSetup},
    stopping::Deadline,
};
use anyhow::{Context, Result, ensure};
use axum::{
    extract::Request,
    middleware::{self, Next},
};
use ph_api::{self as api, Subgraph};
use ph_attachments::Service;
use ph_extensions::{Crashed, NodeOptions, Processor, Task};
use ph_runtime::{self as runtime, Runtime};
use ph_sdk::{CancellationToken, reactor::Observer};
use ph_telemetry::Reporter;
use ph_workflow as workflow;
use serde_json::{Value, json};
use std::{net::SocketAddr, sync::Arc, time::Duration};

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
        .inspect_err(|e| {
            tracing::warn!(
                target: crate::LOG,
                "no health checks on {address} during the wait: {e:#}"
            )
        })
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
        let place = Place::computer(self.config.node.role);
        let provision = Provision::new(&self.config, self.javascript.clone(), &place)?;
        let pipeline =
            Pipeline::prepare(&mut self.config, &provision, &self.plugins, None, &place).await?;
        self.runtime.config = self.config.node.clone();
        let result =
            Box::pin(self.prepare_with(pipeline.clone(), provision, place, reporter)).await;
        if result.is_err() {
            let _ = pipeline.close().await;
        }
        result
    }
    async fn prepare_with(
        mut self: Box<Self>,
        pipeline: Arc<Pipeline>,
        provision: Provision,
        place: Place,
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
        let mut result =
            Box::pin(self.assemble(telemetry.clone(), pipeline, provision, place)).await;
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
        let place = Place {
            attachments: Some(cache.clone()),
            connects: false,
            objects: None,
            ..Place::computer(runtime.config.role)
        };
        Box::pin(installation.embed(config, runtime, &plugins, place)).await
    }

    async fn assemble(
        self: Box<Self>,
        telemetry: Option<ph_telemetry::Telemetry>,
        pipeline: Arc<Pipeline>,
        provision: Provision,
        place: Place,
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
            place,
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
            let sync = composition.api.host.sync.clone();
            if let Some(sampler) = t.sampler(sync, runners, workflows) {
                composition.own_tasks.push(Arc::new(sampler));
            }
            let exporter = t.record().clone();
            composition.router =
                composition
                    .router
                    .layer(middleware::from_fn(move |req: Request, next: Next| {
                        let exporter = exporter.clone();
                        async move {
                            let (method, headers) = crate::reports::origin(&req);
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

/// How long the return of the lease can take at the end of a stop.
const RELEASE: Duration = Duration::from_secs(3);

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
                target: crate::LOG,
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
        let deadline = Deadline::after(self.config.drain());
        let mut result = self.services.close_until(&deadline).await;
        // Writes that need longer stay in the store for the next start.
        let rest = deadline.rest().max(Duration::from_secs(1));
        // A database that does not answer cannot take the lease back. It ends
        // by itself then.
        let closed = tokio::time::timeout(rest + RELEASE, self.runtime.close_within(rest)).await;
        let closed = closed.context("the store did not close in time");
        result = result.and(closed.flatten());
        let (exporter, reporter) = (self.telemetry, self.reporter);
        let telemetry = async {
            // A collector that is away must not make a complete stop a failure.
            if let Some(exporter) = exporter
                && let Err(error) = exporter.close().await
            {
                tracing::warn!(target: crate::LOG, "the last metrics and traces were not sent: {error:#}");
            }
        };
        let reports = async {
            match reporter {
                Some(reporter) => reporter.close().await,
                None => Ok(()),
            }
        };
        let ((), reported) = tokio::join!(telemetry, reports);
        result.and(reported)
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
        let server = tokio::time::timeout(self.app.config.drain(), self.server.stop());
        let metrics = async {
            if let Some(metrics) = self.metrics {
                // A scrape is short, and nobody waits for its end.
                let _ = tokio::time::timeout(Duration::from_secs(1), metrics.stop()).await;
            }
        };
        let (server, ()) = tokio::join!(server, metrics);
        let server = server.context("HTTP drain timed out").and_then(|v| v);
        server.and(self.app.close().await)
    }
}
