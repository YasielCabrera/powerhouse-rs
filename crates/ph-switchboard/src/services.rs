//! The assembly of all services, without a listener.
#[cfg(feature = "native")]
use crate::requests::{Calls, Requests};
use crate::{
    Attachments, Config, Scope, archive, background,
    config::AccessMode,
    exports::{self, Export, Started},
    failures::Failures,
    fleet, inspection, maintenance, metrics,
    moves::Moves,
    moving,
    objects::{Following, Objects},
    package_http, packages,
    pieces::Pieces,
    place::{Code, Parts, Place, Site},
    plugins::{Hook, Pipeline, Plugin},
    provision::{self, Provision},
    remotes, renown,
    reports::{self, Reports},
    segments,
    stopping::Deadline,
    uploads, workflows,
};
use anyhow::{Context, Result, ensure};
use axum::{
    Router,
    body::{Body, HttpBody as _},
    extract::Request,
    http::{Method, StatusCode, header},
    middleware::{self, Next},
    response::IntoResponse,
};
use ph_ai as ai;
use ph_analytics::Analytics;
use ph_api::{self as api, Api, Host, ModelGraph, Omission, Subgraph};
use ph_attachments::{DownloadSigner, Progress, Routes, Service};
use ph_extensions::{
    self as extensions, Background, Duties, Node, NodeGraph, NodeOptions, Passes, Processor,
    Runner, Supervisor, Task,
};
use ph_mcp as mcp;
use ph_rt::duty::{Changes, Duty};
use ph_runtime::{Role, Runtime};
use ph_workflow as workflow;
use std::{collections::BTreeMap, net::Ipv4Addr, sync::Arc, time::Duration};

/// The variable with the token of `/operator/run-due`.
#[cfg(feature = "native")]
const RUN_DUE_TOKEN: &str = "PH_RUN_DUE_TOKEN";

pub(crate) type WorkflowSetup =
    Box<dyn FnOnce(workflow::Builder, &Runtime) -> Result<workflow::Builder> + Send>;
pub(crate) type Setup = Box<dyn FnOnce(&Runtime, &mut Services<'_>) -> Result<()> + Send>;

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
    /// Assemble the services of a server from its parts, for a host such as a
    /// serverless Worker. It gives the requests to [`Embedded::router`], calls
    /// the work of [`Embedded::duties`] and [`Runtime::duties`], and ends with
    /// [`Embedded::close`]. This starts no listener, no timer and no task.
    ///
    /// The host counts as one with a public address, so the settings need
    /// sign-in or an explicit `allowPublicOpen`.
    pub async fn build(parts: Parts<'_>) -> Result<Embedded> {
        let Parts {
            mut config,
            runtime,
            variables,
            mut attachments,
            site,
            packages,
            databases,
            wake,
            renew,
            step_limit,
            large,
            recovery,
            reports,
            notice,
            platform,
            output,
            other_key,
            changes: slow,
            objects,
            setup,
        } = parts;
        ensure!(
            reports.is_some() || (config.telemetry.is_none() && config.error_reports.is_none()),
            "this host cannot send metrics, traces and error reports. Remove telemetry and errorReports from its settings"
        );
        ensure!(
            config.server.metrics_address.is_none(),
            "a host without a listener has no metrics address of its own"
        );
        ensure!(
            config.attachments.directory.is_none() && config.attachments.bucket.is_none(),
            "the host gives the attachment store itself, so the settings cannot name one"
        );
        ensure!(
            config.server.connect.is_none(),
            "the host gives the web application itself, so the settings cannot name one"
        );
        config.node = runtime.config.clone();
        // Rights that depend on a loopback address are not for this host.
        config.server.host = Ipv4Addr::UNSPECIFIED.into();
        if let Some(service) = &mut attachments {
            config.attachments.limit(service);
        }
        let place = Place {
            variables,
            attachments,
            site,
            code: packages.map_or(Code::Nobody, Code::Host),
            databases,
            background: Background::Host(Passes::default()),
            wake,
            renew,
            step_limit,
            large,
            recovery,
            reports: reports.clone(),
            notice,
            platform,
            other_key,
            changes: slow,
            connects: objects.as_ref().is_none_or(Objects::is_home),
            objects,
            sleeps: true,
            #[cfg(feature = "native")]
            files: false,
        };
        let installation = Installation {
            setup,
            javascript: NodeOptions {
                timeout: config.server.answer_time(),
                output,
                ..Default::default()
            },
            metrics: reports.as_ref().and_then(Reports::counts),
            ..Default::default()
        };
        let mut services = Box::pin(installation.embed(config, runtime, &[], place)).await?;
        if let Some(reports) = reports {
            let engine = services.workflow_engine.clone();
            let sync = services.api.host.sync.clone();
            services.router = reports.follow(services.router, &sync, engine);
        }
        Ok(services)
    }
}
#[derive(Default)]
pub(crate) struct Installation {
    pub setup: Vec<Setup>,
    pub scopes: Vec<Scope>,
    pub workflows: Option<WorkflowSetup>,
    pub graphs: Vec<Arc<dyn Subgraph>>,
    pub processors: Vec<Arc<dyn Processor>>,
    pub tasks: Vec<Arc<dyn Task>>,
    pub javascript: NodeOptions,
    pub metrics: Option<metrics::Counts>,
}

/// A running set of Switchboard services without a listener or a second
/// database owner. The application can execute GraphQL in process.
#[cfg_attr(not(feature = "native"), allow(dead_code))] // The native server reads all of it.
pub struct Embedded {
    plugins: Arc<Pipeline>,
    request_timeout: Duration,
    pub connect: Option<ph_connect::Inventory>,
    /// The site that the host serves, with the ids of its drives.
    pub site: Option<ph_connect::Published>,
    pub api: Api,
    pub attachments: Option<Service>,
    pub processors: Vec<Runner>,
    graphs: Vec<NodeGraph>,
    nodes: Vec<Node>,
    pub(crate) tasks: Vec<Arc<dyn Task>>,
    /// They look after this process, so each server has to run them itself.
    pub(crate) own_tasks: Vec<Arc<dyn Task>>,
    #[cfg(feature = "native")]
    requests: Option<Arc<Requests>>,
    pub(crate) router: Router,
    /// Only `/metrics`, for `server.metricsAddress`.
    pub(crate) scrape_router: Option<Router>,
    /// Absent in a desktop app.
    remotes: Option<Arc<remotes::RemoteDrives>>,
    /// Takes the packages of the first object, if this is another one.
    pub(crate) following: Option<Following>,
    /// If several objects are this server.
    pub(crate) moves: Option<Moves>,
    pub(crate) workers: Supervisor,
    /// For [`Embedded::own_tasks`].
    own_workers: Supervisor,
    pub(crate) managed: packages::Packages,
    provision: Provision,
    background: Background,
    drain: Duration,
    pub(crate) workflow_engine: Option<workflow::Engine>,
    /// Lets `/ready` tell about the processors.
    _looking: ph_api::Looking,
}
impl Installation {
    /// Assemble the services beside an application, and start their work.
    pub async fn embed(
        self,
        mut config: Config,
        runtime: &Runtime,
        plugins: &[Arc<dyn Plugin>],
        place: Place,
    ) -> Result<Embedded> {
        config.check(&place.variables)?;
        let mut provision = Provision::new(&config, self.javascript.clone(), &place)?;
        let pipeline =
            Pipeline::prepare(&mut config, &provision, plugins, Some(runtime), &place).await?;
        provision.plugins = pipeline.packages();
        let configured =
            Box::pin(self.configure(&config, runtime, place, pipeline.clone(), provision)).await;
        let mut embedded = match configured {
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
    pub async fn configure(
        mut self,
        config: &Config,
        runtime: &Runtime,
        mut place: Place,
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
        let limits = config.server.limits.on_platform();
        if let Some(notice) = config.platform_notice() {
            tracing::warn!("{notice}");
        }
        if let Some(platform) = limits.platform {
            host.sync = host.sync.with_answer_limit(platform.max_answer());
        }
        host.sync = host
            .sync
            .with_purge_authorities(settings.purge_authorities.clone())?
            .with_max_push(limits.max_push_operations)
            .with_request_limit(limits.body("/graphql/r"))
            .with_channel_cache(std::time::Duration::from_secs(
                u64::from(runtime.config.channel_cache_minutes) * 60,
            ));
        if let Some(large) = &place.large {
            host.large = Some(large.clone());
            host.sync = host.sync.with_steps();
        }
        host.require_authenticated = settings.require_authenticated_caller;
        host.auth_exempt_paths = settings
            .require_authenticated_caller_exempt_paths
            .iter()
            .map(|p| p.trim().trim_end_matches('/').to_owned())
            .collect();
        if settings.access.mode == AccessMode::Licensed {
            let cfg = &settings.access;
            let token = place
                .variables
                .string(&cfg.gate_token_env)
                .context("missing Vetra licence gate token")?;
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
        host.notice = place.notice.take();
        host.prefix = config.server.prefix.clone();
        host.sync_url = config.server.sync_url.clone();
        host.tokens = ph_identity::TokenRules {
            audience: settings.audience.clone(),
            address: host
                .trust
                .public()
                .map(|origin| format!("{origin}{}", host.prefix)),
            max_seconds: settings.max_token_seconds,
        };
        host.limits = Arc::new(limits);
        host.request_timeout = Some(Duration::from_secs(config.server.request_seconds));
        let mut several = None;
        if let Some(objects) = place.objects.take() {
            host.join_objects(objects.own, objects.count, objects.peers.clone())
                .await?;
            several = Some(objects);
        }
        let hooks = package_http::WebhookStore::new(&host);
        host.provide("webhooks", hooks.clone())?;
        host.restore().await?;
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
        let cache = place.attachments(config, runtime)?;
        let attachment_routes = if let Some(service) = &cache {
            let mut routes = Routes::new(host.clone(), service.clone());
            routes.max_ttl_seconds = config.attachments.download_ttl_seconds;
            let secret = place.variables.raw(&config.attachments.signing_secret_env);
            let signer = if let Some(secret) = secret {
                let s = secret.to_str().context("invalid signing secret encoding")?;
                ensure!(
                    s == s.trim() && s.chars().count() >= 32,
                    "invalid attachment signing secret"
                );
                Some(DownloadSigner::new(s)?)
            } else if config.server.host.is_loopback() && !config.is_one_of_many() {
                // Another server could not check the links of this one.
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
        #[cfg(feature = "native")]
        let requests = {
            let passes = place.background.passes();
            passes.and_then(|passes| Requests::new(runtime, passes))
        };
        #[cfg(feature = "native")]
        if let Some(requests) = requests.clone() {
            host.notice = Some(Arc::new(move || {
                let requests = requests.clone();
                Box::pin(async move { requests.notice().await })
            }));
        }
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
                tracing::warn!(target: crate::LOG, "skipping AI gateway on open host");
                false
            } else {
                true
            }
        });
        let available = runtime.manager.available().await?;
        provision.check_names(|name| {
            available.iter().any(|known| known.package.name == name)
                || runtime.packages.iter().any(|package| package.name == name)
        });
        let mut pieces = vec![];
        for package in &runtime.packages {
            for (i, entry) in package.extensions.iter().enumerate() {
                // Without the runtime, nothing can call a piece.
                if entry.kind == "piece"
                    && config.workflow_runtime != Some(false)
                    && provision.runs_code()
                    && !provision.hosted()
                {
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
        if !has_flows
            && config.workflow_runtime.is_none()
            && workflow::unfinished_runs(reactor.store().as_ref()).await?
        {
            // Without the runtime, nobody could see or cancel them.
            has_flows = managed && place.has_vault(runtime);
            if !has_flows {
                tracing::warn!(
                    target: crate::LOG,
                    "runs of removed workflows are unfinished. To cancel them, start the workflow runtime with an administrator and the workflow secrets key"
                );
            }
        }
        if !has_flows && config.wants_workflows() {
            if config.workflow_runtime == Some(true) {
                tracing::warn!(target: crate::LOG, "{}", config.workflow_setup());
            } else {
                // A new project starts like this.
                tracing::info!(
                    target: crate::LOG,
                    "workflow documents are stored and do not run. That needs an administrator and a policy other than OPEN"
                );
            }
        }
        ensure!(
            has_flows || config.workflow_oauth.is_none(),
            "OAuth requires a registered workflow"
        );
        let vault = if has_flows || ai_config.is_some() {
            Some(Box::pin(place.vault(runtime)).await?)
        } else {
            None
        };
        if let Some(options) = ai_config {
            let demo = options.demo_key_env.as_deref().map(|name| {
                let key = place.variables.text(name);
                let key = key.filter(|key| !key.trim().is_empty());
                key.with_context(|| format!("ai.demoKeyEnv needs a value in {name}"))
            });
            let gateway = ai::router(
                options.clone(),
                demo.transpose()?,
                vault.clone().context("missing AI credential store")?,
            )?;
            scopes.push(Scope::new(ai::PACKAGE, gateway));
        }
        let mut workflow_nodes = vec![];
        let mut piece_host = None;
        if has_flows {
            ensure!(
                !host.read_settings(|auth| auth.is_supreme_admin(None))?
                    && !settings.admins.is_empty(),
                "{}",
                config.workflow_setup()
            );
            let vault = vault.clone().context("missing workflow credential store")?;
            let limits = config.workflow_limits.clone();
            let max_bytes = limits.file_bytes as u64;
            let mut setup = workflow::Builder::new(reactor.store().clone())
                .following(reactor.growth())
                .secrets(workflow::SharedSecrets::new(
                    vault.clone(),
                    config.workflow_secrets.clone(),
                ))
                .limits(limits);
            let runner = reactor.clone();
            setup = setup.around_runs(move |run| {
                let reactor = runner.clone();
                Box::pin(async move { reactor.watch_rest(workflow::DUTY, run).await })
            });
            if let Some(wake) = place.wake.clone() {
                setup = setup.on_wait(wake);
            }
            if let Some(limit) = place.step_limit {
                setup = setup.step_limit(limit);
            }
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
            if provision.hosted() {
                setup = setup.changing_pieces();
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
                settings.clients = place.oauth_clients();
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
            piece_host = provision.hosted().then(|| {
                let limits = config.workflow_limits.clone();
                Pieces::new(engine.clone(), piece_access.clone(), limits)
            });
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
                    shutdown: (*host.shutdown).clone(),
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
        let mut privacy = None;
        if let Some(options) = &config.privacy {
            let secret = place
                .variables
                .string(crate::config::PRIVACY_SECRET)
                .with_context(|| format!("privacy requires {}", crate::config::PRIVACY_SECRET))?;
            let service = ph_privacy::Privacy::new(
                host.clone(),
                ph_privacy::Secret::new(secret)?,
                options.clone(),
            )?;
            let service = service.with_recovery(place.recovery);
            privacy = Some(service.clone());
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
        if !provision.hosted() {
            for group in &contributed {
                for graph in &group.graphs {
                    builder.mount(Arc::new(graph.clone()))?;
                }
            }
        }
        let failures = Failures::new(config.strict_extensions, host.omitted.clone());
        for aside in &runtime.aside {
            // The runtime has written it into the log.
            let omission = Omission::package(&aside.package, &aside.reason);
            host.omitted.add(omission);
        }
        let mut graphs = vec![];
        let mut nodes = workflow_nodes;
        let max_body = host.limits.max_body_bytes;
        let mut contributed = contributed;
        if provision.hosted() {
            // Its plugins do not stop the server, like all code of packages.
            contributed = failures.plugins(&nodes, contributed, max_body)?;
            graphs.extend(contributed.iter().flat_map(|group| group.graphs.clone()));
        }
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
        // A host without processes can start each package later, like one that an
        // operator installs.
        let fixed = fixed
            .filter(|package| !provision.hosted() && !runtime.manager.replaceable(&package.name));
        let fixed = fixed.cloned().collect();
        for (package, started) in Box::pin(exports::start_all(&provision, &host, fixed)).await? {
            let Started::Runs(started) = started else {
                continue;
            };
            for export in started {
                match export {
                    Export::Graph(_, Ok(graph)) => graphs.push(graph),
                    Export::Graph(part, Err(e)) => {
                        failures.leave_out(&package.name, (&part.kind, &part.export), e)?;
                    }
                    Export::Processor(processor, timeout) => {
                        nodes.push(processor.node());
                        let mut runner = Runner::new(reactor.clone(), *processor)?;
                        runner.timeout = timeout;
                        let build = packages::Build::of(&package, &runtime.manager, false)?;
                        runners.push(runner.installed_by(Arc::new(build)));
                    }
                    Export::Job(task) => tasks.push(Arc::new(task)),
                    // The engine has them already.
                    Export::Piece(_) => {}
                    Export::Unsupported(kind, export) => {
                        failures.unsupported(&package.name, &kind, &export)?;
                    }
                }
            }
        }
        let workers = Supervisor::on(place.background.clone());
        let mut own_tasks: Vec<Arc<dyn Task>> = vec![];
        #[cfg(feature = "native")]
        let own_background = match &requests {
            Some(requests) => {
                own_tasks.push(Arc::new(Calls(requests.clone())));
                Background::Program
            }
            None => place.background.clone(),
        };
        #[cfg(not(feature = "native"))]
        let own_background = place.background.clone();
        let own_workers = Supervisor::on(own_background).reporting_to(workers.monitor());
        // Nobody asks such a server for anything else than its health.
        let answers = runtime.config.role != Role::Background;
        let priority = extensions::Priority::default();
        // Later packages can also have processors.
        if !runners.is_empty()
            || config.approvals.exist()
            || !config.node.catalog.is_empty()
            || config.node.development.is_some()
            || (provision.hosted() && !runtime.packages.is_empty())
            || runtime.manager.uploads().is_some()
        {
            own_tasks.push(Arc::new(priority.clone()));
            runners = runners
                .into_iter()
                .map(|r| r.controlled_by(priority.clone()))
                .collect();
        }
        let site = match answers {
            true => place.site(config).await?,
            false => None,
        };
        let site = site
            .map(|site| site.with_drives(&runtime.drives.ids))
            .transpose()?;
        let site_models = site.as_ref().and_then(Site::models);
        if let Some(catalog) = &site_models {
            let replay = reactor.config().replay.fingerprint();
            catalog.fits(&reactor.registry(), &replay)?;
        }
        let mut own = provision.clone();
        own.pieces = piece_host;
        let managed = packages::Packages::new(
            config,
            runtime,
            own,
            priority.clone(),
            host.clone(),
            site_models,
            failures.clone(),
        );
        let (mut graphs, fixed) = failures
            .routes(&nodes, graphs, &contributed, max_body)
            .await?;
        managed.reserve_http(fixed.owners(&scopes))?;
        let count = graphs.len();
        graphs.extend(managed.restore().await?);
        tasks.extend(managed.late()?);
        if let Some(duty) = plugins.duties(&host, place.renew.clone()) {
            tasks.push(Arc::new(Duties::one(duty, changes)));
        }
        if let Some(uploads) = runtime.manager.uploads() {
            tasks.push(Arc::new(Duties::one(uploads.unused(), changes)));
        }
        if !runtime.manager.aside().is_empty() {
            let repair = uploads::Repair {
                packages: managed.clone(),
                renew: place.renew.clone(),
            };
            tasks.push(Arc::new(Duties::one(repair, changes)));
        }
        let following = host
            .has_home()
            .then(|| Following::new(host.clone(), managed.clone()));
        if let Some(following) = following.clone() {
            tasks.push(Arc::new(Duties::one(following, changes)));
        }
        let moves = match several {
            Some(objects) => {
                let settled = runtime.drives.ids.values().cloned().collect();
                let (files, runners) = (cache.clone(), runners.clone());
                let moves =
                    Moves::open(&host, objects, files, runners, managed.clone(), settled).await?;
                tasks.push(Arc::new(Duties::one(moves.clone(), changes)));
                builder.mount(Arc::new(moves.clone()))?;
                Some(moves)
            }
            None => None,
        };
        builder.mount(Arc::new(managed.clone()))?;
        let kinds: Vec<Box<dyn maintenance::Kind>> = vec![
            Box::new(maintenance::Check {
                reactor: reactor.clone(),
                facts: maintenance::Facts::of(runtime, host.sync.clone()),
                most: maintenance::Check::ONLINE,
            }),
            Box::new(maintenance::Compact {
                reactor: reactor.clone(),
                online: true,
            }),
            Box::new(maintenance::Rebuild {
                reactor: reactor.clone(),
            }),
            Box::new(maintenance::VaultRotation {
                vault: vault.clone(),
            }),
            Box::new(maintenance::KeyRotation {
                handover: place.handover(runtime),
            }),
        ];
        let slow = place.changes.clone();
        let slow = slow.unwrap_or_else(|| maintenance::changes(&reactor));
        let upkeep = maintenance::Service::new(reactor.clone(), kinds, slow);
        // Another server with this store can have a graph that starts it.
        own_tasks.push(Arc::new(Duties::one(upkeep.clone(), changes)));
        let inspection = inspection::Inspector::new(
            config,
            workflow_routes.is_some(),
            &host,
            &runners,
            cache.clone(),
            (workers.monitor(), upkeep),
            managed.clone(),
        );
        if config.server.inspection {
            builder.mount(Arc::new(inspection.clone()))?;
        }
        let connections = Arc::new(std::sync::OnceLock::new());
        if config.server.inspection_admin {
            own_tasks.push(Arc::new(Duties::one(inspection.memory.clone(), changes)));
            own_tasks.push(Arc::new(Duties::one(inspection.keyframes.clone(), changes)));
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
        let optional = optional.collect::<Vec<_>>();
        let (api, refused) = builder.build_stored(&optional).await?;
        let mut refused = refused.into_iter().collect::<BTreeMap<_, _>>();
        let mut fits = vec![];
        let mut added = vec![];
        for (index, graph) in graphs.into_iter().enumerate() {
            match refused.remove(&index) {
                Some(error) if index < count => failures.close(&graph, error).await?,
                Some(error) => managed.refuse(graph, error).await?,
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
        let identity = runtime.key.did();
        router = router.merge(moving::router(
            host.clone(),
            config,
            runtime,
            place.other_key.is_some(),
            place.platform.as_ref().and_then(|own| own.files.clone()),
        ));
        router = router.merge(archive::router(
            host.clone(),
            identity,
            place.platform.clone(),
        ));
        if let Some(uploads) = runtime.manager.uploads() {
            router = router.merge(uploads::router(host.clone(), uploads.clone()));
        }
        if host.reactor.store().segments().is_some() {
            let duty = segments::Mover(host.reactor.clone());
            tasks.push(Arc::new(Duties::new(
                segments::NAME,
                changes,
                vec![Arc::new(duty)],
            )));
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
        let followers =
            background::Followers::new(&host.sync, attachments.as_ref(), changes, place.sleeps);
        let (mut declared, mut unknown) = (vec![], vec![]);
        if place.connects {
            for link in runtime.drive_links()? {
                match link.known().await? {
                    Some(peer) => declared.push(peer),
                    None => unknown.push(link),
                }
            }
        }
        let mut ids = std::collections::BTreeSet::new();
        for peer in config.peers.iter().chain(&declared) {
            ensure!(ids.insert(&peer.id), "duplicate peer id");
            let session = peer.session(runtime, &host.sync, attachments.as_ref())?;
            tasks.push(Arc::new(followers.follow(peer, Some(session)).await?));
        }
        let channels = background::Channels::new(host.sync.clone());
        tasks.push(Arc::new(Duties::one(channels, changes)));
        if config.node.channel_retention_days > 0 {
            let days = u64::from(config.node.channel_retention_days);
            let silent = background::Silent {
                sync: host.sync.clone(),
                age: std::time::Duration::from_secs(days * 24 * 60 * 60),
                grace: std::time::Duration::from_millis(
                    config.privacy.clone().unwrap_or_default().marker_grace_ms,
                ),
                privacy,
                place: Default::default(),
            };
            tasks.push(Arc::new(Duties::one(silent, changes)));
        }
        let unchecked = background::Unchecked(host.sync.clone());
        tasks.push(Arc::new(Duties::one(unchecked, changes)));
        // A desktop app has its own way to connect a drive.
        let remotes = if place.connects {
            let peers = config.peers.iter().chain(&declared);
            let whole = peers.filter(|peer| peer.branch == "main" && peer.documents.is_empty());
            let configured = whole.map(|peer| peer.drive.clone()).collect();
            let store = reactor.store().clone();
            let sync = host.sync.clone();
            let remotes = remotes::RemoteDrives::load(
                runtime.client.clone(),
                sync,
                store,
                followers.clone(),
                unknown.clone(),
                configured,
            )
            .await?;
            let remotes = Arc::new(remotes);
            for link in unknown {
                let discovery = background::Discovery::new(link, &remotes, &followers);
                tasks.push(Arc::new(Duties::one(discovery, changes)));
            }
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
        own_tasks.push(Arc::new(background::Resume {
            host: host.clone(),
            packages: managed.clone(),
            regained: runtime.regained(),
        }));
        for proc in &runners {
            proc.checkpoint().await?;
        }
        let mut names = std::collections::BTreeSet::new();
        for name in tasks
            .iter()
            .chain(&own_tasks)
            .map(|t| t.name())
            .chain(runners.iter().map(Runner::name))
        {
            ensure!(
                !name.is_empty() && names.insert(name),
                "invalid or duplicate worker {name}"
            );
        }
        managed.bind(&api, names.into_iter().map(str::to_owned).collect())?;
        if !answers {
            router = ph_api::health(api.clone());
        }
        #[cfg(feature = "native")]
        if let Some(requests) = &requests {
            let own = config.server.run_due_token_env.as_deref();
            let token = metrics::Token::named(own, RUN_DUE_TOKEN, &place.variables)?;
            if let Some(token) = token {
                let time = Duration::from_secs(config.server.request_seconds);
                router = router.merge(requests.run_due(&api, token, time));
            }
        }
        let looking = host.behind.ask({
            let (reactor, runners) = (reactor.clone(), runners.clone());
            let managed = managed.watch_runners();
            move || {
                let runners = runners.iter().cloned().chain(managed());
                Box::pin(background::lagging(reactor.clone(), runners.collect()))
            }
        });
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
                token: metrics::Token::read(&config.server, &place.variables)?,
                counts: self.metrics,
                numbers: place.reports.as_ref().map(Reports::numbers),
                console: answers,
            };
            let (complete, scrape) = metrics::mount(router, sources);
            router = complete;
            scrape_router = Some(api.host.trust.protect(scrape));
        }
        let (connect, site) = match site {
            #[cfg(feature = "native")]
            Some(Site::Bundle(bundle)) => {
                let inventory = bundle.inventory.clone();
                router = ph_connect::mount(router, bundle);
                (Some(inventory), None)
            }
            Some(Site::Published(site)) => (None, Some(site)),
            None => (None, None),
        };
        let lost = runtime.lost();
        let cancelled = host.shutdown.clone();
        let store = reactor.store().clone();
        let timeout = Duration::from_secs(config.server.request_seconds);
        let room = host.large.as_ref().map(|large| large.room.clone());
        let anchor = host.clone();
        router = router.layer(middleware::from_fn(move |req: Request, next: Next| {
            let unavailable = lost.is_cancelled() || cancelled.is_cancelled();
            let controller = priority.clone();
            let path = req.uri().path();
            // GraphQL and MCP also read with POST. They refuse each write.
            let mixed = path.starts_with("/graphql") || path == "/mcp";
            let writes = !mixed && !req.method().is_safe();
            let moves = path == crate::moving::PATH;
            let answers = !mixed && path != "/ready";
            let store = store.clone();
            let room = room.clone();
            let host = anchor.clone();
            async move {
                let refuse = || {
                    let status = StatusCode::SERVICE_UNAVAILABLE;
                    let reason = api::not_writable(store.as_ref());
                    api::failure(status, api::STORE_UNAVAILABLE, reason)
                };
                if unavailable && req.uri().path() != "/health" {
                    return (StatusCode::SERVICE_UNAVAILABLE, "starting").into_response();
                }
                if writes && !store.writable() {
                    return refuse();
                }
                if writes
                    && !moves
                    && let Some(to) = store.moved_to()
                {
                    return api::moved(&to);
                }
                let started = ph_rt::time::Instant::now();
                let progress = Progress::default();
                // An upload may take as long as its bytes keep coming.
                let uploads = req.method() == Method::PUT && path_of_upload(req.uri().path());
                let mut req = match uploads {
                    true => {
                        req.map(|body| Body::from_stream(progress.follow(body.into_data_stream())))
                    }
                    false => req,
                };
                // So may a large push while its operations are read.
                let moves = progress.clone();
                let moves = api::Moves(Arc::new(move || moves.moved()));
                req.extensions_mut().insert(moves);
                let share = host.share_of(&req);
                let answer = share.hold(async {
                    match &room {
                        // An upload is never in the memory as a whole.
                        Some(room) if !uploads => room.answer(req, next).await,
                        _ => next.run(req).await,
                    }
                });
                let result = match progress.watch(timeout, answer).await {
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
                // If another server can have the lease, nobody knows what this
                // caller may do, so an answer such as "not found" is not final.
                let status = result.status();
                let failed = status.is_client_error() || status.is_server_error();
                let wrote = result.extensions().get::<package_http::Wrote>();
                if answers && failed && wrote.is_none() && !store.readable() {
                    return refuse();
                }
                result
            }
        }));
        #[cfg(feature = "native")]
        if let Some(requests) = &requests {
            let requests = requests.clone();
            router = router.layer(middleware::from_fn(move |req: Request, next: Next| {
                requests.clone().answer(req, next)
            }));
        }
        if place.reports.is_some() {
            router = router.layer(middleware::from_fn(reports::name_route));
        }
        router = host.trust.protect(router);
        if !config.server.prefix.is_empty() {
            // As a service it also gets the prefix with a slash at the end,
            // which is the start page of a site there.
            router = Router::new().nest_service(&config.server.prefix, router);
        }
        if let Some(platform) = host.limits.platform {
            let most = platform.max_answer();
            router = router.layer(middleware::from_fn(move |req: Request, next: Next| {
                stream_large(req, next, most)
            }));
        }
        Ok(Embedded {
            provision,
            plugins,
            request_timeout: Duration::from_secs(config.server.request_seconds),
            drain: config.drain(),
            connect,
            site,
            api,
            remotes,
            workers,
            managed,
            following,
            moves,
            attachments,
            graphs,
            nodes,
            processors: runners,
            tasks,
            own_tasks,
            #[cfg(feature = "native")]
            requests,
            own_workers,
            background: place.background,
            router,
            scrape_router,
            workflow_engine,
            _looking: looking,
        })
    }
}
/// A platform takes an answer above `most` bytes only as a stream, so such an
/// answer goes without its length.
async fn stream_large(req: Request, next: Next, most: usize) -> axum::response::Response {
    let head = req.method() == Method::HEAD;
    let mut answer = next.run(req).await;
    let length = answer.headers().get(header::CONTENT_LENGTH);
    let length = length.and_then(|n| n.to_str().ok()?.parse().ok());
    let length = length.or(answer.body().size_hint().exact());
    if head || length.is_none_or(|n: u64| n <= most as u64) {
        return answer;
    }
    answer.headers_mut().remove(header::CONTENT_LENGTH);
    answer.map(|body| Body::from_stream(body.into_data_stream()))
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
    path.starts_with("/attachments/reservations/") || path.starts_with(uploads::PATH)
}
#[cfg(feature = "native")]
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
        a.limit(&mut service);
        Ok(service)
    }
}
impl Attachments {
    fn limit(&self, service: &mut Service) {
        service.max_bytes = self.max_bytes;
        service.ttl_seconds = self.reservation_ttl_seconds;
        service.max_open_reservations = self.max_open_reservations;
        service.max_account_bytes = self.max_account_bytes;
        service.max_anonymous_bytes = self.max_anonymous_bytes;
        service.max_total_bytes = self.max_total_bytes;
        service.unused_days = self.unused_days;
        service.share_upload_memory(self.upload_memory_mb);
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
    /// The background work in passes, for a host that calls them itself. After
    /// [`Services::build`] this is all of it now, except the work of the
    /// [`Runtime`], and [`Embedded::news`] tells when to ask again. After [`Builder::mount`](crate::Builder::mount) the
    /// server does it all itself. This is then the work that it began with.
    pub fn duties(&self) -> Vec<Arc<dyn Duty>> {
        if let Some(passes) = self.background.passes() {
            return passes.duties();
        }
        let processors = self.processors.iter().flat_map(Task::duties);
        let tasks = self.tasks.iter().chain(&self.own_tasks);
        let tasks = tasks.flat_map(|task| task.duties());
        processors.chain(tasks).collect()
    }
    /// Tells when [`Embedded::duties`] has others than before, because an
    /// operator installed a package or connected a drive, or removed one. The
    /// duties that stay are the same. One that is gone was closed, and another
    /// pass of it does nothing.
    pub fn news(&self) -> Changes {
        let passes = self.background.passes();
        passes.map_or_else(Changes::default, |passes| passes.changes().clone())
    }
    pub(crate) async fn activate(&mut self) -> Result<()> {
        self.plugins.observe(Hook::OnDrivesReady).await?;
        let reactor = self.api.host.reactor.clone();
        let shared = reactor.store().shared().is_some();
        for runner in &self.processors {
            // Each one catches up beside the requests, because this can take a
            // long time. With several servers, only the one that gets the turn
            // prepares it.
            if self.background.passes().is_none() && !shared {
                runner.check().await?;
            }
            self.workers.start(runner.clone())?;
        }
        for task in &self.tasks {
            self.workers.mount(task.clone())?;
        }
        for task in &self.own_tasks {
            self.own_workers.mount(task.clone())?;
        }
        if let Some(remotes) = &self.remotes {
            let workers = Supervisor::on(self.background.clone());
            let workers = workers.reporting_to(self.workers.monitor());
            remotes.start(workers).await?;
        }
        self.managed.start();
        let remotes = self.remotes.as_ref();
        if let Some(others) = fleet::Others::new(reactor.store(), &self.managed, remotes) {
            let others = Arc::new(others);
            #[cfg(feature = "native")]
            if let Some(requests) = &self.requests {
                let _ = requests.others.set(others.clone());
            }
            let others = Duties::new(fleet::OTHERS, reactor.growth(), vec![others]);
            self.own_workers.mount(Arc::new(others))?;
        }
        Ok(())
    }
    pub async fn close(self) -> Result<()> {
        let deadline = Deadline::after(self.drain);
        self.close_until(&deadline).await
    }
    pub(crate) async fn close_until(mut self, deadline: &Deadline) -> Result<()> {
        // The processes of the packages need these until they end.
        #[cfg(feature = "native")]
        let databases = self.provision.databases();
        let mut result = self.plugins.close_until(deadline).await;
        self.api.host.shutdown.cancel();
        let remotes = async {
            match &self.remotes {
                Some(remotes) => remotes.stop(deadline.work()).await,
                None => Ok(()),
            }
        };
        let (packages, remotes, workers) = futures::future::join3(
            self.managed.stop(deadline),
            remotes,
            self.workers.stop(deadline.work()),
        )
        .await;
        result = result.and(packages).and(remotes).and(workers);
        // They look after the work above, and end at once without it.
        result = result.and(self.own_workers.stop(deadline.work()).await);
        let graphs: Vec<_> = self.graphs.iter().map(|graph| graph.close()).collect();
        let nodes: Vec<_> = self.nodes.iter().map(|node| node.close()).collect();
        let (graphs, nodes) = futures::future::join(
            deadline.all("a subgraph", graphs),
            deadline.all("a package", nodes),
        )
        .await;
        result = result.and(graphs).and(nodes);
        #[cfg(feature = "native")]
        {
            // Their processes end before the deadline, also if they are killed.
            let limit = deadline.rest().saturating_sub(Duration::from_secs(1));
            let databases = databases.iter().map(|d| d.close_within(limit)).collect();
            let closed = deadline.all("the database of a package", databases);
            result = result.and(closed.await);
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::routing::get;
    use tower::ServiceExt;

    #[tokio::test]
    async fn only_a_large_answer_goes_without_its_length() {
        let ranged = async || (StatusCode::PARTIAL_CONTENT, "x".repeat(11));
        let router = Router::new()
            .route("/small", get(async || "x".repeat(10)))
            .route("/large", get(ranged))
            .layer(middleware::from_fn(|req: Request, next: Next| {
                stream_large(req, next, 10)
            }));
        for (method, path, status, length, size) in [
            (Method::GET, "/small", 200, true, 10),
            (Method::GET, "/large", 206, false, 11),
            (Method::HEAD, "/large", 206, true, 0),
        ] {
            let request = axum::http::Request::builder().method(method).uri(path);
            let request = request.body(Body::empty()).unwrap();
            let answer = router.clone().oneshot(request).await.unwrap();
            assert_eq!(answer.status().as_u16(), status);
            let known = answer.headers().contains_key(header::CONTENT_LENGTH)
                || answer.body().size_hint().exact().is_some_and(|n| n > 0);
            assert_eq!(known, length, "{path}");
            let body = axum::body::to_bytes(answer.into_body(), 100).await.unwrap();
            assert_eq!(body.len(), size, "{path}");
        }
    }
}
