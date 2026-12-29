use crate::{place::Variables, reports};
use anyhow::{Result, ensure};
use axum::{
    Router,
    extract::{Request, State},
    http::{HeaderMap, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::get,
};
use ph_api::Api;
use ph_extensions::Runner;
use ph_rt::time::{Duration, Instant};
use ph_sdk::reactor::{JobStatus, Observation, Observer};
use prometheus_client::{
    encoding::text::encode,
    metrics::{counter::Counter, family::Family, gauge::Gauge},
    registry::Registry,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, PoisonError},
};
use subtle::ConstantTimeEq;

/// The token of a scraper, or of the timer that calls `/operator/run-due`. It
/// opens nothing else.
#[derive(Clone)]
pub(crate) struct Token([u8; 32]);
impl Token {
    const VARIABLE: &str = "PH_METRICS_TOKEN";

    /// The value of the variable `own`, or of `default`, which can be missing.
    pub fn named(own: Option<&str>, default: &str, variables: &Variables) -> Result<Option<Self>> {
        let name = own.unwrap_or(default);
        let value = variables.text(name);
        let token = value.as_deref().map(str::trim).map(|text| {
            ensure!(text.len() >= 32, "{name} needs at least 32 characters");
            Ok(Self(Sha256::digest(text).into()))
        });
        let token = token.transpose()?;
        ensure!(token.is_some() || own.is_none(), "{name} is not set");
        Ok(token)
    }
    pub fn read(server: &crate::ServerConfig, variables: &Variables) -> Result<Option<Self>> {
        let own = server.metrics_token_env.as_deref();
        let name = own.unwrap_or(Self::VARIABLE);
        let token = Self::named(own, Self::VARIABLE, variables)?;
        let public = server.metrics_address.filter(|a| !a.ip().is_loopback());
        if let Some(address) = public {
            ensure!(
                token.is_some(),
                "the metrics address {address} is not a loopback address, so it needs a token in {name}"
            );
        }
        Ok(token)
    }
    pub fn allows(&self, headers: &HeaderMap) -> bool {
        let mut values = headers.get_all(header::AUTHORIZATION).iter();
        let (Some(value), None) = (values.next(), values.next()) else {
            return false;
        };
        let bearer = value.to_str().ok().and_then(|text| {
            let (scheme, token) = text.split_once(' ')?;
            scheme.eq_ignore_ascii_case("bearer").then(|| token.trim())
        });
        bearer.is_some_and(|token| Sha256::digest(token).ct_eq(&self.0).into())
    }
}

type Labels = [(&'static str, String); 2];
/// The counters of `/metrics`. They begin with the program, or go on from what
/// its host kept.
#[derive(Clone, Debug, Default)]
pub(crate) struct Counts {
    requests: Counter,
    errors: Counter,
    // Only the Reactor and the workflows can count these.
    completed: Counter,
    failed: Counter,
    runs: Family<Labels, Counter>,
    /// The library does not list the labels of a family.
    seen: Arc<Mutex<BTreeMap<(String, String), Counter>>>,
}
/// The values of the counters at one moment, for a host that keeps them.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct Totals {
    requests: u64,
    errors: u64,
    completed: u64,
    failed: u64,
    /// The status and the trigger of workflow runs, and how many ended so.
    runs: Vec<(String, String, u64)>,
}
impl Counts {
    fn runs(&self, status: &str, trigger: &str) -> Counter {
        let mut seen = self.seen.lock().unwrap_or_else(PoisonError::into_inner);
        let made = seen.entry((status.into(), trigger.into()));
        let counter = made.or_insert_with(|| {
            let labels = [("status", status.into()), ("trigger", trigger.into())];
            self.runs.get_or_create(&labels).clone()
        });
        counter.clone()
    }
    pub fn totals(&self) -> Totals {
        let seen = self.seen.lock().unwrap_or_else(PoisonError::into_inner);
        let runs = seen.iter();
        Totals {
            requests: self.requests.get(),
            errors: self.errors.get(),
            completed: self.completed.get(),
            failed: self.failed.get(),
            runs: runs
                .map(|((status, trigger), count)| (status.clone(), trigger.clone(), count.get()))
                .collect(),
        }
    }
    pub fn restore(&self, earlier: &Totals) {
        self.requests.inc_by(earlier.requests);
        self.errors.inc_by(earlier.errors);
        self.completed.inc_by(earlier.completed);
        self.failed.inc_by(earlier.failed);
        for (status, trigger, count) in &earlier.runs {
            self.runs(status, trigger).inc_by(*count);
        }
    }
}
impl Observer for Counts {
    fn record(&self, event: Observation<'_>) {
        match event {
            Observation::Job { status, .. } => match status {
                JobStatus::WriteReady => {
                    self.completed.inc();
                }
                JobStatus::Failed => {
                    self.failed.inc();
                }
                _ => {}
            },
            Observation::WorkflowRun {
                status, trigger, ..
            } => {
                let trigger = trigger.split(':').next().unwrap_or_default();
                self.runs(status, trigger).inc();
            }
            _ => {}
        }
    }
}
/// The values that are read when somebody asks.
#[derive(Clone, Default)]
struct Current {
    queued: Gauge,
    executing: Gauge,
    executors: Gauge,
    active: Gauge,
    pool: Gauge,
    idle: Gauge,
    waiting: Gauge,
    runs_in_flight: Gauge,
    runs_waiting: Gauge,
    runs_suspended: Gauge,
    memory: Gauge,
}
impl Current {
    fn register(&self, registry: &mut Registry, workflows: bool) {
        for (name, help, gauge) in [
            ("queue_depth", "Jobs that wait", &self.queued),
            ("queue_executing", "Jobs that run now", &self.executing),
            ("executors", "Most jobs at the same time", &self.executors),
            ("executors_active", "Executors in use", &self.active),
            ("db_pool_size", "Open database connections", &self.pool),
            ("db_pool_idle", "Unused database connections", &self.idle),
            (
                "db_pool_waiting",
                "Requests that wait for a database connection",
                &self.waiting,
            ),
        ] {
            registry.register(format!("powerhouse_{name}"), help, gauge.clone());
        }
        if crate::Memory::used().is_some() {
            registry.register(
                "powerhouse_memory_used_bytes",
                "Memory in use, without the free blocks that the allocator keeps",
                self.memory.clone(),
            );
        }
        if !workflows {
            return;
        }
        for (name, help, gauge) in [
            ("in_flight", "Workflow runs that work", &self.runs_in_flight),
            (
                "waiting",
                "Workflow runs that wait for a free place",
                &self.runs_waiting,
            ),
            (
                "suspended",
                "Workflow runs that wait for an answer or a time",
                &self.runs_suspended,
            ),
        ] {
            let name = format!("powerhouse_workflow_runs_{name}");
            registry.register(name, help, gauge.clone());
        }
    }
}

#[derive(Clone)]
struct Metrics {
    managed: crate::packages::Packages,
    attachments: Option<ph_attachments::Service>,
    api: Api,
    requests: Counter,
    errors: Counter,
    processors: Vec<Runner>,
    head: Gauge,
    lag: Gauge,
    /// Until then a scrape gets the last lag again.
    lag_until: Arc<tokio::sync::Mutex<Option<Instant>>>,
    holds: Gauge,
    older_copies: Gauge,
    current: Current,
    workflows: Option<ph_workflow::Engine>,
    token: Option<Token>,
    registry: Arc<Registry>,
    local: bool,
    platform: Arc<serde_json::Value>,
    workers: ph_extensions::Monitor,
    start: Instant,
}
pub(crate) struct Sources<'a> {
    pub api: Api,
    pub processors: Vec<Runner>,
    /// The server listens on a loopback address.
    pub local: bool,
    pub workers: ph_extensions::Monitor,
    pub runtime: &'a ph_runtime::Runtime,
    pub managed: crate::packages::Packages,
    pub attachments: Option<ph_attachments::Service>,
    pub workflows: Option<ph_workflow::Engine>,
    pub token: Option<Token>,
    /// `None` if the Reactor has an observer of its own application.
    pub counts: Option<Counts>,
    /// More values from the host.
    pub numbers: Option<reports::Numbers>,
    /// Whether the server has the console of the operator.
    pub console: bool,
}
/// Returns the router with the routes of an operator, and a router with
/// `/metrics` alone for its own listener.
pub(crate) fn mount(router: Router, sources: Sources<'_>) -> (Router, Router) {
    let Sources {
        api,
        processors,
        local,
        workers,
        runtime,
        managed,
        attachments,
        workflows,
        token,
        counts,
        numbers,
        console,
    } = sources;
    let mut registry = Registry::default();
    let Counts {
        requests, errors, ..
    } = counts.clone().unwrap_or_default();
    let lag = Gauge::default();
    let holds = Gauge::default();
    let older_copies = Gauge::default();
    let head = Gauge::default();
    registry.register(
        "powerhouse_http_requests",
        "Handled requests",
        requests.clone(),
    );
    registry.register(
        "powerhouse_http_server_errors",
        "HTTP server errors",
        errors.clone(),
    );
    registry.register(
        "powerhouse_log_head",
        "Last committed feed ordinal",
        head.clone(),
    );
    registry.register(
        "powerhouse_processor_lag",
        "Maximum number of ordinals behind",
        lag.clone(),
    );
    registry.register(
        "powerhouse_sync_holds",
        "Outstanding sync holds",
        holds.clone(),
    );
    registry.register(
        "powerhouse_sync_older_copies",
        "Channels that report an older copy of the data of a server",
        older_copies.clone(),
    );
    let current = Current::default();
    current.register(&mut registry, workflows.is_some());
    if let Some(counts) = counts {
        registry.register(
            "powerhouse_jobs_completed",
            "Jobs whose operations are stored",
            counts.completed,
        );
        registry.register("powerhouse_jobs_failed", "Jobs that failed", counts.failed);
        if workflows.is_some() {
            registry.register(
                "powerhouse_workflow_runs",
                "Workflow runs that ended or paused",
                counts.runs,
            );
        }
    }
    if let Some(numbers) = numbers {
        registry.register_collector(Box::new(numbers));
    }
    let backend = if runtime.config.memory {
        "Memory"
    } else if runtime.config.postgres_env.is_some() {
        "PostgreSQL"
    } else if runtime.config.hypercore.is_some() {
        "Hypercore"
    } else {
        "SQLite"
    };
    let replay = runtime.reactor().config().replay;
    let platform = Arc::new(json!({"name":runtime.config.app_name,"storage":backend,
        "featureFlags":ph_runtime::FeatureFlags::from(replay),"replayFingerprint":replay.fingerprint(),
        "version":env!("CARGO_PKG_VERSION"),"appKey":runtime.key.did(),"manifest":api.host.sync.manifest()}));
    let metrics = Metrics {
        managed,
        attachments,
        platform,
        workers,
        start: Instant::now(),
        api,
        requests,
        errors,
        processors,
        head,
        lag,
        lag_until: Arc::default(),
        holds,
        older_copies,
        current,
        workflows,
        token,
        registry: Arc::new(registry),
        local,
    };
    let scrape = Router::new()
        .route("/metrics", get(scrape_route))
        .with_state(metrics.clone());
    let mut routes = Router::new().route("/metrics", get(metrics_route));
    if console {
        routes = routes
            .route("/operations", get(ops))
            .route("/admin", get(admin));
        // As the files of the explorer, another host has them outside.
        #[cfg(feature = "native")]
        {
            routes = routes
                .route(
                    "/admin.css",
                    get(|| async {
                        asset(
                            "text/css; charset=utf-8",
                            include_str!("../assets/admin.css"),
                        )
                    }),
                )
                .route(
                    "/admin.js",
                    get(|| async {
                        asset(
                            "text/javascript; charset=utf-8",
                            include_str!("../assets/admin.js"),
                        )
                    }),
                );
        }
    }
    let router = router
        .merge(routes.with_state(metrics.clone()))
        .layer(middleware::from_fn_with_state(metrics, count));
    (router, scrape)
}
async fn count(State(m): State<Metrics>, req: Request, next: Next) -> Response {
    if reports::repeats(&req) {
        return next.run(req).await;
    }
    m.requests.inc();
    let response = next.run(req).await;
    if response.status().is_server_error() {
        m.errors.inc();
    }
    response
}
/// The refusal for a caller who is no administrator.
async fn authorize(m: &Metrics, headers: &HeaderMap) -> Result<(), Response> {
    let forbidden = || StatusCode::FORBIDDEN.into_response();
    let host = &m.api.host;
    let Ok(config) = host.authorization() else {
        return Err(forbidden());
    };
    if m.local
        && !host.requires_identity()
        && config.policy() == ph_identity::AuthorizationPolicy::Open
    {
        return Ok(());
    }
    if headers.get_all(header::AUTHORIZATION).iter().count() != 1 {
        return Err(forbidden());
    }
    let identity = host
        .authenticate_request(
            headers
                .get(header::AUTHORIZATION)
                .and_then(|v| v.to_str().ok()),
        )
        .await
        .map_err(|error| ph_api::unchecked(&error).unwrap_or_else(forbidden))?;
    let claims = identity.claims();
    claims
        .is_some_and(|c| config.admins().contains(&c.address.to_ascii_lowercase()))
        .then_some(())
        .ok_or_else(forbidden)
}
/// The most channels, and the most failed transfers, that the console gets.
const SHOWN: usize = 100;

/// A processor has a record for each drive. With more records than this, a
/// scrape does not read them every time.
const FEW_RECORDS: usize = 256;
/// How long the lag of so many records is good enough for a scrape.
const KEPT: Duration = Duration::from_secs(60);

/// What each processor did, and the gauge of the slowest one.
async fn processors(
    m: &Metrics,
    head: u64,
    until: &mut Option<Instant>,
) -> Result<Vec<serde_json::Value>> {
    let mut processors = vec![];
    let mut count = 0;
    let mut worst = 0;
    for runner in m.processors.iter().chain(m.managed.runners().iter()) {
        let checkpoint = runner.checkpoint().await?;
        let records = runner.records().await?;
        count += records.len();
        let ordinal = records.iter().map(|r| r.ordinal).min().unwrap_or_default();
        let errored = records.iter().filter(|r| r.error.is_some()).count();
        let lag = head.saturating_sub(ordinal);
        worst = worst.max(lag);
        processors.push(json!({"name":runner.name(),"ordinal":ordinal,"lag":lag,"processed":checkpoint.processed,"errored":errored}));
    }
    m.lag.set(worst as i64);
    *until = (count > FEW_RECORDS).then(|| Instant::now() + KEPT);
    Ok(processors)
}
/// Set the other gauges, and return the head of the store. A collector asks for
/// them all the time, so this reads no channel and no job that waits.
async fn measure(m: &Metrics) -> Result<u64> {
    let head = m.api.host.reactor.store().head().await?;
    let current = &m.current;
    let reactor = &m.api.host.reactor;
    let queue = reactor.queue_page(0).await?;
    current.queued.set(queue.total_pending as i64);
    current.executing.set(queue.total_executing as i64);
    let execution = reactor.worker_stats();
    current.executors.set(execution.executors as i64);
    current.active.set(execution.active as i64);
    if let Some(pool) = reactor.store().pool_stats() {
        current.pool.set(pool.size.into());
        current.idle.set(pool.idle as i64);
        current.waiting.set(pool.waiting as i64);
    }
    if let Some(engine) = &m.workflows {
        let runs = engine.counts().await?;
        current.runs_in_flight.set(runs.in_flight as i64);
        current.runs_waiting.set(runs.waiting as i64);
        current.runs_suspended.set(runs.suspended as i64);
    }
    if let Some(bytes) = crate::Memory::used() {
        current.memory.set(bytes as i64);
    }
    let totals = m.api.host.sync.totals().await?;
    m.head.set(head as i64);
    m.holds.set(totals.holds as i64);
    m.older_copies.set(totals.notices as i64);
    Ok(head)
}
/// Set all gauges for a scrape.
async fn scrape(m: &Metrics) -> Result<()> {
    let head = measure(m).await?;
    // Scrapes at the same time wait for one read.
    let mut until = m.lag_until.lock().await;
    if until.is_none_or(|until| until <= Instant::now()) {
        processors(m, head, &mut until).await?;
    }
    Ok(())
}
/// Everything that the console shows.
async fn collect(m: &Metrics) -> Result<serde_json::Value> {
    let head = measure(m).await?;
    let processors = processors(m, head, &mut *m.lag_until.lock().await).await?;
    let execution = m.api.host.reactor.worker_stats();
    let sync = &m.api.host.sync;
    let (totals, channels) = sync.overview(SHOWN).await?;
    let mut transfers = match &m.attachments {
        Some(cache) => {
            let failing = sync.states_of(&cache.failing_channels()).await?;
            cache.failed_transfers(&failing).await?
        }
        None => vec![],
    };
    let failed_transfers = transfers.len();
    transfers.truncate(SHOWN);
    let mut shown = vec![];
    for c in channels {
        let info = c.info();
        let blocked = sync.some_holds_of(&c, SHOWN).await?;
        shown.push(json!({"id":c.id,"name":c.name,"role":c.role,"progress":c.progress,"holds":info.held,"deadLetters":c.dead_letters.len(),
            "collectionId":c.collection_id,"peerRevision":info.peer_manifest_revision,"pending":info.pending,
            "notice":info.notice,"blocked":blocked,
            "failures":c.dead_letters.iter().take(100).map(|d|json!({"documentId":d.document_id,"branch":d.branch,"kind":d.error_type,"count":d.operation_count})).collect::<Vec<_>>()}));
    }
    let packages=m.managed.manager().packages().iter().map(|p|json!({"name":p.name,"models":p.models().collect::<Vec<_>>(),
        "extensions":p.extensions.iter().map(|e|&e.kind).collect::<Vec<_>>(),"artifacts":p.approved_paths().len()})).collect::<Vec<_>>();
    let models=m.api.host.reactor.registry().iter().map(|m|json!({"id":m.id(),"version":m.version(),"name":m.definition()["model"]["name"],
        "operations":m.specification()["modules"].as_array().into_iter().flatten().filter_map(|m|m["operations"].as_array()).map(Vec::len).sum::<usize>()})).collect::<Vec<_>>();
    let mut platform = (*m.platform).clone();
    platform["models"] = json!(models);
    platform["packages"] = json!(packages);
    let mut workers = m.workers.status();
    workers.extend(m.managed.workers());
    Ok(
        json!({"head":head,"subgraphs":m.api.routes(),"omittedSubgraphs":m.api.host.omitted.list(),"processors":processors,"channels":shown,
        "channelTotals":{"channels":totals.channels,"pending":totals.pending,"holds":totals.holds,"deadLetters":totals.dead_letters,"notices":totals.notices},
        "transfers":transfers,"failedTransfers":failed_transfers,"platform":platform,
        "workers":workers,"execution":execution,"uptime":m.start.elapsed().as_secs(),"requests":m.requests.get(),"errors":m.errors.get(),
        "policy":m.api.host.read_settings(|auth| auth.policy())?,"observedAt":ph_runtime::now()}),
    )
}

#[cfg(feature = "native")]
fn asset(mime: &'static str, body: &'static str) -> Response {
    (
        [
            (header::CONTENT_TYPE, mime),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
            (header::CACHE_CONTROL, "no-cache"),
        ],
        body,
    )
        .into_response()
}
async fn admin() -> Response {
    ([(header::CONTENT_SECURITY_POLICY,"default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'"),
        (header::REFERRER_POLICY,"no-referrer"),(header::CACHE_CONTROL,"no-store")],axum::response::Html(include_str!("../assets/admin.html"))).into_response()
}
async fn metrics_route(State(m): State<Metrics>, headers: HeaderMap) -> Response {
    let scraper = m.token.as_ref().is_some_and(|t| t.allows(&headers));
    if !scraper && let Err(refusal) = authorize(&m, &headers).await {
        return refusal;
    }
    values(&m).await
}
/// Without a token, only programs on this computer can reach the listener.
async fn scrape_route(State(m): State<Metrics>, headers: HeaderMap) -> Response {
    if m.token.as_ref().is_some_and(|t| !t.allows(&headers)) {
        return StatusCode::FORBIDDEN.into_response();
    }
    values(&m).await
}
async fn values(m: &Metrics) -> Response {
    if let Err(error) = scrape(m).await {
        tracing::warn!("the metrics could not be read: {error:#}");
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    let mut text = String::new();
    match encode(&mut text, &m.registry) {
        Ok(()) => (
            [(
                header::CONTENT_TYPE,
                "application/openmetrics-text; version=1.0.0; charset=utf-8",
            )],
            text,
        )
            .into_response(),
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}
async fn ops(State(m): State<Metrics>, headers: HeaderMap) -> Response {
    if let Err(refusal) = authorize(&m, &headers).await {
        return refusal;
    }
    match collect(&m).await {
        Ok(value) => ([(header::CACHE_CONTROL, "no-store")], axum::Json(value)).into_response(),
        Err(error) => {
            tracing::warn!("the values of the console could not be read: {error:#}");
            StatusCode::SERVICE_UNAVAILABLE.into_response()
        }
    }
}
