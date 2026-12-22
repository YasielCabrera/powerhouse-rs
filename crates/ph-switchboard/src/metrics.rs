use anyhow::Result;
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
use prometheus_client::{
    encoding::text::encode,
    metrics::{counter::Counter, gauge::Gauge},
    registry::Registry,
};
use serde_json::json;
use std::sync::Arc;

#[derive(Clone)]
struct Metrics {
    managed: crate::packages::Packages,
    api: Api,
    requests: Counter,
    errors: Counter,
    processors: Vec<Runner>,
    head: Gauge,
    lag: Gauge,
    holds: Gauge,
    registry: Arc<Registry>,
    local: bool,
    platform: Arc<serde_json::Value>,
    workers: ph_extensions::Monitor,
    start: std::time::Instant,
}
pub(crate) fn mount(
    router: Router,
    api: Api,
    processors: Vec<Runner>,
    local: bool,
    workers: ph_extensions::Monitor,
    runtime: &ph_runtime::Runtime,
    managed: crate::packages::Packages,
) -> Router {
    let mut registry = Registry::default();
    let requests = Counter::default();
    let errors = Counter::default();
    let lag = Gauge::default();
    let holds = Gauge::default();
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
        platform,
        workers,
        start: std::time::Instant::now(),
        api,
        requests,
        errors,
        processors,
        head,
        lag,
        holds,
        registry: Arc::new(registry),
        local,
    };
    router
        .merge(
            Router::new()
                .route("/metrics", get(metrics_route))
                .route("/operations", get(ops))
                .route("/admin", get(console))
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
                )
                .with_state(metrics.clone()),
        )
        .layer(middleware::from_fn_with_state(metrics, count))
}
async fn count(State(m): State<Metrics>, req: Request, next: Next) -> Response {
    m.requests.inc();
    let response = next.run(req).await;
    if response.status().is_server_error() {
        m.errors.inc();
    }
    response
}
async fn authorized(m: &Metrics, headers: &HeaderMap) -> bool {
    let host = &m.api.host;
    let Ok(config) = host.authorization() else {
        return false;
    };
    if m.local
        && !host.requires_identity()
        && config.policy() == ph_identity::AuthorizationPolicy::Open
    {
        return true;
    }
    if headers.get_all(header::AUTHORIZATION).iter().count() != 1 {
        return false;
    }
    let Ok(identity) = host
        .authenticate_request(
            headers
                .get(header::AUTHORIZATION)
                .and_then(|v| v.to_str().ok()),
        )
        .await
    else {
        return false;
    };
    identity
        .claims()
        .is_some_and(|c| config.admins().contains(&c.address.to_ascii_lowercase()))
}
async fn collect(m: &Metrics) -> Result<serde_json::Value> {
    let head = m.api.host.reactor.store().head().await?;
    let channels = m.api.host.sync.channels().await?;
    let mut processors = vec![];
    let mut worst = 0;
    for runner in m.processors.iter().chain(m.managed.runners().iter()) {
        let checkpoint = runner.checkpoint().await?;
        let records = runner.records().await?;
        let ordinal = records.iter().map(|r| r.ordinal).min().unwrap_or_default();
        let errored = records.iter().filter(|r| r.error.is_some()).count();
        let lag = head.saturating_sub(ordinal);
        worst = worst.max(lag);
        processors.push(json!({"name":runner.name(),"ordinal":ordinal,"lag":lag,"processed":checkpoint.processed,"errored":errored}));
    }
    let holds = channels.iter().map(|c| c.holds.len()).sum::<usize>();
    m.head.set(head as i64);
    m.lag.set(worst as i64);
    m.holds.set(holds as i64);
    let channels:Vec<_>=channels.into_iter().map(|c|{
        let info=c.info();
        json!({"id":c.id,"name":c.name,"role":c.role,"progress":c.progress,"holds":c.holds.len(),"deadLetters":c.dead_letters.len(),
            "collectionId":c.collection_id,"peerRevision":info.peer_manifest_revision,"pending":info.pending,
            "blocked":c.holds.values().take(100).collect::<Vec<_>>(),
            "failures":c.dead_letters.iter().take(100).map(|d|json!({"documentId":d.document_id,"branch":d.branch,"kind":d.error_type,"count":d.operation_count})).collect::<Vec<_>>()})
    }).collect();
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
        json!({"head":head,"subgraphs":m.api.routes(),"omittedSubgraphs":m.api.host.omitted.list(),"processors":processors,"channels":channels,"platform":platform,
        "workers":workers,"execution":m.api.host.reactor.worker_stats(),"uptime":m.start.elapsed().as_secs(),"requests":m.requests.get(),"errors":m.errors.get(),
        "policy":m.api.host.authorization()?.policy(),"observedAt":ph_runtime::now()}),
    )
}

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
async fn console() -> Response {
    ([(header::CONTENT_SECURITY_POLICY,"default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'"),
        (header::REFERRER_POLICY,"no-referrer"),(header::CACHE_CONTROL,"no-store")],axum::response::Html(include_str!("../assets/admin.html"))).into_response()
}
async fn metrics_route(State(m): State<Metrics>, headers: HeaderMap) -> Response {
    if !authorized(&m, &headers).await {
        return StatusCode::FORBIDDEN.into_response();
    }
    if collect(&m).await.is_err() {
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
    if !authorized(&m, &headers).await {
        return StatusCode::FORBIDDEN.into_response();
    }
    match collect(&m).await {
        Ok(value) => ([(header::CACHE_CONTROL, "no-store")], axum::Json(value)).into_response(),
        Err(_) => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}
