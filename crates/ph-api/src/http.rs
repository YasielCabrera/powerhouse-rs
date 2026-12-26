mod connections;
mod discovery;
mod socket;
mod stream;
use crate::{Api, Limits, Request};
use anyhow::{Context, Result};
use async_graphql::{
    Data,
    http::{ALL_WEBSOCKET_PROTOCOLS, GraphiQLSource, graphiql_plugin_explorer},
};
use async_graphql_axum::{GraphQLProtocol, GraphQLWebSocket};
use axum::{
    Json, Router,
    body::Body,
    extract::{
        DefaultBodyLimit, FromRequestParts, MatchedPath, Path, RawPathParams, State,
        WebSocketUpgrade, rejection::RawPathParamsRejection,
    },
    http::{HeaderMap, StatusCode, header, request::Parts},
    middleware::{Next, from_fn_with_state},
    response::{Html, IntoResponse, Response},
    routing::get,
};
use futures::StreamExt;
use ph_rt::JoinHandle;
use ph_wire::Fault;
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    convert::Infallible,
    net::SocketAddr,
    sync::{Arc, OnceLock},
    time::Duration,
};
use tokio::{net::TcpListener, sync::oneshot};
use tower::ServiceExt;
use tower_http::trace::TraceLayer;

/// The GraphQL routes. Put [`crate::Trust::protect`] around the complete router
/// of the server, as [`serve`] does.
pub fn router(api: Api) -> Router {
    Router::new()
        .route("/", get(explorer))
        .route("/explorer", get(explorer))
        .route("/explorer/assets/v1/{asset}",get(asset))
        .route("/health", get(|| async { "OK" }))
        .route("/ready", get(ready))
        .route("/d/{drive}",get(discovery::drive))
        .route("/d/{drive}/",get(discovery::drive))
        .route("/explorer/{route}", get(graph_explorer))
        .route("/graphql", get(stream::get_query).post(post))
        .route("/graphql/{route}", get(stream::get_subgraph_query).post(graph_post))
        .route("/graphql/stream", get(stream::get).post(stream::post))
        .route("/graphql/{route}/stream",get(stream::graph_get).post(stream::graph_post))
        .route("/graphql/subscriptions", get(websocket))
        .route("/graphql/{route}/subscriptions", get(graph_websocket))
        .route("/subscriptions", get(websocket))
        .route("/graphql/{route}/schema.graphql", get(sdl))
        .layer(from_fn_with_state(api.clone(), body_limit))
        .layer(TraceLayer::new_for_http().make_span_with(|r:&axum::extract::Request|
            tracing::info_span!("http",method=%r.method(),path=r.uri().path())))
        .with_state(api)
}
async fn body_limit(
    State(api): State<Api>,
    route: Option<MatchedPath>,
    names: Result<RawPathParams, RawPathParamsRejection>,
    request: axum::extract::Request,
    next: Next,
) -> Response {
    // Compare the decoded route, the way the handlers see it.
    let mut path = route.map_or_else(String::new, |route| route.as_str().to_owned());
    for (name, value) in names.iter().flatten() {
        path = path.replace(&format!("{{{name}}}"), value);
    }
    let path = path.strip_prefix(&api.host.prefix).unwrap_or(&path);
    let limit = api.host.limits.body(path);
    let (parts, body) = request.into_parts();
    if let Some(body) = within_limit(&parts.headers, body, limit).await {
        let mut request = axum::extract::Request::from_parts(parts, body);
        DefaultBodyLimit::max(limit).apply(&mut request);
        let response = next.run(request).await;
        if response.status() != StatusCode::PAYLOAD_TOO_LARGE {
            return response;
        }
    }
    failure(
        StatusCode::PAYLOAD_TOO_LARGE,
        "PAYLOAD_TOO_LARGE",
        &format!("The request body is larger than {limit} bytes."),
    )
}
/// None for a body that announces more than `limit` bytes. Like Express, read
/// and drop it first. A client that still sends would miss the answer.
pub async fn within_limit(headers: &HeaderMap, body: Body, limit: usize) -> Option<Body> {
    let length = headers.get(header::CONTENT_LENGTH);
    let length = length.and_then(|v| v.to_str().ok()?.parse().ok());
    let length: usize = length.unwrap_or(0);
    if length <= limit {
        return Some(body);
    }
    if length <= crate::limits::MAX_SIZE && !headers.contains_key(header::EXPECT) {
        let mut rest = body.into_data_stream();
        while let Some(Ok(_)) = rest.next().await {}
    }
    None
}
pub fn too_slow(limit: Duration) -> String {
    format!("The request did not finish in {} seconds.", limit.as_secs())
}
/// Who asks, for the limits of one caller: the signed-in user, or else the
/// address of the client.
struct Client(Option<String>);
impl FromRequestParts<Api> for Client {
    type Rejection = Infallible;
    async fn from_request_parts(parts: &mut Parts, api: &Api) -> Result<Self, Infallible> {
        // The proxy itself appends the last address.
        let forwarded = || {
            let value = parts
                .headers
                .get_all("x-forwarded-for")
                .iter()
                .next_back()?;
            Some(value.to_str().ok()?.rsplit(',').next()?.trim().to_owned())
        };
        let peer = parts.extensions.get::<connections::Peer>();
        let trusted = api.host.trust.trusts_forwarded_headers();
        Ok(Self(
            trusted
                .then(forwarded)
                .flatten()
                .or_else(|| peer.map(|p| p.0.ip().to_string())),
        ))
    }
}
impl Client {
    fn caller(&self, identity: &crate::Identity) -> String {
        let user = identity.subject().address;
        let caller = user.or_else(|| self.0.clone()).unwrap_or_default();
        caller.to_ascii_lowercase()
    }
    async fn enter(
        &self,
        host: &crate::Host,
        identity: &crate::Identity,
    ) -> Option<tokio::sync::OwnedSemaphorePermit> {
        let limit = host.limits.max_running_queries;
        host.callers.enter(&self.caller(identity), limit).await
    }
}
/// A load balancer waits only a short time for `/ready`.
const STORE_ANSWER: Duration = Duration::from_secs(2);
async fn ready(State(api): State<Api>) -> Response {
    let refuse = |reason: &'static str| (StatusCode::SERVICE_UNAVAILABLE, reason).into_response();
    if api.host.shutdown.is_cancelled() {
        return refuse("starting");
    }
    let store = api.host.reactor.store();
    if !store.writable() {
        return refuse("the server lost its store and waits for it");
    }
    let head = ph_rt::time::timeout(STORE_ANSWER, store.head()).await;
    if !matches!(head, Ok(Ok(_))) {
        return refuse("the store does not answer");
    }
    // A model that is down can restart its process here, which blocks.
    let registry = api.host.reactor.registry();
    let down = ph_rt::spawn_blocking(move || {
        let down = registry
            .iter()
            .filter(|model| model.unavailable().is_some());
        down.map(|model| model.id().to_owned())
            .collect::<BTreeSet<_>>()
    })
    .await
    .unwrap_or_default();
    if !down.is_empty() {
        let down = down.into_iter().collect::<Vec<_>>().join(", ");
        let message = format!("model unavailable: {down}");
        return (StatusCode::SERVICE_UNAVAILABLE, message).into_response();
    }
    // A restart cannot install a missing model, and every other document
    // works, so a load balancer must keep this server.
    let mut body = "OK".to_owned();
    for model in api.host.reactor.read_only_models() {
        body += &format!("\nread only, model not installed: {model}");
    }
    let held = api.host.reactor.held_writes();
    if held > 0 {
        body += &format!("\naccepted writes that wait for a missing model: {held}");
    }
    // The other packages work, and a restart may not help either.
    for omission in api.host.omitted.list() {
        // Everybody can read this. The reason can hold paths and addresses.
        let (package, export) = (omission.package, omission.export);
        body += &format!("\nsubgraph {export} of {package} is left out, see the log");
    }
    (StatusCode::OK, body).into_response()
}
async fn asset(Path(name): Path<String>, headers: HeaderMap) -> Response {
    let bytes: &'static [u8] = match name.as_str() {
        "react.js" => include_bytes!("../assets/graphiql/react.js.gz"),
        "react-dom.js" => include_bytes!("../assets/graphiql/react-dom.js.gz"),
        "graphiql.css" => include_bytes!("../assets/graphiql/graphiql.css.gz"),
        "graphiql.js" => include_bytes!("../assets/graphiql/graphiql.js.gz"),
        "explorer.css" => include_bytes!("../assets/graphiql/explorer.css.gz"),
        "explorer.js" => include_bytes!("../assets/graphiql/explorer.js.gz"),
        _ => return StatusCode::NOT_FOUND.into_response(),
    };
    let mime = if name.ends_with(".js") {
        "text/javascript;charset=utf-8"
    } else {
        "text/css;charset=utf-8"
    };
    let encoding = headers
        .get(header::ACCEPT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let response = [
        (header::CACHE_CONTROL, "public,max-age=86400"),
        (header::VARY, "Accept-Encoding"),
        (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        (header::CONTENT_TYPE, mime),
    ];
    if encoding
        .split(',')
        .any(|item| item.trim().eq_ignore_ascii_case("gzip"))
    {
        (response, [(header::CONTENT_ENCODING, "gzip")], bytes).into_response()
    } else {
        use std::io::Read;
        let mut unpacked = Vec::new();
        if flate2::read::GzDecoder::new(bytes)
            .read_to_end(&mut unpacked)
            .is_err()
        {
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        }
        (response, unpacked).into_response()
    }
}

fn render(prefix: &str, route: &str) -> Response {
    let endpoint = format!("{prefix}/graphql{route}");
    let nonce = uuid::Uuid::new_v4().simple().to_string();
    let mut source = GraphiQLSource::build()
        .version("4.1.2")
        .endpoint(&endpoint)
        .subscription_endpoint(&format!("{endpoint}/subscriptions"))
        .plugins(&[graphiql_plugin_explorer()])
        .title("Powerhouse · GraphiQL")
        .finish();
    for (url, file) in [
        ("react@18/umd/react.development.js", "react.js"),
        ("react-dom@18/umd/react-dom.development.js", "react-dom.js"),
        ("graphiql@4.1.2/graphiql.min.css", "graphiql.css"),
        ("graphiql@4.1.2/graphiql.min.js", "graphiql.js"),
        ("@graphiql/plugin-explorer/dist/style.css", "explorer.css"),
        ("@graphiql/plugin-explorer/dist/index.umd.js", "explorer.js"),
    ] {
        source = source.replace(
            &format!("https://unpkg.com/{url}"),
            &format!("{prefix}/explorer/assets/v1/{file}"),
        );
    }
    let script = concat!(
        "<script>\n",
        include_str!("../assets/lz-string.min.js"),
        "\n",
        include_str!("../assets/explorer.js"),
        "\n</script>"
    );
    let html = source
        .replace("https://graphql.org/favicon.ico", "data:,")
        .replace(
            "name=\"referrer\" content=\"origin\"",
            "name=\"referrer\" content=\"no-referrer\"",
        )
        .replacen("<head>", &format!("<head>{script}"), 1)
        .replacen(
            "React.createElement(GraphiQL, {",
            "React.createElement(GraphiQL, { ...phPreset,",
            1,
        )
        .replace("<script>", &format!(r#"<script nonce="{nonce}">"#));
    let policy = format!(
        "default-src 'self'; script-src 'self' 'nonce-{nonce}'; style-src 'self' 'unsafe-inline'; img-src 'self' data: blob:; font-src 'self' data:; worker-src 'self' blob:; object-src 'none'; base-uri 'none'; frame-ancestors 'none'"
    );
    (
        [
            (header::CONTENT_SECURITY_POLICY, policy.as_str()),
            (header::CACHE_CONTROL, "no-store"),
            (header::REFERRER_POLICY, "no-referrer"),
        ],
        Html(html),
    )
        .into_response()
}
async fn explorer(State(api): State<Api>) -> Response {
    render(&api.host.prefix, "")
}
async fn graph_explorer(
    State(api): State<Api>,
    Path(route): Path<String>,
) -> Result<Response, StatusCode> {
    api.schema(&route).map_err(|_| StatusCode::NOT_FOUND)?;
    Ok(render(&api.host.prefix, &format!("/{route}")))
}
async fn sdl(State(api): State<Api>, Path(route): Path<String>, headers: HeaderMap) -> Response {
    if let Err(response) = admission(&api, &headers, &route, "/schema.graphql").await {
        return response;
    }
    api.source(&route)
        .map_err(|_| StatusCode::NOT_FOUND)
        .into_response()
}
fn denial(status: StatusCode, code: &str) -> Response {
    failure(status, code, code)
}
/// An HTTP failure in the shape of a GraphQL error.
pub fn failure(status: StatusCode, code: &str, message: &str) -> Response {
    (
        status,
        Json(json!({"errors":[{"message":message,"extensions":{"code":code}}]})),
    )
        .into_response()
}
/// An HTTP failure in the shape of a JSON-RPC error without a request id, as
/// the TypeScript MCP endpoint sends it. `code` says more than the number.
pub fn rpc_failure(status: StatusCode, code: &str, message: &str) -> Response {
    let error = json!({"code":-32000,"message":message,"data":{"code":code}});
    (
        status,
        Json(json!({"jsonrpc":"2.0","error":error,"id":null})),
    )
        .into_response()
}
/// The one `Authorization` header of a request.
pub fn authorization(headers: &HeaderMap) -> Result<Option<&str>> {
    anyhow::ensure!(
        headers.get_all(header::AUTHORIZATION).iter().count() <= 1,
        "duplicate authorization header"
    );
    headers
        .get(header::AUTHORIZATION)
        .map(|h| h.to_str().context("invalid bearer header"))
        .transpose()
}
/// The answer while nobody can check a credential, because the store is away.
/// The credential can still be valid, so the client must keep it.
fn unchecked(error: &anyhow::Error) -> Option<Response> {
    let reason = crate::store_unavailable(error)?;
    let status = StatusCode::SERVICE_UNAVAILABLE;
    Some(failure(status, crate::STORE_UNAVAILABLE, reason))
}
fn refused(error: anyhow::Error) -> Response {
    if let Some(answer) = unchecked(&error) {
        return answer;
    }
    if error.to_string() == crate::gate::NO_LICENCE {
        (
            StatusCode::FORBIDDEN,
            Json(json!({"error":crate::gate::NO_LICENCE})),
        )
            .into_response()
    } else {
        (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error":"Authentication required"})),
        )
            .into_response()
    }
}
async fn resolve(api: &Api, headers: &HeaderMap) -> Result<crate::Identity> {
    api.host.authenticate_request(authorization(headers)?).await
}
async fn admission(
    api: &Api,
    headers: &HeaderMap,
    route: &str,
    suffix: &str,
) -> Result<crate::Identity, Response> {
    let identity = resolve(api, headers).await.map_err(|error| {
        unchecked(&error).unwrap_or_else(|| denial(StatusCode::UNAUTHORIZED, "UNAUTHENTICATED"))
    })?;
    api.host
        .admit_graphql(&identity, route, suffix)
        .await
        .map_err(refused)?;
    Ok(identity)
}
async fn authenticate(
    api: &Api,
    headers: &HeaderMap,
    request: &mut Request,
    route: &str,
    suffix: &str,
) -> Result<crate::Identity, Response> {
    let identity = admission(api, headers, route, suffix).await?;
    // Two headers name no drive, as in TypeScript, which joins them.
    let named = headers.get_all("drive-id").iter();
    let named: Vec<_> = named
        .map(|id| String::from_utf8_lossy(id.as_bytes()))
        .collect();
    let id = named.join(", ");
    // Holding a drive is a fact about the storage. A caller who may not read
    // the drive gets the ordinary answer for that, and not a wrong address.
    // The request also goes on when the lookup fails, and then fails here.
    if !id.is_empty()
        && matches!(api.host.holds_drive(&id).await, Ok(false))
        && !creating_drive(request, &id)
    {
        return Err((
            StatusCode::MISDIRECTED_REQUEST,
            Json(json!({"error":"wrong-shard","driveId":id})),
        )
            .into_response());
    }
    Ok(identity)
}
async fn execute(
    api: Api,
    route: &str,
    client: Client,
    headers: HeaderMap,
    mut request: Request,
) -> Response {
    let identity = match authenticate(&api, &headers, &mut request, route, "").await {
        Ok(id) => id,
        Err(response) => return response,
    };
    let origin = headers
        .get(header::ORIGIN)
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let _running = client.enter(&api.host, &identity).await;
    let request = request.data(crate::Headers::new(&headers));
    match api.execute_admitted(route, identity, request, origin).await {
        Ok(response) => {
            let temporary = [crate::STORE_UNAVAILABLE, Fault::TRUST_UNAVAILABLE.name()]
                .map(async_graphql::Value::from);
            let refused = response.errors.iter().any(|error| {
                let code = error.extensions.as_ref().and_then(|e| e.get("code"));
                code.is_some_and(|code| temporary.contains(code))
            });
            let status = if refused {
                StatusCode::SERVICE_UNAVAILABLE
            } else if crate::weight::invalid(&response) {
                StatusCode::BAD_REQUEST
            } else {
                StatusCode::OK
            };
            (status, Json(response)).into_response()
        }
        Err(_) => denial(StatusCode::NOT_FOUND, "SUBGRAPH_NOT_FOUND"),
    }
}
fn creating_drive(request: &mut Request, id: &str) -> bool {
    use async_graphql_parser::types::{OperationType, Selection};
    let (variables, chosen) = (request.variables.clone(), request.operation_name.clone());
    let Ok(doc) = crate::weight::parse(request) else {
        return false;
    };
    let mut selected = doc.operations.iter().filter(|(name, _)| {
        chosen
            .as_deref()
            .is_none_or(|n| name.is_some_and(|k| k.as_str() == n))
    });
    let Some((_, op)) = selected.next() else {
        return false;
    };
    if selected.next().is_some() || op.node.ty != OperationType::Mutation {
        return false;
    }
    let [item] = op.node.selection_set.node.items.as_slice() else {
        return false;
    };
    let Selection::Field(field) = &item.node else {
        return false;
    };
    let value = |key: &str| -> Option<Value> {
        let arg = field.node.get_argument(key)?;
        let v = arg
            .node
            .clone()
            .into_const_with(|name| variables.get(&name).cloned().ok_or(()))
            .ok()?;
        serde_json::to_value(v).ok()
    };
    if ["parentIdOrSlug", "parentIdentifier"]
        .iter()
        .any(|k| value(k).is_some_and(|v| !v.is_null()))
    {
        return false;
    }
    match field.node.name.node.as_str() {
        "createDocument" => value("document").is_some_and(|v| {
            v["header"]["id"] == id
                && v["header"]["documentType"]
                    .as_str()
                    .is_some_and(crate::drives::is_drive)
        }),
        "createEmptyDocument" => {
            value("documentType").is_some_and(|v| v.as_str().is_some_and(crate::drives::is_drive))
        }
        _ => false,
    }
}
/// The body of a POST request. A mistake in it has the answer of Apollo
/// Server, not the plain text of axum.
struct Asked(Request);
impl<S: Send + Sync> axum::extract::FromRequest<S> for Asked {
    type Rejection = Response;
    async fn from_request(request: axum::extract::Request, state: &S) -> Result<Self, Response> {
        use axum::extract::rejection::JsonRejection;
        match Json::<Request>::from_request(request, state).await {
            Ok(Json(request)) if request.query.is_empty() => Err(no_query()),
            Ok(Json(request)) => Ok(Self(request)),
            Err(JsonRejection::JsonDataError(_) | JsonRejection::JsonSyntaxError(_)) => {
                Err(no_query())
            }
            Err(other) => Err(other.into_response()),
        }
    }
}
fn no_query() -> Response {
    let text = "The request must be a JSON object with a non-empty `query`. A list of requests is not supported.";
    failure(StatusCode::BAD_REQUEST, "BAD_REQUEST", text)
}
async fn post(
    State(api): State<Api>,
    client: Client,
    headers: HeaderMap,
    Asked(request): Asked,
) -> Response {
    execute(api, "", client, headers, request).await
}
async fn graph_post(
    State(api): State<Api>,
    Path(route): Path<String>,
    client: Client,
    headers: HeaderMap,
    Asked(request): Asked,
) -> Response {
    execute(api, &route, client, headers, request).await
}
async fn websocket(
    State(api): State<Api>,
    protocol: GraphQLProtocol,
    client: Client,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Response {
    upgrade(api, "", client, headers, protocol, ws).await
}
async fn graph_websocket(
    State(api): State<Api>,
    Path(route): Path<String>,
    protocol: GraphQLProtocol,
    client: Client,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Response {
    upgrade(api, &route, client, headers, protocol, ws).await
}
async fn upgrade(
    api: Api,
    route: &str,
    client: Client,
    headers: HeaderMap,
    protocol: GraphQLProtocol,
    ws: WebSocketUpgrade,
) -> Response {
    if !api.host.trust.allows_page(&headers) {
        return denial(StatusCode::FORBIDDEN, "FORBIDDEN");
    }
    if api.schema(route).is_err() {
        return denial(StatusCode::NOT_FOUND, "SUBGRAPH_NOT_FOUND");
    };
    let identity = match resolve(&api, &headers).await {
        Ok(identity) => identity,
        Err(error) => {
            let refused = || denial(StatusCode::UNAUTHORIZED, "UNAUTHENTICATED");
            return unchecked(&error).unwrap_or_else(refused);
        }
    };
    let largest = api.host.limits.max_message_bytes;
    let schema = stream::Live::new(api, route, client, crate::Headers::new(&headers));
    ws.protocols(ALL_WEBSOCKET_PROTOCOLS)
        .max_message_size(largest)
        .max_frame_size(largest)
        .on_upgrade(move |ws| socket::serve(ws, schema, protocol, identity))
}

pub struct Server {
    pub address: SocketAddr,
    stop: oneshot::Sender<()>,
    task: JoinHandle<()>,
}
impl Server {
    pub async fn stop(self) -> Result<()> {
        let _ = self.stop.send(());
        self.task.await?;
        Ok(())
    }
}
pub async fn serve(api: Api, address: SocketAddr) -> Result<Server> {
    api.host.recover().await?;
    let limits = api.host.limits.clone();
    let router = api.host.trust.protect(router(api.clone()));
    serve_with(router, address, &limits).await
}
pub async fn serve_router(router: Router, address: SocketAddr) -> Result<Server> {
    serve_with(router, address, &Limits::default()).await
}
/// Answer `/health` on the address of a server that is not ready yet.
pub struct Waiting {
    server: Server,
    complete: Arc<OnceLock<Router>>,
}
impl Waiting {
    pub async fn serve(prefix: &str, address: SocketAddr, limits: &Limits) -> Result<Self> {
        let complete = Arc::<OnceLock<Router>>::default();
        let (current, health) = (complete.clone(), format!("{prefix}/health"));
        let router = Router::new().fallback(move |request: axum::extract::Request| {
            let (router, alive) = (current.get().cloned(), request.uri().path() == health);
            async move {
                match router {
                    Some(router) => router
                        .oneshot(request)
                        .await
                        .unwrap_or_else(|never| match never {}),
                    None if alive => "OK".into_response(),
                    None => (
                        StatusCode::SERVICE_UNAVAILABLE,
                        "waiting for another server to release the store",
                    )
                        .into_response(),
                }
            }
        });
        let server = listen(router, address, limits, "--port 0").await?;
        tracing::info!(address = %server.address, "answering health checks during the wait");
        Ok(Self { server, complete })
    }
    /// Use the complete server from the next request on.
    pub fn complete(self, router: Router) -> Server {
        let _ = self.complete.set(router);
        tracing::info!(address = %self.server.address, "Switchboard listening");
        self.server
    }
}
pub async fn serve_with(router: Router, address: SocketAddr, limits: &Limits) -> Result<Server> {
    let server = listen(router, address, limits, "--port 0").await?;
    tracing::info!(address = %server.address, "Switchboard listening");
    Ok(server)
}
/// A listener for `/metrics` alone.
pub async fn serve_metrics(router: Router, address: SocketAddr, limits: &Limits) -> Result<Server> {
    let any = "port 0 in PH_METRICS_ADDRESS";
    let server = listen(router, address, limits, any).await?;
    tracing::info!(address = %server.address, "serving metrics");
    Ok(server)
}
/// `any` is how to ask for a free port. TypeScript tries the next ports, but
/// the clients of a server need the address that its operator selected.
async fn listen(router: Router, address: SocketAddr, limits: &Limits, any: &str) -> Result<Server> {
    let listener = TcpListener::bind(address).await.map_err(|error| {
        let busy = error.kind() == std::io::ErrorKind::AddrInUse;
        let (ip, port) = (address.ip(), address.port());
        anyhow::Error::from(error).context(if busy {
            format!(
                "port {port} on {ip} is in use. Stop the other program or select another port. Use {any} for a free one"
            )
        } else {
            format!("cannot listen on port {port} of {ip}")
        })
    })?;
    let address = listener.local_addr()?;
    let (stop, rx) = oneshot::channel::<()>();
    let stop_streams = ph_sdk::CancellationToken::new();
    let router = router.layer(axum::Extension(stream::Stop(stop_streams.clone())));
    let listener = connections::Listener {
        listener,
        router,
        max: limits.max_connections,
        header: Duration::from_secs(limits.header_seconds),
    };
    let task = ph_rt::spawn(async move {
        let stopping = async {
            let _ = rx.await;
            stop_streams.cancel();
        };
        tokio::join!(listener.run(stop_streams.clone()), stopping);
    });
    Ok(Server {
        address,
        stop,
        task,
    })
}
