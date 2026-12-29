#[cfg(feature = "native")]
mod connections;
mod discovery;
pub(crate) mod large;
mod outline;
pub(crate) mod room;
pub mod sending;
#[cfg(feature = "native")]
pub(crate) mod server;
mod session;
pub mod socket;
mod stream;
mod trace;
#[cfg(feature = "native")]
mod websocket;
use crate::{Api, Request, text::has_only_hash};
use anyhow::{Context, Result};
use axum::{
    Json, Router,
    body::{Body, Bytes, HttpBody},
    extract::{
        DefaultBodyLimit, FromRequest, FromRequestParts, MatchedPath, Path, RawPathParams, State,
        rejection::RawPathParamsRejection,
    },
    http::{HeaderMap, Method, StatusCode, header, request::Parts},
    middleware::{Next, from_fn, from_fn_with_state},
    response::{Html, IntoResponse, Response},
    routing::get,
};
use futures::{Stream, StreamExt};
use ph_store::Share;
use ph_wire::Fault;
use serde_json::{Value, json};
use socket::Upgrade;
use std::{collections::BTreeSet, convert::Infallible, net::IpAddr, time::Duration};

/// The address of the client. Put it into the extensions of a request that does
/// not come from [`crate::serve`]. The limits for one caller use it.
#[derive(Clone, Copy, Debug)]
pub struct Peer(pub IpAddr);

/// The GraphQL routes. Put [`crate::Trust::protect`] around the complete router
/// of the server, as [`crate::serve`] does.
///
/// The router is a `tower::Service` and needs no listener. A host without
/// sockets of its own calls it with each request, adds the [`Peer`], and opens
/// WebSockets as [`socket::ByHost`] describes.
pub fn router(api: Api) -> Router {
    let router = probes();
    // They are large. A host for WebAssembly has them outside of the program.
    #[cfg(feature = "native")]
    let router = router.route("/explorer/assets/v1/{asset}", get(asset));
    router
        .route("/", get(explorer))
        .route("/explorer", get(explorer))
        .route("/d/{drive}", get(discovery::drive))
        .route("/d/{drive}/", get(discovery::drive))
        .route("/explorer/{route}", get(graph_explorer))
        .route("/graphql", get(stream::get_query).post(post))
        .route(
            "/graphql/{route}",
            get(stream::get_subgraph_query).post(graph_post),
        )
        .route("/graphql/stream", get(stream::get).post(stream::post))
        .route(
            "/graphql/{route}/stream",
            get(stream::graph_get).post(stream::graph_post),
        )
        .route("/graphql/subscriptions", get(websocket))
        .route("/graphql/{route}/subscriptions", get(graph_websocket))
        .route("/subscriptions", get(websocket))
        .route("/graphql/{route}/schema.graphql", get(sdl))
        .layer(from_fn_with_state(api.clone(), body_limit))
        .layer(from_fn(trace::request))
        .with_state(api)
}
/// Only `/health` and `/ready`, for a server that answers nothing else.
pub fn health(api: Api) -> Router {
    probes().with_state(api)
}
fn probes() -> Router<Api> {
    Router::new()
        .route("/health", get(|| async { "OK" }))
        .route("/ready", get(ready))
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
    let (mut parts, body) = request.into_parts();
    let pushes = parts.method == Method::POST && matches!(path, "/graphql" | "/graphql/r");
    if api.host.large.is_some() && pushes {
        let push = api.host.limits.push(path);
        parts.extensions.insert(large::Sizes { usual: limit, push });
        // The handler reads the body in parts, and has the limits.
        let request = axum::extract::Request::from_parts(parts, body);
        return next.run(request).await;
    }
    if let Some(body) = within_limit(&parts.headers, body, limit).await {
        let mut request = axum::extract::Request::from_parts(parts, body);
        DefaultBodyLimit::max(limit).apply(&mut request);
        let response = next.run(request).await;
        // One for the values of a body says so itself.
        let explained = response.extensions().get::<room::Full>().is_some();
        if explained || response.status() != StatusCode::PAYLOAD_TOO_LARGE {
            return response;
        }
    }
    too_large(limit)
}
fn too_large(limit: usize) -> Response {
    failure(
        StatusCode::PAYLOAD_TOO_LARGE,
        "PAYLOAD_TOO_LARGE",
        &format!("The request body is larger than {limit} bytes."),
    )
}
/// A client that still sends would miss the answer.
async fn drain(mut rest: axum::body::BodyDataStream) {
    while let Some(Ok(_)) = rest.next().await {}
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
        drain(body.into_data_stream()).await;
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
        Ok(Self::of(&api.host, parts))
    }
}
/// The place of a caller among its own running requests, until it is dropped.
pub struct Turn {
    _running: Option<tokio::sync::OwnedSemaphorePermit>,
    caller: String,
}
impl Turn {
    /// The part of the connections to the store that this caller can have for
    /// a request that changes something, or one that only reads.
    pub fn share(&self, changes: bool) -> Share {
        share(&self.caller, changes)
    }
}
fn share(caller: &str, changes: bool) -> Share {
    match changes {
        true => Share::edits(caller),
        false => Share::reads(caller),
    }
}
impl crate::Host {
    /// Wait until fewer than `maxRunningQueries` requests of this caller run.
    /// GraphQL does this itself. Another route that works for a caller asks
    /// here, and both count together.
    pub async fn turn(&self, parts: &Parts, identity: &crate::Identity) -> Turn {
        let client = Client::of(self, parts);
        Turn {
            _running: client.enter(self, identity).await,
            caller: client.caller(Some(identity)),
        }
    }
    /// The part of the connections to the store for a request to any route,
    /// before the server knows its account. GraphQL and MCP then choose theirs.
    pub fn share_of(&self, request: &axum::extract::Request) -> Share {
        let client = Client::from(self, request.headers(), request.extensions());
        share(&client.caller(None), !request.method().is_safe())
    }
    /// The place for the values of this body, before somebody reads them. Hold
    /// it as long as them. A host that already counted the body has an empty
    /// one here.
    pub async fn weigh(
        &self,
        parts: &Parts,
        identity: &crate::Identity,
        body: &[u8],
    ) -> Result<room::Place, room::Full> {
        if parts.extensions.get::<room::Ticket>().is_some() {
            return Ok(Default::default());
        }
        let client = Client::of(self, parts);
        client.place(self, Some(identity), body).await
    }
}
impl Client {
    fn of(host: &crate::Host, parts: &Parts) -> Self {
        Self::from(host, &parts.headers, &parts.extensions)
    }
    fn from(host: &crate::Host, headers: &HeaderMap, extensions: &axum::http::Extensions) -> Self {
        let peer = extensions.get::<Peer>();
        let own = host.trust.client_address(headers);
        Self(own.or_else(|| peer.map(|p| p.0.to_string())))
    }
    fn caller(&self, identity: Option<&crate::Identity>) -> String {
        let user = identity.and_then(|identity| identity.subject().address);
        let caller = user.or_else(|| self.0.clone()).unwrap_or_default();
        caller.to_ascii_lowercase()
    }
    /// The share of a request until the server knows whether it is an edit.
    /// Before that it only looks up the rights of the caller.
    fn edits(&self) -> Share {
        share(&self.caller(None), true)
    }
    async fn place(
        &self,
        host: &crate::Host,
        identity: Option<&crate::Identity>,
        text: &[u8],
    ) -> Result<room::Place, room::Full> {
        match host.room() {
            Some(room) => room.enter(&self.caller(identity), text).await,
            None => Ok(Default::default()),
        }
    }
    async fn enter(
        &self,
        host: &crate::Host,
        identity: &crate::Identity,
    ) -> Option<tokio::sync::OwnedSemaphorePermit> {
        let limit = host.limits.max_running_queries;
        host.callers
            .enter(&self.caller(Some(identity)), limit)
            .await
    }
}
/// A load balancer waits only a short time for `/ready`.
const STORE_ANSWER: Duration = Duration::from_secs(2);
async fn ready(State(api): State<Api>) -> Response {
    // The answer does not wait behind the reads of any other caller.
    Share::reads("/ready").hold(readiness(api)).await
}
async fn readiness(api: Api) -> Response {
    let refuse = |reason: &'static str| (StatusCode::SERVICE_UNAVAILABLE, reason).into_response();
    if api.host.shutdown.is_cancelled() {
        return refuse("starting");
    }
    let store = api.host.reactor.store();
    if !store.writable() {
        return refuse(match store.outage().is_some_and(|error| error.is_full()) {
            true => "the server cannot write, because the disk of its store is full",
            false => "the server lost its store and waits for it",
        });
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
    if api.host.reactor.is_careful() {
        body += "\ncareful: the server ended during its work, so it runs one job at a time";
    }
    // Documents do not wait for a processor. This can take hours after the
    // installation of one, and a restart would not help.
    let behind = api.host.behind.list().await;
    if behind.is_none() {
        body += "\nthe store does not tell how far the processors are";
    }
    for lagging in behind.unwrap_or_default() {
        let (name, entries) = (lagging.processor, lagging.entries);
        body += &format!("\nprocessor {name} is {entries} entries of the log behind");
        if lagging.failing {
            body += " and fails, see the log";
        }
    }
    // The other packages work, and a restart may not help either.
    for omission in api.host.omitted.list() {
        // Everybody can read this. The reason can hold paths and addresses.
        body += &format!("\n{}, see the log", omission.public());
    }
    for package in api.host.omitted.waiting() {
        body += &format!("\nthe code of {package} has not started yet");
    }
    if let Some(notice) = &api.host.notice
        && let Ok(Some(notice)) = ph_rt::time::timeout(STORE_ANSWER, notice()).await
    {
        body += &format!("\n{notice}");
    }
    (StatusCode::OK, body).into_response()
}
#[cfg(feature = "native")]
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
    let nonce = uuid::Uuid::new_v4().simple().to_string();
    let html = include_str!("../assets/explorer.html")
        .replace("{nonce}", &nonce)
        .replace("{assets}", &format!("{prefix}/explorer/assets/v1"))
        .replace("{endpoint}", &format!("{prefix}/graphql{route}"))
        .replace(
            "/* script */",
            concat!(
                include_str!("../assets/lz-string.min.js"),
                "\n",
                include_str!("../assets/explorer.js"),
            ),
        );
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
    api.has_route(&route)
        .then_some(())
        .ok_or(StatusCode::NOT_FOUND)?;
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
/// The answer to a change on a server whose store moved to this address.
pub fn moved(to: &str) -> Response {
    let refusal = crate::Refusal::moved(to);
    let error = json!({"message": refusal.to_string(), "extensions": refusal.extensions()});
    let status = StatusCode::MISDIRECTED_REQUEST;
    (status, Json(json!({"errors": [error]}))).into_response()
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
/// Tell a client when to send the same request again.
pub fn later(mut answer: Response) -> Response {
    const LATER: header::HeaderValue = header::HeaderValue::from_static("5");
    answer.headers_mut().insert(header::RETRY_AFTER, LATER);
    answer
}
/// The answer while nobody can check a credential.
pub fn unchecked(error: &anyhow::Error) -> Option<Response> {
    let (code, text) = crate::undecided(error)?;
    Some(later(failure(StatusCode::SERVICE_UNAVAILABLE, code, text)))
}
fn unauthenticated(error: &anyhow::Error) -> Response {
    unchecked(error).unwrap_or_else(|| denial(StatusCode::UNAUTHORIZED, "UNAUTHENTICATED"))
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
    let header = authorization(headers).map_err(|error| unauthenticated(&error))?;
    let identity = api.host.admit_request(header, route, suffix).await;
    identity
        .map_err(refused)?
        .map_err(|error| unauthenticated(&error))
}
/// The drive that the `drive-id` header of a request names, if it is here.
#[derive(Clone)]
pub(crate) struct Drive(pub String);
async fn authenticate(
    api: &Api,
    headers: &HeaderMap,
    arrived: &mut Arrived,
    route: &str,
    suffix: &str,
) -> Result<crate::Identity, Response> {
    let identity = match arrived.identity.take() {
        Some(known) => known?,
        None => admission(api, headers, route, suffix).await?,
    };
    let request = &mut arrived.request;
    // Two headers name no drive, as in TypeScript, which joins them.
    let named = headers.get_all("drive-id").iter();
    let named: Vec<_> = named
        .map(|id| String::from_utf8_lossy(id.as_bytes()))
        .collect();
    let id = named.join(", ");
    // Holding a drive is a fact about the storage. A caller who may not read
    // the drive gets the ordinary answer for that, and not a wrong address.
    // The request also goes on when the lookup fails, and then fails here.
    if id.is_empty() {
        return Ok(identity);
    }
    match api.host.holds_drive(&id).await {
        Ok(true) => {
            let named = std::mem::replace(request, Request::new(""));
            *request = named.data(Drive(id));
        }
        Ok(false) if !creating_drive(request, &id) => {
            return Err((
                StatusCode::MISDIRECTED_REQUEST,
                Json(json!({"error":"wrong-shard","driveId":id})),
            )
                .into_response());
        }
        _ => {}
    }
    Ok(identity)
}
async fn execute(
    api: Api,
    route: &str,
    client: Client,
    headers: HeaderMap,
    mut arrived: Arrived,
) -> Response {
    let identity = match authenticate(&api, &headers, &mut arrived, route, "").await {
        Ok(id) => id,
        Err(response) => return response,
    };
    let Arrived {
        mut request,
        ticket,
        ..
    } = arrived;
    let place = crate::objects::elsewhere(&api.host, route, &headers, &mut request);
    let _visit = match place.await {
        Ok(visit) => visit,
        Err(answer) => return answer,
    };
    let origin = origin(&headers);
    let _running = client.enter(&api.host, &identity).await;
    let caller = client.caller(Some(&identity));
    let answer = api.host.answer(&caller);
    let identity = identity.for_request(&headers);
    let mut request = request.data(crate::Headers::new(&headers));
    request = request.data(answer.clone());
    if let Some(ticket) = ticket {
        request = request.data(ticket);
    }
    let share = share(&caller, crate::text::changes(&mut request));
    let work = api.execute_admitted(route, identity, request, origin);
    match share.hold(work).await {
        Ok(response) => sending(answered(response), answer),
        Err(_) => no_route(),
    }
}
fn origin(headers: &HeaderMap) -> Option<String> {
    let origin = headers.get(header::ORIGIN)?;
    origin.to_str().ok().map(str::to_owned)
}
fn no_route() -> Response {
    denial(StatusCode::NOT_FOUND, "SUBGRAPH_NOT_FOUND")
}
/// The values are gone, and the text keeps a smaller place until it is sent.
fn sending(mut response: Response, answer: crate::Answer) -> Response {
    let size = response.body().size_hint().exact().unwrap_or_default();
    // The text is not larger than its values were.
    let _ = answer.sends(size as usize);
    response.extensions_mut().insert(answer);
    response
}
/// The operations of a peer. One of TypeScript gives an operation up after a
/// status such as 421, and keeps it for later after 503. The new server will
/// have the address of this one, so the peer has to wait for it.
const SYNC: [&str; 3] = ["touchChannel", "pushSyncEnvelopes", "pollSyncEnvelopes"];

fn answered(response: async_graphql::Response) -> Response {
    let has = |name: &str| {
        response.errors.iter().any(|error| {
            let code = error.extensions.as_ref().and_then(|e| e.get("code"));
            code.is_some_and(|code| *code == async_graphql::Value::from(name))
        })
    };
    let sync = response.errors.iter().any(|error| {
        let field = error.path.first();
        matches!(field, Some(async_graphql::PathSegment::Field(name)) if SYNC.contains(&&**name))
    });
    // Some clients repeat every request that gets 503. Only a peer may do that
    // here, because its operations have IDs.
    let unconfirmed = has(crate::WRITE_UNCONFIRMED);
    let busy = has(Fault::SERVER_BUSY.name()) || has(Fault::TRUST_UNAVAILABLE.name());
    let refused = busy
        || unconfirmed
        || has(crate::STORE_UNAVAILABLE)
        || has(Fault::DRIVE_MOVING.name())
        // A TypeScript peer gives an operation up after an error with status 200.
        || sync && has(Fault::RECORD_DAMAGED.name());
    let moved = has(crate::STORE_MOVED);
    let done = unconfirmed || crate::unconfirmed::is_partly_done(&response);
    let status = if done && !sync {
        StatusCode::OK
    } else if moved && !sync {
        StatusCode::MISDIRECTED_REQUEST
    } else if refused || moved {
        StatusCode::SERVICE_UNAVAILABLE
    } else if crate::weight::invalid(&response) {
        StatusCode::BAD_REQUEST
    } else {
        StatusCode::OK
    };
    let answer = (status, json_of(&response)).into_response();
    drop(response);
    match busy && status != StatusCode::OK {
        true => later(answer),
        false => answer,
    }
}
/// JSON that needs only its own size, and not up to three times as much while
/// it grows.
fn text_of(value: &impl serde::Serialize) -> serde_json::Result<String> {
    let size = ph_wire::Weight::measure(value)?.bytes();
    let mut text = Vec::with_capacity(size);
    serde_json::to_writer(&mut text, value)?;
    String::from_utf8(text).map_err(serde::ser::Error::custom)
}
fn json_of(response: &async_graphql::Response) -> Response {
    match text_of(response) {
        Ok(text) => ([(header::CONTENT_TYPE, "application/json")], text).into_response(),
        Err(_) => failure(
            StatusCode::INTERNAL_SERVER_ERROR,
            "INTERNAL_SERVER_ERROR",
            "The answer cannot be written as JSON.",
        ),
    }
}
/// The field of an operation that has only this one.
fn only_field(
    request: &mut Request,
    kind: async_graphql_parser::types::OperationType,
) -> Option<async_graphql_parser::types::Field> {
    use async_graphql_parser::types::Selection;
    let chosen = request.operation_name.clone();
    let doc = crate::text::parse(request).ok()?;
    let mut selected = doc.operations.iter().filter(|(name, _)| {
        chosen
            .as_deref()
            .is_none_or(|n| name.is_some_and(|k| k.as_str() == n))
    });
    let (_, op) = selected.next()?;
    if selected.next().is_some() || op.node.ty != kind {
        return None;
    }
    match op.node.selection_set.node.items.as_slice() {
        [item] => match &item.node {
            Selection::Field(field) => Some(field.node.clone()),
            _ => None,
        },
        _ => None,
    }
}
fn creating_drive(request: &mut Request, id: &str) -> bool {
    use async_graphql_parser::types::OperationType;
    let variables = request.variables.clone();
    let Some(field) = only_field(request, OperationType::Mutation) else {
        return false;
    };
    let value = |key: &str| -> Option<Value> {
        let arg = field.get_argument(key)?;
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
    match field.name.node.as_str() {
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
/// A request whose text is read.
struct Arrived {
    request: Request,
    /// The caller, or the refusal, if somebody asked already.
    identity: Option<Result<crate::Identity, Response>>,
    /// The place of its values.
    ticket: Option<room::Ticket>,
}
impl From<Request> for Arrived {
    fn from(request: Request) -> Self {
        Self {
            request,
            identity: None,
            ticket: None,
        }
    }
}
/// Add the syntax tree of a long query to the place of its request.
fn with_query(
    room: &room::Room,
    caller: &str,
    mut place: room::Place,
    query: &str,
) -> Result<room::Ticket, Response> {
    let more = room.add(caller, &mut place, crate::text::weight(query));
    more.map_err(room::Full::answer)?;
    Ok(room::Ticket::holding(room.clone(), place))
}
/// Read a POST request. A server that needs to know its callers reads no body
/// before it knows this one.
async fn arrive(
    api: &Api,
    route: &str,
    suffix: &str,
    client: &Client,
    mut request: axum::extract::Request,
) -> Result<Arrived, Response> {
    let identity = match admission(api, request.headers(), route, suffix).await {
        Err(refusal) if api.host.requires_identity() => {
            if !request.headers().contains_key(header::EXPECT) {
                let rest = drain(request.into_body().into_data_stream());
                let _ = ph_rt::time::timeout(room::REST, rest).await;
            }
            return Err(refusal);
        }
        // A mistake in the body comes before a wrong token.
        known => known,
    };
    // With a ticket, a layer around the server counted the body already.
    let mut ticket = request.extensions().get::<room::Ticket>().cloned();
    let mut place = room::Place::default();
    let room = api.host.room().filter(|_| ticket.is_none());
    let caller = client.caller(identity.as_ref().ok());
    if let Some(room) = room {
        let headers = request.headers().clone();
        let text = Bytes::from_request(request, api).await;
        let text = text.map_err(IntoResponse::into_response)?;
        let found = room.enter(&caller, &text).await;
        place = found.map_err(room::Full::answer)?;
        request = large::whole(&headers, text);
    }
    let request = parsed(request).await?;
    if let Some(room) = room {
        ticket = Some(with_query(room, &caller, place, &request.query)?);
    }
    Ok(Arrived {
        request,
        identity: Some(identity),
        ticket,
    })
}
/// The body of a POST request. A mistake in it has the answer of Apollo
/// Server, not the plain text of axum.
async fn parsed(request: axum::extract::Request) -> Result<Request, Response> {
    use axum::extract::rejection::JsonRejection;
    match Json::<Request>::from_request(request, &()).await {
        // The parser of the query answers a hash.
        Ok(Json(request)) if !request.query.is_empty() || has_only_hash(&request) => Ok(request),
        Ok(_) | Err(JsonRejection::JsonDataError(_) | JsonRejection::JsonSyntaxError(_)) => {
            Err(no_query())
        }
        Err(other) => Err(other.into_response()),
    }
}
fn no_query() -> Response {
    let text = "The request must be a JSON object with a non-empty `query`. A list of requests is not supported.";
    failure(StatusCode::BAD_REQUEST, "BAD_REQUEST", text)
}
async fn post(State(api): State<Api>, client: Client, request: axum::extract::Request) -> Response {
    ask(api, "", client, request).await
}
async fn graph_post(
    State(api): State<Api>,
    Path(route): Path<String>,
    client: Client,
    request: axum::extract::Request,
) -> Response {
    ask(api, &route, client, request).await
}
async fn ask(
    api: Api,
    route: &str,
    client: Client,
    mut request: axum::extract::Request,
) -> Response {
    let sizes = request.extensions_mut().remove::<large::Sizes>();
    match (api.host.large.clone(), sizes) {
        (Some(large), Some(sizes)) => {
            let share = client.edits();
            let work = large::answer(api, route, client, &large, sizes, request);
            Box::pin(share.hold(work)).await
        }
        _ => asked(api, route, client, request).await,
    }
}
async fn asked(api: Api, route: &str, client: Client, request: axum::extract::Request) -> Response {
    let headers = request.headers().clone();
    let arriving = arrive(&api, route, "", &client, request);
    match client.edits().hold(arriving).await {
        Ok(arrived) => execute(api, route, client, headers, arrived).await,
        Err(refusal) => refusal,
    }
}
async fn websocket(
    State(api): State<Api>,
    upgrade: Upgrade,
    client: Client,
    headers: HeaderMap,
) -> Response {
    upgrade.answer(api, "", client, headers).await
}
async fn graph_websocket(
    State(api): State<Api>,
    Path(route): Path<String>,
    upgrade: Upgrade,
    client: Client,
    headers: HeaderMap,
) -> Response {
    upgrade.answer(api, &route, client, headers).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use ph_store::{Damage, StoreError};

    /// After a 401 a client throws its token away.
    #[test]
    fn a_damaged_record_does_not_refuse_a_token() {
        let damage = Damage::new("identity.credentials", "a secret", 1);
        let error = StoreError::from(damage).into();
        let answer = unauthenticated(&error);
        assert_eq!(answer.status(), StatusCode::SERVICE_UNAVAILABLE);
        let (code, text) = crate::undecided(&error).unwrap();
        assert_eq!(code, "RECORD_DAMAGED");
        assert!(!text.contains("secret") && !text.contains("identity"));
    }
}
