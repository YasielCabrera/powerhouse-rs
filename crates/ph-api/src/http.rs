mod discovery;
mod socket;
mod stream;
use crate::{Api, Request};
use anyhow::{Context, Result};
use async_graphql::{
    Data,
    http::{ALL_WEBSOCKET_PROTOCOLS, GraphiQLSource, graphiql_plugin_explorer},
};
use async_graphql_axum::{GraphQLProtocol, GraphQLWebSocket};
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Path, State, WebSocketUpgrade},
    http::{HeaderMap, StatusCode, header},
    response::{Html, IntoResponse, Response},
    routing::get,
};
use serde_json::{Value, json};
use std::net::SocketAddr;
use tokio::{net::TcpListener, sync::oneshot, task::JoinHandle};
use tower_http::trace::TraceLayer;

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
        .layer(DefaultBodyLimit::max(32 * 1024 * 1024))
        .layer(TraceLayer::new_for_http().make_span_with(|r:&axum::extract::Request|
            tracing::info_span!("http",method=%r.method(),path=r.uri().path())))
        .with_state(api)
}
async fn ready(State(api): State<Api>) -> Response {
    if !api.host.shutdown.is_cancelled() && api.host.reactor.store().head().await.is_ok() {
        (StatusCode::OK, "OK").into_response()
    } else {
        (StatusCode::SERVICE_UNAVAILABLE, "starting").into_response()
    }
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
    (
        status,
        Json(json!({"errors":[{"message":code,"extensions":{"code":code}}]})),
    )
        .into_response()
}
fn authorization(headers: &HeaderMap) -> Result<Option<&str>> {
    anyhow::ensure!(
        headers.get_all(header::AUTHORIZATION).iter().count() <= 1,
        "duplicate authorization header"
    );
    headers
        .get(header::AUTHORIZATION)
        .map(|h| h.to_str().context("invalid bearer header"))
        .transpose()
}
fn refused(error: anyhow::Error) -> Response {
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
    let Ok(identity) = resolve(api, headers).await else {
        return Err(denial(StatusCode::UNAUTHORIZED, "UNAUTHENTICATED"));
    };
    api.host
        .admit_graphql(&identity, route, suffix)
        .await
        .map_err(refused)?;
    Ok(identity)
}
async fn authenticate(
    api: &Api,
    headers: &HeaderMap,
    request: &Request,
    route: &str,
    suffix: &str,
) -> Result<crate::Identity, Response> {
    let identity = admission(api, headers, route, suffix).await?;
    if let Some(drive) = headers.get("drive-id") {
        let Ok(id) = drive.to_str() else {
            return Err(denial(StatusCode::BAD_REQUEST, "INVALID_DRIVE_ID"));
        };
        if headers.get_all("drive-id").iter().count() != 1
            || id.contains('.')
            || ph_wire::validate_name(id).is_err()
        {
            return Err(denial(StatusCode::BAD_REQUEST, "INVALID_DRIVE_ID"));
        }
        // A 421 certifies that no resolver has run. A read failure cannot
        // certify a misroute, so fail locally instead of inviting a retry.
        match api
            .host
            .request(identity.clone())
            .get(&ph_sdk::DocumentKey::main(id))
            .await
        {
            Ok(Some(doc)) if doc.header.id == id => {}
            Ok(_) if creating_drive(request, id) => {}
            Ok(_) => {
                return Err((
                    StatusCode::MISDIRECTED_REQUEST,
                    Json(json!({"error":"wrong-shard","driveId":id})),
                )
                    .into_response());
            }
            Err(_) => {
                return Err(denial(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "DRIVE_LOOKUP_FAILED",
                ));
            }
        }
    }
    Ok(identity)
}
async fn execute(api: Api, route: &str, headers: HeaderMap, request: Request) -> Response {
    let identity = match authenticate(&api, &headers, &request, route, "").await {
        Ok(id) => id,
        Err(response) => return response,
    };
    let origin = headers
        .get(header::ORIGIN)
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    match api.execute_admitted(route, identity, request, origin).await {
        Ok(response) => Json(response).into_response(),
        Err(_) => denial(StatusCode::NOT_FOUND, "SUBGRAPH_NOT_FOUND"),
    }
}
fn creating_drive(request: &Request, id: &str) -> bool {
    use async_graphql_parser::types::{OperationType, Selection};
    let Ok(doc) = async_graphql_parser::parse_query(&request.query) else {
        return false;
    };
    let mut selected = doc.operations.iter().filter(|(name, _)| {
        request
            .operation_name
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
            .into_const_with(|name| request.variables.get(&name).cloned().ok_or(()))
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
            v["header"]["id"] == id && v["header"]["documentType"] == ph_sdk::system_models::DRIVE
        }),
        "createEmptyDocument" => {
            value("documentType").is_some_and(|v| v == ph_sdk::system_models::DRIVE)
        }
        _ => false,
    }
}
async fn post(
    State(api): State<Api>,
    headers: HeaderMap,
    Json(request): Json<Request>,
) -> Response {
    execute(api, "", headers, request).await
}
async fn graph_post(
    State(api): State<Api>,
    Path(route): Path<String>,
    headers: HeaderMap,
    Json(request): Json<Request>,
) -> Response {
    execute(api, &route, headers, request).await
}
async fn websocket(
    State(api): State<Api>,
    protocol: GraphQLProtocol,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Response {
    upgrade(api, "", headers, protocol, ws).await
}
async fn graph_websocket(
    State(api): State<Api>,
    Path(route): Path<String>,
    protocol: GraphQLProtocol,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Response {
    upgrade(api, &route, headers, protocol, ws).await
}
async fn upgrade(
    api: Api,
    route: &str,
    headers: HeaderMap,
    protocol: GraphQLProtocol,
    ws: WebSocketUpgrade,
) -> Response {
    if let Some(origin) = headers.get(header::ORIGIN) {
        let host = headers.get(header::HOST).and_then(|v| v.to_str().ok());
        let authority = origin
            .to_str()
            .ok()
            .and_then(|s| s.parse::<axum::http::Uri>().ok())
            .and_then(|url| url.authority().map(|a| a.to_string()));
        if authority.is_none()
            || (authority.as_deref() != host
                && !api
                    .host
                    .origins
                    .iter()
                    .any(|v| v.as_bytes() == origin.as_bytes()))
        {
            return denial(StatusCode::FORBIDDEN, "FORBIDDEN");
        }
    }
    if api.schema(route).is_err() {
        return denial(StatusCode::NOT_FOUND, "SUBGRAPH_NOT_FOUND");
    };
    let Ok(identity) = resolve(&api, &headers).await else {
        return denial(StatusCode::UNAUTHORIZED, "UNAUTHENTICATED");
    };
    let schema = stream::Live {
        api,
        route: route.to_owned(),
    };
    ws.protocols(ALL_WEBSOCKET_PROTOCOLS)
        .max_message_size(8 * 1024 * 1024)
        .on_upgrade(move |ws| socket::serve(ws, schema, protocol, identity))
}

pub struct Server {
    pub address: SocketAddr,
    stop: oneshot::Sender<()>,
    task: JoinHandle<std::io::Result<()>>,
}
impl Server {
    pub async fn stop(self) -> Result<()> {
        let _ = self.stop.send(());
        self.task.await??;
        Ok(())
    }
}
pub async fn serve(api: Api, address: SocketAddr) -> Result<Server> {
    api.host.recover().await?;
    serve_router(router(api), address).await
}
pub async fn serve_router(router: Router, address: SocketAddr) -> Result<Server> {
    let listener = TcpListener::bind(address).await?;
    let address = listener.local_addr()?;
    let (stop, rx) = oneshot::channel::<()>();
    let stop_streams = ph_sdk::CancellationToken::new();
    let router = router.layer(axum::Extension(stream::Stop(stop_streams.clone())));
    let task = tokio::spawn(async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(async move {
                let _ = rx.await;
                stop_streams.cancel();
            })
            .await
    });
    tracing::info!(%address,"Switchboard listening");
    Ok(Server {
        address,
        stop,
        task,
    })
}
