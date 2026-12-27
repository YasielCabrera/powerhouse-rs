//! Package-owned HTTP scopes over the same request authorization as GraphQL.
//! A dynamic catalog is compiled before it is published with a package.
mod hooks;
use super::{Host, extensions, packages::Packages};
use anyhow::{Context, Result, ensure};
use axum::{
    Router,
    body::{Body, to_bytes},
    extract::{OriginalUri, Request, State},
    http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, header},
    middleware::{Next, from_fn},
    response::{IntoResponse, Response},
    routing::any,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use futures::StreamExt;
use ph_api::{RequestContext, Value, json};
use ph_extensions::{Node, NodeGraph};
use ph_sdk::reactor::{Failure, Observation};
use serde::Deserialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

pub use hooks::WebhookStore;
/// The largest reply to a webhook.
const MAX_REPLY: usize = 8 * 1024 * 1024;
const DEFAULT_BODY: usize = 1024 * 1024;

/// A Rust package mounts an ordinary Axum router beneath /api/<npm name>.
/// A verified RequestContext is available as an Axum Extension.
pub struct Scope {
    name: String,
    router: Router,
    auth: Auth,
}
impl Scope {
    pub fn new(name: impl Into<String>, router: Router) -> Self {
        Self {
            name: name.into(),
            router,
            auth: Auth::Renown,
        }
    }
    pub fn public(mut self) -> Self {
        self.auth = Auth::Public;
        self
    }
    pub fn optional(mut self) -> Self {
        self.auth = Auth::Optional;
        self
    }
}

#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
enum Auth {
    Public,
    Renown,
    #[serde(rename = "renown-optional")]
    Optional,
    Custom,
}
#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Spec {
    index: usize,
    path: String,
    methods: Vec<String>,
    auth: Auth,
    max_body_bytes: usize,
    prefix: bool,
    body: String,
}
#[derive(Deserialize)]
struct Inventory {
    owner: String,
    hooks: Vec<String>,
    routes: Vec<Spec>,
}
#[derive(Clone)]
struct Endpoint {
    node: Node,
    spec: Arc<Spec>,
}
#[derive(Default)]
pub(crate) struct Catalog {
    owners: BTreeSet<String>,
    routes: BTreeMap<String, matchit::Router<Endpoint>>,
    hooks: BTreeMap<(String, String), Node>,
}

fn valid_namespace(name: &str) -> bool {
    let parts = name
        .strip_prefix('@')
        .unwrap_or(name)
        .split('/')
        .collect::<Vec<_>>();
    parts.len() == if name.starts_with('@') { 2 } else { 1 }
        && parts.iter().all(|part| {
            part.as_bytes()
                .first()
                .is_some_and(u8::is_ascii_alphanumeric)
                && part
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
        })
}
fn template(value: &str) -> Result<String> {
    let mut out = String::new();
    for part in value.split('/').filter(|s| !s.is_empty()) {
        out.push('/');
        if let Some(name) = part.strip_prefix(':').or_else(|| part.strip_prefix('*')) {
            ensure!(
                name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') && !name.is_empty(),
                "invalid route parameter"
            );
            out.push('{');
            if part.starts_with('*') {
                out.push('*');
            }
            out.push_str(name);
            out.push('}');
        } else {
            ensure!(
                !matches!(part, "." | "..") && !part.contains(['?', '#', '\\', '%', '{', '}']),
                "invalid route path"
            );
            out.push_str(part);
        }
    }
    Ok(out)
}

impl Catalog {
    pub(super) fn owners(&self, scopes: &[Scope]) -> BTreeSet<String> {
        self.owners
            .iter()
            .cloned()
            .chain(scopes.iter().map(|s| s.name.clone()))
            .collect()
    }
    pub fn with_plugins(
        nodes: &[Node],
        graphs: &[NodeGraph],
        plugins: &[extensions::PluginServices],
        max_body: usize,
    ) -> Result<Self> {
        let mut catalog = Self::default();
        let entries = nodes
            .iter()
            .cloned()
            .chain(graphs.iter().map(NodeGraph::node))
            .filter_map(|node| {
                node.description()
                    .get("http")
                    .cloned()
                    .map(|http| (node, http))
            })
            .chain(plugins.iter().map(|p| (p.worker.clone(), p.http.clone())));
        for (node, value) in entries {
            let inventory: Inventory = serde_json::from_value(value)?;
            if inventory.routes.is_empty() && inventory.hooks.is_empty() {
                continue;
            }
            let name = inventory.owner;
            ensure!(
                valid_namespace(&name) && node.package() == Some(&name),
                "invalid package HTTP owner"
            );
            catalog.owners.insert(name.clone());
            for hook in inventory.hooks {
                ensure!(
                    valid_namespace(&hook)
                        && catalog
                            .hooks
                            .insert((name.clone(), hook), node.clone())
                            .is_none(),
                    "invalid or duplicate webhook registration"
                );
            }
            for route in inventory.routes {
                ensure!(
                    matches!(route.body.as_str(), "parsed" | "none" | "raw" | "stream"),
                    "invalid body mode"
                );
                ensure!(
                    route.body == "stream" || route.max_body_bytes <= max_body,
                    "route {} of {name} accepts {} bytes, more than server.limits.maxBodyBytes ({max_body})",
                    route.path,
                    route.max_body_bytes
                );
                let path = format!("/{name}{}", template(&route.path)?);
                let endpoint = Endpoint {
                    node: node.clone(),
                    spec: Arc::new(route),
                };
                for method in &endpoint.spec.methods {
                    let table = catalog.routes.entry(method.clone()).or_default();
                    table
                        .insert(path.clone(), endpoint.clone())
                        .context("conflicting package routes")?;
                    if endpoint.spec.prefix {
                        table
                            .insert(format!("{path}/{{*__path}}"), endpoint.clone())
                            .context("conflicting package prefix")?;
                    }
                }
            }
        }
        Ok(catalog)
    }
    fn lookup(&self, method: &str, path: &str) -> Option<(Endpoint, Value)> {
        let found = self.routes.get(method)?.at(path).ok()?;
        let mut params = json!({});
        for (k, v) in found.params.iter() {
            params[k] = json!(percent_encoding::percent_decode_str(v).decode_utf8().ok()?);
        }
        Some((found.value.clone(), params))
    }
}

#[derive(Clone)]
struct Web {
    host: Host,
    fixed: Arc<Catalog>,
    managed: Packages,
    hooks: WebhookStore,
}
impl Web {
    fn catalog(&self, owner: &str) -> Option<Arc<Catalog>> {
        if self.fixed.owners.contains(owner) {
            return Some(self.fixed.clone());
        }
        self.managed.http(owner)
    }
}
async fn context(host: &Host, headers: &HeaderMap, auth: Auth) -> Result<(RequestContext, bool)> {
    if matches!(auth, Auth::Public | Auth::Custom) {
        host.renew().await?;
        return Ok((host.request(Default::default()), false));
    }
    let enabled =
        host.read_settings(|auth| auth.policy())? != ph_identity::AuthorizationPolicy::Open;
    let mut values = headers.get_all(header::AUTHORIZATION).iter();
    let raw = values.next().map(|v| v.to_str()).transpose()?;
    ensure!(values.next().is_none(), "duplicate authorization");
    let identity = host.authenticate_request(raw).await?;
    host.admit(&identity).await?;
    ensure!(
        !enabled || auth == Auth::Optional || identity.claims().is_some(),
        "UNAUTHENTICATED"
    );
    Ok((host.request(identity), enabled))
}

pub(super) fn router(
    host: &Host,
    fixed: Catalog,
    managed: Packages,
    hooks: WebhookStore,
    scopes: Vec<Scope>,
) -> Result<Router> {
    let mut native = Router::new();
    let mut names = BTreeSet::new();
    for Scope { name, router, auth } in scopes {
        ensure!(
            valid_namespace(&name)
                && names.insert(name.clone())
                && !fixed.owners.contains(&name)
                && managed.http(&name).is_none(),
            "invalid or duplicate native package HTTP owner {name}"
        );
        let anchor = host.clone();
        let layer = from_fn(move |mut req: Request, next: Next| {
            let host = anchor.clone();
            async move {
                let (ctx, _) = match context(&host, req.headers(), auth).await {
                    Ok(found) => found,
                    Err(error) if ph_api::store_unavailable(&error).is_some() => {
                        return StatusCode::SERVICE_UNAVAILABLE.into_response();
                    }
                    Err(_) => return StatusCode::UNAUTHORIZED.into_response(),
                };
                req.extensions_mut().insert(ctx);
                next.run(req).await
            }
        });
        let bound = router.layer(layer);
        native = native.nest(&format!("/{name}"), bound.clone());
        if let Some(rest) = name.strip_prefix('@') {
            native = native.nest(&format!("/%40{rest}"), bound);
        }
    }
    let state = Web {
        host: host.clone(),
        fixed: Arc::new(fixed),
        managed,
        hooks,
    };
    let dynamic = Router::new()
        .route("/{*rest}", any(route))
        .with_state(state.clone());
    let api = native.merge(dynamic);
    let hooks = Router::new()
        .route("/webhooks/{token}", any(hooks::receive))
        .with_state(state);
    Ok(hooks.nest("/api", api))
}

async fn route(
    State(web): State<Web>,
    OriginalUri(original): OriginalUri,
    req: Request,
) -> Response {
    let Some(api_path) = original
        .path()
        .strip_prefix(&format!("{}/api/", web.host.prefix))
    else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let path = format!("/{}", api_path.trim_end_matches('/'));
    let path = path
        .strip_prefix("/%40")
        .map_or(path.clone(), |v| format!("/@{v}"));
    let mut parts = path.trim_start_matches('/').split('/');
    let owner = match parts.next() {
        Some(org) if org.starts_with('@') => format!("{org}/{}", parts.next().unwrap_or_default()),
        Some(v) => v.into(),
        None => return StatusCode::NOT_FOUND.into_response(),
    };
    let Some(table) = web.catalog(&owner) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let method = req.method().clone();
    let Some((endpoint, params)) = table.lookup(method.as_str(), &path).or_else(|| {
        if method == Method::HEAD {
            table.lookup("GET", &path)
        } else {
            None
        }
    }) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let spec = endpoint.spec;
    let (parts, stream) = req.into_parts();
    let (ctx, enabled) = match context(&web.host, &parts.headers, spec.auth).await {
        Ok(found) => found,
        Err(error) => {
            let (status, text) = match ph_api::store_unavailable(&error) {
                Some(reason) => (StatusCode::SERVICE_UNAVAILABLE, reason),
                None => (StatusCode::UNAUTHORIZED, "Authentication required"),
            };
            return (status, axum::Json(json!({ "error": text }))).into_response();
        }
    };
    let write = !matches!(method, Method::GET | Method::HEAD);
    let headers = match spec.auth {
        Auth::Custom => ph_api::Headers::with_credentials(&parts.headers),
        _ => ph_api::Headers::new(&parts.headers),
    };
    let mut upload: Option<ph_extensions::ByteStream> = None;
    let body = if write && spec.body == "stream" {
        if let Some(place) = parts.extensions.get::<ph_api::Ticket>() {
            place.release();
        }
        upload = Some(Box::pin(
            stream.into_data_stream().map(|p| p.map_err(Into::into)),
        ));
        String::new()
    } else if write && spec.body != "none" {
        // The package gets these bytes as they are.
        if let Some(place) = parts.extensions.get::<ph_api::Ticket>() {
            place.count_bytes();
        }
        let limit = spec.max_body_bytes;
        let Some(stream) = ph_api::within_limit(&parts.headers, stream, limit).await else {
            return too_large();
        };
        let Ok(bytes) = to_bytes(stream, limit).await else {
            return too_large();
        };
        STANDARD.encode(bytes)
    } else {
        String::new()
    };
    let Some(address) = web.host.trust.address(&parts.headers) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    // The path of a request misses what the proxy removed from it.
    let outside = format!("{}{}", address.origin(), address.prefix);
    let mount = &web.host.prefix;
    let full = original.path_and_query().map_or("/", |v| v.as_str());
    let input = json!({"index":spec.index,"params":params,"verb":method.as_str(),"url":format!("{outside}{full}"),
        "path":full,"headers":*headers,"body":body,"authEnabled":enabled,"transport":{"host":address.authority,"proto":address.scheme,
            "prefix":format!("{}{mount}", address.prefix),"baseUrl":format!("{outside}{mount}")}});
    match endpoint
        .node
        .stream_http(ctx, input, write, upload)
        .await
        .and_then(|reply| {
            let (builder, empty) = response_head(&reply.head, method == Method::HEAD)?;
            let body = if empty {
                Body::empty()
            } else {
                Body::from_stream(reply.body)
            };
            Ok(builder.body(body)?)
        }) {
        Ok(response) => response,
        Err(error) => match error.downcast_ref::<ph_api::Refusal>() {
            Some(late) if late.code() == "TIMEOUT" => {
                let body = json!({"error":late.to_string(),"code":late.code()});
                (StatusCode::GATEWAY_TIMEOUT, axum::Json(body)).into_response()
            }
            _ => {
                let lost = ph_api::store_unavailable(&error).is_some();
                if !lost && !error.is::<ph_api::Consequence>() {
                    let package = endpoint.node.package().unwrap_or_default();
                    tracing::warn!("an HTTP route of {package} failed: {error:#}");
                    let failure = Failure::Route { package };
                    web.host.reactor.observe(Observation::Failure(failure));
                }
                let body = json!({"error":"Internal server error"});
                (StatusCode::INTERNAL_SERVER_ERROR, axum::Json(body)).into_response()
            }
        },
    }
}

fn too_large() -> Response {
    let body = json!({"error":"Payload too large","code":"PAYLOAD_TOO_LARGE"});
    (StatusCode::PAYLOAD_TOO_LARGE, axum::Json(body)).into_response()
}
fn response_head(v: &Value, head: bool) -> Result<(axum::http::response::Builder, bool)> {
    let status = StatusCode::from_u16(u16::try_from(
        v["status"].as_u64().context("invalid response status")?,
    )?)?;
    ensure!(!status.is_informational(), "unsupported response status");
    let mut response = Response::builder().status(status);
    let headers = serde_json::from_value::<Vec<(String, String)>>(
        v.get("headers").cloned().unwrap_or(json!([])),
    )?;
    for (name, value) in headers {
        let name = HeaderName::try_from(name)?;
        if matches!(
            name.as_str(),
            "connection"
                | "transfer-encoding"
                | "content-length"
                | "upgrade"
                | "keep-alive"
                | "proxy-authorization"
                | "te"
                | "trailer"
        ) {
            continue;
        }
        response = response.header(name, HeaderValue::try_from(value)?);
    }
    Ok((response, head || matches!(status.as_u16(), 204 | 205 | 304)))
}
fn reply(v: &Value, head: bool) -> Result<Response> {
    let (response, empty) = response_head(v, head)?;
    let bytes = if empty {
        vec![]
    } else {
        STANDARD.decode(v["body"].as_str().unwrap_or(""))?
    };
    ensure!(bytes.len() <= MAX_REPLY, "response too large");
    Ok(response.body(Body::from(bytes))?)
}
