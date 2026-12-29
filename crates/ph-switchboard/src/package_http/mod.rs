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
/// The most optional parameters of a route. Each one doubles its templates.
const MAX_OPTIONAL: usize = 4;

/// What a route with `prefix` matches below its path. The handler reads it from
/// the address, as in TypeScript.
const REST: &str = "__path";

/// The templates for the router. A route with an optional parameter has one
/// with it and one without it. If two of them match the same paths, the first
/// parameter gets the value, as in TypeScript.
fn templates(route: &str, prefix: bool) -> Result<Vec<String>> {
    let named = |name: &str| {
        ensure!(
            !name.is_empty() && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_'),
            "a parameter is a name of letters, digits and _ at the end of its segment, such as items/:id or docs/v:major"
        );
        Ok(())
    };
    let mut all = vec![String::new()];
    let mut optional = 0;
    for part in route.split('/').filter(|part| !part.is_empty()) {
        if let Some(name) = part.strip_prefix('*') {
            named(name)?;
            all.iter_mut().for_each(|t| *t += &format!("/{{*{name}}}"));
            continue;
        }
        let (text, name) = match part.split_once(':') {
            Some((text, name)) => (text, Some(name)),
            None => (part, None),
        };
        ensure!(
            !matches!(part, "." | "..")
                && !text.contains([
                    '?', '#', '\\', '%', '{', '}', '(', ')', '[', ']', '+', '!', '*'
                ]),
            "the segment {part:?} has a character that a route cannot have. Only a complete parameter can be optional, such as items/:id?"
        );
        let Some(name) = name else {
            all.iter_mut().for_each(|t| *t += &format!("/{part}"));
            continue;
        };
        let required = name.strip_suffix('?').filter(|_| text.is_empty());
        let name = required.unwrap_or(name);
        named(name)?;
        optional += usize::from(required.is_some());
        ensure!(
            optional <= MAX_OPTIONAL,
            "a route can have {MAX_OPTIONAL} optional parameters"
        );
        let with = all.into_iter().flat_map(|before| {
            let after = format!("{before}/{text}{{{name}}}");
            [Some(after), required.map(|_| before)]
        });
        all = with.flatten().collect();
    }
    // Without the names of the parameters.
    let shape = |template: &str| {
        let parts = template.split('/').map(|part| match part.split_once('{') {
            Some((text, name)) if name.starts_with('*') => format!("{text}{{*"),
            Some((text, _)) => format!("{text}{{"),
            None => part.to_owned(),
        });
        parts.collect::<Vec<_>>().join("/")
    };
    let mut known = BTreeSet::new();
    all.retain(|template| known.insert(shape(template)));
    if prefix {
        // A parameter takes the first segment of the rest.
        let open = |t: &&String| !t.contains("{*") && !known.contains(&(shape(t) + "/{"));
        let rest = all.iter().filter(open);
        let rest: Vec<_> = rest.map(|t| format!("{t}/{{*{REST}}}")).collect();
        all.extend(rest);
    }
    Ok(all)
}
/// The parameters of the route that matches this path. A parameter always has
/// a text.
fn find<'a, T>(
    router: &'a matchit::Router<T>,
    path: &'a str,
) -> Option<(&'a T, Vec<(&'a str, &'a str)>)> {
    let found = router.at(path).ok()?;
    let params: Vec<_> = found.params.iter().collect();
    let full = params.iter().all(|(_, value)| !value.is_empty());
    let own = params.into_iter().filter(|(name, _)| *name != REST);
    full.then(|| (found.value, own.collect()))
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
                let refused = || format!("the route {:?} of {name} is not possible", route.path);
                let templates = templates(&route.path, route.prefix).with_context(refused)?;
                let endpoint = Endpoint {
                    node: node.clone(),
                    spec: Arc::new(route),
                };
                for (method, path) in endpoint
                    .spec
                    .methods
                    .iter()
                    .flat_map(|method| templates.iter().map(move |path| (method, path)))
                {
                    let table = catalog.routes.entry(method.clone()).or_default();
                    let path = format!("/{name}{path}");
                    table.insert(path, endpoint.clone()).with_context(|| {
                        let route = &endpoint.spec.path;
                        format!("conflicting package route {route:?} of {name}")
                    })?;
                }
            }
        }
        Ok(catalog)
    }
    fn lookup(&self, method: &str, path: &str) -> Option<(Endpoint, Value)> {
        let (endpoint, found) = find(self.routes.get(method)?, path)?;
        let mut params = json!({});
        for (k, v) in found {
            params[k] = json!(percent_encoding::percent_decode_str(v).decode_utf8().ok()?);
        }
        Some((endpoint.clone(), params))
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
                    Err(error) if ph_api::undecided(&error).is_some() => {
                        return ph_api::later(StatusCode::SERVICE_UNAVAILABLE.into_response());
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
            let answer =
                |status, text: &str| (status, axum::Json(json!({ "error": text }))).into_response();
            return match ph_api::undecided(&error) {
                Some((_, text)) => ph_api::later(answer(StatusCode::SERVICE_UNAVAILABLE, text)),
                None => answer(StatusCode::UNAUTHORIZED, "Authentication required"),
            };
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
    // All calls of the route belong to its request.
    let ctx = ctx.one_request();
    let mut answer = match endpoint
        .node
        .stream_http(ctx.clone(), input, write, upload)
        .await
        .map_err(|error| {
            let error = ctx.with_accepted(error);
            // Without the lease the route ends before its code gets an error.
            match ph_api::unconfirmed(&error) {
                Some(_) => anyhow::Error::from(ph_api::Refusal::of(&error)),
                None => error,
            }
        })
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
            // The client must not simply send its write again.
            Some(unsure) if unsure.code() == ph_api::WRITE_UNCONFIRMED => {
                let mut body = unsure.extensions().clone();
                body.insert("error".into(), json!(unsure.to_string()));
                let status = StatusCode::INTERNAL_SERVER_ERROR;
                (status, axum::Extension(Wrote), axum::Json(body)).into_response()
            }
            _ => {
                let lost = ph_sdk::reactor::damage(&error).is_none()
                    && ph_api::undecided(&error).is_some();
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
    };
    if ctx.has_accepted() {
        answer.extensions_mut().insert(Wrote);
    }
    answer
}
/// In the extensions of an answer: the store took a write of the request, or it
/// can have it. The answer then stays as it is without the lease, because one
/// with the status 503 lets some clients repeat the write.
#[derive(Clone, Copy)]
pub(crate) struct Wrote;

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

#[cfg(test)]
mod tests {
    use super::{find, templates};
    use std::collections::BTreeSet;

    /// The routes of a package that match a path, each with its parameters.
    fn matches(route: &str, path: &str) -> Option<BTreeSet<(String, String)>> {
        look(route, path, false)
    }
    fn look(route: &str, path: &str, prefix: bool) -> Option<BTreeSet<(String, String)>> {
        let mut router = matchit::Router::new();
        for template in templates(route, prefix).unwrap() {
            router.insert(format!("/own{template}"), ()).unwrap();
        }
        let path = format!("/own{path}");
        let (_, params) = find(&router, &path)?;
        Some(
            params
                .into_iter()
                .map(|(k, v)| (k.into(), v.into()))
                .collect(),
        )
    }
    fn params<const N: usize>(items: [(&str, &str); N]) -> Option<BTreeSet<(String, String)>> {
        Some(items.map(|(k, v)| (k.into(), v.into())).into())
    }

    #[test]
    fn a_route_means_the_same_as_in_typescript() {
        assert_eq!(matches("/items/:id?", "/items"), params([]));
        assert_eq!(matches("/items/:id?", "/items/7"), params([("id", "7")]));
        assert_eq!(matches("/items/:id?", "/items/7/8"), None);
        assert_eq!(matches("//items//:id", "/items/7"), params([("id", "7")]));
        assert_eq!(matches("/:a?/list/:b?", "/list"), params([]));
        assert_eq!(
            matches("/:a?/list/:b?", "/x/list/y"),
            params([("a", "x"), ("b", "y")])
        );
        assert_eq!(matches("/v:major/x", "/v2/x"), params([("major", "2")]));
        assert_eq!(
            matches("/v:major/x", "/v:major/x"),
            params([("major", ":major")])
        );
        assert_eq!(matches("/v:major/x", "/v/x"), None);
        assert_eq!(
            matches("/files/*path", "/files/a/b"),
            params([("path", "a/b")])
        );
        assert_eq!(matches("", ""), params([]));
        // The first parameter gets a single value.
        let two = "/items/:a?/:b?";
        assert_eq!(matches(two, "/items"), params([]));
        assert_eq!(matches(two, "/items/7"), params([("a", "7")]));
        assert_eq!(matches(two, "/items/7/8"), params([("a", "7"), ("b", "8")]));
        let rest = |route, path| look(route, path, true);
        assert_eq!(rest("/files/:b?", "/files"), params([]));
        assert_eq!(rest("/files/:b?", "/files/x"), params([("b", "x")]));
        let below = params([("b", "x")]);
        assert_eq!(rest("/files/:b?", "/files/x/y/z"), below);
        assert_eq!(rest("/files", "/files/x"), params([]));
    }

    #[test]
    fn a_route_that_cannot_be_served_is_refused() {
        for route in [
            "/files/:name.json",
            "/:a-:b",
            "/v:id?",
            "/a?",
            "/:",
            "/a/../b",
            "/(a)",
            "/{a}",
        ] {
            assert!(templates(route, false).is_err(), "{route}");
        }
        assert!(templates("/:a?/:b?/:c?/:d?/:e?", false).is_err());
    }
}
