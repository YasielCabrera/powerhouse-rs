//! GraphQL over SSE, distinct connections mode. Use async-graphql's
//! execution stream and Axum's SSE framing for data and EOF. Axum has a timer
//! for keepalives only on native hosts.
use super::*;
use crate::Identity;
use async_graphql::Response as Payload;
use async_graphql_parser::types::OperationType;
use axum::{
    Extension,
    extract::RawQuery,
    response::sse::{Event, Sse},
};
use futures::{
    StreamExt,
    stream::{BoxStream, once},
};
use ph_sdk::CancellationToken;
use std::sync::Arc;

/// A silent event stream says that it is still alive after this time.
const KEEP_ALIVE: Duration = Duration::from_secs(15);

#[derive(Clone)]
pub(super) struct Stop(pub CancellationToken);

fn problem(message: &'static str) -> Payload {
    Payload::from_errors(vec![crate::weight::refusal(message, message, None)])
}
/// Why the caller of a running operation gets no more events.
fn ended(error: &anyhow::Error) -> Payload {
    problem(match crate::store_unavailable(error) {
        Some(_) => crate::STORE_UNAVAILABLE,
        None => "UNAUTHENTICATED",
    })
}
impl Api {
    /// Subscribe inside the application. Preserve the network host's
    /// per-message checks and stop streams when the hosting session ends.
    pub async fn subscribe(
        &self,
        route: &str,
        identity: Identity,
        request: impl Into<Request>,
    ) -> anyhow::Result<BoxStream<'static, Payload>> {
        self.host.admit_graphql(&identity, route, "/stream").await?;
        let mut request = request.into();
        let chosen = request.operation_name.clone();
        let document =
            crate::text::parse(&mut request).map_err(|error| anyhow::anyhow!(error.message))?;
        let mut selected = document.operations.iter().filter(|(name, _)| {
            chosen
                .as_deref()
                .is_none_or(|n| name.is_some_and(|k| k.as_str() == n))
        });
        anyhow::ensure!(
            selected
                .next()
                .is_some_and(|(_, op)| op.node.ty == OperationType::Subscription)
                && selected.next().is_none(),
            "expected a single GraphQL subscription"
        );
        Ok(run(self.schema(route)?, self, identity, request, None))
    }
}
/// The answers to one operation of a WebSocket.
pub(super) fn operation(
    api: &Api,
    route: &str,
    client: Arc<Client>,
    identity: Identity,
    request: Request,
) -> BoxStream<'static, Payload> {
    match api.schema(route) {
        Ok(schema) => run(schema, api, identity, request, Some(client)),
        Err(_) => once(async { problem("SUBGRAPH_NOT_FOUND") }).boxed(),
    }
}
fn run(
    schema: async_graphql::dynamic::Schema,
    api: &Api,
    identity: Identity,
    mut request: Request,
    client: Option<Arc<Client>>,
) -> BoxStream<'static, Payload> {
    let signed = identity.claims().is_some();
    let caller = client.as_ref().map(|client| client.caller(&identity));
    let mut ctx = api.host.request(identity);
    ctx.caller = caller;
    let shutdown = api.host.shutdown.clone();
    async_stream::stream!{
        if signed&&let Err(error)=ctx.host.admit(&ctx.identity).await{yield ended(&error);return;}
        // A subscription holds its connection's place. Only other operations
        // count as running queries.
        let once=!subscribes(&mut request);
        let limit=ctx.host.request_timeout.filter(|_|once);
        let mut deadline=std::pin::pin!(ph_rt::time::sleep(limit.unwrap_or_default()));
        let _running=match &client{
            Some(client) if once=>tokio::select!{
                place=client.enter(&ctx.host,&ctx.identity)=>place,
                _=&mut deadline,if limit.is_some()=>{yield late(limit);return;}
            },
            _=>None,
        };
        let mut events=schema.execute_stream(request.data(ctx.clone()));
        let mut check=ph_rt::time::interval_at(ph_rt::time::Instant::now()+Duration::from_secs(1),Duration::from_secs(1));
        loop{
            tokio::select!{
                biased;
                _=shutdown.cancelled()=>break,
                _=&mut deadline,if limit.is_some()=>{yield late(limit);break;}
                _=check.tick(),if signed=>{
                    if let Err(error)=ctx.host.admit(&ctx.identity).await{yield ended(&error);break;}
                }
                next=events.next()=>{
                    let Some(event)=next else{break};
                    if signed&&let Err(error)=ctx.host.admit(&ctx.identity).await{yield ended(&error);break;}
                    yield event;
                }
            }
        }
    }.boxed()
}
fn late(limit: Option<Duration>) -> Payload {
    let message = too_slow(limit.unwrap_or_default());
    Payload::from_errors(vec![crate::weight::refusal(
        message,
        "REQUEST_TIMEOUT",
        None,
    )])
}
fn subscribes(request: &mut Request) -> bool {
    crate::text::parse(request).is_ok_and(|doc| {
        doc.operations
            .iter()
            .all(|(_, op)| op.node.ty == OperationType::Subscription)
    })
}
fn accepts(headers: &HeaderMap) -> bool {
    headers
        .get_all(header::ACCEPT)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .any(|v| {
            v.split(',').any(|item| {
                let mut chunks = item.split(';');
                chunks
                    .next()
                    .is_some_and(|media| media.trim().eq_ignore_ascii_case("text/event-stream"))
                    && chunks
                        .filter_map(|s| s.trim().strip_prefix("q="))
                        .all(|s| s.parse::<f64>().is_ok_and(|q| q > 0.0 && q <= 1.0))
            })
        })
}

async fn stream(
    api: Api,
    route: &str,
    client: Client,
    stop: Option<Extension<Stop>>,
    headers: HeaderMap,
    mut request: Request,
) -> Response {
    if !accepts(&headers) {
        return denial(StatusCode::NOT_ACCEPTABLE, "EXPECTED_EVENT_STREAM");
    }
    let identity = match authenticate(&api, &headers, &mut request, route, "/stream").await {
        Ok(i) => i,
        Err(response) => return response,
    };
    let Ok(schema) = api.schema(route) else {
        return denial(StatusCode::NOT_FOUND, "SUBGRAPH_NOT_FOUND");
    };
    let request = request.data(crate::Headers::new(&headers));
    let lifetime = stop.map(|Extension(Stop(token))| token).unwrap_or_default();
    let mut events = run(schema, &api, identity, request, Some(Arc::new(client)))
        .take_until(lifetime.cancelled_owned())
        .boxed();
    let stream = async_stream::stream! {
        yield Ok::<_,Infallible>(Event::default().comment("connected"));
        loop{
            let event=match ph_rt::time::timeout(KEEP_ALIVE,events.next()).await{
                Ok(Some(event))=>event,
                Ok(None)=>break,
                Err(_)=>{yield Ok(Event::DEFAULT_KEEP_ALIVE);continue;}
            };
            let message=serde_json::to_string(&event).unwrap_or_else(|_|r#"{"errors":[{"message":"SERIALIZATION_FAILED"}]}"#.into());
            yield Ok(Event::default().event("next").data(message));
        }
        yield Ok(Event::default().event("complete").data(""));
    };
    let mut response = Sse::new(stream).into_response();
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("no-store, no-transform"),
    );
    response
        .headers_mut()
        .insert("x-accel-buffering", header::HeaderValue::from_static("no"));
    response
}
pub(super) async fn post(
    State(api): State<Api>,
    client: Client,
    stop: Option<Extension<Stop>>,
    headers: HeaderMap,
    Asked(request): Asked,
) -> Response {
    stream(api, "", client, stop, headers, request).await
}
pub(super) async fn graph_post(
    State(api): State<Api>,
    Path(route): Path<String>,
    client: Client,
    stop: Option<Extension<Stop>>,
    headers: HeaderMap,
    Asked(request): Asked,
) -> Response {
    stream(api, &route, client, stop, headers, request).await
}

async fn query(
    api: Api,
    route: &str,
    client: Client,
    headers: HeaderMap,
    raw: Option<String>,
    sse: bool,
    stop: Option<Extension<Stop>>,
) -> Response {
    let raw = raw.unwrap_or_default();
    let browser = headers
        .get(header::ACCEPT)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| {
            v.split(',')
                .any(|part| part.trim().starts_with("text/html"))
        });
    if !sse && (browser || !raw.split('&').any(|p| p.starts_with("query="))) {
        if route.is_empty() {
            return render(&api.host.prefix, "");
        }
        return match api.schema(route) {
            Ok(_) => render(&api.host.prefix, &format!("/{route}")),
            Err(_) => denial(StatusCode::NOT_FOUND, "SUBGRAPH_NOT_FOUND"),
        };
    }
    let Ok(mut request) = async_graphql::http::parse_query_string(&raw) else {
        return no_query();
    };
    if request.query.is_empty() {
        return no_query();
    }
    let chosen = request.operation_name.clone();
    let doc = match crate::text::parse(&mut request) {
        Ok(doc) => doc,
        Err(error) => {
            let answer = Payload::from_errors(vec![error]);
            return (StatusCode::BAD_REQUEST, Json(answer)).into_response();
        }
    };
    if doc.operations.iter().any(|(name, op)| {
        op.node.ty == OperationType::Mutation
            && chosen
                .as_deref()
                .is_none_or(|n| name.is_none_or(|k| k.as_str() == n))
    }) {
        return denial(StatusCode::METHOD_NOT_ALLOWED, "MUTATION_REQUIRES_POST");
    }
    if sse {
        stream(api, route, client, stop, headers, request).await
    } else {
        execute(api, route, client, headers, request).await
    }
}
pub(super) async fn get(
    State(api): State<Api>,
    client: Client,
    stop: Option<Extension<Stop>>,
    headers: HeaderMap,
    RawQuery(raw): RawQuery,
) -> Response {
    query(api, "", client, headers, raw, true, stop).await
}
pub(super) async fn graph_get(
    State(api): State<Api>,
    Path(route): Path<String>,
    client: Client,
    stop: Option<Extension<Stop>>,
    headers: HeaderMap,
    RawQuery(raw): RawQuery,
) -> Response {
    query(api, &route, client, headers, raw, true, stop).await
}
pub(super) async fn get_query(
    State(api): State<Api>,
    client: Client,
    headers: HeaderMap,
    RawQuery(raw): RawQuery,
) -> Response {
    query(api, "", client, headers, raw, false, None).await
}
pub(super) async fn get_subgraph_query(
    State(api): State<Api>,
    Path(route): Path<String>,
    client: Client,
    headers: HeaderMap,
    RawQuery(raw): RawQuery,
) -> Response {
    query(api, &route, client, headers, raw, false, None).await
}
