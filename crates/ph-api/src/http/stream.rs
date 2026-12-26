//! GraphQL over SSE, distinct connections mode. Use async-graphql's
//! execution stream and Axum's SSE framing for data, keepalives and EOF.
use super::*;
use crate::Identity;
use async_graphql::{Executor, Response as Payload};
use async_graphql_parser::types::OperationType;
use axum::{
    Extension,
    extract::RawQuery,
    response::sse::{Event, KeepAlive, Sse},
};
use futures::{
    StreamExt,
    stream::{BoxStream, once},
};
use ph_sdk::CancellationToken;
use std::{any::TypeId, sync::Arc};
use tokio::sync::Semaphore;

#[derive(Clone)]
pub(super) struct Stop(pub CancellationToken);

/// A WebSocket may survive a package change. Each operation takes its own
/// schema and model snapshot, while retaining the verified connection user.
#[derive(Clone)]
pub(super) struct Live {
    pub api: Api,
    route: String,
    client: Arc<Client>,
    /// Of the request that opened the connection.
    headers: crate::Headers,
    /// Places for operations on this connection.
    places: Arc<Semaphore>,
}
impl Live {
    pub fn new(api: Api, route: &str, client: Client, headers: crate::Headers) -> Self {
        Self {
            places: Arc::new(Semaphore::new(api.host.limits.max_subscriptions)),
            route: route.to_owned(),
            client: Arc::new(client),
            headers,
            api,
        }
    }
}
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
        let request = request.into();
        let document = async_graphql_parser::parse_query(&request.query)?;
        let mut selected = document.operations.iter().filter(|(name, _)| {
            request
                .operation_name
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
impl Executor for Live {
    async fn execute(&self, request: Request) -> Payload {
        self.api
            .execute(&self.route, Identity::default(), request)
            .await
            .unwrap_or_else(|_| problem("SUBGRAPH_NOT_FOUND"))
    }
    fn execute_stream(
        &self,
        request: Request,
        session_data: Option<Arc<Data>>,
    ) -> BoxStream<'static, Payload> {
        let Some(identity) = session_data
            .as_deref()
            .and_then(|d| d.get(&TypeId::of::<Identity>()))
            .and_then(|v| v.downcast_ref::<Identity>())
        else {
            return once(async { problem("UNAUTHENTICATED") }).boxed();
        };
        let Ok(place) = self.places.clone().try_acquire_owned() else {
            let limit = self.api.host.limits.max_subscriptions;
            let refused = crate::weight::refusal(
                format!("This connection already runs {limit} operations."),
                "TOO_MANY_SUBSCRIPTIONS",
                None,
            );
            return once(async { Payload::from_errors(vec![refused]) }).boxed();
        };
        match self.api.schema(&self.route) {
            Ok(schema) => {
                let client = Some(self.client.clone());
                let request = request.data(self.headers.clone());
                run(schema, &self.api, identity.clone(), request, client)
                    .map(move |event| {
                        let _held = &place;
                        event
                    })
                    .boxed()
            }
            Err(_) => once(async { problem("SUBGRAPH_NOT_FOUND") }).boxed(),
        }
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
    crate::weight::parse(request).is_ok_and(|doc| {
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
        while let Some(event)=events.next().await{
            let message=serde_json::to_string(&event).unwrap_or_else(|_|r#"{"errors":[{"message":"SERIALIZATION_FAILED"}]}"#.into());
            yield Ok(Event::default().event("next").data(message));
        }
        yield Ok(Event::default().event("complete").data(""));
    };
    let mut response = Sse::new(stream)
        .keep_alive(KeepAlive::default())
        .into_response();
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
    let doc = match crate::weight::parse(&mut request) {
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
