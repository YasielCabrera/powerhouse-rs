//! GraphQL over SSE, distinct connections mode. Use async-graphql's
//! execution stream and Axum's SSE framing for data and EOF. Axum has a timer
//! for keepalives only on native hosts.
use super::{
    room::Full,
    socket::{ByHost, Connection, Protocol, Saved},
    *,
};
use crate::{Identity, engine::Listening};
use async_graphql::Response as Payload;
use async_graphql_parser::types::OperationType;
use axum::{
    extract::RawQuery,
    response::sse::{Event, Sse},
};
use futures::{
    StreamExt,
    stream::{self, BoxStream, once},
};
use ph_rt::time::{Instant, Interval, interval_at};
use ph_sdk::CancellationToken;
use std::{
    future::{pending, poll_fn},
    pin::pin,
    sync::Arc,
    task::Poll,
};
use tokio::sync::{mpsc, watch};

/// A silent event stream says that it is still alive after this time.
const KEEP_ALIVE: Duration = Duration::from_secs(15);

#[derive(Clone)]
pub(super) struct Stop(pub CancellationToken);

/// Who serves an event stream.
pub(super) struct Server {
    stop: CancellationToken,
    by_host: bool,
}
impl<S: Send + Sync> FromRequestParts<S> for Server {
    type Rejection = Infallible;
    async fn from_request_parts(parts: &mut Parts, _: &S) -> Result<Self, Infallible> {
        let stop = parts.extensions.get::<Stop>();
        Ok(Self {
            stop: stop.map(|stop| stop.0.clone()).unwrap_or_default(),
            by_host: parts.extensions.get::<ByHost>().is_some(),
        })
    }
}

/// When a running operation checks its credential, also without an event.
enum Check {
    EachSecond(Interval),
    /// The host tells it, because a timer would keep the host awake.
    ByHost(watch::Receiver<()>),
}
impl Check {
    fn new(host: &crate::Host, by_host: bool) -> Self {
        const SECOND: Duration = Duration::from_secs(1);
        match by_host {
            true => Self::ByHost(host.recheck.listen()),
            false => Self::EachSecond(interval_at(Instant::now() + SECOND, SECOND)),
        }
    }
    async fn due(&mut self) {
        match self {
            Self::EachSecond(interval) => drop(interval.tick().await),
            Self::ByHost(news) => {
                if news.changed().await.is_err() {
                    pending().await
                }
            }
        }
    }
}

fn problem(message: &'static str) -> Payload {
    Payload::from_errors(vec![crate::weight::refusal(message, message, None)])
}
/// Why the caller of a running operation gets no more events.
fn ended(error: &anyhow::Error) -> Payload {
    problem(crate::undecided(error).map_or("UNAUTHENTICATED", |(code, _)| code))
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
        Ok(run(
            self.ready(route).await?,
            self,
            identity,
            request,
            Mode::Inside,
        ))
    }
}
/// Who checks the credential before an event goes to the client. Once is enough.
pub(super) enum Guard {
    /// The operation itself.
    Operation,
    /// The host of a WebSocket, with [`Connection::admit`] for each message.
    #[cfg(feature = "native")]
    Socket,
}
/// Who runs an operation.
enum Mode {
    /// The application itself, which has no client.
    Inside,
    Client {
        client: Arc<Client>,
        by_host: bool,
        guard: Guard,
        /// The client named a drive when it connected.
        drive: Option<String>,
        /// It runs again after the host slept. A check that asks another server
        /// must not hold it up, so it listens first.
        again: Option<Listening>,
    },
}
/// The answers to one operation of a client.
pub(super) fn operation(
    connection: &Connection,
    identity: Identity,
    request: Request,
    guard: Guard,
    again: Option<Listening>,
) -> BoxStream<'static, Payload> {
    let api = &connection.api;
    let mode = Mode::Client {
        client: connection.client.clone(),
        by_host: connection.by_host,
        guard,
        drive: connection.headers.get("drive-id").cloned(),
        again,
    };
    let request = request.data(connection.headers.clone());
    let (api, route) = (api.clone(), connection.route.clone());
    let events = async move {
        match api.ready(&route).await {
            Ok(schema) => run(schema, &api, identity, request, mode),
            Err(_) => once(async { problem("SUBGRAPH_NOT_FOUND") }).boxed(),
        }
    };
    once(events).flatten().boxed()
}
/// The same for a subscription that ran before the host slept. It listens when
/// this returns. It asks nobody about the credential until its first event or
/// until the host tells it.
pub(super) async fn again(
    connection: &Connection,
    identity: Identity,
    request: Request,
) -> BoxStream<'static, Payload> {
    let listening = Listening::default();
    let events = operation(
        connection,
        identity,
        request,
        Guard::Operation,
        Some(listening.clone()),
    );
    let mut events = events.fuse();
    let first = poll_fn(|cx| match events.poll_next_unpin(cx) {
        Poll::Pending if listening.all() => Poll::Ready(None),
        event => event,
    });
    let first = first.await;
    stream::iter(first).chain(events).boxed()
}
fn run(
    schema: async_graphql::dynamic::Schema,
    api: &Api,
    identity: Identity,
    mut request: Request,
    mode: Mode,
) -> BoxStream<'static, Payload> {
    let signed = identity.claims().is_some();
    let (client, by_host, again, drive, guard) = match mode {
        Mode::Inside => (None, false, None, None, Guard::Operation),
        Mode::Client {
            client,
            by_host,
            again,
            drive,
            guard,
        } => (Some(client), by_host, again, drive, guard),
    };
    let guards = signed && matches!(guard, Guard::Operation);
    let addressed = client.is_some().then_some(drive.is_some());
    let caller = client.as_ref().map(|client| client.caller(Some(&identity)));
    let mut check = Check::new(&api.host, by_host);
    let mut ctx = api.host.request(identity).one_request();
    ctx.caller = caller;
    // All that wait for one token share its lock, and every event wakes each of them.
    let shutdown = api.host.shutdown.child_token();
    async_stream::stream!{
        let admitted=match (&again,signed){
            (Some(_),_)=>Ok(()),
            (None,true)=>ctx.host.admit(&ctx.identity).await,
            (None,false)=>ctx.host.renew().await,
        };
        if let Err(error)=admitted{yield ended(&error);return;}
        // A subscription holds its connection's place. Only other operations
        // count as running queries, and the search for its documents.
        let once=!subscribes(&mut request);
        // One that ran before the host slept had this check at its begin.
        let searches=addressed.filter(|_|again.is_none()&&ctx.host.objects.is_some());
        let limit=ctx.host.request_timeout.filter(|_|once);
        let mut deadline=std::pin::pin!(ph_rt::time::sleep(limit.unwrap_or_default()));
        let running=match &client{
            Some(client) if once||searches.is_some()=>tokio::select!{
                place=client.enter(&ctx.host,&ctx.identity)=>place,
                _=&mut deadline,if limit.is_some()=>{yield late(limit);return;}
            },
            _=>None,
        };
        let mut visit=None;
        if let Some(addressed)=searches{
            match ctx.host.stays(&mut request,addressed,&ctx.identity).await{
                Ok(Ok(given))=>visit=given,
                Ok(Err(lost))=>{yield lost.payload();return;}
                Err(_)=>{yield problem(crate::objects::OBJECT_UNAVAILABLE);return;}
            }
        }
        let (_visit,_running)=(visit.filter(|_|once),running.filter(|_|once));
        let watched=match once{
            true=>None,
            false=>ctx.host.watched(&mut request,drive).await,
        };
        let mut departure=std::pin::pin!(ctx.host.departure(watched.clone().unwrap_or_default()));
        let answer=ctx.host.answer(ctx.caller.as_deref().unwrap_or_default());
        let mut request=request.data(ctx.clone()).data(answer.clone());
        if let Some(listening)=again{
            request=request.data(listening);
        }
        // What an operation without a client reads belongs to the work around it.
        let share=ctx.caller.as_deref().map(|caller|super::share(caller,crate::text::changes(&mut request)));
        let mut events=schema.execute_stream(request);
        let mut events=stream::poll_fn(move |context|match &share{
            Some(share)=>share.during(||events.poll_next_unpin(context)),
            None=>events.poll_next_unpin(context),
        });
        loop{
            tokio::select!{
                biased;
                _=shutdown.cancelled()=>break,
                _=&mut deadline,if limit.is_some()=>{yield late(limit);break;}
                _=&mut departure,if watched.is_some()=>{yield crate::objects::MOVING.payload();break;}
                next=events.next()=>{
                    let Some(mut event)=next else{break};
                    ctx.name_accepted(&mut event);
                    if guards&&let Err(error)=ctx.host.admit(&ctx.identity).await{yield ended(&error);break;}
                    yield event;
                    // The client has this one, because it asks for the next.
                    answer.clear();
                }
                // The events go on meanwhile. In the middle of a read they have
                // a connection to the store, and the check can wait for that.
                admitted=async{check.due().await;ctx.host.admit(&ctx.identity).await},if signed=>{
                    if let Err(error)=admitted{yield ended(&error);break;}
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
pub(super) fn subscribes(request: &mut Request) -> bool {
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

/// A subscription over server-sent events that the host serves itself.
#[derive(Clone)]
pub struct Events {
    connection: Connection,
    identity: Identity,
    /// As JSON, because it can run several times.
    request: String,
}
impl Events {
    pub fn identity(&self) -> &Identity {
        &self.identity
    }
    /// The same as [`Connection::holds_state`].
    pub fn holds_state(&self) -> bool {
        let request = self.request();
        request.is_ok_and(|mut request| self.connection.holds_state(&mut request))
    }
    /// What to keep while the host sleeps: the client and the request.
    pub fn save(&self) -> (Saved, &str) {
        (self.connection.save(&self.identity), &self.request)
    }
    pub fn restore(api: &Api, saved: Saved, request: String) -> anyhow::Result<Self> {
        let (connection, identity) = Connection::restore(api, saved)?;
        Ok(Self {
            connection,
            identity,
            request,
        })
    }
    fn request(&self) -> anyhow::Result<Request> {
        Ok(serde_json::from_str(&self.request)?)
    }
    /// The parts of the body, each with one event. They end after a refusal of
    /// the credentials too. The host writes a comment from time to time, which
    /// shows whether the client is still there.
    pub fn open(&self) -> anyhow::Result<BoxStream<'static, Bytes>> {
        let events = operation(
            &self.connection,
            self.identity.clone(),
            self.request()?,
            Guard::Operation,
            None,
        );
        let hello = Event::default().comment("connected");
        Ok(bytes(once(async { Ok(hello) }).chain(written(events))))
    }
    /// The rest of the body after a sleep, as [`Connection::listen`] does it.
    pub async fn listen(&self) -> anyhow::Result<BoxStream<'static, Bytes>> {
        let events = again(&self.connection, self.identity.clone(), self.request()?).await;
        Ok(bytes(written(events)))
    }
}
type Written = Result<Event, Infallible>;
fn bytes(events: impl Stream<Item = Written> + Send + 'static) -> BoxStream<'static, Bytes> {
    let body = Sse::new(events).into_response().into_body();
    let parts = body.into_data_stream();
    parts.filter_map(async |part| part.ok()).boxed()
}
fn written(events: impl Stream<Item = Payload> + Send + 'static) -> impl Stream<Item = Written> {
    let events = events.map(|event| {
        let message = text_of(&event)
            .unwrap_or_else(|_| r#"{"errors":[{"message":"SERIALIZATION_FAILED"}]}"#.into());
        drop(event);
        Ok(Event::default().event("next").data(message))
    });
    events.chain(once(async {
        Ok(Event::default().event("complete").data(""))
    }))
}
/// The same events from a task of their own. It makes the next one only when
/// somebody asks for it, and then ends that also if nobody asks again.
fn apart<T: Send + 'static>(
    events: impl Stream<Item = T> + Send + 'static,
) -> impl Stream<Item = T> + Send {
    let (ask, mut asked) = mpsc::channel(1);
    let (give, given) = mpsc::channel(1);
    ph_rt::spawn(async move {
        let mut events = pin!(events);
        while asked.recv().await.is_some() {
            let event = tokio::select! {
                biased;
                _ = give.closed() => return,
                event = events.next() => event,
            };
            match event {
                Some(event) => drop(give.send(event).await),
                None => return,
            }
        }
    });
    stream::unfold((ask, given), async |(ask, mut given)| {
        // It can have ended, and then nobody gives an event.
        let _ = ask.send(()).await;
        given.recv().await.map(|event| (event, (ask, given)))
    })
}
/// Say that a silent stream is still alive. The client can get that in the
/// middle of an event, and one that reads slowly would hold the event up there,
/// with a connection to the store. So the events have a task of their own.
fn kept_alive(events: impl Stream<Item = Written> + Send + 'static) -> impl Stream<Item = Written> {
    let mut events = Box::pin(apart(events));
    async_stream::stream! {
        yield Ok(Event::default().comment("connected"));
        loop {
            match ph_rt::time::timeout(KEEP_ALIVE, events.next()).await {
                Ok(Some(event)) => yield event,
                Ok(None) => break,
                Err(_) => yield Ok(Event::DEFAULT_KEEP_ALIVE),
            }
        }
    }
}

async fn stream(
    api: Api,
    route: &str,
    client: Client,
    server: Server,
    headers: HeaderMap,
    mut arrived: Arrived,
) -> Response {
    if !accepts(&headers) {
        return denial(StatusCode::NOT_ACCEPTABLE, "EXPECTED_EVENT_STREAM");
    }
    let identity = match authenticate(&api, &headers, &mut arrived, route, "/stream").await {
        Ok(i) => i,
        Err(response) => return response,
    };
    let Arrived {
        mut request,
        ticket: mut place,
        ..
    } = arrived;
    if !api.has_route(route) {
        return denial(StatusCode::NOT_FOUND, "SUBGRAPH_NOT_FOUND");
    };
    let connection = Connection {
        api,
        route: route.to_owned(),
        protocol: Protocol::Transport,
        client: Arc::new(client),
        headers: crate::Headers::new(&headers),
        header: identity.clone(),
        by_host: server.by_host,
    };
    let caller = connection.client.caller(Some(&identity));
    // The text of a GET request is in its address, and nobody counted it.
    if place.is_none()
        && let Some(room) = connection.host().room()
    {
        let text = serde_json::to_vec(&request).unwrap_or_default();
        let found = room.enter(&caller, &text).await.map_err(Full::answer);
        match found.and_then(|found| with_query(room, &caller, found, &request.query)) {
            Ok(ticket) => place = Some(ticket),
            Err(refusal) => return refusal,
        }
    }
    let lasts = subscribes(&mut request);
    let left = server.by_host && lasts;
    // The operation runs after the answer began, and needs its place until it
    // has a result. A subscription keeps its variables until it ends, and they
    // have a limit of their own. A small host counts them itself.
    let keeps = lasts && connection.host().room().is_some();
    let place = place.filter(|_| !lasts || keeps);
    if keeps
        && let Some(place) = &place
        && let Err(full) = place.keep(&caller)
    {
        return full.answer();
    }
    let mut response = match left.then(|| serde_json::to_string(&request)) {
        Some(Ok(text)) => {
            let mut response = Sse::new(stream::empty::<Written>()).into_response();
            response.extensions_mut().insert(Events {
                connection,
                identity,
                request: text,
            });
            response
        }
        _ => {
            if let Some(ticket) = &place {
                request = request.data(ticket.clone());
            }
            let events = operation(&connection, identity, request, Guard::Operation, None);
            let events = events.inspect(move |_| {
                if let Some(ticket) = place.as_ref().filter(|_| !keeps) {
                    ticket.release();
                }
            });
            let events = events.take_until(server.stop.cancelled_owned());
            let events = kept_alive(written(events));
            // Without the event `complete`, so that the client asks again.
            let end = connection.host().limits.connection_end();
            match lasts {
                true => Sse::new(events.take_until(Box::pin(end))).into_response(),
                false => Sse::new(events).into_response(),
            }
        }
    };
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
    server: Server,
    headers: HeaderMap,
    request: axum::extract::Request,
) -> Response {
    match arrive(&api, "", "/stream", &client, request).await {
        Ok(arrived) => stream(api, "", client, server, headers, arrived).await,
        Err(refusal) => refusal,
    }
}
pub(super) async fn graph_post(
    State(api): State<Api>,
    Path(route): Path<String>,
    client: Client,
    server: Server,
    headers: HeaderMap,
    request: axum::extract::Request,
) -> Response {
    match arrive(&api, &route, "/stream", &client, request).await {
        Ok(arrived) => stream(api, &route, client, server, headers, arrived).await,
        Err(refusal) => refusal,
    }
}

async fn query(
    api: Api,
    route: &str,
    client: Client,
    headers: HeaderMap,
    raw: Option<String>,
    // Only for an event stream.
    server: Option<Server>,
) -> Response {
    let raw = raw.unwrap_or_default();
    let browser = headers
        .get(header::ACCEPT)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| {
            v.split(',')
                .any(|part| part.trim().starts_with("text/html"))
        });
    let asks = |part: &str| part.starts_with("query=") || part.starts_with("extensions=");
    if server.is_none() && (browser || !raw.split('&').any(asks)) {
        if route.is_empty() {
            return render(&api.host.prefix, "");
        }
        return match api.ready(route).await {
            Ok(_) => render(&api.host.prefix, &format!("/{route}")),
            Err(_) => denial(StatusCode::NOT_FOUND, "SUBGRAPH_NOT_FOUND"),
        };
    }
    let Ok(mut request) = async_graphql::http::parse_query_string(&raw) else {
        return no_query();
    };
    if has_only_hash(&request) {
        return match server {
            Some(server) => stream(api, route, client, server, headers, request.into()).await,
            None => execute(api, route, client, headers, request.into()).await,
        };
    }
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
    if let Some(server) = server {
        stream(api, route, client, server, headers, request.into()).await
    } else {
        execute(api, route, client, headers, request.into()).await
    }
}
pub(super) async fn get(
    State(api): State<Api>,
    client: Client,
    server: Server,
    headers: HeaderMap,
    RawQuery(raw): RawQuery,
) -> Response {
    query(api, "", client, headers, raw, Some(server)).await
}
pub(super) async fn graph_get(
    State(api): State<Api>,
    Path(route): Path<String>,
    client: Client,
    server: Server,
    headers: HeaderMap,
    RawQuery(raw): RawQuery,
) -> Response {
    query(api, &route, client, headers, raw, Some(server)).await
}
pub(super) async fn get_query(
    State(api): State<Api>,
    client: Client,
    headers: HeaderMap,
    RawQuery(raw): RawQuery,
) -> Response {
    query(api, "", client, headers, raw, None).await
}
pub(super) async fn get_subgraph_query(
    State(api): State<Api>,
    Path(route): Path<String>,
    client: Client,
    headers: HeaderMap,
    RawQuery(raw): RawQuery,
) -> Response {
    query(api, &route, client, headers, raw, None).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

    #[tokio::test(start_paused = true)]
    async fn an_event_that_began_ends_without_the_client() {
        let made = Arc::new(AtomicUsize::new(0));
        let count = made.clone();
        let events = stream::repeat(()).then(move |()| {
            let count = count.clone();
            async move {
                ph_rt::time::sleep(KEEP_ALIVE * 2).await;
                count.fetch_add(1, SeqCst);
                Ok(Event::default().data("news"))
            }
        });
        let mut events = Box::pin(kept_alive(events));
        // The greeting, and then a sign of life in the middle of the first event.
        for _ in 0..2 {
            assert!(events.next().await.is_some());
            assert_eq!(made.load(SeqCst), 0);
        }
        // The client takes nothing more, so there is no second event.
        ph_rt::time::sleep(KEEP_ALIVE * 9).await;
        assert_eq!(made.load(SeqCst), 1);
        assert!(events.next().await.is_some());
    }
}
