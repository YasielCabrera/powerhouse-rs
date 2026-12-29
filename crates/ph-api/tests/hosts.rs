//! The router without a listener. `hosts.mjs` runs these tests as WebAssembly
//! in Node, where a socket, a thread or the clock of `std` is a panic.
mod common;
use anyhow::{Context, Result, ensure};
use axum::{
    Router,
    body::{Body, to_bytes},
    http::{HeaderMap, Request, StatusCode, header},
};
use futures::StreamExt;
use ph_api::{
    Api, ApiBuilder, FieldRequest, Host, Limits, ModelGraph, Peer, RequestContext, Response,
    Subgraph, Trust, Value, async_trait, json,
    sdk::Registry,
    socket::{ByHost, Connection, Output, Protocol},
};
use std::{net::Ipv4Addr, sync::Arc};
#[cfg(not(target_arch = "wasm32"))]
use tokio::test;
use tower::ServiceExt;
#[cfg(target_arch = "wasm32")]
use wasm_bindgen_test::wasm_bindgen_test as test;

const CREATE: &str = r#"mutation{Sprint{createDocument(name:"Plan"){id}}}"#;

/// Each row waits for another task, which is no turn for a request.
struct Table;
const ROWS: usize = 5_000;
#[async_trait]
impl Subgraph for Table {
    fn name(&self) -> &str {
        "table"
    }
    fn sdl(&self) -> &str {
        "type Row{id:Int! same:Row!} type Query{rows:[Row!]!}"
    }
    fn custom_field(&self, parent: &str, _: &str) -> bool {
        parent == "Row"
    }
    async fn resolve(&self, _: &RequestContext, field: FieldRequest) -> Result<Value> {
        if field.field == "rows" {
            return Ok((0..ROWS).map(|id| json!({ "id": id })).collect());
        }
        let answer = async move {
            match field.field.as_str() {
                "same" => (*field.parent).clone(),
                _ => field.parent["id"].clone(),
            }
        };
        Ok(ph_rt::spawn(answer).await?)
    }
}

fn open() -> Result<Router> {
    open_with(|_| {})
}
fn open_with(change: impl FnOnce(&mut Host)) -> Result<Router> {
    let change = |host: &mut Host| {
        change(host);
        Ok::<_, anyhow::Error>(())
    };
    open_api(change, &mut None)
}
fn open_api<E: Into<anyhow::Error>>(
    change: impl FnOnce(&mut Host) -> Result<(), E>,
    opened: &mut Option<Api>,
) -> Result<Router> {
    // Two crates with a model cannot be linked into one WebAssembly module.
    let mut models = Registry::new();
    models.register(ph_sprint_example::model()?)?;
    let reactor = common::memory(models)?;
    let mut host = Host::open(reactor.clone());
    host.limits = Arc::new(Limits {
        max_body_bytes: 100_000,
        ..Default::default()
    });
    change(&mut host).map_err(Into::into)?;
    let mut builder = ApiBuilder::new(host);
    for model in reactor.registry().iter() {
        builder.mount(Arc::new(ModelGraph::new(model)?))?;
    }
    builder.mount(Arc::new(Table))?;
    let api: Api = builder.build()?;
    *opened = Some(api.clone());
    Ok(Trust::default().protect(ph_api::router(api)))
}
async fn call(router: &Router, request: Request<Body>) -> Result<(StatusCode, HeaderMap, String)> {
    let mut request = request;
    let client = Peer(Ipv4Addr::LOCALHOST.into());
    request.extensions_mut().insert(client);
    let (parts, body) = router.clone().oneshot(request).await?.into_parts();
    let body = to_bytes(body, usize::MAX).await?.to_vec();
    Ok((parts.status, parts.headers, String::from_utf8(body)?))
}
fn post(path: &str, query: &str) -> Result<Request<Body>> {
    let body = json!({ "query": query }).to_string();
    Ok(Request::post(path)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::ACCEPT, "application/json, text/event-stream")
        .body(Body::from(body))?)
}
async fn ask(router: &Router, query: &str) -> Result<Value> {
    let (status, _, body) = call(router, post("/graphql", query)?).await?;
    ensure!(status == StatusCode::OK, "{status} {body}");
    let answer: Value = serde_json::from_str(&body)?;
    ensure!(answer["errors"] == Value::Null, "{answer}");
    Ok(answer["data"].clone())
}

#[test]
async fn the_router_answers_without_a_listener() -> Result<()> {
    let router = open()?;
    let get = |path: &str| Request::get(path).body(Body::empty());
    let (status, _, sdl) = call(&router, get("/graphql/r/schema.graphql")?).await?;
    assert_eq!(status, StatusCode::OK);
    ensure!(sdl.contains("type PHDocument"), "{sdl}");
    assert_eq!(call(&router, get("/ready")?).await?.0, StatusCode::OK);

    let created = ask(&router, CREATE).await?;
    let id = created["Sprint"]["createDocument"]["id"].as_str();
    let id = id.context("no id")?.to_owned();
    let read = format!(r#"{{document(identifier:"{id}"){{document{{name}}}}}}"#);
    let found = ask(&router, &read).await?;
    assert_eq!(found["document"]["document"]["name"], "Plan");

    // An event stream of a query ends by itself.
    let (status, headers, events) = call(&router, post("/graphql/stream", &read)?).await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers[header::CONTENT_TYPE], "text/event-stream");
    ensure!(
        events.starts_with(": connected\n\nevent: next\ndata: {"),
        "{events}"
    );
    ensure!(
        events.trim_end().ends_with("\n\nevent: complete"),
        "{events}"
    );

    let large = post("/graphql", &" ".repeat(200_000))?;
    assert_eq!(call(&router, large).await?.0, StatusCode::PAYLOAD_TOO_LARGE);
    Ok(())
}

/// The rows of this query wait for other tasks. In a Worker that is no turn for
/// other requests, and the clock stands still. Tokio gives a turn by itself, so
/// `turns.rs` has the test for it.
#[cfg(target_arch = "wasm32")]
#[test]
async fn a_long_query_lets_other_requests_in() -> Result<()> {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
    let router = open()?;
    let turns = Arc::new(AtomicUsize::new(0));
    let (count, ended) = (turns.clone(), Arc::new(AtomicBool::new(false)));
    let end = ended.clone();
    let other = ph_rt::spawn(async move {
        while !end.load(SeqCst) {
            ph_rt::yield_now().await;
            count.fetch_add(1, SeqCst);
        }
    });
    js_sys::eval("performance.now = () => 0").expect("a clock");
    let answer = ask(&router, "{rows{same{same{same{same{id}}}}}}").await;
    js_sys::eval("delete performance.now").expect("a clock");
    let (answer, turns) = (answer?, turns.load(SeqCst));
    ended.store(true, SeqCst);
    other.await?;
    assert_eq!(answer["rows"].as_array().map(Vec::len), Some(ROWS));
    ensure!(turns >= 2, "{turns} turns for {ROWS} rows");
    Ok(())
}

/// The only way out of a Worker is `fetch`.
#[cfg(target_arch = "wasm32")]
#[test]
async fn renown_and_the_licence_service_get_their_questions() -> Result<()> {
    use ph_api::gate::{AccessGate, Options, Source, VetraGate};
    use ph_identity::{AppKey, Authority, RenownClient};
    use ph_rt::time::{Duration, SystemTime, UNIX_EPOCH};
    const ACCOUNT: &str = "0x000000000000000000000000000000000000aaaa";
    let answer = r#"globalThis.present = fetch;
        globalThis.asked = [];
        globalThis.fetch = async (url) => {
            asked.push(new URL(url).host);
            return new Response('{"allowed":true}');
        }"#;
    js_sys::eval(answer).expect("a stand-in");
    let gate = VetraGate::new("https://licence.example", "secret", Options::default())?;
    let verdict = gate.check(ACCOUNT).await;

    let renown = RenownClient::rest("https://renown.example")?;
    let authority = Authority::new(renown, Duration::ZERO);
    let router = open_with(|host| host.authority = Some(authority))?;
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
    let token = AppKey::generate().bearer(ACCOUNT, "eip155", 1, now, 120, None)?;
    let mut request = post("/graphql", "{__typename}")?;
    let headers = request.headers_mut();
    headers.insert(header::AUTHORIZATION, token.parse()?);
    let refused = call(&router, request).await;
    let asked = js_sys::eval("globalThis.fetch = present; asked.join()").expect("a list");

    assert!(verdict.allowed && verdict.source == Source::Gate);
    // Renown knows no credential of this key.
    assert_eq!(refused?.0, StatusCode::UNAUTHORIZED);
    let asked = asked.as_string();
    assert_eq!(asked.as_deref(), Some("licence.example,renown.example"));
    Ok(())
}

fn upgrade(path: &str, protocol: &str) -> Result<Request<Body>> {
    Ok(Request::get(path)
        .header(header::SEC_WEBSOCKET_PROTOCOL, protocol)
        .extension(ByHost)
        .body(Body::empty())?)
}
fn text(outputs: Vec<Output>) -> Result<String> {
    match <[Output; 1]>::try_from(outputs) {
        Ok([Output::Text(text)]) => Ok(text),
        other => anyhow::bail!("{other:?}"),
    }
}

#[test]
async fn a_host_can_open_the_sockets_itself() -> Result<()> {
    let router = open()?;
    let refused = [
        (upgrade("/graphql/subscriptions", "other")?, 400),
        (
            upgrade("/graphql/missing/subscriptions", "graphql-ws")?,
            404,
        ),
        (
            {
                let mut request = upgrade("/subscriptions", "graphql-ws")?;
                let origin = "https://other.example".parse()?;
                request.headers_mut().insert(header::ORIGIN, origin);
                request
            },
            403,
        ),
        (
            {
                let mut request = upgrade("/subscriptions", "graphql-ws")?;
                let token = "Bearer wrong".parse()?;
                request.headers_mut().insert(header::AUTHORIZATION, token);
                request
            },
            401,
        ),
    ];
    for (request, status) in refused {
        assert_eq!(call(&router, request).await?.0, status);
    }

    let request = upgrade("/graphql/r/subscriptions", "graphql-transport-ws")?;
    let mut answer = router.clone().oneshot(request).await?;
    assert_eq!(answer.status(), StatusCode::SWITCHING_PROTOCOLS);
    let protocol = &answer.headers()[header::SEC_WEBSOCKET_PROTOCOL];
    assert_eq!(protocol, Protocol::Transport.name());
    let connection = answer.extensions_mut().remove::<Connection>();
    let connection = connection.context("no connection")?;

    let mut session = connection.session().keep_messages();
    let outputs = session.receive(br#"{"type":"connection_init"}"#);
    let [Output::Verify(params)] =
        <[Output; 1]>::try_from(outputs).map_err(|o| anyhow::anyhow!("{o:?}"))?
    else {
        anyhow::bail!("no check");
    };
    ensure!(session.is_checking());
    let identity = connection.verify(params).await;
    let identity = identity.map_err(|close| anyhow::anyhow!("{close:?}"))?;
    let ack = session.verified(Ok(()));
    assert_eq!(text(vec![ack])?, r#"{"type":"connection_ack"}"#);

    let watch = r#"{"id":"1","type":"subscribe","payload":{"query":"subscription{documentChanges{type}}"}}"#;
    let mut open = session.receive(watch.as_bytes());
    // The memory of the host is lost here. The subscription goes on.
    let message = session.take_message(0).context("no message")?;
    let saved = [(0, &message)];
    for slept in [false, true] {
        let Some(Output::Open { key, request }) = open.pop() else {
            anyhow::bail!("nothing runs");
        };
        let mut events = match slept {
            false => connection.run(&identity, *request),
            true => connection.listen(&identity, *request).await,
        };
        let create = async {
            loop {
                ask(&router, CREATE).await?;
                if slept {
                    // A subscription that goes on misses nothing.
                    return futures::future::pending::<Result<()>>().await;
                }
                ph_rt::time::sleep(ph_rt::time::Duration::from_millis(5)).await;
            }
        };
        let event: Response = tokio::select! {
            event = events.next() => event.context("the subscription ended")?,
            failed = create => return failed,
        };
        let told = session
            .event(key, Some(event))
            .context("an unknown operation")?;
        ensure!(text(vec![told])?.starts_with(r#"{"type":"next","id":"1","payload":{"data":{"#));
        assert_eq!(connection.admit(&identity).await, Ok(()));
        (session, open) = connection.resume(saved);
    }
    Ok(())
}

/// The first check stops in the middle, as the one of a subscription does while
/// its connection waits for another check.
#[test]
async fn a_check_that_nobody_polls_holds_up_no_other() -> Result<()> {
    use ph_api::gate::{AccessGate, Source, Verdict};
    use ph_rt::time::{Duration, SystemTime, UNIX_EPOCH, timeout};
    use tokio::sync::{Mutex, Notify, Semaphore};
    struct Gate {
        turn: Mutex<()>,
        begun: Notify,
        answers: Semaphore,
    }
    #[async_trait]
    impl AccessGate for Gate {
        async fn check(&self, _: &str) -> Verdict {
            let _turn = self.turn.lock().await;
            self.begun.notify_one();
            let _answer = self.answers.acquire().await;
            Verdict {
                allowed: true,
                source: Source::Gate,
            }
        }
    }
    const ACCOUNT: &str = "0x000000000000000000000000000000000000aaaa";
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
    let token = ph_identity::AppKey::generate().bearer(ACCOUNT, "eip155", 1, now, 120, None)?;
    let claims = ph_identity::verify_bearer(&token, now, &Default::default())?;
    let gate = Arc::new(Gate {
        turn: Mutex::default(),
        begun: Notify::new(),
        answers: Semaphore::new(0),
    });
    let mut api = None;
    let _router = open_api(
        |host| {
            host.access_gate = Some(gate.clone());
            host.credentials.grant(&claims, None).map(drop)
        },
        &mut api,
    )?;
    let host = api.context("no API")?.host;
    let identity = host.authenticate(Some(&token))?;
    let mut first = Box::pin(host.admit(&identity));
    tokio::select! {
        done = &mut first => anyhow::bail!("nobody answered: {done:?}"),
        () = gate.begun.notified() => {}
    }
    gate.answers.add_permits(1);
    let second = timeout(Duration::from_secs(20), host.admit(&identity)).await;
    second.context("the second check hangs")??;
    first.await
}

/// A client with a token, whose credential ends while the host sleeps.
#[test]
async fn a_revoked_client_gets_no_event_after_a_sleep() -> Result<()> {
    use ph_api::socket::Events;
    use ph_identity::AppKey;
    use ph_rt::time::{Duration, SystemTime, UNIX_EPOCH, sleep};
    const ACCOUNT: &str = "0x000000000000000000000000000000000000aaaa";
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
    let app = AppKey::generate();
    let token = app.bearer(ACCOUNT, "eip155", 1, now, 120, None)?;
    let claims = ph_identity::verify_bearer(&token, now, &Default::default())?;
    let mut api = None;
    let router = open_api(
        |host| host.credentials.grant(&claims, None).map(drop),
        &mut api,
    )?;
    let api = api.context("no API")?;

    let signed = |mut request: Request<Body>| -> Result<Request<Body>> {
        let token = token.parse()?;
        request.headers_mut().insert(header::AUTHORIZATION, token);
        request.headers_mut().insert("x-tenant", "a".parse()?);
        request.extensions_mut().insert(ByHost);
        Ok(request)
    };
    const WATCH: &str = "subscription{documentChanges{type}}";
    let stream = signed(post("/graphql/stream", WATCH)?)?;
    let mut answer = router.clone().oneshot(stream).await?;
    assert_eq!(answer.status(), StatusCode::OK);
    assert_eq!(answer.headers()[header::CONTENT_TYPE], "text/event-stream");
    let events = answer.extensions_mut().remove::<Events>();
    let events = events.context("no events")?;
    assert!(to_bytes(answer.into_body(), 1).await?.is_empty());
    // Only a subscription is left to the host.
    let query = signed(post("/graphql/stream", "{__typename}")?)?;
    let answer = router.clone().oneshot(query).await?;
    assert!(answer.extensions().get::<Events>().is_none());

    let upgrade = signed(upgrade("/subscriptions", "graphql-ws")?)?;
    let mut answer = router.clone().oneshot(upgrade).await?;
    let connection = answer.extensions_mut().remove::<Connection>();
    let connection = connection.context("no connection")?;
    // This client signed in only with the header of the upgrade.
    let identity = connection.verify(Value::Null).await;
    let identity = identity.map_err(|close| anyhow::anyhow!("{close:?}"))?;
    assert_eq!(identity.claims(), Some(&claims));

    let sleeps = || -> Result<_> {
        let kept = serde_json::to_string(&connection.save(&identity))?;
        let secret = token.trim_start_matches("Bearer ");
        ensure!(!kept.contains(secret), "the token is kept");
        ensure!(kept.contains(r#""x-tenant":"a""#), "{kept}");
        let (saved, request) = events.save();
        let stream = serde_json::to_string(&saved)?;
        ensure!(!stream.contains(secret), "the token is kept");
        let stream = Events::restore(&api, serde_json::from_str(&stream)?, request.into())?;
        let (connection, identity) = Connection::restore(&api, serde_json::from_str(&kept)?)?;
        Ok((connection, identity, stream))
    };
    let (connection, identity, stream) = sleeps()?;
    let mut answers = connection.listen(&identity, WATCH.into()).await;
    let mut parts = stream.listen().await?;
    ask(&router, CREATE).await?;
    let event = answers.next().await.context("no event")?;
    ensure!(event.errors.is_empty(), "{event:?}");
    let part = parts.next().await.context("no part")?;
    ensure!(
        part.starts_with(b"event: next\ndata: {\"data\""),
        "{part:?}"
    );

    let (connection, identity, stream) = sleeps()?;
    api.host.credentials.revoke(&claims)?;
    let mut answers = connection.listen(&identity, WATCH.into()).await;
    let parts = stream.listen().await?;
    ask(&router, CREATE).await?;
    let error = answers.next().await.context("no error")?;
    assert_eq!(error.errors[0].message, "UNAUTHENTICATED");
    assert!(answers.next().await.is_none());
    let close = connection
        .admit(&identity)
        .await
        .expect_err("still admitted");
    assert_eq!((close.code, &*close.reason), (4403, "credential-revoked"));
    let parts: Vec<_> = parts.collect().await;
    assert_eq!(parts.len(), 2, "{parts:?}");
    let text = String::from_utf8(parts.concat())?;
    ensure!(!text.contains("documentChanges"), "{text}");

    // Without an event, the host tells when to look again.
    api.host.credentials.grant(&claims, None)?;
    let mut answers = connection.run(&identity, WATCH.into());
    tokio::select! {
        answer = answers.next() => anyhow::bail!("{answer:?}"),
        () = sleep(Duration::from_millis(50)) => {}
    }
    api.host.credentials.revoke(&claims)?;
    api.host.recheck.tell();
    let error = answers.next().await.context("no error")?;
    assert_eq!(error.errors[0].message, "UNAUTHENTICATED");
    Ok(())
}
