//! The client against a real server, and against answers that no client may
//! accept.
use anyhow::Result;
use futures::{SinkExt, StreamExt};
use ph_api::{ApiBuilder, Host};
use ph_identity::{AppKey, Claims};
use ph_sdk::{Action, Client, Reactor, Registry, system_models};
use ph_sync::{Remote, SyncManager};
use ph_sync_graphql::{DriveLinkError, Followed, Graphql, Refused};
use serde_json::{Value, json};
use std::{
    collections::HashSet,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};
use tokio_tungstenite::tungstenite::{
    Message,
    handshake::server::{ErrorResponse, Request, Response},
    protocol::{CloseFrame, frame::coding::CloseCode},
};

fn models() -> Result<Registry> {
    let mut registry = ph_examples::registry()?;
    registry.register(system_models::drive()?)?;
    Ok(registry)
}

#[tokio::test]
async fn a_drive_link_leads_to_an_exchange_in_both_directions() -> Result<()> {
    let host = Host::open(Reactor::memory(models()?)?);
    let origin = Client::new(host.reactor.clone());
    let hub = origin.create_named(system_models::DRIVE, "Hub").await?;
    let drive = origin.drive(&hub.key());
    let plan = drive.create(ph_examples::SPRINT, "Plan", None).await?.key();
    let api = ApiBuilder::new(host).build()?;
    let server = ph_api::serve(api, "127.0.0.1:0".parse()?).await?;

    let link = format!("http://{}/d/{}", server.address, hub.header.id);
    let (peer, info) = Graphql::new(&link)?.discover_drive().await?;
    assert_eq!((&info.id, info.name.as_str()), (&hub.header.id, "Hub"));
    assert_eq!(peer.endpoint(), info.graphql_endpoint);

    let local = Client::new(Reactor::memory(models()?)?);
    let sync = SyncManager::new(local.reactor().clone());
    let remote = Remote::drive("laptop", &info.id);
    let limit = Duration::from_secs(20);
    assert!(sync.sync(&remote, &peer, limit).await?.applied > 0);
    let goal = Action::new("SET_GOAL", json!({"goal":"Shared"}));
    local.apply(&plan, goal).await?;
    assert_eq!(sync.sync(&remote, &peer, limit).await?.pushed, 1);
    let received = origin.read().require(&plan).await?;
    assert_eq!(received.state[ph_sdk::GLOBAL]["goal"], "Shared");
    server.stop().await
}

#[test]
fn an_address_that_shows_documents_or_credentials_is_refused() -> Result<()> {
    for (url, reason) in [
        ("http://example.org/graphql/r", "use HTTPS"),
        ("ws://127.0.0.1/graphql/r", "http or https"),
        ("https://me:secret@example.org/graphql/r", "bearer provider"),
        ("https://me@example.org/graphql/r", "bearer provider"),
        ("https://example.org/graphql/r?token=a", "bearer provider"),
        ("https://example.org/graphql/r#token", "bearer provider"),
    ] {
        let Err(error) = Graphql::new(url) else {
            panic!("{url} was accepted")
        };
        assert!(error.to_string().contains(reason), "{url}: {error}");
    }
    for url in [
        "https://example.org/graphql/r",
        "http://127.0.0.1:4001/graphql/r",
        "http://[::1]:4001/graphql/r",
        "http://localhost:4001/graphql/r",
    ] {
        assert!(!Graphql::new(url)?.is_insecure(), "{url}");
    }
    // The operator can permit plain HTTP, but no credentials in the address.
    assert!(Graphql::for_peer("http://example.org/graphql/r", true)?.is_insecure());
    assert!(Graphql::for_peer("http://me:secret@example.org/graphql/r", true).is_err());
    Ok(())
}

/// Gives the same answer to each request and counts the requests.
async fn answering(answer: impl Into<Vec<u8>>) -> Result<(String, Arc<AtomicUsize>)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let origin = format!("http://{}", listener.local_addr()?);
    let (answer, count) = (Arc::new(answer.into()), Arc::<AtomicUsize>::default());
    let requests = count.clone();
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            requests.fetch_add(1, Ordering::SeqCst);
            let answer = answer.clone();
            tokio::spawn(async move {
                let (mut reader, mut writer) = stream.split();
                let (mut request, mut buffer) = (Vec::<u8>::new(), [0; 4096]);
                while !request.windows(4).any(|end| end == b"\r\n\r\n") {
                    match reader.read(&mut buffer).await {
                        Ok(length @ 1..) => request.extend(&buffer[..length]),
                        _ => return,
                    }
                }
                // The client can leave before it has the whole answer.
                let _ = tokio::join!(writer.write_all(&answer), async {
                    while reader.read(&mut buffer).await.is_ok_and(|n| n > 0) {}
                });
            });
        }
    });
    Ok((origin, count))
}
fn json_answer(status: &str, body: &str) -> String {
    let length = body.len();
    format!(
        "HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {length}\r\n\r\n{body}"
    )
}
async fn ask(answer: impl Into<Vec<u8>>) -> Result<anyhow::Error> {
    let (origin, _) = answering(answer).await?;
    let peer = Graphql::new(&format!("{origin}/graphql/r"))?;
    let answer = peer.request::<Value>("{value}", json!({}), "value").await;
    Ok(answer.expect_err("the answer was accepted"))
}
async fn discover(answer: impl Into<Vec<u8>>) -> Result<anyhow::Error> {
    let (origin, _) = answering(answer).await?;
    let link = Graphql::new(&format!("{origin}/d/hub"))?;
    let Err(error) = link.discover_drive().await else {
        panic!("the answer was accepted")
    };
    Ok(error)
}

#[tokio::test]
async fn an_answer_above_the_limit_ends_the_request() -> Result<()> {
    // The announced length is enough. The body never arrives.
    let head = "HTTP/1.1 200 OK\r\ncontent-length: 134217729\r\n\r\n";
    assert_eq!(ask(head).await?.to_string(), "oversized GraphQL response");
    let head = "HTTP/1.1 200 OK\r\ncontent-length: 1048577\r\n\r\n";
    assert_eq!(
        discover(head).await?.to_string(),
        "oversized GraphQL response"
    );
    // Without a length the client counts what arrives.
    let mut chunks = b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n".to_vec();
    for _ in 0..17 {
        chunks.extend_from_slice(b"10000\r\n");
        chunks.resize(chunks.len() + 0x10000, b' ');
        chunks.extend_from_slice(b"\r\n");
    }
    assert_eq!(
        discover(chunks).await?.to_string(),
        "oversized GraphQL response"
    );
    Ok(())
}

#[tokio::test]
async fn a_failed_request_tells_its_status_and_code() -> Result<()> {
    let body = r#"{"errors":[{"message":"no access","extensions":{"code":"FORBIDDEN"}}]}"#;
    let error = ask(json_answer("200 OK", body)).await?;
    let refused = error.downcast_ref::<Refused>().unwrap();
    assert_eq!(
        (refused.status, refused.code.as_deref()),
        (200, Some("FORBIDDEN"))
    );
    assert_eq!(refused.to_string(), "FORBIDDEN: no access");
    let error = ask(json_answer("503 Service Unavailable", "later")).await?;
    let refused = error.downcast_ref::<Refused>().unwrap();
    assert_eq!((refused.status, refused.code.as_deref()), (503, None));

    // Only a client for a person reads the reason of an outage.
    let busy = body.replace("FORBIDDEN", "SERVER_BUSY");
    for (body, text) in [
        (
            busy.as_str(),
            "GraphQL HTTP 503 Service Unavailable: SERVER_BUSY: no access",
        ),
        ("<p>later", "GraphQL HTTP 503 Service Unavailable"),
    ] {
        let answer = json_answer("503 Service Unavailable", body);
        let (origin, _) = answering(answer).await?;
        let peer = Graphql::new(&format!("{origin}/graphql/r"))?.with_reasons();
        let answer = peer.request::<Value>("{value}", json!({}), "value").await;
        let error = answer.expect_err("the answer was accepted");
        assert_eq!(error.to_string(), text);
        assert_eq!(error.downcast_ref::<Refused>().unwrap().status, 503);
    }

    // The platform answers in place of the peer. Its number helps nobody.
    let answer = json_answer("404 Not Found", "error code: 1042\n");
    for error in [ask(answer.clone()).await?, discover(answer).await?] {
        assert!(error.to_string().contains("`global_fetch_strictly_public`"));
    }
    Ok(())
}

#[tokio::test]
async fn a_drive_link_never_leads_to_another_origin() -> Result<()> {
    let info = |endpoint: &str| {
        let info = json!({"id":"hub","slug":null,"name":"Hub","icon":null,
            "graphqlEndpoint":endpoint});
        json_answer("200 OK", &info.to_string())
    };
    let error = discover(info("https://example.org/graphql/r")).await?;
    let reason = error.downcast_ref::<DriveLinkError>();
    assert_eq!(reason, Some(&DriveLinkError::OtherOrigin));
    let error = discover(json_answer("200 OK", "<html>")).await?;
    let reason = error.downcast_ref::<DriveLinkError>();
    assert_eq!(reason, Some(&DriveLinkError::Metadata));

    // The token of this origin must not follow a redirect.
    let (other, requests) = answering(json_answer("200 OK", "{}")).await?;
    let redirect = format!(
        "HTTP/1.1 307 Temporary Redirect\r\nlocation: {other}/d/hub\r\ncontent-length: 0\r\n\r\n"
    );
    let (origin, first) = answering(redirect).await?;
    let link = Graphql::new(&format!("{origin}/d/hub"))?;
    let link = link.authenticated(|| Ok("Bearer secret".into()));
    let Err(error) = link.discover_drive().await else {
        panic!("the redirect was followed")
    };
    assert_eq!(error.downcast_ref::<Refused>().unwrap().status, 307);
    assert_eq!(first.load(Ordering::SeqCst), 1);
    assert_eq!(requests.load(Ordering::SeqCst), 0);
    Ok(())
}

fn nested(levels: usize) -> String {
    format!("{}0{}", "[".repeat(levels), "]".repeat(levels))
}
/// An envelope of one document, whose action has this input.
fn envelope(document: &str, input: &str) -> String {
    let time = "2026-01-01T00:00:00.000Z";
    format!(
        r#"{{"type":"OPERATIONS","channelMeta":{{"id":"a"}},"operations":[{{
        "context":{{"documentId":"{document}","documentType":"{type}","branch":"main","scope":"global","ordinal":1}},
        "operation":{{"id":"{document}","index":0,"skip":0,"timestampUtcMs":"{time}","hash":"",
        "action":{{"id":"{document}","type":"SET_GOAL","scope":"global","timestampUtcMs":"{time}","input":{input}}}}}}}]}}"#,
        type = ph_examples::SPRINT,
    )
}
#[tokio::test]
async fn an_operation_with_too_many_levels_does_not_hold_up_its_page() -> Result<()> {
    let poll: ph_sync::Poll =
        serde_json::from_value(json!({"channelId":"a","outboxAck":0,"outboxLatest":0}))?;
    for (levels, read) in [(118, 118), (119, 118), (50_000, 118)] {
        let deep = envelope("deep", &nested(levels));
        let other = envelope("other", r#"{"goal":"[Shared"}"#);
        let page = format!(
            r#"{{"data":{{"pollSyncEnvelopes":{{"ackOrdinal":0,"hasMore":false,"envelopes":[{deep},{other}]}}}}}}"#
        );
        let (origin, _) = answering(json_answer("200 OK", &page)).await?;
        let peer = Graphql::new(&format!("{origin}/graphql/r"))?;
        let page = ph_sync::Transport::poll(&peer, poll.clone()).await?;
        let mut rows = page.envelopes.iter().flat_map(|e| e.operations.iter());
        let mut input = || rows.next().map(|row| &row[0].operation.action.input);
        let (mut deep, mut found) = (input(), 0);
        while let Some(list) = deep.filter(|value| value.is_array()) {
            (deep, found) = (list.get(0), found + 1);
        }
        assert_eq!(found, read);
        assert_eq!(input(), Some(&json!({"goal":"[Shared"})));
    }
    // Any other answer is taken as it is, or not at all.
    let deep = format!(r#"{{"data":{{"value":{}}}}}"#, nested(126));
    let error = ask(json_answer("200 OK", &deep)).await?;
    assert!(error.to_string().contains("recursion"), "{error}");

    // A server refuses the whole request, which is final for the client.
    let host = Host::open(Reactor::memory(models()?)?);
    let server = ph_api::serve(ApiBuilder::new(host).build()?, "127.0.0.1:0".parse()?).await?;
    let peer = Graphql::new(&format!("http://{}/graphql/r", server.address))?;
    let input = (0..120).fold(json!(0), |value, _| json!([value]));
    let mut pushed: Value = serde_json::from_str(&envelope("deep", "0"))?;
    pushed["operations"][0]["operation"]["action"]["input"] = input;
    let variables = json!({"envelopes":[pushed]});
    let pushed = peer.request::<bool>(ph_sync_graphql::PUSH, variables, "pushSyncEnvelopes");
    let error = pushed.await.expect_err("the push was accepted");
    let status = error
        .downcast_ref::<Refused>()
        .map(|refused| refused.status);
    assert_eq!(status, Some(400), "{error}");
    server.stop().await
}

const CHANGES: &str = "subscription{documentChanges{type}}";

#[tokio::test]
async fn a_subscriber_learns_that_its_token_ended() -> Result<()> {
    let host = Host::open(Reactor::memory(models()?)?);
    let key = AppKey::generate();
    let address = "0x00000000000000000000000000000000000000a1";
    let claims = Claims {
        address: address.into(),
        app_key: key.did().into(),
        chain_id: 1,
        network_id: "eip155".into(),
        expires_at: None,
    };
    host.credentials.grant(&claims, None)?;
    let server = ph_api::serve(ApiBuilder::new(host).build()?, "127.0.0.1:0".parse()?).await?;
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
    let token = key.bearer(address, "eip155", 1, now, 3, None)?;
    let peer = Graphql::new(&format!("http://{}/graphql/r", server.address))?
        .authenticated(move || Ok(token.clone()));

    let mut changes = peer
        .subscribe(CHANGES, json!({}), "documentChanges")
        .await?;
    let end = tokio::time::timeout(Duration::from_secs(20), changes.next()).await?;
    let error = end.expect("an end without a reason").unwrap_err();
    let refused = error.downcast_ref::<Refused>().expect("no code");
    assert_eq!(refused.code.as_deref(), Some("credential-revoked"));
    // The same token opens nothing now.
    let again = peer.subscribe(CHANGES, json!({}), "documentChanges").await;
    let error = again.err().expect("the token still counts");
    let refused = error.downcast_ref::<Refused>().expect("no code");
    assert_eq!(
        (refused.status, refused.code.as_deref()),
        (401, Some("UNAUTHENTICATED"))
    );
    // So there is no other attempt.
    let mut followed = peer.follow(CHANGES, json!({}), "documentChanges");
    let error = followed.next().await.expect("no error").unwrap_err();
    assert!(error.downcast_ref::<Refused>().is_some(), "{error}");
    assert!(followed.next().await.is_none());
    server.stop().await
}

/// The server ends each connection after a second, while somebody makes
/// documents all the time.
#[tokio::test]
async fn a_follower_misses_nothing_when_its_connections_end() -> Result<()> {
    const NAMES: &str = "subscription{documentChanges{type documents{name}}}";
    let mut host = Host::open(Reactor::memory(models()?)?);
    host.limits = Arc::new(ph_api::Limits {
        connection_seconds: Some(1),
        ..Default::default()
    });
    let origin = Client::new(host.reactor.clone());
    let server = ph_api::serve(ApiBuilder::new(host).build()?, "127.0.0.1:0".parse()?).await?;
    let peer = Graphql::new(&format!("http://{}/graphql/r", server.address))?;
    let made = Arc::new(AtomicUsize::new(0));
    let stop = Arc::new(AtomicBool::new(false));
    let writer = tokio::spawn({
        let (made, stop) = (made.clone(), stop.clone());
        async move {
            while !stop.load(Ordering::SeqCst) {
                let name = made.load(Ordering::SeqCst).to_string();
                origin.create_named(ph_examples::SPRINT, &name).await?;
                made.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            anyhow::Ok(())
        }
    });

    let mut followed = peer.follow(NAMES, json!({}), "documentChanges");
    let mut known = HashSet::new();
    let mut connections = 0;
    let follow = async {
        // The last connection has no other one after it that could read what it
        // missed.
        while connections < 4 || known.len() < made.load(Ordering::SeqCst) {
            match followed.next().await.expect("the stream ended")? {
                Followed::Listens => {
                    connections += 1;
                    stop.store(connections >= 4, Ordering::SeqCst);
                    // The read of the current state.
                    known.extend(0..made.load(Ordering::SeqCst));
                }
                Followed::Change(change) => {
                    // The events are in order.
                    let name = change["documents"][0]["name"].as_str();
                    let name: usize = name.expect("no name").parse()?;
                    assert!((0..name).all(|n| known.contains(&n)), "{name}");
                    known.insert(name);
                }
            }
        }
        anyhow::Ok(())
    };
    tokio::time::timeout(Duration::from_secs(60), follow).await??;
    writer.await??;

    let mut changes = peer.subscribe(NAMES, json!({}), "documentChanges").await?;
    let end = changes.next().await.expect("an end without a reason");
    let error = end.unwrap_err();
    let refused = error.downcast_ref::<Refused>().expect("no code");
    assert_eq!(refused.code.as_deref(), Some("connection-limit"));
    server.stop().await
}

/// A server that ends each connection after a second.
#[tokio::test]
async fn a_follower_waits_after_a_short_connection() -> Result<()> {
    let mut host = Host::open(Reactor::memory(models()?)?);
    host.limits = Arc::new(ph_api::Limits {
        connection_seconds: Some(1),
        ..Default::default()
    });
    let server = ph_api::serve(ApiBuilder::new(host).build()?, "127.0.0.1:0".parse()?).await?;
    let peer = Graphql::new(&format!("http://{}/graphql/r", server.address))?;
    let mut followed = peer.follow(CHANGES, json!({}), "documentChanges");
    let began = tokio::time::Instant::now();
    for _ in 0..2 {
        let next = followed.next().await.expect("the stream ended")?;
        assert!(matches!(next, Followed::Listens));
    }
    // The connection was open for a second, and the pause is at least another.
    assert!(began.elapsed() >= Duration::from_secs(2));
    server.stop().await
}

/// What a subscriber gets from a server that sends this after the request.
#[allow(clippy::result_large_err)]
async fn subscribe(answer: Message) -> Result<anyhow::Error> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}/graphql/r", listener.local_addr()?);
    let server = tokio::spawn(async move {
        let protocol = |_: &Request, mut response: Response| {
            let name = "graphql-transport-ws".parse().unwrap();
            let headers = response.headers_mut();
            headers.insert("sec-websocket-protocol", name);
            Ok::<_, ErrorResponse>(response)
        };
        let (stream, _) = listener.accept().await?;
        let mut socket = tokio_tungstenite::accept_hdr_async(stream, protocol).await?;
        socket.next().await;
        let ready = json!({"type":"connection_ack"}).to_string();
        socket.send(Message::text(ready)).await?;
        socket.next().await;
        socket.send(answer).await?;
        while socket.next().await.is_some_and(|message| message.is_ok()) {}
        anyhow::Ok(())
    });
    let peer = Graphql::new(&url)?;
    let mut changes = peer
        .subscribe(CHANGES, json!({}), "documentChanges")
        .await?;
    let end = tokio::time::timeout(Duration::from_secs(20), changes.next()).await?;
    let error = end.expect("an end without a reason").unwrap_err();
    drop(changes);
    server.await??;
    Ok(error)
}

#[tokio::test]
async fn a_failed_subscription_tells_the_code_of_the_server() -> Result<()> {
    let errors = json!([{"message":"too slow","extensions":{"code":"SUBSCRIPTION_LAGGED"}}]);
    for answer in [
        json!({"id":"1","type":"next","payload":{"data":null,"errors":errors}}),
        json!({"id":"1","type":"error","payload":errors}),
    ] {
        let error = subscribe(Message::text(answer.to_string())).await?;
        let refused = error.downcast_ref::<Refused>().expect("no code");
        assert_eq!(refused.code.as_deref(), Some("SUBSCRIPTION_LAGGED"));
        assert_eq!(refused.to_string(), "SUBSCRIPTION_LAGGED: too slow");
    }
    let close = |reason: &'static str| {
        Message::Close(Some(CloseFrame {
            code: CloseCode::Library(4403),
            reason: reason.into(),
        }))
    };
    let error = subscribe(close("bearer-rejected")).await?;
    let refused = error.downcast_ref::<Refused>().expect("no code");
    assert_eq!(refused.code.as_deref(), Some("bearer-rejected"));
    let error = subscribe(close("")).await?;
    assert_eq!(error.downcast_ref::<Refused>().expect("no code").code, None);
    // A lost connection is no answer of the server.
    let error = subscribe(Message::Close(None)).await?;
    assert!(error.downcast_ref::<Refused>().is_none());
    Ok(())
}

#[tokio::test]
async fn a_link_with_a_second_address_keeps_this_client_at_its_own() -> Result<()> {
    let mut host = Host::open(Reactor::memory(models()?)?);
    let origin = Client::new(host.reactor.clone());
    let hub = origin.create_named(system_models::DRIVE, "Hub").await?;
    host.sync_url = Some("https://sync.example.org/team".into());
    let api = ApiBuilder::new(host).build()?;
    let server = ph_api::serve(api, "127.0.0.1:0".parse()?).await?;
    let link = format!("http://{}/d/{}", server.address, hub.header.id);
    // The token of this client is only for the origin of the link.
    let (peer, info) = Graphql::new(&link)?.discover_drive().await?;
    let own = format!("http://{}/graphql/r", server.address);
    assert_eq!((peer.endpoint(), &info.graphql_endpoint), (&*own, &own));
    server.stop().await
}
