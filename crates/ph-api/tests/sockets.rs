//! Both GraphQL protocols over a real WebSocket of the native server.
use crate::common;
use anyhow::{Context, Result, ensure};
use futures::{SinkExt, StreamExt};
use ph_api::{
    Api, ApiBuilder, Events, FieldRequest, Host, RequestContext, Subgraph, Value, async_trait,
    json, serve,
};
use std::{
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::Semaphore,
    time::timeout,
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async,
    tungstenite::{Message, client::IntoClientRequest},
};

const INIT: &str = r#"{"type":"connection_init"}"#;

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;
/// A new connection, and the protocol that the server announces.
async fn open(address: SocketAddr, offered: &[&str]) -> Result<(Socket, String)> {
    let mut request = format!("ws://{address}/graphql/subscriptions").into_client_request()?;
    for line in offered {
        let headers = request.headers_mut();
        headers.append("sec-websocket-protocol", line.parse()?);
    }
    let (socket, response) = connect_async(request).await?;
    let announced = response.headers().get("sec-websocket-protocol");
    Ok((
        socket,
        announced.context("no protocol")?.to_str()?.to_owned(),
    ))
}
/// The announced protocol, and all that the server sends until it closes the
/// connection.
async fn talk(address: SocketAddr, offered: &[&str], say: &[&str]) -> Result<Vec<String>> {
    let (mut socket, announced) = open(address, offered).await?;
    let mut heard = vec![announced];
    for text in say {
        socket.send(Message::text(*text)).await?;
    }
    while let Some(message) = timeout(Duration::from_secs(20), socket.next()).await? {
        match message {
            Ok(Message::Text(text)) => heard.push(text.to_string()),
            Ok(Message::Close(Some(frame))) => {
                heard.push(format!("{} {}", u16::from(frame.code), frame.reason));
                break;
            }
            Ok(_) => {}
            Err(error) => heard.push(error.to_string()),
        }
    }
    Ok(heard)
}

#[tokio::test]
async fn both_protocols_speak_over_a_real_socket() -> Result<()> {
    let host = Host::open(common::memory(ph_examples::registry()?)?);
    let server = serve(Api::new(host)?, "127.0.0.1:0".parse()?).await?;
    let address = server.address;
    const TRANSPORT: &str = "graphql-transport-ws";
    const LEGACY: &str = "graphql-ws";
    let ack = r#"{"type":"connection_ack"}"#;
    let twice = "Too many initialisation requests.";
    let error = json!({"message": twice});
    let error = format!(r#"{{"type":"connection_error","payload":{error}}}"#);
    let too_many = format!("4429 {twice}");
    let start = r#"{"id":"1","type":"subscribe","payload":{"query":"{__typename}"}}"#;

    let cases: [(&[&str], &[&str], &[&str]); 2] = [
        (&[TRANSPORT], &[INIT, INIT], &[TRANSPORT, ack, &too_many]),
        (&[LEGACY], &[INIT, INIT], &[LEGACY, ack, &error, "1000 "]),
    ];
    for (offered, say, expected) in cases {
        assert_eq!(talk(address, offered, say).await?, expected);
    }

    // The server speaks the protocol that it announces, however a client
    // offers it.
    let offers: [(&[&str], &str, &str); 4] = [
        (&[TRANSPORT], TRANSPORT, "next"),
        (&[LEGACY], LEGACY, "data"),
        (&["graphql-ws, graphql-transport-ws"], TRANSPORT, "next"),
        (
            &["Graphql-Transport-WS, graphql-ws"],
            "Graphql-Transport-WS",
            "next",
        ),
    ];
    for (offered, announced, kind) in offers {
        let (mut socket, name) = open(address, offered).await?;
        assert_eq!(name, announced);
        for text in [INIT, start] {
            socket.send(Message::text(text)).await?;
        }
        let answer = format!(
            r#"{{"type":"{kind}","id":"1","payload":{{"data":{{"__typename":"Query"}}}}}}"#
        );
        for expected in [ack, &answer, r#"{"type":"complete","id":"1"}"#] {
            let heard = timeout(Duration::from_secs(20), socket.next()).await?;
            assert_eq!(heard.context("closed")??.to_text()?, expected);
        }
    }
    // The client of the other cases knows only one header line.
    let mut stream = TcpStream::connect(address).await?;
    let request = "GET /graphql/subscriptions HTTP/1.1\r\nhost: localhost\r\n\
        connection: upgrade\r\nupgrade: websocket\r\nsec-websocket-version: 13\r\n\
        sec-websocket-key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
        sec-websocket-protocol: graphql-ws\r\n\
        sec-websocket-protocol: graphql-transport-ws\r\n\r\n";
    stream.write_all(request.as_bytes()).await?;
    let mut head = String::new();
    while !head.ends_with("\r\n\r\n") {
        head.push(
            timeout(Duration::from_secs(20), stream.read_u8())
                .await??
                .into(),
        );
    }
    ensure!(head.starts_with("HTTP/1.1 101"), "{head}");
    ensure!(
        head.contains("sec-websocket-protocol: graphql-transport-ws\r\n"),
        "{head}"
    );
    drop(stream);
    server.stop().await
}

/// The answer and its end are two small messages. The second one must not wait
/// for the client to confirm the first one.
#[tokio::test]
async fn a_second_small_message_follows_at_once() -> Result<()> {
    let host = Host::open(common::memory(ph_examples::registry()?)?);
    let server = serve(Api::new(host)?, "127.0.0.1:0".parse()?).await?;
    let (mut socket, _) = open(server.address, &["graphql-transport-ws"]).await?;
    socket.send(Message::text(INIT)).await?;
    socket.next().await.context("closed")??;
    let mut waits = vec![];
    for _ in 0..41 {
        let start = r#"{"id":"1","type":"subscribe","payload":{"query":"{__typename}"}}"#;
        socket.send(Message::text(start)).await?;
        socket.next().await.context("closed")??;
        let first = Instant::now();
        let second = socket.next().await.context("closed")??;
        ensure!(second.to_text()?.contains("complete"), "{second}");
        waits.push(first.elapsed());
    }
    waits.sort();
    ensure!(waits[20] < Duration::from_millis(20), "{waits:?}");
    server.stop().await
}

/// A query and a subscription that wait until the test opens the gate.
struct Slow(Arc<Semaphore>);
#[async_trait]
impl Subgraph for Slow {
    fn name(&self) -> &str {
        "slow"
    }
    fn sdl(&self) -> &str {
        "type Query{slow:Int!} type Subscription{slowFeed:Int!}"
    }
    async fn resolve(&self, _: &RequestContext, _: FieldRequest) -> Result<Value> {
        self.0.acquire().await?.forget();
        Ok(json!(1))
    }
    async fn subscribe(&self, _: RequestContext, _: FieldRequest) -> Result<Events> {
        self.0.acquire().await?.forget();
        Ok(Box::pin(futures::stream::pending()))
    }
}
async fn slow(limits: ph_api::Limits) -> Result<(ph_api::Server, Arc<Semaphore>)> {
    let gate = Arc::new(Semaphore::new(0));
    let mut host = Host::open(common::memory(ph_examples::registry()?)?);
    host.limits = Arc::new(limits);
    let api = ApiBuilder::new(host).graph(Slow(gate.clone()))?.build()?;
    Ok((serve(api, "127.0.0.1:0".parse()?).await?, gate))
}
/// The next text message, or the end.
async fn hear(socket: &mut Socket) -> Result<String> {
    loop {
        let message = timeout(Duration::from_secs(20), socket.next()).await?;
        match message.context("closed")?? {
            Message::Text(text) => return Ok(text.to_string()),
            Message::Close(Some(frame)) => {
                return Ok(format!("{} {}", u16::from(frame.code), frame.reason));
            }
            _ => {}
        }
    }
}
async fn say(socket: &mut Socket, messages: &[&str]) -> Result<()> {
    for text in messages {
        socket.send(Message::text(*text)).await?;
    }
    Ok(())
}
const QUERY: &str = r#"{"id":"q","type":"subscribe","payload":{"query":"{slow}"}}"#;
const FEED: &str = r#"{"id":"f","type":"subscribe","payload":{"query":"subscription{slowFeed}"}}"#;
const PING: &str = r#"{"type":"ping"}"#;
const PONG: &str = r#"{"type":"pong"}"#;

/// The client would send an operation without an answer again.
#[tokio::test]
async fn a_connection_ends_after_its_time_and_after_its_queries() -> Result<()> {
    let (server, gate) = slow(ph_api::Limits {
        connection_seconds: Some(1),
        ..Default::default()
    })
    .await?;
    let end = "1013 connection-limit";
    let (mut busy, _) = open(server.address, &["graphql-transport-ws"]).await?;
    say(&mut busy, &[INIT, QUERY]).await?;
    ensure!(hear(&mut busy).await?.contains("connection_ack"));
    // This one is younger, so the time of the other one is over too.
    let (mut idle, _) = open(server.address, &["graphql-transport-ws"]).await?;
    say(&mut idle, &[INIT, FEED]).await?;
    ensure!(hear(&mut idle).await?.contains("connection_ack"));
    assert_eq!(hear(&mut idle).await?, end);
    gate.add_permits(1);
    ensure!(hear(&mut busy).await?.contains(r#""slow":1"#));
    ensure!(hear(&mut busy).await?.contains("complete"));
    assert_eq!(hear(&mut busy).await?, end);
    server.stop().await
}

/// The server reads nothing more then, also no answer to its pings.
#[tokio::test]
async fn a_query_can_run_for_a_while_after_the_end() -> Result<()> {
    let (server, gate) = slow(ph_api::Limits {
        connection_seconds: Some(5),
        ..Default::default()
    })
    .await?;
    let (mut socket, _) = open(server.address, &["graphql-transport-ws"]).await?;
    say(&mut socket, &[INIT, QUERY, PING]).await?;
    ensure!(hear(&mut socket).await?.contains("connection_ack"));
    assert_eq!(hear(&mut socket).await?, PONG);
    tokio::time::pause();
    // The end, and then two pings of the server.
    for seconds in [6, 7, 12] {
        tokio::time::advance(Duration::from_secs(seconds)).await;
        for _ in 0..100 {
            tokio::task::yield_now().await;
        }
    }
    gate.add_permits(1);
    tokio::time::resume();
    ensure!(hear(&mut socket).await?.contains(r#""slow":1"#));
    ensure!(hear(&mut socket).await?.contains("complete"));
    assert_eq!(hear(&mut socket).await?, "1013 connection-limit");
    server.stop().await
}

#[tokio::test]
async fn a_pong_tells_that_the_subscriptions_listen() -> Result<()> {
    let (server, gate) = slow(Default::default()).await?;
    let (mut socket, _) = open(server.address, &["graphql-transport-ws"]).await?;
    say(&mut socket, &[INIT, PING]).await?;
    ensure!(hear(&mut socket).await?.contains("connection_ack"));
    assert_eq!(hear(&mut socket).await?, PONG);
    let plain = r#"{"id":"p","type":"subscribe","payload":{"query":"{__typename}"}}"#;
    say(&mut socket, &[FEED, PING, plain]).await?;
    // The server read the ping before this query.
    ensure!(hear(&mut socket).await?.contains("next"));
    ensure!(hear(&mut socket).await?.contains("complete"));
    gate.add_permits(1);
    assert_eq!(hear(&mut socket).await?, PONG);
    // One that the client stops does not hold it either.
    let stop = r#"{"id":"f","type":"complete"}"#;
    say(&mut socket, &[FEED, PING, stop]).await?;
    ensure!(hear(&mut socket).await?.contains("complete"));
    assert_eq!(hear(&mut socket).await?, PONG);
    // A client can send any number of pings meanwhile.
    say(&mut socket, &[FEED]).await?;
    say(&mut socket, &[PING; 150]).await?;
    say(&mut socket, &[plain]).await?;
    ensure!(hear(&mut socket).await?.contains("next"));
    ensure!(hear(&mut socket).await?.contains("complete"));
    gate.add_permits(1);
    assert_eq!(hear(&mut socket).await?, PONG);
    say(&mut socket, &[plain]).await?;
    let mut pongs = 1;
    while hear(&mut socket).await? == PONG {
        pongs += 1;
    }
    assert_eq!(pongs, 100);
    server.stop().await
}

/// Nobody knows this client yet, so its messages are small.
#[tokio::test]
async fn a_message_before_the_sign_in_is_small() -> Result<()> {
    let (server, _) = slow(Default::default()).await?;
    let with = |bytes: usize| {
        let payload = json!({"note": "x".repeat(bytes)});
        json!({"type":"connection_init","payload":payload}).to_string()
    };
    let transport = &["graphql-transport-ws"];
    let (mut socket, _) = open(server.address, transport).await?;
    say(&mut socket, &[&with(60 * 1024)]).await?;
    ensure!(hear(&mut socket).await?.contains("connection_ack"));
    // After it, a message can have the usual size.
    let query = format!("{{__typename}} #{}", "x".repeat(200 * 1024));
    let query = json!({"id":"1","type":"subscribe","payload":{"query":query}});
    say(&mut socket, &[&query.to_string()]).await?;
    ensure!(hear(&mut socket).await?.contains("next"));

    let end = "1009 a message before the sign-in can have 64 KiB";
    let heard = talk(server.address, transport, &[&with(65 * 1024)]).await?;
    assert_eq!(heard, ["graphql-transport-ws", end]);
    server.stop().await
}

/// The values of a message need more memory than its text.
#[tokio::test]
async fn a_message_with_too_many_values_ends_the_connection() -> Result<()> {
    let (server, _) = slow(ph_api::Limits {
        max_parsed_bytes: Some(1024 * 1024),
        ..Default::default()
    })
    .await?;
    let variables = json!({"list": vec![0; 50_000]});
    let query = json!({"id":"1","type":"subscribe",
        "payload":{"query":"{__typename}","variables":variables}});
    let say = [INIT, &query.to_string()];
    let heard = talk(server.address, &["graphql-transport-ws"], &say).await?;
    ensure!(heard[2].starts_with("1009 The request needs too much memory"));
    server.stop().await
}

/// A subscription keeps its variables, so it also keeps their place. A message
/// that waits for a place does not hold up the other operations.
#[tokio::test]
async fn a_message_waits_for_the_place_of_a_subscription() -> Result<()> {
    let (server, gate) = slow(ph_api::Limits {
        max_parsed_bytes: Some(1024 * 1024),
        ..Default::default()
    })
    .await?;
    let large = |id: &str, query: &str| {
        let payload = json!({"query":query,"variables":{"text":"x".repeat(400 * 1024)}});
        json!({"id":id,"type":"subscribe","payload":payload}).to_string()
    };
    let transport = &["graphql-transport-ws"];
    let (mut first, _) = open(server.address, transport).await?;
    let feed = large("f", "subscription{slowFeed}");
    say(&mut first, &[INIT, &feed, PING]).await?;
    ensure!(hear(&mut first).await?.contains("connection_ack"));
    gate.add_permits(1);
    assert_eq!(hear(&mut first).await?, PONG);

    let (mut second, _) = open(server.address, transport).await?;
    let waits = large("w", "{__typename}");
    say(&mut second, &[INIT, QUERY, &waits]).await?;
    ensure!(hear(&mut second).await?.contains("connection_ack"));
    gate.add_permits(1);
    ensure!(hear(&mut second).await?.contains(r#""slow":1"#));
    ensure!(hear(&mut second).await?.contains("complete"));
    say(&mut first, &[r#"{"id":"f","type":"complete"}"#]).await?;
    ensure!(hear(&mut second).await?.contains(r#""id":"w""#));
    server.stop().await
}
