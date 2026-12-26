//! Both GraphQL protocols over a real WebSocket of the native server.
use anyhow::{Context, Result, ensure};
use futures::{SinkExt, StreamExt};
use ph_api::{Api, Host, json, sdk::Reactor, serve};
use std::{
    net::SocketAddr,
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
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
            // The older protocol ends without a close message.
            Err(_) => break,
        }
    }
    Ok(heard)
}

#[tokio::test]
async fn both_protocols_speak_over_a_real_socket() -> Result<()> {
    let host = Host::open(Reactor::memory(ph_examples::registry()?)?);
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
    let early = "1011 The handshake is not completed.";

    let cases: [(&[&str], &[&str], &[&str]); 4] = [
        (&[TRANSPORT], &[INIT, INIT], &[TRANSPORT, ack, &too_many]),
        (&[LEGACY], &[INIT, INIT], &[LEGACY, ack, &error]),
        (&[TRANSPORT], &[start], &[TRANSPORT, early]),
        (&[LEGACY], &[start], &[LEGACY, early]),
    ];
    for (offered, say, expected) in cases {
        assert_eq!(talk(address, offered, say).await?, expected);
    }
    let heard = talk(address, &[TRANSPORT], &["{"]).await?;
    assert_eq!(heard[1].split(' ').next(), Some("1002"), "{heard:?}");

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
    let host = Host::open(Reactor::memory(ph_examples::registry()?)?);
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
