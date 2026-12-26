//! Clients that hold a connection without using it.
use crate::common;
use anyhow::{Result, ensure};
use futures::{SinkExt, StreamExt};
use ph_api::{Api, Host, Limits, Server, Value, json, serve_with};
use std::{
    net::SocketAddr,
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::{sleep, timeout},
};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{Message, client::IntoClientRequest},
};

const UNFINISHED: &[u8] = b"GET /health HTTP/1.1\r\nhost: localhost\r\n";
const HEALTH: &[u8] = b"GET /health HTTP/1.1\r\nhost: localhost\r\n\r\n";

async fn open(limits: Limits) -> Result<Server> {
    let mut host = Host::open(common::memory(ph_examples::registry()?)?);
    host.limits = limits.clone().into();
    serve_with(
        ph_api::router(Api::new(host)?),
        "127.0.0.1:0".parse()?,
        &limits,
    )
    .await
}
async fn send(address: SocketAddr, bytes: &[u8]) -> Result<TcpStream> {
    let mut stream = TcpStream::connect(address).await?;
    stream.write_all(bytes).await?;
    Ok(stream)
}
async fn healthy(address: SocketAddr) -> Result<()> {
    let request = reqwest::Client::new().get(format!("http://{address}/health"));
    let response = timeout(Duration::from_secs(2), request.send()).await??;
    assert_eq!(response.status(), 200);
    Ok(())
}
/// Read one answer and keep the connection open.
async fn answered(stream: &mut TcpStream) -> Result<()> {
    let mut bytes = vec![0; 1024];
    let count = timeout(Duration::from_secs(2), stream.read(&mut bytes)).await??;
    ensure!(bytes[..count].starts_with(b"HTTP/1.1 200"), "no answer");
    Ok(())
}
/// One event stream that has started.
async fn events(address: SocketAddr) -> Result<reqwest::Response> {
    let request = reqwest::Client::new()
        .post(format!("http://{address}/graphql/r/stream"))
        .header("accept", "text/event-stream")
        .json(&json!({"query":"subscription{documentChanges{type}}"}));
    Ok(request.send().await?)
}
async fn closed(stream: &mut TcpStream, within: Duration) -> bool {
    let mut rest = vec![];
    // A reset also closes the connection.
    timeout(within, stream.read_to_end(&mut rest)).await.is_ok()
}

#[tokio::test]
async fn unfinished_requests_end_and_streams_stay_open() -> Result<()> {
    let server = open(Limits {
        header_seconds: 1,
        ..Default::default()
    })
    .await?;
    let address = server.address;
    let mut events = events(address).await?.error_for_status()?;
    ensure!(events.chunk().await?.is_some());
    let mut request = format!("ws://{address}/graphql/r/subscriptions").into_client_request()?;
    request
        .headers_mut()
        .insert("sec-websocket-protocol", "graphql-transport-ws".parse()?);
    let (mut socket, _) = connect_async(request).await?;
    let init = json!({"type":"connection_init"}).to_string();
    socket.send(Message::text(init)).await?;
    ensure!(socket.next().await.is_some());

    let started = Instant::now();
    let mut silent = TcpStream::connect(address).await?;
    let mut partial = send(address, UNFINISHED).await?;
    let mut reused = send(address, HEALTH).await?;
    answered(&mut reused).await?;
    let limit = Duration::from_secs(3);
    assert!(closed(&mut silent, limit).await);
    assert!(closed(&mut partial, limit).await);
    assert!(closed(&mut reused, limit).await);
    ensure!(started.elapsed() >= Duration::from_millis(900));

    // Both streams are now older than the time for a header.
    sleep(Duration::from_millis(600)).await;
    let ping = json!({"type":"ping"}).to_string();
    socket.send(Message::text(ping)).await?;
    let pong = timeout(limit, socket.next()).await?;
    ensure!(matches!(pong, Some(Ok(Message::Text(text))) if text.contains("pong")));
    let quiet = timeout(Duration::from_millis(100), events.chunk()).await;
    ensure!(quiet.is_err(), "the event stream ended");
    server.stop().await
}

#[tokio::test]
async fn waiting_connections_make_room_and_busy_ones_stay() -> Result<()> {
    let limits = Limits {
        max_connections: 4,
        ..Default::default()
    };
    let server = open(limits).await?;
    let address = server.address;
    let mut events = events(address).await?.error_for_status()?;
    ensure!(events.chunk().await?.is_some());
    let mut waiting = vec![];
    for number in 0..20 {
        let mut stream = send(address, if number % 2 == 0 { UNFINISHED } else { HEALTH }).await?;
        if number % 2 == 1 {
            answered(&mut stream).await?;
        }
        waiting.push(stream);
    }
    healthy(address).await?;
    assert!(closed(&mut waiting[0], Duration::from_secs(1)).await);
    let quiet = timeout(Duration::from_millis(100), events.chunk()).await;
    ensure!(quiet.is_err(), "the event stream ended");
    // Unfinished requests do not hold up a shutdown.
    timeout(Duration::from_secs(3), server.stop()).await??;
    Ok(())
}

#[tokio::test]
async fn streams_leave_places_for_requests() -> Result<()> {
    let limits = Limits {
        max_connections: 4,
        ..Default::default()
    };
    let server = open(limits).await?;
    let mut streams = vec![];
    for _ in 0..3 {
        streams.push(events(server.address).await?.error_for_status()?);
    }
    let refused = events(server.address).await?;
    assert_eq!(refused.status(), 503);
    let body: Value = refused.json().await?;
    assert_eq!(body["errors"][0]["extensions"]["code"], "TOO_MANY_STREAMS");
    healthy(server.address).await?;
    // A stream that ends frees its place.
    streams.pop();
    let again = async {
        while events(server.address).await?.status() != 200 {
            sleep(Duration::from_millis(20)).await;
        }
        Ok::<_, anyhow::Error>(())
    };
    timeout(Duration::from_secs(3), again).await??;
    server.stop().await
}

#[tokio::test]
async fn a_slow_reader_gets_its_whole_response() -> Result<()> {
    const SIZE: usize = 16 * 1024 * 1024;
    let limits = Limits {
        max_connections: 2,
        ..Default::default()
    };
    let large = axum::routing::get(|| async { vec![b'x'; SIZE] });
    let routes = ph_api::router(Api::new(Host::open(common::memory(
        ph_examples::registry()?,
    )?))?);
    let server = serve_with(
        routes.route("/large", large),
        "127.0.0.1:0".parse()?,
        &limits,
    )
    .await?;
    let address = server.address;
    let request = b"GET /large HTTP/1.1\r\nhost: localhost\r\n\r\n";
    let mut reader = send(address, request).await?;
    let mut bytes = vec![0; 1024];
    let count = reader.read(&mut bytes).await?;
    ensure!(bytes[..count].starts_with(b"HTTP/1.1 200"), "no answer");

    // Neither the need for its place nor a shutdown cuts off the rest.
    let mut waiting = vec![];
    for _ in 0..5 {
        waiting.push(send(address, UNFINISHED).await?);
    }
    healthy(address).await?;
    let rest = async {
        sleep(Duration::from_millis(300)).await;
        let mut rest = vec![];
        reader.read_to_end(&mut rest).await?;
        Ok(count + rest.len())
    };
    let (total, ()) = timeout(Duration::from_secs(20), async {
        tokio::try_join!(rest, server.stop())
    })
    .await??;
    ensure!(total > SIZE, "got only {total} bytes");
    Ok(())
}
