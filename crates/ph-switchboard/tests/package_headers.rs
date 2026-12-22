//! Package code reads the headers of a request on every transport, but never
//! the credentials of the caller.
use anyhow::{Context, Result, ensure};
use futures::{SinkExt, StreamExt};
use ph_runtime::{AppKey, Claims, now};
use ph_switchboard::Config;
use serde_json::{Value, json};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{
        Message,
        client::IntoClientRequest,
        http::{HeaderName, HeaderValue},
    },
};
#[path = "support/probe.rs"]
mod probe;
use probe::Probe;

const ADDRESS: &str = "0x000000000000000000000000000000000000bbbb";
/// What every request sends next to the token of its caller.
const SENT: [(&str, &str); 5] = [
    ("X-Tenant", "acme"),
    ("cookie", "session=caller-secret"),
    ("proxy-authorization", "Basic caller-secret"),
    ("x-forwarded-access-token", "caller-secret"),
    ("x-amzn-oidc-data", "caller-secret"),
];
const QUERY: &str = r#"{teamprobe(action:"headers",input:"")}"#;
const SUBSCRIPTION: &str = "subscription{teamprobe}";

/// A token that the server accepts.
fn token(probe: &Probe) -> Result<String> {
    let mut config = Config::default();
    config.node.data_dir = probe.path("data");
    let key = AppKey::generate();
    let claims = Claims {
        address: ADDRESS.into(),
        app_key: key.did().into(),
        network_id: "eip155".into(),
        chain_id: 1,
        expires_at: None,
    };
    config.node.credentials()?.grant(&claims, None)?;
    Ok(key.bearer(ADDRESS, "eip155", 1, now(), 180, None)?)
}

/// The headers that the package returned as text in this answer.
fn check(transport: &str, token: &str, answer: &Value) -> Result<()> {
    let text = answer["data"]["teamprobe"]
        .as_str()
        .with_context(|| format!("{transport}: {answer}"))?;
    let headers: Value = serde_json::from_str(text)?;
    ensure!(headers["x-tenant"] == "acme", "{transport}: {headers}");
    let leaked = text.contains("caller-secret") || text.contains(token);
    ensure!(!leaked, "{transport}: {headers}");
    ensure!(!headers["host"].is_null(), "{transport}: {headers}");
    Ok(())
}

async fn events(url: &str, token: &str, query: &str) -> Result<Vec<Value>> {
    let mut request = reqwest::Client::new()
        .post(format!("{url}/graphql/stream"))
        .header("accept", "text/event-stream")
        .header("authorization", token)
        .json(&json!({ "query": query }));
    for (name, value) in SENT {
        request = request.header(name, value);
    }
    let text = request.send().await?.text().await?;
    let data = text.lines().filter_map(|line| line.strip_prefix("data:"));
    let answers = data.filter_map(|line| serde_json::from_str::<Value>(line).ok());
    Ok(answers.filter(Value::is_object).collect())
}

async fn websocket(url: &str, token: &str, query: &str) -> Result<Vec<Value>> {
    let url = url.replacen("http", "ws", 1) + "/graphql/subscriptions";
    let mut request = url.into_client_request()?;
    let protocol = ("sec-websocket-protocol", "graphql-transport-ws");
    for (name, value) in SENT.into_iter().chain([protocol]) {
        let name: HeaderName = name.parse()?;
        request
            .headers_mut()
            .insert(name, HeaderValue::from_static(value));
    }
    request
        .headers_mut()
        .insert("authorization", token.parse()?);
    let (mut socket, _) = connect_async(request).await?;
    // A client can send parameters too. They are not headers.
    let init = json!({"type":"connection_init","payload":{"x-tenant":"other"}});
    let start = json!({"id":"1","type":"subscribe","payload":{"query":query}});
    for frame in [init, start] {
        socket.send(Message::text(frame.to_string())).await?;
    }
    let mut answers = vec![];
    while let Some(frame) = socket.next().await {
        let Message::Text(text) = frame? else {
            continue;
        };
        let mut frame: Value = serde_json::from_str(&text)?;
        match frame["type"].as_str() {
            Some("next") => answers.push(frame["payload"].take()),
            Some("connection_ack") => {}
            Some("complete") => return Ok(answers),
            _ => anyhow::bail!("{frame}"),
        }
    }
    anyhow::bail!("the socket closed")
}

#[tokio::test]
async fn package_code_reads_headers_but_no_credentials() -> Result<()> {
    let mut probe = Probe::new()?;
    probe.package(
        "@team/probe",
        &[("subgraph", "Probe"), ("plugin", "plugin")],
    )?;
    let token = token(&probe)?;
    let token = token.as_str();
    let server = probe.start()?;
    let url = server.url();
    let sent = [&SENT[..], &[("authorization", token)]].concat();
    check("http", token, &server.post(QUERY, &sent).await?)?;
    for (query, count) in [(QUERY, 1), (SUBSCRIPTION, 2)] {
        let sse = events(url, token, query).await?;
        let ws = websocket(url, token, query).await?;
        ensure!(sse.len() == count && ws.len() == count, "{sse:?} {ws:?}");
        for answer in &sse {
            check("sse", token, answer)?;
        }
        for answer in &ws {
            check("websocket", token, answer)?;
        }
    }
    // Only a route with a login of its own gets what the caller proves it with.
    for (route, own) in [("headers", false), ("own-login", true)] {
        let mut request = reqwest::Client::new().get(format!("{url}/api/@team/probe/{route}"));
        for (name, value) in &sent {
            request = request.header(*name, *value);
        }
        let headers: Value = request.send().await?.json().await?;
        ensure!(headers["x-tenant"] == "acme", "{route}: {headers}");
        for (name, value) in [("authorization", token), SENT[1]] {
            let expected = if own { json!(value) } else { Value::Null };
            ensure!(headers[name] == expected, "{route}: {headers}");
        }
        for (name, _) in &SENT[2..] {
            ensure!(headers[name].is_null(), "{route}: {headers}");
        }
    }
    server.stop()
}
