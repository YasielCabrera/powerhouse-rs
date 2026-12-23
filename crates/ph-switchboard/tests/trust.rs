//! Which addresses, pages and proxies a running server accepts.
use anyhow::{Result, ensure};
use axum::{Router, routing::get};
use ph_api::json;
use ph_identity::AuthorizationPolicy;
use ph_switchboard::{
    Config, Switchboard, api, mcp,
    sdk::{Propagation, system_models::DRIVE},
};
use reqwest::{Client, Method, RequestBuilder};
use serde_json::Value;

const ADMIN: &str = "0x0000000000000000000000000000000000001234";
const PAGE: &str = "http://localhost:3000";

fn memory() -> Config {
    let mut config = Config::default();
    config.node.memory = true;
    config.server.port = 0;
    config
}
fn upgrade(url: &str) -> RequestBuilder {
    Client::new()
        .get(format!("{url}/graphql/subscriptions"))
        .header("connection", "Upgrade")
        .header("upgrade", "websocket")
        .header("sec-websocket-version", "13")
        .header("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ==")
        .header("sec-websocket-protocol", "graphql-transport-ws")
}
fn tools(url: &str) -> RequestBuilder {
    Client::new()
        .post(format!("{url}/mcp"))
        .header("accept", "application/json, text/event-stream")
        .json(&json!({"jsonrpc":"2.0","id":1,"method":"tools/list"}))
}
/// One request for each kind of route, with its answer on a trusted name.
fn requests(url: &str) -> Vec<(u16, RequestBuilder)> {
    let http = Client::new();
    let create = format!(r#"mutation{{createEmptyDocument(documentType:"{DRIVE}"){{id}}}}"#);
    let events = |request: RequestBuilder| request.header("accept", "text/event-stream");
    let query = "query=%7B__typename%7D";
    vec![
        (
            200,
            http.post(format!("{url}/graphql"))
                .json(&json!({"query":create})),
        ),
        (200, http.get(format!("{url}/graphql?{query}"))),
        (
            200,
            events(http.get(format!("{url}/graphql/stream?{query}"))),
        ),
        (
            200,
            events(http.post(format!("{url}/graphql/r/stream")))
                .json(&json!({"query":"{__typename}"})),
        ),
        (101, upgrade(url)),
        (200, tools(url)),
        (200, http.get(format!("{url}/operations"))),
        (200, http.get(format!("{url}/metrics"))),
        (200, http.get(format!("{url}/explorer"))),
        (404, http.get(format!("{url}/d/unknown"))),
        (404, http.get(format!("{url}/api/@team/unknown"))),
    ]
}
async fn answers(url: &str, host: &str, refused: bool) -> Result<()> {
    answers_with(url, host, refused, None).await
}
/// `tools` is the only name in `mcp.allowedHosts`.
async fn answers_with(url: &str, host: &str, refused: bool, tools: Option<&str>) -> Result<()> {
    for (expected, request) in requests(url) {
        let request = request
            .header("host", host)
            .header("origin", format!("http://{host}"));
        let response = request.send().await?;
        let (route, status) = (response.url().path().to_owned(), response.status());
        if refused {
            assert_eq!(status, 403, "{host} {route}");
            let body: Value = response.json().await?;
            let code = if route.ends_with("/mcp") {
                assert_eq!(body["jsonrpc"], "2.0");
                &body["error"]["data"]["code"]
            } else {
                &body["errors"][0]["extensions"]["code"]
            };
            assert_eq!(code, "HOST_NOT_ALLOWED", "{route}");
        } else {
            let hidden = route.ends_with("/mcp") && tools.is_some_and(|name| name != host);
            let expected = if hidden { 403 } else { expected };
            assert_eq!(status.as_u16(), expected, "{host} {route}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn an_open_server_refuses_names_that_it_does_not_know() -> Result<()> {
    let mut config = memory();
    config.server.prefix = "/hub".into();
    config.server.public_url = Some("https://docs.example.org".into());
    config.server.allowed_hosts = vec!["sb.example.org".into()];
    config.mcp = Some(mcp::Options {
        allowed_hosts: vec!["tools.example.org".into()],
        ..Default::default()
    });
    let server = Switchboard::start(config).await?;
    let url = server.url();
    let port = server.address().port();
    answers(&url, "evil.example", true).await?;
    answers(&url, &format!("127.0.0.1.evil.example:{port}"), true).await?;
    for host in [
        &format!("localhost:{port}"),
        &format!("127.0.0.1:{port}"),
        &format!("[::1]:{port}"),
        "switchboard:4001",
        "docs.example.org",
        "sb.example.org",
        "tools.example.org",
    ] {
        answers_with(&url, host, false, Some("tools.example.org")).await?;
    }
    let drives =
        json!({"query":format!(r#"{{findDocuments(search:{{type:"{DRIVE}"}}){{items{{id}}}}}}"#)});
    let request = Client::new().post(format!("{url}/graphql")).json(&drives);
    let body: Value = request.send().await?.json().await?;
    let created = body["data"]["findDocuments"]["items"].as_array();
    assert_eq!(created.map(Vec::len), Some(7), "{body}");
    // A load balancer calls these under its own name for the server.
    for route in ["health", "ready"] {
        let request = Client::new().get(format!("{url}/{route}"));
        let response = request.header("host", "pod.cluster.local").send().await?;
        assert_eq!(response.status(), 200, "{route}");
    }
    server.stop().await
}

#[tokio::test]
async fn a_network_server_with_sign_in_accepts_every_name() -> Result<()> {
    let network = |policy, hosts: &[&str]| {
        let mut config = memory();
        config.server.host = [0, 0, 0, 0].into();
        config.server.allow_public_open = true;
        config.authorization.policy = policy;
        config.authorization.admins = vec![ADMIN.into()];
        config.server.allowed_hosts = hosts.iter().map(|&s| s.to_owned()).collect();
        config
    };
    let (open, signed) = (
        AuthorizationPolicy::Open,
        AuthorizationPolicy::DocumentPermissions,
    );
    let mut local = network(signed, &[]);
    local.server.host = [127, 0, 0, 1].into();
    for (config, expected) in [
        (network(signed, &[]), 200),
        (network(signed, &["docs.example.org"]), 403),
        (network(open, &[]), 403),
        (network(open, &["*"]), 200),
        (local, 403),
    ] {
        config.validate()?;
        // The settings name the listener. The test itself stays on loopback.
        let routes = Router::new().route("/", get(|| async { "OK" }));
        let router = config.trust()?.protect(routes);
        let server = api::serve_router(router, "127.0.0.1:0".parse()?).await?;
        let request = Client::new().get(format!("http://{}", server.address));
        let response = request.header("host", "sb.example.org").send().await?;
        assert_eq!(response.status().as_u16(), expected);
        server.stop().await?;
    }
    Ok(())
}

/// A page can also point its name at a proxy that serves every name.
#[tokio::test]
async fn listed_names_also_apply_to_a_forwarded_host() -> Result<()> {
    for (trusted, listed, forwarded, expected) in [
        (true, true, "sb.example.org", 200),
        (true, true, "evil.example", 403),
        (true, false, "sb.example.org", 200),
        (false, true, "evil.example", 200),
    ] {
        let mut config = memory();
        config.server.trust_forwarded_headers = trusted;
        if listed {
            config.server.allowed_hosts = vec!["sb.example.org".into()];
        }
        let server = Switchboard::start(config).await?;
        let request = Client::new().get(format!("{}/operations", server.url()));
        let request = request.header("x-forwarded-host", forwarded);
        let status = request.send().await?.status().as_u16();
        assert_eq!(status, expected, "{trusted} {listed} {forwarded}");
        server.stop().await?;
    }
    Ok(())
}

#[tokio::test]
async fn allowed_pages_use_every_transport() -> Result<()> {
    for origins in [vec![], vec![PAGE], vec!["*"]] {
        let mut config = memory();
        config.server.origins = origins.iter().map(|&s| s.to_owned()).collect();
        let server = Switchboard::start(config).await?;
        let url = server.url();
        for page in [PAGE, "https://other.example"] {
            let expected = match origins[..] {
                ["*"] => Some("*"),
                [allowed] if allowed == page => Some(page),
                _ => None,
            };
            let from = |request: RequestBuilder| request.header("origin", page).send();
            let preflight = Client::new()
                .request(Method::OPTIONS, format!("{url}/graphql"))
                .header("access-control-request-method", "POST")
                .header("access-control-request-headers", "content-type,drive-id");
            let query = Client::new()
                .post(format!("{url}/graphql"))
                .json(&json!({"query":"{__typename}"}));
            let preflight = from(preflight).await?;
            let allowed = |response: &reqwest::Response, name: &str| -> Option<String> {
                let value = response.headers().get(name)?;
                Some(value.to_str().unwrap().to_owned())
            };
            let reply = from(query).await?;
            for response in [&preflight, &reply] {
                let origin = allowed(response, "access-control-allow-origin");
                assert_eq!(origin.as_deref(), expected, "{origins:?} {page}");
                assert!(allowed(response, "access-control-allow-credentials").is_none());
            }
            if expected.is_some() {
                let names = allowed(&preflight, "access-control-allow-headers");
                assert_eq!(names.as_deref(), Some("content-type,drive-id"));
            }
            let socket = from(upgrade(&url)).await?.status();
            let socket_expected = if expected.is_some() { 101 } else { 403 };
            assert_eq!(socket.as_u16(), socket_expected, "{origins:?} {page}");
            let tools = from(tools(&url)).await?;
            let tools_expected = if expected.is_some() { 200 } else { 403 };
            assert_eq!(tools.status().as_u16(), tools_expected);
            if expected.is_none() {
                let body: Value = tools.json().await?;
                assert_eq!(body["error"]["data"]["code"], "ORIGIN_NOT_ALLOWED");
                let message = body["error"]["message"].as_str().unwrap();
                assert!(message.contains("PH_SWITCHBOARD_ORIGINS"), "{message}");
            }
        }
        server.stop().await?;
    }
    Ok(())
}

#[tokio::test]
async fn a_hidden_drive_is_not_reported_as_elsewhere() -> Result<()> {
    let mut config = memory();
    config.authorization.policy = AuthorizationPolicy::DocumentPermissions;
    config.authorization.admins = vec![ADMIN.into()];
    config.node.examples = true;
    let server = Switchboard::start(config).await?;
    let client = &server.app.runtime.client;
    let drive = client.create_named(DRIVE, "Private").await?.header.id;
    let sprint = client.create_named(ph_examples::SPRINT, "Private").await?;
    let sprint = sprint.header.id;
    let ask = async |id: Option<&str>, query: String| -> Result<(u16, Value)> {
        let mut request = Client::new()
            .post(format!("{}/graphql", server.url()))
            .json(&json!({"query":query}));
        if let Some(id) = id {
            request = request.header("drive-id", id);
        }
        let response = request.send().await?;
        Ok((response.status().as_u16(), response.json().await?))
    };
    let typename = || "{__typename}".to_owned();
    for id in [None, Some(""), Some(drive.as_str())] {
        let (status, body) = ask(id, typename()).await?;
        assert_eq!(status, 200, "{id:?}");
        assert_eq!(body["data"]["__typename"], "Query", "{id:?}");
    }
    for id in ["unknown", "not.an.id", sprint.as_str()] {
        let (status, body) = ask(Some(id), typename()).await?;
        assert_eq!(status, 421, "{id}");
        assert_eq!(body, json!({"error":"wrong-shard","driveId":id}));
    }
    // The header changes nothing about what the caller learns of the drive.
    let read = format!(r#"{{document(idOrSlug:"{drive}"){{document{{id name}}}}}}"#);
    let hidden = ask(Some(&drive), read.clone()).await?;
    assert_eq!(hidden, ask(None, read.clone()).await?);
    let unknown = ask(None, read.replace(&drive, "unknown")).await?;
    let code = |answer: &(u16, Value)| answer.1["errors"][0]["extensions"]["code"].clone();
    assert_eq!(code(&hidden), code(&unknown));
    assert!(!hidden.1.to_string().contains("Private"));

    let key = ph_switchboard::sdk::DocumentKey::main(&drive);
    client.delete(&key, Propagation::Cascade).await?;
    ensure!(ask(Some(&drive), typename()).await?.0 == 421);
    server.stop().await
}
