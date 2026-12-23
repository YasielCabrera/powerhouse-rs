//! `/mcp` of a real server: who gets in, what they see and how they are
//! refused.
use anyhow::Result;
use ph_identity::AuthorizationPolicy;
use ph_runtime::AppKey;
use ph_switchboard::{Config, Switchboard, mcp, sdk::system_models::DRIVE};
use reqwest::{Client, Method, RequestBuilder};
use serde_json::{Value, json};

const ADMIN: &str = "0x00000000000000000000000000000000000000aa";

fn memory() -> Config {
    let mut config = Config::default();
    config.node.memory = true;
    config.server.port = 0;
    config
}
fn post(server: &Switchboard, body: &Value) -> RequestBuilder {
    Client::new()
        .post(format!("{}/mcp", server.url()))
        .header("accept", "application/json, text/event-stream")
        .json(body)
}
fn list() -> Value {
    json!({"jsonrpc":"2.0","id":7,"method":"tools/list"})
}
async fn names(server: &Switchboard) -> Result<Vec<String>> {
    let answer: Value = post(server, &list()).send().await?.json().await?;
    let tools = answer["result"]["tools"].as_array();
    let names = tools.into_iter().flatten().map(|t| t["name"].as_str());
    Ok(names.flatten().map(str::to_owned).collect())
}
async fn call(server: &Switchboard, name: &str, arguments: Value) -> Result<Value> {
    let body = json!({"jsonrpc":"2.0","id":7,"method":"tools/call",
        "params":{"name":name,"arguments":arguments}});
    let answer: Value = post(server, &body).send().await?.json().await?;
    Ok(answer["result"].clone())
}

#[tokio::test]
async fn a_client_without_a_token_uses_an_open_local_server() -> Result<()> {
    let server = Switchboard::start(memory()).await?;
    let drive = server
        .app
        .runtime
        .client
        .create_named(DRIVE, "Team")
        .await?;
    let hello = json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{
        "protocolVersion":"2025-06-18","capabilities":{},
        "clientInfo":{"name":"test","version":"1"}}});
    let hello = post(&server, &hello).send().await?;
    assert_eq!(hello.status(), 200);
    let drives = call(&server, "getDrives", json!({})).await?;
    let found = &drives["structuredContent"]["drives"];
    assert_eq!(found[0]["id"], drive.header.id, "{drives}");
    let made = call(&server, "createDocument", json!({"documentType":DRIVE})).await?;
    assert_eq!(made["isError"], false, "{made}");
    server.stop().await
}

#[tokio::test]
async fn one_setting_decides_about_the_write_tools() -> Result<()> {
    for (allow_writes, allow_delete, expected) in [
        (Some(false), None, [false, false]),
        (None, None, [true, true]),
        (None, Some(false), [true, false]),
    ] {
        let mut config = memory();
        config.mcp = Some(mcp::Options {
            allow_writes,
            allow_delete,
            ..Default::default()
        });
        let server = Switchboard::start(config).await?;
        let names = names(&server).await?;
        let offered = ["createDocument", "deleteDocument"].map(|n| names.iter().any(|t| t == n));
        assert_eq!(offered, expected, "{names:?}");
        assert!(names.iter().any(|n| n == "getDocument"));
        server.stop().await?;
    }
    let mut config = memory();
    config.mcp = None;
    let server = Switchboard::start(config).await?;
    assert_eq!(post(&server, &list()).send().await?.status(), 404);
    server.stop().await
}

#[tokio::test]
async fn every_refusal_is_a_json_rpc_error() -> Result<()> {
    let mut config = memory();
    config.authorization.policy = AuthorizationPolicy::DocumentPermissions;
    config.authorization.admins = vec![ADMIN.into()];
    config.authorization.require_authenticated_caller = true;
    config.mcp = Some(mcp::Options {
        allowed_hosts: vec!["tools.example.org".into()],
        ..Default::default()
    });
    let server = Switchboard::start(config).await?;
    let unknown = AppKey::generate().bearer(ADMIN, "eip155", 1, ph_runtime::now(), 3600, None)?;
    let named = |request: RequestBuilder| request.header("host", "tools.example.org");
    for (request, status, code, hint) in [
        (
            named(post(&server, &list())),
            401,
            "UNAUTHENTICATED",
            "ph-rs token",
        ),
        (
            named(post(&server, &list())).header("authorization", unknown),
            401,
            "UNAUTHENTICATED",
            "ph-rs token",
        ),
        (
            named(post(&server, &list())).header("authorization", "Basic abc"),
            401,
            "UNAUTHENTICATED",
            "ph-rs token",
        ),
        (
            named(post(&server, &list())).header("origin", "https://evil.example"),
            403,
            "ORIGIN_NOT_ALLOWED",
            "PH_SWITCHBOARD_ORIGINS",
        ),
        (
            post(&server, &list()).header("host", "evil.example"),
            403,
            "HOST_NOT_ALLOWED",
            "PH_SWITCHBOARD_ALLOWED_HOSTS",
        ),
    ] {
        let answer = request.send().await?;
        assert_eq!(answer.status(), status);
        let body: Value = answer.json().await?;
        assert_eq!(body["jsonrpc"], "2.0", "{body}");
        assert_eq!(body["error"]["code"], -32000, "{body}");
        assert_eq!(body["error"]["data"]["code"], code, "{body}");
        assert!(body["id"].is_null() && body["result"].is_null(), "{body}");
        let message = body["error"]["message"].as_str().unwrap_or_default();
        assert!(message.contains(hint), "{body}");
    }
    server.stop().await?;

    // An OPEN server also explains what the transport refuses.
    let mut config = memory();
    config.mcp = Some(mcp::Options {
        allowed_hosts: vec!["tools.example.org".into()],
        ..Default::default()
    });
    let server = Switchboard::start(config).await?;
    let get = Client::new().request(Method::GET, format!("{}/mcp", server.url()));
    let text = Client::new()
        .post(format!("{}/mcp", server.url()))
        .header("accept", "application/json, text/event-stream")
        .header("content-type", "text/plain")
        .body(list().to_string());
    for (request, status, code) in [
        (named(get), 405, "METHOD_NOT_ALLOWED"),
        (post(&server, &list()), 403, "HOST_NOT_ALLOWED"),
        (named(text), 415, "INVALID_REQUEST"),
    ] {
        let answer = request.send().await?;
        assert_eq!(answer.status(), status);
        let body: Value = answer.json().await?;
        assert_eq!(body["error"]["code"], -32000, "{body}");
        assert_eq!(body["error"]["data"]["code"], code, "{body}");
    }
    server.stop().await
}
