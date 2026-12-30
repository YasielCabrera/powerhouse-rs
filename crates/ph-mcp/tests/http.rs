//! `/mcp` takes one message in one request, for clients of each version of the
//! protocol. It keeps nothing for the next one.
use anyhow::Result;
use async_trait::async_trait;
use axum::{
    body::{Body, to_bytes},
    http::{Method, Request},
    response::Response,
};
use futures::FutureExt;
use ph_api::{Host, Peers};
use ph_mcp::{Options, router};
use ph_sdk::{Client, Reactor, system_models};
use serde_json::{Value, json};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
    time::Duration,
};
use tower::ServiceExt;

const NEWEST: &str = "2026-07-28";

fn server() -> Result<axum::Router> {
    let host = Host::open(Reactor::memory(ph_examples::registry()?)?);
    Ok(router(host, Options::default(), None, None))
}
/// The status and the answer. `null` is an answer without a body.
pub(crate) async fn send(
    router: &axum::Router,
    headers: &[(&str, &str)],
    body: impl ToString,
) -> Result<(u16, Value)> {
    let mut request = Request::builder().method(Method::POST).uri("/mcp");
    let usual = [
        ("host", "localhost"),
        ("accept", "application/json, text/event-stream"),
        ("content-type", "application/json"),
    ];
    let given = |name: &str| headers.iter().any(|(own, _)| *own == name);
    for (name, value) in usual.iter().filter(|(name, _)| !given(name)).chain(headers) {
        request = request.header(*name, *value);
    }
    let answer = router
        .clone()
        .oneshot(request.body(Body::from(body.to_string()))?)
        .await?;
    let status = answer.status().as_u16();
    let body = to_bytes(answer.into_body(), 1 << 20).await?;
    let body = match body.is_empty() {
        true => Value::Null,
        false => serde_json::from_slice(&body)?,
    };
    Ok((status, body))
}
pub(crate) fn call(method: &str, params: Value) -> Value {
    json!({"jsonrpc":"2.0","id":7,"method":method,"params":params})
}
/// A request of the newest version, which has no `initialize`.
fn newest(method: &str, mut params: Value) -> Value {
    params["_meta"] = json!({
        "io.modelcontextprotocol/protocolVersion":NEWEST,
        "io.modelcontextprotocol/clientInfo":{"name":"test","version":"1"},
        "io.modelcontextprotocol/clientCapabilities":{},
    });
    call(method, params)
}

#[tokio::test]
async fn a_client_gets_the_version_that_both_know() -> Result<()> {
    let router = server()?;
    for (asked, got) in [
        ("2024-11-05", "2024-11-05"),
        ("2025-06-18", "2025-06-18"),
        ("2025-11-25", "2025-11-25"),
        // The newest one has no `initialize`.
        (NEWEST, "2025-11-25"),
        ("2001-01-01", "2025-11-25"),
    ] {
        let hello = json!({"protocolVersion":asked,"capabilities":{},
            "clientInfo":{"name":"test","version":"1"}});
        let (status, answer) = send(&router, &[], call("initialize", hello)).await?;
        assert_eq!(status, 200, "{answer}");
        assert_eq!(answer["id"], 7);
        let result = &answer["result"];
        assert_eq!(result["protocolVersion"], got);
        assert_eq!(result["serverInfo"]["name"], "reactor-mcp-server");
        assert_eq!(result["capabilities"], json!({"tools":{},"resources":{}}));
        assert!(result["resultType"].is_null(), "{answer}");
    }
    let told = json!({"jsonrpc":"2.0","method":"notifications/initialized"});
    assert_eq!(send(&router, &[], told).await?, (202, Value::Null));
    for version in [None, Some("2025-06-18")] {
        let named: Vec<_> = version
            .map(|v| ("mcp-protocol-version", v))
            .into_iter()
            .collect();
        let (_, pong) = send(&router, &named, call("ping", json!({}))).await?;
        assert_eq!(pong, json!({"jsonrpc":"2.0","id":7,"result":{}}));
        let (_, list) = send(&router, &named, call("tools/list", json!({}))).await?;
        assert_eq!(list["result"]["tools"].as_array().map(Vec::len), Some(6));
        for newer in ["resultType", "ttlMs", "cacheScope"] {
            assert!(list["result"][newer].is_null(), "{newer}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_client_of_the_newest_version_names_it_in_each_request() -> Result<()> {
    let router = server()?;
    let ask = async |method: &str, name: Option<&str>, params: Value| {
        let mut headers = vec![("mcp-protocol-version", NEWEST), ("mcp-method", method)];
        headers.extend(name.map(|name| ("mcp-name", name)));
        send(&router, &headers, newest(method, params)).await
    };
    let (status, found) = ask("server/discover", None, json!({})).await?;
    let found = &found["result"];
    assert_eq!(status, 200, "{found}");
    assert!(
        found["supportedVersions"]
            .as_array()
            .is_some_and(|all| all.contains(&json!(NEWEST)))
    );
    assert_eq!(found["resultType"], "complete");
    let server = &found["_meta"]["io.modelcontextprotocol/serverInfo"];
    assert_eq!(server["name"], "reactor-mcp-server", "{found}");

    for (method, name, params) in [
        ("tools/list", None, json!({})),
        ("resources/list", None, json!({})),
        ("resources/templates/list", None, json!({})),
        (
            "resources/read",
            Some("reactor://instructions"),
            json!({"uri":"reactor://instructions"}),
        ),
    ] {
        let (status, answer) = ask(method, name, params).await?;
        let result = &answer["result"];
        assert_eq!(status, 200, "{answer}");
        assert_eq!(result["resultType"], "complete", "{method}");
        assert_eq!(
            (&result["ttlMs"], &result["cacheScope"]),
            (&json!(0), &json!("private"))
        );
    }
    let (_, drives) = ask(
        "tools/call",
        Some("=?base64?Z2V0RHJpdmVz?="),
        json!({"name":"getDrives","arguments":{}}),
    )
    .await?;
    assert_eq!(drives["result"]["structuredContent"], json!({"drives":[]}));
    assert_eq!(drives["result"]["resultType"], "complete");
    // This version has no ping.
    let (status, none) = ask("ping", None, json!({})).await?;
    assert_eq!((status, &none["error"]["code"]), (404, &json!(-32601)));
    Ok(())
}

#[tokio::test]
async fn a_wrong_message_says_what_is_wrong() -> Result<()> {
    let router = server()?;
    let list = || call("tools/list", json!({}));
    let version = |v| ("mcp-protocol-version", v);
    let hello = call(
        "initialize",
        json!({"protocolVersion":"2025-06-18","capabilities":{},
            "clientInfo":{"name":"test","version":"1"}}),
    );
    let mut bare = newest("tools/list", json!({}));
    let meta = bare["params"]["_meta"].as_object_mut();
    meta.map(|m| m.remove("io.modelcontextprotocol/clientCapabilities"));
    let mut future = newest("tools/list", json!({}));
    future["params"]["_meta"]["io.modelcontextprotocol/protocolVersion"] = json!("2099-01-01");
    let standard = |method, name| vec![version(NEWEST), ("mcp-method", method), ("mcp-name", name)];
    let drives = || newest("tools/call", json!({"name":"getDrives"}));
    for (what, headers, body, status, code) in [
        ("no JSON", vec![], "{".into(), 400, -32700),
        ("no message", vec![], "null".into(), 400, -32600),
        ("a batch", vec![], json!([list()]).to_string(), 400, -32600),
        (
            "another JSON-RPC",
            vec![],
            json!({"jsonrpc":"1.0","id":7,"method":"ping"}).to_string(),
            400,
            -32600,
        ),
        (
            "an answer",
            vec![],
            json!({"jsonrpc":"2.0","id":7,"result":{}}).to_string(),
            400,
            -32600,
        ),
        (
            "only JSON accepted",
            vec![("accept", "application/json")],
            list().to_string(),
            406,
            -32000,
        ),
        (
            "events with the weight 0",
            vec![("accept", "application/json, text/event-stream;q=0")],
            list().to_string(),
            406,
            -32000,
        ),
        (
            "text",
            vec![("content-type", "text/plain")],
            list().to_string(),
            415,
            -32000,
        ),
        (
            "an unknown version",
            vec![version("2001-01-01")],
            list().to_string(),
            400,
            -32000,
        ),
        (
            "two versions",
            vec![version("2025-06-18"), version("2025-06-18")],
            list().to_string(),
            400,
            -32020,
        ),
        (
            "another version than initialize",
            vec![version("2025-11-25")],
            hello.to_string(),
            400,
            -32600,
        ),
        (
            "the newest version without its fields",
            vec![version(NEWEST), ("mcp-method", "tools/list")],
            list().to_string(),
            400,
            -32602,
        ),
        (
            "a missing field",
            vec![version(NEWEST), ("mcp-method", "tools/list")],
            bare.to_string(),
            400,
            -32602,
        ),
        (
            "an unknown version in the fields",
            vec![version("2099-01-01"), ("mcp-method", "tools/list")],
            future.to_string(),
            400,
            -32022,
        ),
        (
            "no header with the version",
            vec![],
            newest("tools/list", json!({})).to_string(),
            400,
            -32020,
        ),
        (
            "another version in the header",
            vec![version("2025-06-18")],
            newest("tools/list", json!({})).to_string(),
            400,
            -32020,
        ),
        (
            "no header with the method",
            vec![version(NEWEST)],
            drives().to_string(),
            400,
            -32020,
        ),
        (
            "another method in the header",
            standard("tools/list", "getDrives"),
            drives().to_string(),
            400,
            -32020,
        ),
        (
            "another tool in the header",
            standard("tools/call", "getDrive"),
            drives().to_string(),
            400,
            -32020,
        ),
        (
            "an unknown method",
            vec![],
            call("tools/none", json!({})).to_string(),
            200,
            -32601,
        ),
        (
            "an unknown resource",
            vec![],
            call("resources/read", json!({"uri":"reactor://none"})).to_string(),
            200,
            -32002,
        ),
    ] {
        let (found, answer) = send(&router, &headers, body).await?;
        assert_eq!(answer["error"]["code"], code, "{what}: {answer}");
        assert_eq!(found, status, "{what}: {answer}");
        assert_eq!(answer["jsonrpc"], "2.0", "{what}");
        assert!(answer["result"].is_null(), "{what}");
    }
    Ok(())
}

#[tokio::test]
async fn a_call_ends_also_when_the_client_is_gone() -> Result<()> {
    let mut registry = ph_examples::registry()?;
    system_models::register(&mut registry)?;
    let reactor = Reactor::memory(registry)?;
    let client = Client::new(reactor.clone());
    let drive = client.create_named(system_models::DRIVE, "Team").await?;
    let options = Options {
        allow_writes: Some(true),
        ..Options::default()
    };
    let server = router(Host::open(reactor), options, None, None);
    let arguments = json!({
        "documentType":ph_examples::SPRINT,"name":"Plan","driveId":drive.header.id,
    });
    let create = call(
        "tools/call",
        json!({"name":"createDocument","arguments":arguments}),
    );
    // The client leaves while the document is on its way into the drive.
    assert!(send(&server, &[], create).now_or_never().is_none());
    let list = json!({"name":"getDocuments","arguments":{"documentId":drive.header.id}});
    let filed = async {
        loop {
            let (_, answer) = send(&server, &[], call("tools/call", list.clone())).await?;
            let found = answer["result"]["structuredContent"]["documents"].as_array();
            if found.is_some_and(|found| found.len() == 1) {
                return Ok(());
            }
            tokio::task::yield_now().await;
        }
    };
    tokio::time::timeout(Duration::from_secs(60), filed).await?
}

/// The search in a value has a number of steps, also for a filter that starts
/// again at each value.
#[tokio::test]
async fn a_filter_stops_after_its_steps() -> Result<()> {
    let mut registry = ph_examples::registry()?;
    system_models::register(&mut registry)?;
    let router = router(
        Host::open(Reactor::memory(registry)?),
        Options::default(),
        None,
        None,
    );
    let ask = async |filter: &str| {
        let arguments = json!({"type":system_models::DRIVE,"filter":filter});
        let params = json!({"name":"getDocumentModelSchema","arguments":arguments});
        let (status, answer) = send(&router, &[], call("tools/call", params)).await?;
        assert_eq!(status, 200, "{answer}");
        anyhow::Ok(answer["result"].clone())
    };
    let nested = format!("$..[?${}[?${}]]", "[*,*]".repeat(7), "[*]".repeat(6));
    for filter in [&nested, "$..[?$..[?$..*]]"] {
        let result = ask(filter).await?;
        assert_eq!(result["isError"], true, "{result}");
        let text = result["content"][0]["text"].as_str().unwrap_or_default();
        assert!(text.contains("filter too complex"), "{text}");
    }
    for filter in [
        "$.modules[*].operations[?(@.name=='ADD_FILE')]",
        "$.modules[*].operations[?length(@.name) > 5].name",
        "$..operations[*].name",
    ] {
        let result = ask(filter).await?;
        assert_ne!(result["isError"], true, "{filter}: {result}");
    }
    Ok(())
}

/// GraphQL and MCP count the running requests of a caller together.
#[tokio::test]
async fn a_call_waits_for_the_other_requests_of_its_caller() -> Result<()> {
    let mut host = Host::open(Reactor::memory(ph_examples::registry()?)?);
    host.limits = std::sync::Arc::new(ph_api::Limits {
        max_running_queries: 1,
        ..Default::default()
    });
    let router = router(host.clone(), Options::default(), None, None);
    let (parts, _) = Request::new(()).into_parts();
    let running = host.turn(&parts, &Default::default()).await;
    let mut ping = Box::pin(send(&router, &[], call("ping", json!({}))));
    for _ in 0..100 {
        assert!(futures::poll!(&mut ping).is_pending());
        tokio::task::yield_now().await;
    }
    drop(running);
    assert_eq!(ping.await?.0, 200);
    Ok(())
}

/// Another object that has nothing, and counts who asks.
#[derive(Default)]
struct Other(AtomicUsize);
#[async_trait]
impl Peers for Other {
    async fn ask(&self, _: usize, _: String) -> Result<String> {
        self.0.fetch_add(1, SeqCst);
        Ok(json!({"documents":[],"jobs":[],"channels":[]}).to_string())
    }
    async fn send(&self, _: usize, _: axum::extract::Request) -> Result<Response> {
        anyhow::bail!("it has nothing")
    }
}
#[tokio::test]
async fn a_caller_waits_for_its_turn_before_a_search_in_all_objects() -> Result<()> {
    let mut host = Host::open(Reactor::memory(ph_examples::registry()?)?);
    let other = Arc::new(Other::default());
    host.join_objects(0, 2, other.clone()).await?;
    let router = router(host.clone(), Options::default(), None, None);
    let (parts, ()) = Request::new(()).into_parts();
    let mut turns = vec![];
    for _ in 0..host.limits.max_running_queries {
        turns.push(host.turn(&parts, &Default::default()).await);
    }
    let read = json!({"name":"getDocument","arguments":{"id":"absent"}});
    let mut answer = std::pin::pin!(send(&router, &[], call("tools/call", read)));
    for _ in 0..1000 {
        assert!(futures::poll!(&mut answer).is_pending());
        tokio::task::yield_now().await;
    }
    assert_eq!(other.0.load(SeqCst), 0);
    turns.pop();
    answer.await?;
    assert_eq!(other.0.load(SeqCst), 1);
    Ok(())
}
