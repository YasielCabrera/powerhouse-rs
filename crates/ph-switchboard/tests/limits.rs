use anyhow::{Context, Result, ensure};
use ph_packages::{Artifact, ExtensionEntry, PackageManifest};
use ph_switchboard::{Config, Switchboard};
use reqwest::{Client, Response, StatusCode};
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

const MIB: usize = 1024 * 1024;

pub fn memory() -> Config {
    let mut config = Config::default();
    config.node.examples = true;
    config.node.memory = true;
    config.server.port = 0;
    config
}
fn scratch() -> Result<tempfile::TempDir> {
    Ok(tempfile::tempdir_in(
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../target"),
    )?)
}
async fn graphql(server: &Switchboard, path: &str, body: Value) -> Result<Response> {
    let url = format!("{}{path}", server.url());
    Ok(Client::new().post(url).json(&body).send().await?)
}
async fn refused(response: Response, status: StatusCode, code: &str) -> Result<()> {
    assert_eq!(response.status(), status);
    let body: Value = response.json().await.context("expected JSON")?;
    assert_eq!(body["errors"][0]["extensions"]["code"], code, "{body}");
    ensure!(body["errors"][0]["message"].is_string());
    Ok(())
}

#[test]
fn limits_have_checked_settings() -> Result<()> {
    let parse = |limits: Value| -> Result<Config> {
        let config: Config = serde_json::from_value(json!({"server":{"limits":limits}}))?;
        config.validate()?;
        Ok(config)
    };
    let limits = parse(json!({"headerSeconds":5}))?.server.limits;
    assert_eq!(limits.max_body_bytes, 52_428_800);
    assert_eq!(limits.header_seconds, 5);
    for invalid in [
        json!({"maxBodyBytes":0}),
        json!({"maxBodyBytes":1024 * MIB}),
        json!({"maxConnections":0}),
        json!({"maxPushOperations":0}),
        json!({"headerSeconds":0}),
        json!({"connectionSeconds":0}),
        json!({"maxSubscriptions":0}),
        json!({"maxRunningQueries":0}),
        json!({"maxQueryCost":0}),
        json!({"maxParsedBytes":1000}),
        json!({"maxParsedBytes":5_000_000_000_u64}),
        json!({"routeBodyBytes":{"r":MIB}}),
        json!({"unknown":1}),
    ] {
        assert!(parse(invalid.clone()).is_err(), "{invalid}");
    }
    Ok(())
}

// Like the real server. On one thread, the work on a large body can keep the
// writer lease from being renewed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn large_mutations_work_and_larger_ones_get_a_json_error() -> Result<()> {
    let mut config = memory();
    let routes = &mut config.server.limits.route_body_bytes;
    routes.insert("/graphql/r".into(), MIB);
    let server = Switchboard::start(config).await?;
    let body = |bytes: usize| {
        json!({
            "query":"mutation($name:String!){Sprint{createDocument(name:$name){id name}}}",
            "variables":{"name":"x".repeat(bytes)}
        })
    };
    let response = graphql(&server, "/graphql", body(45_000_000)).await?;
    assert_eq!(response.status(), 200);
    let answer: Value = response.json().await?;
    let name = &answer["data"]["Sprint"]["createDocument"]["name"];
    ensure!(name.is_string(), "{}", answer["errors"]);
    assert_eq!(name.as_str().map(str::len), Some(45_000_000));

    let code = "PAYLOAD_TOO_LARGE";
    let large = StatusCode::PAYLOAD_TOO_LARGE;
    refused(
        graphql(&server, "/graphql", body(51 * MIB)).await?,
        large,
        code,
    )
    .await?;
    // The same route, however the client writes it.
    for path in ["/graphql/r", "/graphql/%72"] {
        refused(graphql(&server, path, body(2 * MIB)).await?, large, code).await?;
    }
    server.stop().await
}

/// A small text can have values that need much memory.
#[tokio::test]
async fn the_values_of_all_requests_have_a_common_limit() -> Result<()> {
    let mut config = memory();
    config.server.limits.max_parsed_bytes = Some(2 * MIB);
    let server = Switchboard::start(config).await?;
    let ask = |numbers: usize| {
        let query = "{system{version}}";
        json!({"query":query,"variables":{"more":vec![0; numbers]}})
    };
    let response = graphql(&server, "/graphql", ask(100)).await?;
    assert_eq!(response.status(), 200);
    let response = graphql(&server, "/graphql", ask(50_000)).await?;
    assert_eq!(response.status(), 413);
    let body: Value = response.json().await?;
    let error = &body["errors"][0];
    assert_eq!(error["extensions"]["code"], "PAYLOAD_TOO_LARGE");
    // One caller can have half of it.
    let message = error["message"].as_str().context("no message")?;
    ensure!(message.contains("the limit is 1048576"), "{message}");
    // The same values in the text of the query.
    let query = format!("{{system(a:[{}]){{version}}}}", "0 ".repeat(20_000));
    let response = graphql(&server, "/graphql", json!({"query":query})).await?;
    refused(response, StatusCode::PAYLOAD_TOO_LARGE, "PAYLOAD_TOO_LARGE").await?;
    let call = json!({"jsonrpc":"2.0","id":1,"method":"ping","params":{"x":vec![0; 50_000]}});
    let request = Client::new().post(format!("{}/mcp", server.url()));
    let request = request.header("accept", "application/json, text/event-stream");
    assert_eq!(request.json(&call).send().await?.status(), 413);
    server.stop().await
}

#[tokio::test]
async fn a_server_that_needs_a_token_asks_for_it_before_it_reads_a_body() -> Result<()> {
    let mut config = memory();
    config.authorization.require_authenticated_caller = true;
    let server = Switchboard::start(config).await?;
    let send = async |path: &str, body: String| {
        let request = Client::new().post(format!("{}{path}", server.url()));
        let request = request
            .header("content-type", "application/json")
            .body(body);
        anyhow::Ok(request.send().await?)
    };
    // The end of this text is missing, and no parser says so.
    let wrong = format!(r#"{{"query":"{{a}}","variables":[{}"#, "0,".repeat(MIB));
    for path in ["/graphql", "/graphql/r", "/graphql/stream"] {
        let response = send(path, wrong.clone()).await?;
        assert_eq!(response.status(), 401, "{path}");
        assert!(response.text().await?.contains("Authentication required"));
    }
    server.stop().await
}

fn listings(count: usize) -> Value {
    let fields = (0..count)
        .map(|n| format!("a{n}:findDocuments(search:{{type:\"lab/sprint\"}}){{items{{id}}}} "))
        .collect::<String>();
    json!({"query":format!("{{{fields}}}")})
}
async fn fill(server: &Switchboard) -> Result<()> {
    let create = (0..10)
        .map(|n| format!("a{n}:createEmptyDocument(documentType:\"lab/sprint\"){{id}} "))
        .collect::<String>();
    let create = json!({"query":format!("mutation{{{create}}}")});
    for _ in 0..20 {
        let response = graphql(server, "/graphql", create.clone()).await?;
        assert_eq!(response.status(), 200);
    }
    Ok(())
}

#[tokio::test]
async fn a_query_over_the_memory_store_ends_at_the_deadline() -> Result<()> {
    let mut config = memory();
    config.server.request_seconds = 2;
    // A fast computer needs about ten times the deadline for this one.
    config.server.limits.max_query_cost = u64::MAX;
    let endless = listings(5_000);
    let server = Switchboard::start(config).await?;
    fill(&server).await?;
    let started = Instant::now();
    // The query runs on the only thread of this test, and others still answer.
    let health = async {
        tokio::time::sleep(Duration::from_millis(200)).await;
        let url = format!("{}/health", server.url());
        let status = Client::new().get(url).send().await?.status();
        Ok::<_, anyhow::Error>((status, started.elapsed()))
    };
    let slow = graphql(&server, "/graphql", endless.clone());
    let (response, (status, answered)) = tokio::try_join!(slow, health)?;
    refused(response, StatusCode::GATEWAY_TIMEOUT, "REQUEST_TIMEOUT").await?;
    let took = started.elapsed();
    ensure!(took < Duration::from_secs(6), "late timeout: {took:?}");
    assert_eq!(status, 200);
    ensure!(answered < took, "health waited for the query");

    // The headers of an event stream come first, so its query ends inside.
    let request = Client::new()
        .post(format!("{}/graphql/stream", server.url()))
        .header("accept", "text/event-stream")
        .json(&endless);
    let events = tokio::time::timeout(Duration::from_secs(6), async {
        Ok::<_, anyhow::Error>(request.send().await?.text().await?)
    })
    .await??;
    ensure!(events.contains("REQUEST_TIMEOUT"), "{events}");
    server.stop().await
}

#[tokio::test]
async fn queries_of_one_caller_wait_in_line() -> Result<()> {
    let mut config = memory();
    config.server.trust_forwarded_headers = true;
    config.server.client_address_header = Some("Fly-Client-IP".into());
    config.server.limits.max_running_queries = 1;
    let server = Switchboard::start(config).await?;
    fill(&server).await?;
    let ask = async |caller: &str, delay: u64, query: Value| {
        tokio::time::sleep(Duration::from_millis(delay)).await;
        let url = format!("{}/graphql", server.url());
        // The last address is the one of the server itself on such a platform.
        let own = [caller, "198.51.100.1"].join(", ");
        let request = Client::new().post(url).header("x-forwarded-for", own);
        let request = request.header("fly-client-ip", caller);
        let response = request.json(&query).send().await?;
        assert_eq!(response.status(), 200);
        Ok::<_, anyhow::Error>(Instant::now())
    };
    let quick = json!({"query":"{system{version}}"});
    let (slow, same, other) = tokio::try_join!(
        ask("192.0.2.1", 0, listings(60)),
        ask("192.0.2.1", 200, quick.clone()),
        ask("192.0.2.2", 200, quick),
    )?;
    ensure!(other < slow, "another caller waited");
    ensure!(same > other, "the same caller did not wait");
    server.stop().await
}

fn package(dir: &Path, limit: usize) -> Result<Config> {
    let source = format!(
        r#"
export async function Upload({{ http }}) {{
  http.post(
    "size",
    {{ auth: "public", body: "raw", maxBodyBytes: {limit} }},
    async (req) => Response.json({{ bytes: (await req.arrayBuffer()).byteLength }}),
  );
  return {{ name: "uploads", typeDefs: "type Query {{ uploads: Int }}", resolvers: {{}} }};
}}
"#
    );
    std::fs::write(dir.join("upload.ts"), source)?;
    let mut package = PackageManifest::new("@sample/upload");
    package.artifacts.push(Artifact::capture(dir, "upload.ts")?);
    package.extensions.push(ExtensionEntry {
        kind: "subgraph".into(),
        export: "Upload".into(),
        path: "upload.ts".into(),
        options: json!({}),
    });
    let file = dir.join("package.json");
    std::fs::write(&file, serde_json::to_vec(&package)?)?;
    let mut config = Config::default();
    config.node.data_dir = dir.join("state");
    config.node.packages.push(file);
    config.server.port = 0;
    Ok(config)
}

#[tokio::test]
async fn a_package_route_gets_the_body_limit_it_declares() -> Result<()> {
    let dir = scratch()?;
    let server = Switchboard::start(package(dir.path(), 20 * MIB)?).await?;
    let url = format!("{}/api/@sample/upload/size", server.url());
    let send = |bytes: usize| Client::new().post(&url).body(vec![b'x'; bytes]).send();
    let response = send(15 * MIB).await?;
    assert_eq!(response.status(), 200);
    assert_eq!(response.json::<Value>().await?["bytes"], 15 * MIB);
    let response = send(21 * MIB).await?;
    assert_eq!(response.status(), 413);
    let body: Value = response.json().await?;
    assert_eq!(body["error"], "Payload too large");
    assert_eq!(body["code"], "PAYLOAD_TOO_LARGE");
    server.stop().await
}
