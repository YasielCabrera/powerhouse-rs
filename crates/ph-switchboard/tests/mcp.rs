//! `/mcp` of a real server: who gets in, what they see and how they are
//! refused.
use anyhow::Result;
use axum::{Json, Router, response::Redirect, routing::get};
use ph_identity::AuthorizationPolicy;
use ph_runtime::{AppKey, Claims, now};
use ph_switchboard::{
    Config, Switchboard, api, mcp,
    sdk::{DocumentKey, system_models::DRIVE},
};
use reqwest::{Client, Method, RequestBuilder};
use serde_json::{Value, json};
use std::{path::Path, time::Duration};

const ADMIN: &str = "0x00000000000000000000000000000000000000aa";
const GUEST: &str = "0x00000000000000000000000000000000000000bb";
const SPRINT: &str = "lab/sprint";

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
    call_as(server, None, name, arguments).await
}
async fn call_as(
    server: &Switchboard,
    bearer: Option<&str>,
    name: &str,
    arguments: Value,
) -> Result<Value> {
    let body = json!({"jsonrpc":"2.0","id":7,"method":"tools/call",
        "params":{"name":name,"arguments":arguments}});
    let mut request = post(server, &body);
    if let Some(bearer) = bearer {
        request = request.header("authorization", bearer);
    }
    let answer: Value = request.send().await?.json().await?;
    Ok(answer["result"].clone())
}
/// The code of a failed call. It is in every place where a client looks.
fn code(result: &Value) -> &str {
    let error = &result["_meta"]["error"];
    assert_eq!(result["isError"], true, "{result}");
    assert_eq!(&result["structuredContent"]["error"], error);
    let code = error["code"].as_str().unwrap_or_default();
    let message = error["message"].as_str().unwrap_or_default();
    let text = format!("Error: {code}: {message}");
    assert_eq!(result["content"][0]["text"], text.as_str());
    code
}
fn message(result: &Value) -> &str {
    let message = &result["_meta"]["error"]["message"];
    message.as_str().unwrap_or_default()
}
fn sign_in(server: &Switchboard, address: &str) -> Result<String> {
    let key = AppKey::generate();
    let account = Claims {
        address: address.into(),
        chain_id: 1,
        network_id: "eip155".into(),
        app_key: key.did().into(),
        expires_at: None,
    };
    server.app.api.host.credentials.grant(&account, None)?;
    Ok(key.bearer(address, "eip155", 1, now(), 3600, None)?)
}
/// A server that hides documents, with tokens of an administrator and of
/// another account.
async fn restricted() -> Result<(Switchboard, String, String)> {
    let mut config = memory();
    config.node.examples = true;
    config.authorization.policy = AuthorizationPolicy::DocumentPermissions;
    config.authorization.admins = vec![ADMIN.into()];
    let server = Switchboard::start(config).await?;
    let (admin, guest) = (sign_in(&server, ADMIN)?, sign_in(&server, GUEST)?);
    Ok((server, admin, guest))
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
    let unknown = AppKey::generate().bearer(ADMIN, "eip155", 1, now(), 3600, None)?;
    let named = |request: RequestBuilder| request.header("host", "tools.example.org");
    for (request, status, code, hint) in [
        (
            named(post(&server, &list())),
            401,
            "UNAUTHENTICATED",
            "ph-rs access-token",
        ),
        (
            named(post(&server, &list())).header("authorization", unknown),
            401,
            "UNAUTHENTICATED",
            "ph-rs access-token",
        ),
        (
            named(post(&server, &list())).header("authorization", "Basic abc"),
            401,
            "UNAUTHENTICATED",
            "ph-rs access-token",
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

#[tokio::test]
async fn an_administrator_manages_drives_and_nobody_else() -> Result<()> {
    let (server, admin, guest) = restricted().await?;
    let admin = Some(admin.as_str());
    let input = json!({"name":"Team","icon":"https://example.org/i.png",
        "driveInput":{"global":{"name":"Team"},"preferredEditor":"board",
            "local":{"sharingType":"public","availableOffline":true}}});
    let made = call_as(&server, admin, "addDrive", input.clone()).await?;
    let id = made["structuredContent"]["driveId"].as_str().unwrap_or("");
    let drive = server
        .app
        .runtime
        .client
        .read()
        .get(&DocumentKey::main(id))
        .await?;
    let drive = drive.unwrap_or_else(|| panic!("no drive: {made}"));
    assert_eq!(drive.header.name, "Team");
    assert_eq!(drive.header.document_type, DRIVE);
    assert_eq!(drive.state["global"]["icon"], "https://example.org/i.png");
    assert_eq!(
        drive.state["local"],
        json!({"sharingType":"public","availableOffline":true})
    );
    let read = call_as(&server, admin, "getDrive", json!({"driveId":id})).await?;
    assert_eq!(read["structuredContent"]["drive"]["name"], "Team");

    for bearer in [Some(guest.as_str()), None] {
        for (name, arguments) in [
            ("addDrive", input.clone()),
            ("deleteDrive", json!({"documentId":id})),
            (
                "addRemoteDrive",
                json!({"url":"https://example.org/d/team"}),
            ),
        ] {
            let refused = call_as(&server, bearer, name, arguments).await?;
            assert_eq!(code(&refused), "FORBIDDEN", "{name}");
            assert!(message(&refused).contains("administrator"), "{refused}");
        }
    }
    for arguments in [
        json!({}),
        json!({"name":"A","driveInput":{"name":"B"}}),
        json!({"name":"A","driveInput":{"local":{"sharingType":"nobody"}}}),
        json!({"name":"A","slug":"a"}),
    ] {
        let refused = call_as(&server, admin, "addDrive", arguments).await?;
        assert_eq!(code(&refused), "INVALID_ACTION", "{refused}");
    }

    let client = &server.app.runtime.client;
    let sprint = client.create_named(SPRINT, "Plan").await?.header.id;
    let refused = call_as(&server, admin, "deleteDrive", json!({"id":sprint})).await?;
    assert_eq!(code(&refused), "INVALID_ACTION");
    assert!(message(&refused).contains("use deleteDocument"));
    let deleted = call_as(&server, admin, "deleteDrive", json!({"id":id})).await?;
    assert_eq!(deleted["structuredContent"], json!({"driveId":id}));
    let gone = call_as(&server, admin, "getDrive", json!({"id":id})).await?;
    assert_eq!(code(&gone), "NOT_FOUND");
    server.stop().await
}

#[tokio::test]
async fn failures_have_the_codes_of_typescript() -> Result<()> {
    let (server, admin, guest) = restricted().await?;
    let admin = Some(admin.as_str());
    let client = &server.app.runtime.client;
    let sprint = client.create_named(SPRINT, "Plan").await?.header.id;
    let add = |actions: Value| json!({"documentId":sprint,"actions":actions});
    let goal = json!({"type":"SET_GOAL","input":{"goal":"Ship"}});
    for (name, arguments, expected) in [
        ("getDocument", json!({"documentId":"unknown"}), "NOT_FOUND"),
        ("deleteDocument", json!({"id":"unknown"}), "NOT_FOUND"),
        ("createDocument", json!({"documentType":"a/b"}), "NOT_FOUND"),
        ("getDocumentModelSchema", json!({"type":"a/b"}), "NOT_FOUND"),
        (
            "getDocumentModelSchema",
            json!({"type":SPRINT,"operation":"NONE"}),
            "NOT_FOUND",
        ),
        ("unknown", json!({}), "NOT_FOUND"),
        ("getDocument", json!({}), "INVALID_ACTION"),
        (
            "getDocument",
            json!({"id":sprint,"documentId":"other"}),
            "INVALID_ACTION",
        ),
        (
            "getDocument",
            json!({"id":sprint,"filter":"$["}),
            "INVALID_ACTION",
        ),
        (
            "createDocument",
            json!({"documentType":SPRINT,"driveId":sprint}),
            "INVALID_ACTION",
        ),
        (
            "addActions",
            add(json!([{"type":"NONE"}])),
            "INVALID_ACTION",
        ),
        (
            "addActions",
            add(json!([{"type":"UNDO"}])),
            "INVALID_ACTION",
        ),
        (
            "addActions",
            add(json!([{"type":"UNDO","input":{"count":0}}])),
            "INVALID_ACTION",
        ),
    ] {
        let failed = call_as(&server, admin, name, arguments.clone()).await?;
        assert_eq!(code(&failed), expected, "{name} {arguments}: {failed}");
    }

    // One invalid action refuses the batch, and each one says why.
    let mixed = json!([goal, {"type":"SET_GOAL","input":{"goal":9}}, {"type":"DELETE_DOCUMENT"}]);
    let failed = call_as(&server, admin, "addActions", add(mixed)).await?;
    assert_eq!(code(&failed), "FORBIDDEN");
    let failures = &failed["_meta"]["error"]["failures"];
    let found: Vec<_> = failures.as_array().into_iter().flatten().collect();
    assert_eq!(found.len(), 2, "{failed}");
    assert_eq!(
        (&found[0]["index"], &found[0]["type"], &found[0]["code"]),
        (&json!(1), &json!("SET_GOAL"), &json!("INVALID_ACTION"))
    );
    assert_eq!(
        (&found[1]["index"], &found[1]["code"]),
        (&json!(2), &json!("FORBIDDEN"))
    );
    let state = call_as(&server, admin, "getDocument", json!({"id":sprint})).await?;
    let state = &state["structuredContent"]["document"]["state"];
    assert_eq!(state["global"]["goal"], "");

    // The reducer refuses one action, and the other one still applies.
    let actions = json!([{"type":"COMPLETE_TASK","input":{"id":"unknown"}}, goal]);
    let partly = call_as(&server, admin, "addActions", add(actions)).await?;
    let partly = &partly["structuredContent"];
    assert_eq!(partly["success"], false, "{partly}");
    assert_eq!(partly["results"][0]["error"]["kind"], "reducer-error");
    assert_eq!(partly["results"][0]["error"]["code"], "MISSING_TASK");
    assert!(partly["results"][1]["error"].is_null(), "{partly}");

    // Another account cannot tell a hidden document from a missing one.
    let guest = Some(guest.as_str());
    for id in [sprint.as_str(), "unknown"] {
        for (name, arguments) in [
            ("getDocument", json!({"id":id})),
            ("getDocuments", json!({"parentId":id})),
            ("deleteDocument", json!({"id":id})),
            ("addActions", json!({"id":id,"actions":[goal]})),
        ] {
            let refused = call_as(&server, guest, name, arguments).await?;
            assert_eq!(code(&refused), "FORBIDDEN", "{name}");
            assert_eq!(
                message(&refused),
                format!("Forbidden: you may not read {id}")
            );
        }
    }
    // A reader gets a result for each action that the permissions refuse.
    let host = &server.app.api.host;
    let bearer = host.authenticate_request(admin).await?;
    let level = ph_identity::PermissionLevel::Read;
    host.request(bearer).grant(&sprint, GUEST, level).await?;
    let denied = call_as(&server, guest, "addActions", add(json!([goal]))).await?;
    let denied = &denied["structuredContent"];
    assert_eq!(denied["success"], false, "{denied}");
    assert_eq!(
        denied["results"][0]["error"],
        json!({"kind":"denied","message":"Forbidden: you may not execute SET_GOAL"})
    );
    let refused = call_as(&server, guest, "deleteDocument", json!({"id":sprint})).await?;
    assert_eq!(code(&refused), "FORBIDDEN");
    let refused = call_as(
        &server,
        None,
        "createDocument",
        json!({"documentType":SPRINT}),
    )
    .await?;
    assert_eq!(code(&refused), "FORBIDDEN");
    assert!(message(&refused).starts_with("Authentication required"));
    server.stop().await
}

#[tokio::test]
async fn a_tool_that_is_off_says_how_to_turn_it_on() -> Result<()> {
    let mut config = memory();
    config.mcp = Some(mcp::Options {
        allow_writes: Some(false),
        ..Default::default()
    });
    let server = Switchboard::start(config).await?;
    let refused = call(&server, "addDrive", json!({"name":"A"})).await?;
    assert_eq!(code(&refused), "FORBIDDEN");
    assert!(
        message(&refused).contains("PH_MCP_ALLOW_WRITES"),
        "{refused}"
    );
    server.stop().await?;

    let mut config = memory();
    config.mcp = Some(mcp::Options {
        allow_delete: Some(false),
        ..Default::default()
    });
    let server = Switchboard::start(config).await?;
    let refused = call(&server, "deleteDrive", json!({"id":"a"})).await?;
    assert_eq!(code(&refused), "FORBIDDEN");
    assert!(message(&refused).contains("mcp.allowDelete"), "{refused}");
    server.stop().await
}

#[tokio::test]
async fn the_server_describes_the_tools_that_it_has() -> Result<()> {
    let server = Switchboard::start(memory()).await?;
    let read = json!({"jsonrpc":"2.0","id":1,"method":"resources/read",
        "params":{"uri":"reactor://instructions"}});
    let answer: Value = post(&server, &read).send().await?.json().await?;
    let text = answer["result"]["contents"][0]["text"].as_str();
    let text = text.unwrap_or_default();
    let named = names(&server).await?;
    assert_eq!(named.len(), 12, "{named:?}");
    for name in &named {
        let covered = text.contains(&format!("`{name}`")) || name == "deleteDocument";
        assert!(covered, "{name} is not in the instructions");
    }
    assert!(!text.contains("getCodegenStatus"));
    let hello = json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{
        "protocolVersion":"2025-06-18","capabilities":{},
        "clientInfo":{"name":"test","version":"1"}}});
    let hello: Value = post(&server, &hello).send().await?.json().await?;
    assert_eq!(hello["result"]["instructions"], text);
    assert_eq!(hello["result"]["serverInfo"]["name"], "reactor-mcp-server");
    server.stop().await
}

fn stored(folder: &Path) -> Config {
    let mut config = Config::default();
    config.node.data_dir = folder.into();
    config.node.examples = true;
    config.server.port = 0;
    config
}
async fn arrives(server: &Switchboard, id: &str) -> Result<()> {
    let key = DocumentKey::main(id);
    for _ in 0..600 {
        if server.app.runtime.client.read().get(&key).await?.is_some() {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    anyhow::bail!("{id} did not arrive: {}", server.app.status()["workers"])
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_connected_drive_is_followed_also_after_a_restart() -> Result<()> {
    let office = Switchboard::start(memory_with_examples()).await?;
    let client = &office.app.runtime.client;
    let hub = client.create_named(DRIVE, "Hub").await?.key();
    let file = async |name: &str| -> Result<String> {
        let node = client.drive(&hub).create(SPRINT, name, None).await?;
        Ok(node.key().document_id)
    };
    let first = file("First").await?;
    let folder = tempfile::tempdir()?;
    let branch = Switchboard::start(stored(folder.path())).await?;
    let link = json!({"url":format!("{}/d/{}", office.url(), hub.document_id)});
    for _ in 0..2 {
        let connected = call(&branch, "addRemoteDrive", link.clone()).await?;
        let id = &connected["structuredContent"]["driveId"];
        assert_eq!(id, hub.document_id.as_str(), "{connected}");
    }
    arrives(&branch, &first).await?;
    assert_eq!(
        branch
            .app
            .runtime
            .reactor()
            .store()
            .scan("server.remote-drives", "", None, 9)
            .await?
            .len(),
        1
    );
    branch.stop().await?;

    let second = file("Second").await?;
    let branch = Switchboard::start(stored(folder.path())).await?;
    arrives(&branch, &second).await?;
    // It does not send a drive of its own to whoever answers the link.
    let own = call(&office, "addRemoteDrive", link).await?;
    assert_eq!(code(&own), "CONFLICT", "{own}");
    assert!(message(&own).contains("peers"), "{own}");
    branch.stop().await?;
    office.stop().await
}
fn memory_with_examples() -> Config {
    let mut config = memory();
    config.node.examples = true;
    config
}

#[tokio::test]
async fn a_remote_drive_follows_the_address_rules_of_peers() -> Result<()> {
    let elsewhere = || async {
        Json(json!({"id":"a","name":"A","graphqlEndpoint":"https://example.org/graphql/r"}))
    };
    let router = Router::new()
        .route(
            "/d/moved",
            get(|| async { Redirect::temporary("/d/elsewhere") }),
        )
        .route("/d/elsewhere", get(elsewhere))
        .route("/d/page", get(|| async { "a page" }));
    let site = api::serve_router(router, ([127, 0, 0, 1], 0).into()).await?;
    let local = format!("http://{}", site.address);
    let server = Switchboard::start(memory()).await?;
    for (url, expected) in [
        ("nowhere".into(), "INVALID_ACTION"),
        (format!("{local}/graphql"), "INVALID_ACTION"),
        ("http://192.0.2.1/d/team".into(), "FORBIDDEN"),
        ("ftp://example.org/d/team".into(), "FORBIDDEN"),
        ("https://user:secret@example.org/d/team".into(), "FORBIDDEN"),
        (format!("{local}/d/moved"), "FORBIDDEN"),
        (format!("{local}/d/elsewhere"), "FORBIDDEN"),
        (format!("{local}/d/unknown"), "NOT_FOUND"),
        (format!("{local}/d/page"), "NOT_FOUND"),
    ] {
        let refused = call(&server, "addRemoteDrive", json!({"url":url})).await?;
        assert_eq!(code(&refused), expected, "{url}: {refused}");
        assert!(!refused.to_string().contains("secret"), "{refused}");
    }
    server.stop().await?;

    // Everybody is an administrator of an OPEN server. One that other
    // computers reach must not fetch addresses for them.
    let mut config = memory();
    config.server.host = [0, 0, 0, 0].into();
    config.server.allow_public_open = true;
    config.mcp = Some(mcp::Options {
        allow_writes: Some(true),
        ..Default::default()
    });
    let server = Switchboard::start(config).await?;
    let body = json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{
        "name":"addRemoteDrive","arguments":{"url":format!("{local}/d/unknown")}}});
    let answer: Value = Client::new()
        .post(format!("http://127.0.0.1:{}/mcp", server.address().port()))
        .header("accept", "application/json, text/event-stream")
        .json(&body)
        .send()
        .await?
        .json()
        .await?;
    assert_eq!(code(&answer["result"]), "FORBIDDEN", "{answer}");
    server.stop().await?;
    site.stop().await
}

#[tokio::test]
async fn only_a_server_with_workflows_offers_their_tools() -> Result<()> {
    let start = |documents: bool, allow_writes: Option<bool>| async move {
        let mut config = memory();
        config.authorization.policy = AuthorizationPolicy::DocumentPermissions;
        config.authorization.admins = vec![ADMIN.into()];
        config.workflow_documents = documents;
        config.mcp = Some(mcp::Options {
            allow_writes,
            ..Default::default()
        });
        Switchboard::start(config).await
    };
    let has = |names: &[String], tool: &str| names.iter().any(|name| name == tool);
    let server = start(false, None).await?;
    let offered = names(&server).await?;
    assert!(!has(&offered, "getConnectors") && !has(&offered, "fireWorkflow"));
    let unknown = call(&server, "fireWorkflow", json!({"workflowId":"any"})).await?;
    assert_eq!(code(&unknown), "NOT_FOUND");
    server.stop().await?;

    let server = start(true, Some(false)).await?;
    let offered = names(&server).await?;
    assert!(has(&offered, "getConnectors") && has(&offered, "listWorkflowRuns"));
    // A check writes its result to the connection, so it is a write too.
    for tool in ["fireWorkflow", "checkConnection"] {
        assert!(!has(&offered, tool), "{offered:?}");
        let off = call(&server, tool, json!({})).await?;
        assert_eq!(code(&off), "FORBIDDEN");
        assert!(message(&off).contains("mcp.allowWrites"), "{off}");
    }
    server.stop().await?;

    let server = start(true, None).await?;
    let [admin, guest] = [ADMIN, GUEST].map(|address| sign_in(&server, address));
    let (admin, guest) = (admin?, guest?);
    let offered = names(&server).await?;
    assert!(has(&offered, "fireWorkflow") && has(&offered, "checkConnection"));
    let blocks = call_as(&server, Some(&guest), "listWorkflowCoreBlocks", json!({})).await?;
    let found = blocks["structuredContent"]["blocks"].as_array();
    assert!(found.is_some_and(|blocks| !blocks.is_empty()), "{blocks}");
    let nobody = call(&server, "listWorkflowCoreBlocks", json!({})).await?;
    assert_eq!(code(&nobody), "FORBIDDEN");
    for limit in [json!(0), json!(101), json!("5"), json!(1.5)] {
        let wrong = call_as(
            &server,
            Some(&admin),
            "listWorkflowRuns",
            json!({"limit":limit}),
        );
        assert_eq!(code(&wrong.await?), "INVALID_ACTION");
    }
    let runs = call_as(
        &server,
        Some(&admin),
        "listWorkflowRuns",
        json!({"limit":5}),
    )
    .await?;
    assert_eq!(runs["structuredContent"]["runs"], json!([]), "{runs}");

    let named = json!({"documentType":"powerhouse/workflow","name":"Greeting"});
    let made = call_as(&server, Some(&admin), "createDocument", named).await?;
    let id = made["structuredContent"]["documentId"].clone();
    let core = "@powerhousedao/piece-core";
    let actions = json!([
        {"type":"SET_TRIGGER","input":{"id":"start","pieceName":core,"pieceVersion":"1.0.0",
            "triggerName":"manual","config":{}}},
        {"type":"ADD_STEP","input":{"id":"say","key":"say","name":"say","pieceName":core,
            "pieceVersion":"1.0.0","actionName":"assert","config":{"value":"hello"}}},
        {"type":"ADD_EDGE","input":{"id":"go","from":"start","to":"say","port":"next"}},
        {"type":"PUBLISH_WORKFLOW","input":{"publishedAt":"2026-01-01T00:00:00.000Z"}},
        {"type":"SET_WORKFLOW_STATUS","input":{"status":"ENABLED"}},
    ]);
    let edit = json!({"documentId":id,"actions":actions});
    let edited = call_as(&server, Some(&admin), "addActions", edit).await?;
    assert_eq!(edited["structuredContent"]["success"], true, "{edited}");
    let fire = json!({"workflowId":id});
    let run = call_as(&server, Some(&admin), "fireWorkflow", fire.clone()).await?;
    assert_eq!(run["structuredContent"]["status"], "SUCCEEDED", "{run}");
    let refused = call_as(&server, Some(&guest), "fireWorkflow", fire).await?;
    assert_eq!(refused["isError"], true, "{refused}");
    server.stop().await
}
