//! Source-only fixture. Import the published piece entry in isolation. Its
//! package's document models are outside this test and are never loaded.
use anyhow::{Context, Result, ensure};
use ph_identity::AuthorizationPolicy;
use ph_switchboard::{
    Config, Switchboard,
    workflow::{CORE, pieces::Grant},
};
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    process::Command,
};

const PIECE: &str = "@powerhousedao/piece-reactor";
const VERSION: &str = "6.3.0-dev.30";

async fn request(s: &Switchboard, query: &str, variables: Value) -> Result<Value> {
    let reply: Value = reqwest::Client::new()
        .post(format!("{}/graphql", s.url()))
        .header("authorization", s.app.runtime.bearer(60, None)?)
        .json(&json!({"query":query,"variables":variables}))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    ensure!(reply["errors"].is_null(), "{}", reply["errors"]);
    Ok(reply["data"]["workflowRuntime"].clone())
}
fn step(id: &str, action: &str, config: Value) -> Value {
    piece_step(PIECE, id, action, config)
}
fn piece_step(piece: &str, id: &str, action: &str, config: Value) -> Value {
    json!({"id":id,"key":id,"pieceName":piece,"pieceVersion":VERSION,"actionName":action,"config":config})
}
fn workflow(id: &str, steps: Vec<Value>) -> Result<ph_switchboard::workflow::Workflow> {
    let mut prev = "manual";
    let mut edges = vec![];
    for s in &steps {
        let next = s["id"].as_str().unwrap();
        edges.push(json!({"id":format!("to-{next}"),"from":prev,"to":next,"port":"next"}));
        prev = next;
    }
    Ok(serde_json::from_value(
        json!({"id":id,"definition":{"steps":steps,"edges":edges,
        "trigger":{"id":"manual","pieceName":CORE,"pieceVersion":"1","triggerName":"manual"}}}),
    )?)
}
fn root() -> Result<PathBuf> {
    Ok(PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()?)
}
/// Install a package the way an operator does, and add it to the server.
fn import(dir: &Path, cfg: &mut Config, source: &Path, args: &[&str]) -> Result<()> {
    let output = format!("bundle-{}", cfg.node.packages.len());
    let child = Command::new(root()?.join("target/debug/ph-rs"))
        .current_dir(dir)
        .args(["package", "import"])
        .arg(source)
        .arg(&output)
        .args(args)
        .output()?;
    ensure!(
        child.status.success(),
        "import failed: {}",
        String::from_utf8_lossy(&child.stderr)
    );
    cfg.node
        .packages
        .push(dir.join(output).join("powerhouse.json"));
    Ok(())
}
fn server() -> Result<(tempfile::TempDir, Config)> {
    let tmp = tempfile::tempdir_in(root()?.join("target"))?;
    let mut cfg = Config::default();
    cfg.node.examples = true;
    cfg.node.data_dir = tmp.path().join("node");
    cfg.server.port = 0;
    cfg.authorization.policy = AuthorizationPolicy::AdminOnly;
    let (_, claims) = cfg.node.identity()?;
    cfg.node.credentials()?.grant(&claims, None)?;
    cfg.authorization.admins = vec![claims.address];
    Ok((tmp, cfg))
}
fn prepare() -> Result<(tempfile::TempDir, Config)> {
    let (tmp, mut cfg) = server()?;
    let source = PathBuf::from(std::env::var_os("PH_TS_SOURCE").context("set PH_TS_SOURCE")?)
        .join("packages/workflow");
    std::fs::write(
        tmp.path().join("piece.json"),
        serde_json::to_vec(&json!({"name":"reactor-piece-only",
        "models":[],"extensions":[{"kind":"piece","export":"reactor","entry":"pieces/reactor/index.ts","options":{"name":PIECE,"version":VERSION}}]}))?,
    )?;
    import(tmp.path(), &mut cfg, &source, &["--recipe", "piece.json"])?;
    Ok((tmp, cfg))
}
#[tokio::test]
#[ignore = "requires the ph-rs binary and the npm packages of this repository"]
async fn a_published_piece_sends_a_file_another_step_wrote() -> Result<()> {
    const HTTP: &str = "@activepieces/piece-http";
    let site = axum::Router::new().route("/", axum::routing::post(|body: String| async { body }));
    let site = ph_switchboard::api::serve_router(site, "127.0.0.1:0".parse()?).await?;
    let (tmp, mut cfg) = server()?;
    let modules = root()?.join("node_modules");
    let http = modules.join(HTTP);
    import(
        tmp.path(),
        &mut cfg,
        &http,
        &["--no-models", "--piece", "http"],
    )?;
    std::fs::write(
        tmp.path().join("writer.json"),
        serde_json::to_vec(&json!({"name":"writer","models":[],"extensions":[
            {"kind":"piece","export":"piece","options":{"name":"@test/piece","version":VERSION}}]}))?,
    )?;
    let writer = root()?.join("crates/ph-workflow/tests/fixtures/piece.mjs");
    import(tmp.path(), &mut cfg, &writer, &["--recipe", "writer.json"])?;
    let mut send = piece_step(
        HTTP,
        "send",
        "send_request",
        json!({"method":"POST","url":format!("http://{}/", site.address),"authType":"NONE",
            "body_type":"form_data","body":{"data":[
                {"fieldName":"report","fieldType":"file","fileFieldValue":"{{steps.write.output.file}}"}]}}),
    );
    send["pieceVersion"] = json!("0.13.8");
    send["propertySettings"] = json!([{"prop":"body","mode":"STATIC","schema":[
        {"name":"data","type":"ARRAY","required":true,"properties":[
            {"name":"fieldName","type":"SHORT_TEXT"},{"name":"fileFieldValue","type":"FILE"}]}]}]);
    let write = piece_step("@test/piece", "write", "write", json!({}));
    cfg.workflows.push(workflow("report", vec![write, send])?);
    let fire = r#"mutation{workflowRuntime{fire(workflowId:"report",payload:{}){status error steps{output error}}}}"#;

    let s = Switchboard::start(cfg.clone()).await?;
    let refused = request(&s, fire, json!({})).await?;
    ensure!(refused.to_string().contains("127.0.0.1"), "{refused}");
    s.stop().await?;

    cfg.workflow_limits.allow_addresses = vec!["127.0.0.1".into()];
    let s = Switchboard::start(cfg).await?;
    let result = request(&s, fire, json!({})).await?;
    ensure!(result["fire"]["status"] == "SUCCEEDED", "{result}");
    let steps = &result["fire"]["steps"];
    let sent = steps[1]["output"]["body"].as_str().context("no body")?;
    assert!(
        sent.contains("quarterly numbers") && sent.contains("report.txt"),
        "{sent}"
    );
    let file = steps[0]["output"]["file"].as_str().context("no file")?;
    let hash = file
        .strip_prefix("attachment://v1:")
        .context(file.to_owned())?;
    let store = s.app.attachments.as_ref().context("attachments")?;
    assert_eq!(store.stat(hash).await?.file_name, "report.txt");
    s.stop().await?;
    site.stop().await?;
    Ok(())
}
#[tokio::test]
#[ignore = "requires PH_TS_SOURCE, the ph-rs binary and the Powerhouse pieces framework"]
async fn typescript_reactor_piece_runs_on_rust_switchboard() -> Result<()> {
    let (_tmp, mut cfg) = prepare()?;
    cfg.workflows.push(workflow("edit",vec![
        step("types","document-types",json!({})),
        step("change","document-dispatch",json!({"documentId":"{{trigger.payload.id}}","actionType":"SET_GOAL","input":{"goal":"Launched"}})),
        step("verify","document-get",json!({"documentId":"{{trigger.payload.id}}"})),
        step("index","index-query",json!({"subgraph":"r","query":"query($x:String!){document(idOrSlug:$x){document{id state}}}","variables":{"x":"{{trigger.payload.id}}"}})),
    ])?);
    cfg.workflows.push(workflow(
        "denied",
        vec![step(
            "index",
            "index-query",
            json!({"subgraph":"r","query":"mutation{deleteDocument(idOrSlug:\"not-authorized\")}"}),
        )],
    )?);
    cfg.workflow_access.insert("edit".into(), Grant::default());
    cfg.workflow_access.insert(
        "denied".into(),
        Grant {
            indexes: ["r".into()].into(),
            ..Default::default()
        },
    );
    let err = Switchboard::start(cfg.clone())
        .await
        .err()
        .context("host must refuse a missing write grant")?;
    ensure!(err.to_string().contains("Reactor write grant"), "{err:#}");
    cfg.workflow_access.insert(
        "edit".into(),
        Grant {
            write: true,
            indexes: ["r".into()].into(),
            ..Default::default()
        },
    );
    let s = Switchboard::start(cfg).await?;
    let client = &s.app.runtime.client;
    let d = client.create_named("lab/sprint", "March").await?;
    let options=request(&s,r#"query($b:BlockInput!){workflowRuntime{blockOptions(block:$b,workflowId:"edit",propName:"documentType")}}"#,json!({"b":{
        "pieceName":PIECE,"pieceVersion":VERSION,"name":"document-get","kind":"action"
    }})).await?;
    assert!(
        options["blockOptions"].to_string().contains("lab/sprint"),
        "{options}"
    );
    let fire = r#"mutation($id:String!,$flow:String!){workflowRuntime{fire(workflowId:$flow,payload:{id:$id}){status error steps{blockName status output error}}}}"#;
    let result = request(&s, fire, json!({"id":d.header.id,"flow":"edit"})).await?;
    ensure!(
        result["fire"]["status"] == "SUCCEEDED",
        "{}",
        result["fire"]
    );
    let steps = &result["fire"]["steps"];
    assert!(
        steps[0]["output"]["types"]
            .to_string()
            .contains("lab/sprint")
    );
    assert_eq!(steps[2]["output"]["state"]["global"]["goal"], "Launched");
    assert_eq!(
        steps[3]["output"]["document"]["document"]["state"]["global"]["goal"],
        "Launched"
    );
    let saved = client.read().require(&d.key()).await?;
    assert_eq!(saved.state["global"]["goal"], "Launched");
    let denied = request(&s, fire, json!({"id":d.header.id,"flow":"denied"})).await?;
    assert_ne!(denied["fire"]["status"], "SUCCEEDED");
    assert!(denied.to_string().contains("read-only query"), "{denied}");
    s.stop().await?;
    Ok(())
}

async fn observed(s: &Switchboard, count: usize) -> Result<Vec<Value>> {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(12);
    loop {
        let reply = request(
            s,
            "{workflowRuntime{runs{workflowId status triggerKind triggerPayload steps{output}}}}",
            json!({}),
        )
        .await?;
        let list = reply["runs"].as_array().context("missing run list")?;
        if list.len() == count && list.iter().all(|r| r["status"] == "SUCCEEDED") {
            return Ok(list.clone());
        }
        ensure!(
            tokio::time::Instant::now() < deadline,
            "waiting for {count} successful trigger runs, got {reply}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(40)).await;
    }
}
#[tokio::test]
#[ignore = "requires PH_TS_SOURCE, the ph-rs binary and the Powerhouse pieces framework"]
async fn workflow_triggers_filter_committed_operations_replay_and_purge() -> Result<()> {
    use ph_switchboard::sdk::{Action, Propagation};
    let (_tmp, mut cfg) = prepare()?;
    let s = Switchboard::start(cfg.clone()).await?;
    let c = &s.app.runtime.client;
    let old = c.create_named("lab/sprint", "Existing").await?;
    c.apply(
        &old.key(),
        Action::new("SET_GOAL", json!({"goal":"Before publication"})),
    )
    .await?;
    s.stop().await?;
    for (id, trigger) in [
        ("birth", "document-created"),
        ("edit", "document-event"),
        ("removed", "document-deleted"),
    ] {
        let flow = json!({"id":id,"definition":{
            "trigger":{"id":"source","pieceName":PIECE,"pieceVersion":VERSION,"triggerName":trigger,
                "config":{"documentType":["lab/sprint"],"actionType":"SET_GOAL"}},
            "steps":[{"id":"record","key":"record","pieceName":CORE,"pieceVersion":"1","actionName":"stop","config":{"id":"{{trigger.payload.documentId}}"}}],
            "edges":[{"id":"edge","from":"source","to":"record","port":"next"}]
        }});
        cfg.workflows.push(serde_json::from_value(flow)?);
        cfg.workflow_access.insert(id.into(), Grant::default());
    }
    let s = Switchboard::start(cfg.clone()).await?;
    let c = &s.app.runtime.client;
    let file = c.create_named("lab/sprint", "New planning cycle").await?;
    c.apply(
        &file.key(),
        Action::new("ADD_TASK", json!({"id":"tt","title":"Portfolio"})),
    )
    .await?;
    c.apply(
        &file.key(),
        Action::new("SET_GOAL", json!({"goal":"Workflow release"})),
    )
    .await?;
    let log = observed(&s, 2).await?;
    let delivery = log
        .iter()
        .find(|v| v["triggerKind"] == "document-event")
        .context("missing event")?;
    assert_eq!(
        delivery["triggerPayload"]["action"]["input"]["goal"],
        "Workflow release"
    );
    assert_eq!(delivery["steps"][0]["output"]["id"], file.header.id);
    assert!(log.iter().any(|v| v["triggerKind"] == "document-created"));
    let document = file.key();
    c.delete(&document, Propagation::Orphan).await?;
    assert!(
        observed(&s, 3)
            .await?
            .iter()
            .any(|v| v["triggerKind"] == "document-deleted")
    );
    s.stop().await?;
    let s = Switchboard::start(cfg).await?;
    let head = s.app.runtime.store().head().await?;
    for item in s
        .app
        .processors
        .iter()
        .filter(|p| p.name().starts_with("workflow:"))
    {
        item.rewind(0).await?;
        ensure!(
            item.wait_through(head, std::time::Duration::from_secs(8))
                .await?,
            "processor did not catch up"
        );
    }
    assert_eq!(observed(&s, 3).await?.len(), 3);
    s.app.runtime.reactor().purge(&document.document_id).await?;
    assert!(observed(&s, 0).await?.is_empty());
    s.stop().await?;
    Ok(())
}

/// The trigger and the step of a workflow document have the access of its
/// publisher, and they follow the document without a restart.
#[tokio::test]
#[ignore = "requires PH_TS_SOURCE, the ph-rs binary and the Powerhouse pieces framework"]
async fn the_reactor_piece_acts_for_the_publisher_of_a_document() -> Result<()> {
    use ph_identity::{AppKey, Claims};
    use ph_switchboard::sdk::Action;
    let (_tmp, mut cfg) = prepare()?;
    cfg.workflow_documents = true;
    cfg.authorization.policy = AuthorizationPolicy::DocumentPermissions;
    cfg.authorization.protected_by_default = true;
    let address = "0x000000000000000000000000000000000000bbbb";
    let key = AppKey::generate();
    let claims = Claims {
        address: address.into(),
        app_key: key.did().into(),
        chain_id: 1,
        network_id: "eip155".into(),
        expires_at: None,
    };
    cfg.node.credentials()?.grant(&claims, None)?;
    let user = ph_signing::User {
        address: address.into(),
        network_id: "eip155".into(),
        chain_id: 1,
    };
    let signer = ph_signing::Identity::from_key(key.signing_key(), "test", user);
    let s = Switchboard::start(cfg).await?;
    let now = std::time::UNIX_EPOCH.elapsed()?.as_secs() as i64;
    let bearer = key.bearer(address, "eip155", 1, now, 3600, None)?;
    let ask = async |query: &str, variables: Value| -> Result<Value> {
        let request = reqwest::Client::new().post(format!("{}/graphql", s.url()));
        let request = request.header("authorization", &bearer);
        let request = request.json(&json!({"query":query,"variables":variables}));
        let mut reply: Value = request.send().await?.json().await?;
        ensure!(reply["errors"].is_null(), "{}", reply["errors"]);
        Ok(reply["data"].take())
    };
    let create = async |model: &str, edits: &[(&str, Value)]| -> Result<String> {
        let query = "mutation($type:String!){createEmptyDocument(documentType:$type){id}}";
        let made = ask(query, json!({"type":model})).await?;
        let id = made["createEmptyDocument"]["id"].as_str().context("id")?;
        let mut actions = vec![];
        for (kind, input) in edits {
            let mut action = Action::new(kind, input.clone());
            signer.sign(id, &mut action, "")?;
            actions.push(action);
        }
        let query = "mutation($id:String!,$actions:[JSONObject!]!){mutateDocument(documentIdentifier:$id,actions:$actions){id}}";
        ask(query, json!({"id":id,"actions":actions})).await?;
        Ok(id.to_owned())
    };
    let connection = create(
        "powerhouse/connection",
        &[
            (
                "SET_CONNECTOR",
                json!({"connectorId":"@powerhousedao/reactor#reactor","authType":"REACTOR"}),
            ),
            ("SET_CONFIG", json!({"config":{"endpoint":"local"}})),
        ],
    )
    .await?;
    let step = |id: &str, action: &str, config: Value| {
        let mut step = step(id, action, config);
        step["name"] = json!(id);
        step["reactorConnectionId"] = json!(connection);
        step
    };
    let flow = create(
        "powerhouse/workflow",
        &[
            (
                "SET_TRIGGER",
                json!({"id":"source","pieceName":PIECE,"pieceVersion":VERSION,
                    "triggerName":"document-event","reactorConnectionId":connection,
                    "config":{"documentType":["lab/sprint"],"actionType":"SET_GOAL"}}),
            ),
            (
                "ADD_STEP",
                step(
                    "copy",
                    "document-dispatch",
                    json!({"documentId":"{{trigger.payload.documentId}}","actionType":"ADD_TASK",
                        "input":{"id":"copy","title":"{{trigger.payload.action.input.goal}}"}}),
                ),
            ),
            (
                "ADD_EDGE",
                json!({"id":"edge","from":"source","to":"copy","port":"next"}),
            ),
            (
                "PUBLISH_WORKFLOW",
                json!({"publishedAt":"2026-01-01T00:00:00.000Z"}),
            ),
            ("SET_WORKFLOW_STATUS", json!({"status":"ENABLED"})),
        ],
    )
    .await?;

    // Only the document of the publisher starts a run.
    let goal = |goal: &str| [("SET_GOAL", json!({"goal":goal}))];
    let client = &s.app.runtime.client;
    let hidden = client.create_named("lab/sprint", "Hidden").await?;
    let set = Action::new("SET_GOAL", json!({"goal":"Private"}));
    client.apply(&hidden.key(), set).await?;
    let own = create("lab/sprint", &goal("Launch")).await?;
    let runs = observed(&s, 1).await?;
    assert_eq!(runs[0]["workflowId"], flow);
    assert_eq!(runs[0]["triggerPayload"]["documentId"], own);
    let key = ph_switchboard::sdk::DocumentKey::main(&own);
    let saved = client.read().require(&key).await?;
    assert_eq!(saved.state["global"]["tasks"][0]["title"], "Launch");

    let query = "mutation($id:String!,$actions:[JSONObject!]!){mutateDocument(documentIdentifier:$id,actions:$actions){id}}";
    let mut off = Action::new("SET_WORKFLOW_STATUS", json!({"status":"DISABLED"}));
    signer.sign(&flow, &mut off, "")?;
    ask(query, json!({"id":flow,"actions":[off]})).await?;
    create("lab/sprint", &goal("Later")).await?;
    // The next one proves that the server is past the event before it.
    let mut on = Action::new("SET_WORKFLOW_STATUS", json!({"status":"ENABLED"}));
    signer.sign(&flow, &mut on, "")?;
    ask(query, json!({"id":flow,"actions":[on]})).await?;
    let last = create("lab/sprint", &goal("Again")).await?;
    let runs = observed(&s, 2).await?;
    assert_eq!(runs[0]["triggerPayload"]["documentId"], last);
    s.stop().await
}
