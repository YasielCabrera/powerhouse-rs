//! Published workflow pieces in a Rust server: the two pieces of
//! `@powerhousedao/workflow` and an Activepieces package. Each piece is imported
//! alone, so no document models of its package are loaded.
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
/// A piece in the npm package of the TypeScript release.
fn published(piece: &str) -> Result<PathBuf> {
    let pieces = "node_modules/@powerhousedao/workflow/dist/node/pieces";
    let folder = root()?.join(pieces).join(piece);
    ensure!(folder.exists(), "run npm ci first, it installs {pieces}");
    Ok(folder)
}
fn prepare(piece: &str) -> Result<(tempfile::TempDir, Config)> {
    let (tmp, mut cfg) = server()?;
    let args = ["--no-models", "--piece", piece];
    import(tmp.path(), &mut cfg, &published(piece)?, &args)?;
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
#[ignore = "requires the ph-rs binary and the npm packages of this repository"]
async fn every_action_of_the_reactor_piece_runs() -> Result<()> {
    let (_tmp, mut cfg) = prepare("reactor")?;
    cfg.node.document_drive = true;
    let created = "{{steps.create.output.documentId}}";
    let steps = vec![
        step("types", "document-types", json!({})),
        step(
            "schema",
            "document-schema",
            json!({"documentType":"lab/sprint","actionType":"SET_GOAL"}),
        ),
        step(
            "create",
            "document-create",
            json!({"documentType":"lab/sprint","name":"April","parentId":"{{trigger.payload.id}}",
                "actionType":"SET_GOAL","input":{"goal":"Planned"}}),
        ),
        step(
            "change",
            "document-dispatch",
            json!({"documentId":created,"actionType":"SET_GOAL","input":{"goal":"Launched"}}),
        ),
        step("verify", "document-get", json!({"documentId":created})),
        step(
            "find",
            "document-find",
            json!({"documentType":"lab/sprint","name":"apr","matchPath":"goal",
                "matchValue":"{{steps.verify.output.state.global.goal}}"}),
        ),
        step(
            "index",
            "index-query",
            json!({"subgraph":"r","query":"query($x:String!){document(idOrSlug:$x){document{id state}}}","variables":{"x":created}}),
        ),
    ];
    // An action that a new version of the piece adds needs a step here.
    let descriptor = std::fs::read(published("reactor")?.join("descriptor.json"))?;
    let descriptor: Value = serde_json::from_slice(&descriptor)?;
    let actions = descriptor["actions"].as_object().context("actions")?;
    let mut used: Vec<_> = steps.iter().map(|s| s["actionName"].as_str()).collect();
    let mut known: Vec<_> = actions.keys().map(|name| Some(name.as_str())).collect();
    used.sort();
    known.sort();
    assert_eq!(used, known);
    cfg.workflows.push(workflow("edit", steps)?);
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
    let drive = client
        .create_named("powerhouse/document-drive", "Plans")
        .await?;
    // It has another name and another goal, so the search leaves it out.
    client.create_named("lab/sprint", "March").await?;
    let options=request(&s,r#"query($b:BlockInput!){workflowRuntime{blockOptions(block:$b,workflowId:"edit",propName:"documentType")}}"#,json!({"b":{
        "pieceName":PIECE,"pieceVersion":VERSION,"name":"document-get","kind":"action"
    }})).await?;
    assert!(
        options["blockOptions"].to_string().contains("lab/sprint"),
        "{options}"
    );
    let fire = r#"mutation($id:String!,$flow:String!){workflowRuntime{fire(workflowId:$flow,payload:{id:$id}){status error steps{blockName status output error}}}}"#;
    let id = &drive.header.id;
    let result = request(&s, fire, json!({"id":id,"flow":"edit"})).await?;
    ensure!(
        result["fire"]["status"] == "SUCCEEDED",
        "{}",
        result["fire"]
    );
    let steps = result["fire"]["steps"].as_array().context("steps")?;
    let output = |action: &str| {
        let step = steps.iter().find(|s| s["blockName"] == action);
        step.map_or(&Value::Null, |s| &s["output"])
    };
    let types = &output("document-types")["types"];
    assert!(types.to_string().contains("lab/sprint"), "{types}");
    let schema = &output("document-schema")["actions"];
    assert_eq!(schema.as_array().context("actions")?.len(), 1, "{schema}");
    assert_eq!(schema[0]["type"], "SET_GOAL");
    let created = output("document-create")["documentId"]
        .as_str()
        .context("no document")?;
    assert_eq!(output("document-dispatch")["documentId"], created);
    // The history only names the document. The next step got its state.
    let reference = &output("document-get")["$documentRef"];
    assert_eq!(reference["documentId"], created);
    assert_eq!(output("document-get").as_object().map(|v| v.len()), Some(1));
    let found = output("document-find")["results"]
        .as_array()
        .context("results")?;
    assert_eq!(found.len(), 1, "{found:?}");
    assert_eq!(found[0]["header"]["id"], created);
    let indexed = &output("index-query")["document"]["document"];
    assert_eq!(indexed["state"]["global"]["goal"], "Launched");
    let key = ph_switchboard::sdk::DocumentKey::main(created);
    let saved = client.read().require(&key).await?;
    assert_eq!(saved.state["global"]["goal"], "Launched");
    // The drive shows the document.
    let saved = client.read().require(&drive.key()).await?;
    let nodes = &saved.state["global"]["nodes"];
    assert_eq!(nodes[0]["id"], created, "{nodes}");
    assert_eq!(nodes[0]["name"], "April");
    let denied = request(&s, fire, json!({"id":id,"flow":"denied"})).await?;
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
#[ignore = "requires the ph-rs binary and the npm packages of this repository"]
async fn workflow_triggers_filter_committed_operations_replay_and_purge() -> Result<()> {
    use ph_switchboard::sdk::{Action, Propagation};
    let (_tmp, mut cfg) = prepare("reactor")?;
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

/// A user who signs changes to documents and sends them over GraphQL.
struct User {
    url: String,
    bearer: String,
    signer: ph_signing::Identity,
}
const EDIT: &str = "mutation($id:String!,$actions:[JSONObject!]!){mutateDocument(documentIdentifier:$id,actions:$actions){id}}";
impl User {
    /// Start a server where this user may create documents.
    async fn serve(mut cfg: Config) -> Result<(Switchboard, Self)> {
        use ph_identity::{AppKey, Claims};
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
        let s = Switchboard::start(cfg).await?;
        let now = std::time::UNIX_EPOCH.elapsed()?.as_secs() as i64;
        let me = Self {
            url: format!("{}/graphql", s.url()),
            bearer: key.bearer(address, "eip155", 1, now, 3600, None)?,
            signer: ph_signing::Identity::from_key(key.signing_key(), "test", user),
        };
        Ok((s, me))
    }
    async fn ask(&self, query: &str, variables: Value) -> Result<Value> {
        let request = reqwest::Client::new().post(&self.url);
        let request = request.header("authorization", &self.bearer);
        let request = request.json(&json!({"query":query,"variables":variables}));
        let mut reply: Value = request.send().await?.json().await?;
        ensure!(reply["errors"].is_null(), "{}", reply["errors"]);
        Ok(reply["data"].take())
    }
    async fn edit(&self, id: &str, edits: &[(&str, Value)]) -> Result<()> {
        let mut actions = vec![];
        for (kind, input) in edits {
            let mut action = ph_switchboard::sdk::Action::new(kind, input.clone());
            self.signer.sign(id, &mut action, "")?;
            actions.push(action);
        }
        self.ask(EDIT, json!({"id":id,"actions":actions})).await?;
        Ok(())
    }
    async fn create(&self, model: &str, edits: &[(&str, Value)]) -> Result<String> {
        let query = "mutation($type:String!){createEmptyDocument(documentType:$type){id}}";
        let made = self.ask(query, json!({"type":model})).await?;
        let id = made["createEmptyDocument"]["id"].as_str().context("id")?;
        if !edits.is_empty() {
            self.edit(id, edits).await?;
        }
        Ok(id.to_owned())
    }
}

/// The trigger and the step of a workflow document have the access of its
/// publisher, and they follow the document without a restart.
#[tokio::test]
#[ignore = "requires the ph-rs binary and the npm packages of this repository"]
async fn the_reactor_piece_acts_for_the_publisher_of_a_document() -> Result<()> {
    use ph_switchboard::sdk::Action;
    let (_tmp, cfg) = prepare("reactor")?;
    let (s, me) = User::serve(cfg).await?;
    let connection = me
        .create(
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
    let flow = me.create(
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
    let own = me.create("lab/sprint", &goal("Launch")).await?;
    let runs = observed(&s, 1).await?;
    assert_eq!(runs[0]["workflowId"], flow);
    assert_eq!(runs[0]["triggerPayload"]["documentId"], own);
    let key = ph_switchboard::sdk::DocumentKey::main(&own);
    let saved = client.read().require(&key).await?;
    assert_eq!(saved.state["global"]["tasks"][0]["title"], "Launch");

    let status = |status: &str| [("SET_WORKFLOW_STATUS", json!({"status":status}))];
    me.edit(&flow, &status("DISABLED")).await?;
    me.create("lab/sprint", &goal("Later")).await?;
    // The next one proves that the server is past the event before it.
    me.edit(&flow, &status("ENABLED")).await?;
    let last = me.create("lab/sprint", &goal("Again")).await?;
    let runs = observed(&s, 2).await?;
    assert_eq!(runs[0]["triggerPayload"]["documentId"], last);
    s.stop().await
}

/// The AI piece asks a model provider with the address and the key of its
/// connection. Here a server on this computer plays the provider.
#[tokio::test]
#[ignore = "requires the ph-rs binary and the npm packages of this repository"]
async fn the_ai_piece_asks_the_provider_of_its_connection() -> Result<()> {
    const AI: &str = "@powerhousedao/piece-ai";
    const KEY: &str = "key-of-the-test-provider";
    use axum::{Json, http::HeaderMap, routing::post};
    let (sent, mut asked) = tokio::sync::mpsc::unbounded_channel();
    let answer = move |headers: HeaderMap, Json(body): Json<Value>| async move {
        let key = headers.get("authorization").and_then(|v| v.to_str().ok());
        let _ = sent.send((key.unwrap_or_default().to_owned(), body));
        Json(
            json!({"id":"answer","object":"chat.completion","created":1,"model":"small",
            "choices":[{"index":0,"finish_reason":"stop",
                "message":{"role":"assistant","content":"Ship on Friday"}}],
            "usage":{"prompt_tokens":7,"completion_tokens":3,"total_tokens":10}}),
        )
    };
    let provider = axum::Router::new().route("/v1/chat/completions", post(answer));
    let provider = ph_switchboard::api::serve_router(provider, "127.0.0.1:0".parse()?).await?;
    let (_tmp, mut cfg) = prepare("ai")?;
    cfg.workflow_limits.allow_addresses = vec!["127.0.0.1".into()];
    let (s, me) = User::serve(cfg).await?;

    let connection = me.create("powerhouse/connection", &[]).await?;
    let query = "mutation($id:String!,$value:String!){workflowRuntime{createSecret(documentId:$id,value:$value){ref}}}";
    let secret = me.ask(query, json!({"id":connection,"value":KEY})).await?;
    let secret = &secret["workflowRuntime"]["createSecret"]["ref"];
    let base = format!("http://{}/v1", provider.address);
    let edits = [
        (
            "SET_CONNECTOR",
            json!({"connectorId":format!("{AI}#ai"),"authType":"CUSTOM_AUTH"}),
        ),
        (
            "SET_CONFIG",
            json!({"config":{"provider":"openai-compatible","base_url":base}}),
        ),
        (
            "SET_SECRET_REF",
            json!({"id":"key","name":"api_key","ref":secret}),
        ),
    ];
    me.edit(&connection, &edits).await?;
    let mut ask = piece_step(
        AI,
        "ask",
        "ask_ai",
        json!({"model":"small","prompt":"When do we ship {{trigger.payload.what}}?"}),
    );
    ask["name"] = json!("Ask");
    ask["connectionId"] = json!(connection);
    let trigger = json!({"id":"start","pieceName":CORE,"pieceVersion":"1.0.0","triggerName":"manual","config":{}});
    let edge = json!({"id":"edge","from":"start","to":"ask","port":"next"});
    let edits = [
        ("SET_TRIGGER", trigger),
        ("ADD_STEP", ask),
        ("ADD_EDGE", edge),
        (
            "PUBLISH_WORKFLOW",
            json!({"publishedAt":"2026-01-01T00:00:00.000Z"}),
        ),
        ("SET_WORKFLOW_STATUS", json!({"status":"ENABLED"})),
    ];
    let flow = me.create("powerhouse/workflow", &edits).await?;
    let fire = r#"mutation($id:String!){workflowRuntime{fire(workflowId:$id,payload:{what:"the port"}){status error steps{output error}}}}"#;
    let run = me.ask(fire, json!({"id":flow})).await?;
    let run = &run["workflowRuntime"]["fire"];
    assert_eq!(run["status"], "SUCCEEDED", "{run}");
    let output = &run["steps"][0]["output"];
    assert_eq!(output["text"], "Ship on Friday");
    assert_eq!(output["finishReason"], "stop");
    assert_eq!(output["usage"], json!({"inputTokens":7,"outputTokens":3}));
    let (key, body) = asked.try_recv()?;
    assert_eq!(key, format!("Bearer {KEY}"));
    assert_eq!(body["model"], "small");
    assert_eq!(body["messages"][0]["content"], "When do we ship the port?");
    assert!(asked.try_recv().is_err(), "one request answers one step");
    s.stop().await?;
    provider.stop().await
}
