//! A server runs workflow documents only if its settings ask for it.
use anyhow::{Context, Result, ensure};
use ph_identity::AuthorizationPolicy;
use ph_switchboard::{Config, Switchboard, workflow::CORE};
use serde_json::{Value, json};

async fn ask(server: &Switchboard, query: &str, variables: Value) -> Result<Value> {
    let request = reqwest::Client::new()
        .post(format!("{}/graphql", server.url()))
        .bearer_auth(
            server
                .app
                .runtime
                .bearer(60, None)?
                .trim_start_matches("Bearer "),
        )
        .json(&json!({"query":query,"variables":variables}));
    let mut reply: Value = request.send().await?.json().await?;
    ensure!(reply["errors"].is_null(), "{}", reply["errors"]);
    Ok(reply["data"].take())
}
async fn change(server: &Switchboard, id: &str, actions: &[(&str, Value)]) -> Result<Value> {
    let actions: Vec<_> = actions
        .iter()
        .map(|(kind, input)| ph_switchboard::sdk::Action::new(kind, input.clone()))
        .collect();
    let query = "mutation($id:String!,$actions:[JSONObject!]!){mutateDocument(documentIdentifier:$id,actions:$actions){state}}";
    let reply = ask(server, query, json!({"id":id,"actions":actions})).await?;
    Ok(reply["mutateDocument"]["state"].clone())
}
async fn fire(server: &Switchboard, id: &str) -> Result<Value> {
    let query =
        "mutation($id:String!){workflowRuntime{fire(workflowId:$id){status steps{output}}}}";
    let reply = ask(server, query, json!({"id":id})).await?;
    Ok(reply["workflowRuntime"]["fire"].clone())
}

#[tokio::test]
async fn workflow_documents_run_only_after_the_setting() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let mut config = Config::default();
    config.node.data_dir = folder.path().join("node");
    config.server.port = 0;
    config.authorization.policy = AuthorizationPolicy::AdminOnly;
    let (_, claims) = config.node.identity()?;
    config.node.credentials()?.grant(&claims, None)?;
    config.authorization.admins = vec![claims.address];

    // Without the setting a server stores the document and has no runtime.
    let server = Switchboard::start(config.clone()).await?;
    let create = r#"mutation{createEmptyDocument(documentType:"powerhouse/workflow"){id}}"#;
    let made = ask(&server, create, json!({})).await?;
    let id = made["createEmptyDocument"]["id"].as_str().context("id")?;
    let state = change(
        &server,
        id,
        &[
            (
                "SET_TRIGGER",
                json!({"id":"start","pieceName":CORE,"pieceVersion":"1.0.0","triggerName":"manual","config":{}}),
            ),
            (
                "ADD_STEP",
                json!({"id":"say","key":"say","name":"Say","pieceName":CORE,"pieceVersion":"1.0.0",
                    "actionName":"assert","config":{"value":"hello"}}),
            ),
            (
                "ADD_EDGE",
                json!({"id":"edge","from":"start","to":"say","port":"next"}),
            ),
            (
                "PUBLISH_WORKFLOW",
                json!({"publishedAt":"2026-01-01T00:00:00.000Z"}),
            ),
            ("SET_WORKFLOW_STATUS", json!({"status":"ENABLED"})),
        ],
    )
    .await?;
    assert_eq!(state["global"]["status"], "ENABLED", "{state}");
    let error = fire(&server, id).await.unwrap_err().to_string();
    assert!(error.contains("workflowRuntime"), "{error}");
    server.stop().await?;

    // The runtime alone does not run them either.
    config.workflow_runtime = Some(true);
    let server = Switchboard::start(config.clone()).await?;
    assert!(fire(&server, id).await.is_err());
    server.stop().await?;

    config.workflow_runtime = None;
    config.workflow_documents = true;
    let server = Switchboard::start(config.clone()).await?;
    let run = fire(&server, id).await?;
    assert_eq!(run["status"], "SUCCEEDED", "{run}");
    assert_eq!(run["steps"][0]["output"]["value"], "hello", "{run}");
    // A connection document can sign in without an app in the settings.
    let callback = ask(&server, "{workflowRuntime{oauthRedirectUri}}", json!({})).await?;
    let path = callback["workflowRuntime"]["oauthRedirectUri"].as_str();
    let page = reqwest::get(format!("{}{}", server.url(), path.context("no route")?)).await?;
    assert_eq!(page.status().as_u16(), 400);
    server.stop().await?;

    // An operator can still turn the whole runtime off.
    config.workflow_runtime = Some(false);
    let server = Switchboard::start(config.clone()).await?;
    let error = fire(&server, id).await.unwrap_err().to_string();
    assert!(error.contains("workflowRuntime"), "{error}");
    server.stop().await?;

    // A new project has the setting and no administrator. It starts.
    let mut config = Config::default();
    config.node.data_dir = folder.path().join("new");
    config.server.port = 0;
    let (_, claims) = config.node.identity()?;
    config.node.credentials()?.grant(&claims, None)?;
    config.workflow_documents = true;
    let server = Switchboard::start(config).await?;
    let error = fire(&server, id).await.unwrap_err().to_string();
    assert!(error.contains("workflowRuntime"), "{error}");
    server.stop().await
}
