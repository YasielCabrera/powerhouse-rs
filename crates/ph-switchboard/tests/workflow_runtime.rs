use anyhow::{Context, Result, ensure};
use ph_identity::AuthorizationPolicy;
use ph_runtime::{AppKey, Claims, now};
use ph_switchboard::{Config, Switchboard, workflow::CORE};
use serde_json::{Value, json};

const A: &str = "0x000000000000000000000000000000000000afaa";
const B: &str = "0x000000000000000000000000000000000000afbb";
fn identity(config: &Config, address: &str) -> Result<String> {
    let key = AppKey::generate();
    config.node.credentials()?.grant(
        &Claims {
            address: address.into(),
            app_key: key.did().into(),
            chain_id: 1,
            network_id: "eip155".into(),
            expires_at: None,
        },
        None,
    )?;
    Ok(key
        .bearer(address, "eip155", 1, now(), 120, None)?
        .trim_start_matches("Bearer ")
        .to_owned())
}

struct Endpoint {
    url: String,
    token: String,
    http: reqwest::Client,
}
impl Endpoint {
    async fn request(&self, query: &str, variables: Value) -> Result<Value> {
        let mut req = self
            .http
            .post(&self.url)
            .json(&json!({"query":query,"variables":variables}));
        if !self.token.is_empty() {
            req = req.bearer_auth(&self.token);
        }
        Ok(req.send().await?.error_for_status()?.json().await?)
    }
    async fn call(&self, query: &str, variables: Value) -> Result<Value> {
        let v = self.request(query, variables).await?;
        ensure!(v["errors"].is_null(), "GraphQL error: {}", v["errors"]);
        Ok(v["data"]["workflowRuntime"].clone())
    }
    async fn deny(&self, query: &str, variables: Value) -> Result<()> {
        let v = self.request(query, variables).await?;
        ensure!(v["errors"].is_array(), "expected a refusal, got {v}");
        Ok(())
    }
}
fn configuration(directory: &std::path::Path) -> Result<Config> {
    let mut cfg = Config::default();
    cfg.node.data_dir = directory.into();
    cfg.server.port = 0;
    cfg.authorization.policy = AuthorizationPolicy::DocumentPermissions;
    cfg.authorization.protected_by_default = true;
    cfg.authorization.admins = vec![A.into(), B.into()];
    let step = |id: &str, name: &str, config: Value| json!({"id":id,"key":id,"pieceName":CORE,"pieceVersion":"1","actionName":name,"config":config});
    cfg.workflows.push(serde_json::from_value(json!({
        "id":"qa","driveId":"work","version":6,
        "definition":{"name":"Release checks",
          "trigger":{"id":"start","pieceName":CORE,"pieceVersion":"1","triggerName":"manual"},
          "steps":[step("validate","assert",json!({"value":"{{trigger.payload.name}}"})),
            step("review","approval",json!({"title":"Release {{steps.validate.output.value}}","reasonRequiredOn":"reject","approvers":[A]})),
            step("finish","stop",json!({"decision":"{{steps.review.output.approved}}"}))],
          "edges":[{"id":"edge-1","from":"start","to":"validate","port":"next"},
            {"id":"edge-2","from":"validate","to":"review","port":"next"},
            {"id":"edge-3","from":"review","to":"finish","port":"next"}]
        }
    }))?);
    Ok(cfg)
}
const DESCRIPTOR: &str =
    "query($block:BlockInput!){workflowRuntime{blockDescriptor(block:$block)}}";
#[tokio::test]
async fn editor_contract_gates_secrets_samples_waitpoints_and_run_history() -> Result<()> {
    let base = tempfile::tempdir()?;
    let cfg = configuration(base.path())?;
    let admin = identity(&cfg, A)?;
    let other = identity(&cfg, B)?;
    let sb = Switchboard::start(cfg.clone()).await?;
    let http = reqwest::Client::new();
    let a = Endpoint {
        url: format!("{}/graphql", sb.url()),
        token: admin.clone(),
        http: http.clone(),
    };
    let b = Endpoint {
        url: format!("{}/graphql/workflow-runtime", sb.url()),
        token: other,
        http: http.clone(),
    };
    let guest = Endpoint {
        url: b.url.clone(),
        token: String::new(),
        http: http.clone(),
    };
    let health = guest
        .call(
            "{workflowRuntime{health reactorIdentity{key address} authEnforcement}}",
            json!({}),
        )
        .await?;
    assert_eq!(health["health"], "ok");
    guest.deny("{workflowRuntime{runs{id}}}", json!({})).await?;
    let catalog = a
        .call(
            r#"{workflowRuntime{
       pieceCatalog triggerStates{workflowId triggerName status}
       blockResolutions(workflowId:"qa"){name match pieceVersion}
       searchPieces(query:"approval",kind:"action"){status indexedPieces pieces{blocks{name}}}
    }}"#,
            json!({}),
        )
        .await?;
    // As in TypeScript, the search leaves the core blocks to the editor.
    let nothing = json!({"status":"ready","indexedPieces":0,"pieces":[]});
    assert_eq!(catalog["searchPieces"], nothing);
    assert_eq!(catalog["triggerStates"][0]["triggerName"], "manual");
    assert_eq!(catalog["blockResolutions"].as_array().unwrap().len(), 4);
    let core: Value =
        serde_json::from_str(include_str!("../../ph-workflow/schema/core-blocks.json"))?;
    let listed = &catalog["pieceCatalog"][0];
    assert_eq!(listed["name"], CORE);
    assert_eq!(listed["version"], core["source"]["version"]);
    for (kind, list, count) in [
        ("action", "actions", "actionCount"),
        ("trigger", "triggers", "triggerCount"),
    ] {
        let blocks = core[list].as_array().context("core blocks")?;
        assert_eq!(listed[count], blocks.len());
        for block in blocks {
            // Settings name any version of the core piece.
            for version in [&json!("1"), &core["source"]["version"]] {
                let reference = json!({"pieceName":CORE,"pieceVersion":version,"kind":kind,"name":block["name"]});
                let found = b.call(DESCRIPTOR, json!({"block":reference})).await?;
                assert_eq!(found["blockDescriptor"]["displayName"], core["displayName"]);
                assert_eq!(&found["blockDescriptor"][kind], block);
            }
        }
        let missing = json!({"pieceName":CORE,"pieceVersion":"1","kind":kind,"name":"missing"});
        let found = b.call(DESCRIPTOR, json!({"block":missing})).await?;
        assert_eq!(found["blockDescriptor"], Value::Null);
    }
    let created=a.call(r#"mutation($value:String!){workflowRuntime{createSecret(value:$value,documentId:"qa",label:"Token"){ref ownerId manageable version}}}"#,json!({"value":"fixture-1"})).await?;
    let vars = json!({"ref":created["createSecret"]["ref"]});
    let rotate = r#"mutation($ref:String!){workflowRuntime{rotateSecret(ref:$ref,value:"fixture-2"){version}}}"#;
    b.deny(rotate, vars.clone()).await?;
    let s = b
        .call("{workflowRuntime{secrets{ref manageable}}}", json!({}))
        .await?;
    assert_eq!(s["secrets"][0]["manageable"], false);
    assert_eq!(
        a.call(rotate, vars.clone()).await?["rotateSecret"]["version"],
        2
    );
    a.call(
        r#"mutation($ref:String!){workflowRuntime{deleteSecret(ref:$ref)}}"#,
        vars,
    )
    .await?;
    let sample = a
        .call(
            r#"mutation{workflowRuntime{testTrigger(workflowId:"qa",payload:{name:"candidate"})}}"#,
            json!({}),
        )
        .await?;
    assert_eq!(sample["testTrigger"]["name"], "candidate");
    let test=a.call(r#"mutation{workflowRuntime{testStep(workflowId:"qa",stepId:"validate"){output status runId}}}"#,json!({})).await?;
    assert_eq!(test["testStep"]["output"]["value"], "candidate", "{test}");
    let tree = a
        .call(
            r#"{workflowRuntime{stepOutputTree(workflowId:"qa",stepId:"validate")}}"#,
            json!({}),
        )
        .await?;
    assert_eq!(tree["stepOutputTree"]["nodes"][0]["name"], "value");
    let fire = r#"mutation{workflowRuntime{fire(workflowId:"qa",payload:{name:"candidate"}){status runId steps{stepId status}}}}"#;
    let response = a.call(fire, json!({})).await?;
    assert_eq!(response["fire"]["status"], "WAITING", "{response}");
    let id = response["fire"]["runId"].as_str().unwrap();
    let active=b.call(r#"{workflowRuntime{waitingRuns(driveId:"work"){id workflowVersion waitpoints{id approval{title approvers}}}}}"#,json!({})).await?;
    let w = &active["waitingRuns"][0]["waitpoints"][0];
    assert_eq!(w["approval"]["title"], "Release candidate");
    let act = r#"mutation($id:String!,$reason:String){workflowRuntime{resolveWaitpoint(waitpointId:$id,approved:false,reason:$reason){id status decidedBy}}}"#;
    let decision = json!({"id":w["id"],"reason":"needs review"});
    b.deny(act, decision.clone()).await?;
    let combined = Endpoint {
        url: a.url.clone(),
        token: b.token.clone(),
        http: http.clone(),
    };
    combined.deny(r#"mutation($wait:String!,$run:ID!,$body:JSONObject!){resumeWorkflow(id:$run,waitpoint:$wait,payload:$body)}"#,json!({"wait":w["id"],"run":id,"body":{"approved":true,"decidedBy":A}})).await?;
    a.deny(act, json!({"id":w["id"]})).await?;
    let resolved = a.call(act, decision.clone()).await?;
    assert_eq!(resolved["resolveWaitpoint"]["decidedBy"], A);
    a.deny(act, decision).await?;
    let page = r#"query($cursor:String){workflowRuntime{runsPage(workflowId:"qa",paging:{cursor:$cursor,limit:1}){hasNextPage hasPreviousPage cursor items{triggerKind workflowVersion id}}}}"#;
    let first = a.call(page, json!({})).await?;
    assert_eq!(first["runsPage"]["hasNextPage"], true);
    assert_eq!(first["runsPage"]["items"][0]["id"], id);
    let second = b
        .call(page, json!({"cursor":first["runsPage"]["cursor"]}))
        .await?;
    assert_eq!(second["runsPage"]["items"][0]["triggerKind"], "test");
    assert_eq!(second["runsPage"]["hasNextPage"], false);
    assert_eq!(second["runsPage"]["hasPreviousPage"], true);
    a.deny(page, json!({"cursor":"bad"})).await?;
    sb.stop().await?;
    let sb = Switchboard::start(cfg).await?;
    let a = Endpoint {
        url: format!("{}/graphql/workflow-runtime", sb.url()),
        token: admin,
        http,
    };
    let get = r#"query($id:String!){workflowRuntime{run(id:$id){status steps{output} waitpoints{status decidedBy}} secrets{ref}}}"#;
    let end = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let v = a.call(get, json!({"id":id})).await?;
        if v["run"]["status"] == "SUCCEEDED" {
            assert_eq!(v["run"]["waitpoints"][0]["status"], "CONSUMED");
            assert_eq!(v["run"]["steps"][2]["output"]["decision"], false);
            assert_eq!(v["secrets"], json!([]));
            break;
        }
        ensure!(tokio::time::Instant::now() < end, "run did not recover {v}");
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    sb.stop().await?;
    Ok(())
}
#[tokio::test]
async fn an_administrator_cancels_a_run_of_a_removed_workflow() -> Result<()> {
    let base = tempfile::tempdir()?;
    let mut cfg = configuration(base.path())?;
    // Documents without permissions are open. A removed workflow is not.
    cfg.authorization.protected_by_default = false;
    let endpoint = |sb: &Switchboard, token: &str| Endpoint {
        url: format!("{}/graphql/workflow-runtime", sb.url()),
        token: token.into(),
        http: reqwest::Client::new(),
    };
    let admin = identity(&cfg, A)?;
    let other = identity(&cfg, "0x000000000000000000000000000000000000afcc")?;
    let sb = Switchboard::start(cfg.clone()).await?;
    let fire = r#"mutation{workflowRuntime{fire(workflowId:"qa",payload:{name:"candidate"}){status runId}}}"#;
    let fired = endpoint(&sb, &admin).call(fire, json!({})).await?;
    assert_eq!(fired["fire"]["status"], "WAITING");
    let id = json!({"id":fired["fire"]["runId"]});
    let second = endpoint(&sb, &admin).call(fire, json!({})).await?;
    let second = second["fire"]["runId"].clone();
    let secret = r#"mutation{workflowRuntime{createSecret(value:"v",documentId:"qa"){ref}}}"#;
    endpoint(&sb, &admin).call(secret, json!({})).await?;
    sb.stop().await?;

    // Also without any other workflow.
    cfg.workflows.clear();
    let sb = Switchboard::start(cfg).await?;
    let a = endpoint(&sb, &admin);
    let list = r#"query($id:String!){workflowRuntime{run(id:$id){status}
        waitingRuns(driveId:"work"){id} runs(workflowId:"qa"){id}}}"#;
    let cancel = "mutation($id:String!){workflowRuntime{cancelRun(runId:$id){status}}}";
    let seen = a.call(list, id.clone()).await?;
    assert_eq!(seen["run"]["status"], "WAITING");
    assert_eq!(seen["waitingRuns"][0]["id"], id["id"]);
    // Whoever waits longest comes first, unlike in the other lists.
    assert_eq!(seen["waitingRuns"][1]["id"], second);
    assert_eq!(seen["runs"][1]["id"], id["id"]);
    let stranger = endpoint(&sb, &other);
    stranger.deny(list, id.clone()).await?;
    stranger.deny(cancel, id.clone()).await?;
    let secrets = "{workflowRuntime{secrets{ownerId}}}";
    let hidden = stranger.call(secrets, json!({})).await?;
    assert_eq!(hidden["secrets"], json!([]));
    let own = a.call(secrets, json!({})).await?;
    assert_eq!(own["secrets"], json!([{"ownerId":"qa"}]));
    a.deny(fire, json!({})).await?;
    // A grant for the ID outlives the workflow.
    let auth = Endpoint {
        url: format!("{}/graphql/auth", sb.url()),
        token: a.token.clone(),
        http: reqwest::Client::new(),
    };
    let grant = r#"mutation{grantDocumentPermission(documentId:"qa",userAddress:"0x000000000000000000000000000000000000afcc",permission:READ){permission}}"#;
    auth.call(grant, json!({})).await?;
    assert_eq!(stranger.call(list, id.clone()).await?, seen);
    let refused = stranger.request(cancel, id.clone()).await?;
    assert!(refused.to_string().contains("FORBIDDEN"), "{refused}");
    let done = a.call(cancel, id.clone()).await?;
    assert_eq!(done["cancelRun"]["status"], "CANCELLED");
    sb.stop().await?;
    Ok(())
}
#[path = "workflow_runtime/access.rs"]
mod access;
#[path = "workflow_runtime/oauth.rs"]
mod oauth;
#[path = "workflow_runtime/requests.rs"]
mod requests;
#[path = "workflow_runtime/shared.rs"]
mod shared;
