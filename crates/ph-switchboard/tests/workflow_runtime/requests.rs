//! A request waits for a run. The server executes it, also when nobody waits.
use super::*;
use anyhow::Context;
use ph_switchboard::{
    Builder,
    workflow::{Action, Call, Failure, Outcome, Workflow, async_trait},
};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::Notify;

/// An external call that takes until the test releases it.
#[derive(Clone, Default)]
struct Slow {
    calls: Arc<AtomicUsize>,
    refuse: Arc<AtomicBool>,
    started: Arc<Notify>,
    release: Arc<Notify>,
}
#[async_trait]
impl Action for Slow {
    async fn execute(&self, _: Call<'_>) -> std::result::Result<Outcome, Failure> {
        if self.refuse.load(Ordering::SeqCst) {
            return Err(Failure::new("Refused", "not now"));
        }
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.started.notify_one();
        self.release.notified().await;
        Ok(Outcome::next(json!("sent")))
    }
}
impl Slow {
    async fn started(&self) -> Result<()> {
        let started = tokio::time::timeout(Duration::from_secs(20), self.started.notified());
        started.await.context("the step did not start")
    }
}
async fn server(config: &Config, slow: &Slow) -> Result<Switchboard> {
    let step = |id: &str, piece: &str, action: &str| json!({"id":id,"key":id,"pieceName":piece,"pieceVersion":"1","actionName":action,"config":{"value":"x"}});
    let flow: Workflow = serde_json::from_value(json!({"id":"send","definition":{
        "trigger":{"id":"start","pieceName":CORE,"pieceVersion":"1","triggerName":"manual"},
        "steps":[step("call","example","slow"),step("after",CORE,"assert")],
        "edges":[{"id":"1","from":"start","to":"call","port":"next"},{"id":"2","from":"call","to":"after","port":"next"}]}}))?;
    let slow = slow.clone();
    let builder = Builder::new(config.clone())
        .workflows(move |setup, _| setup.workflow(flow)?.action("example", "1", "slow", slow));
    builder.start().await
}
struct Setup {
    _directory: tempfile::TempDir,
    config: Config,
    token: String,
}
fn setup() -> Result<Setup> {
    let directory = tempfile::tempdir()?;
    let mut config = configuration(directory.path())?;
    // A step that loses its driver would be given up within this time.
    config.workflow_limits.lease_ms = 2000;
    let token = identity(&config, A)?;
    Ok(Setup {
        _directory: directory,
        config,
        token,
    })
}
fn endpoint(server: &Switchboard, token: &str) -> Arc<Endpoint> {
    Arc::new(Endpoint {
        url: format!("{}/graphql/workflow-runtime", server.url()),
        token: token.into(),
        http: reqwest::Client::new(),
    })
}
const FIRE: &str =
    r#"mutation{workflowRuntime{fire(workflowId:"send"){runId status steps{status output}}}}"#;
/// Send a mutation, and hang up while its step works. The step ends after this
/// pause, in which the server notices the closed connection.
async fn hang_up(
    api: &Arc<Endpoint>,
    slow: &Slow,
    (query, variables): (&str, Value),
    pause: Duration,
) -> Result<()> {
    let (client, query) = (api.clone(), query.to_owned());
    let request = tokio::spawn(async move { client.call(&query, variables).await });
    slow.started().await?;
    request.abort();
    assert!(request.await.is_err_and(|error| error.is_cancelled()));
    tokio::time::sleep(pause).await;
    slow.release.notify_one();
    Ok(())
}
/// The latest run, once it has ended.
async fn ended(api: &Endpoint) -> Result<Value> {
    let query = r#"{workflowRuntime{runs(workflowId:"send",limit:1){id status triggerKind error steps{status output}}}}"#;
    let end = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        let run = api.call(query, json!({})).await?["runs"][0].clone();
        if run["status"] == "SUCCEEDED" || run["status"] == "FAILED" {
            return Ok(run);
        }
        ensure!(tokio::time::Instant::now() < end, "still open: {run}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test]
async fn a_run_goes_on_after_its_request_was_dropped() -> Result<()> {
    let setup = setup()?;
    let slow = Slow::default();
    let sb = server(&setup.config, &slow).await?;
    let api = endpoint(&sb, &setup.token);
    // More than a lease passes.
    let lease = Duration::from_millis(2500);
    hang_up(&api, &slow, (FIRE, json!({})), lease).await?;
    let run = ended(&api).await?;
    assert_eq!(run["status"], "SUCCEEDED", "{run}");
    assert_eq!(run["steps"][0]["output"], "sent");
    assert_eq!(slow.calls.load(Ordering::SeqCst), 1);

    slow.refuse.store(true, Ordering::SeqCst);
    let failed = api.call(FIRE, json!({})).await?["fire"].clone();
    assert_eq!(failed["status"], "FAILED", "{failed}");
    slow.refuse.store(false, Ordering::SeqCst);
    let rerun = "mutation($id:String!){workflowRuntime{rerun(runId:$id){status}}}";
    let pause = Duration::from_millis(500);
    let variables = json!({"id":failed["runId"]});
    hang_up(&api, &slow, (rerun, variables), pause).await?;
    let run = ended(&api).await?;
    assert_eq!(run["triggerKind"], "rerun");
    assert_eq!(run["status"], "SUCCEEDED", "{run}");
    assert_eq!(slow.calls.load(Ordering::SeqCst), 2);

    let test = r#"mutation{workflowRuntime{testStep(workflowId:"send",stepId:"call"){status}}}"#;
    hang_up(&api, &slow, (test, json!({})), pause).await?;
    let run = ended(&api).await?;
    assert_eq!(run["triggerKind"], "test");
    assert_eq!(run["status"], "SUCCEEDED", "{run}");
    assert_eq!(slow.calls.load(Ordering::SeqCst), 3);
    let tree = r#"{workflowRuntime{stepOutputTree(workflowId:"send",stepId:"call")}}"#;
    let tree = api.call(tree, json!({})).await?;
    assert!(
        tree["stepOutputTree"].to_string().contains("sent"),
        "{tree}"
    );
    sb.stop().await
}

#[tokio::test]
async fn a_request_answers_before_its_limit_and_the_run_goes_on() -> Result<()> {
    let mut setup = setup()?;
    setup.config.server.request_seconds = 5;
    // A pause until the end of the lease would be too long for this test.
    setup.config.workflow_limits.lease_ms = 60_000;
    let slow = Slow::default();
    let sb = server(&setup.config, &slow).await?;
    let api = endpoint(&sb, &setup.token);
    let run = api.call(FIRE, json!({})).await?["fire"].clone();
    assert_eq!(run["status"], "RUNNING", "{run}");
    assert_eq!(run["steps"][0]["status"], "RUNNING");
    slow.release.notify_one();
    let done = ended(&api).await?;
    assert_eq!(done["id"], run["runId"]);
    assert_eq!(done["status"], "SUCCEEDED", "{done}");
    assert_eq!(slow.calls.load(Ordering::SeqCst), 1);
    sb.stop().await
}

#[tokio::test]
async fn a_stop_ends_the_wait_and_hands_the_run_to_the_next_start() -> Result<()> {
    let setup = setup()?;
    let slow = Slow::default();
    let sb = server(&setup.config, &slow).await?;
    let api = endpoint(&sb, &setup.token);
    let request = tokio::spawn(async move { api.call(FIRE, json!({})).await });
    slow.started().await?;
    let stop = tokio::spawn(sb.stop());
    let run = tokio::time::timeout(Duration::from_secs(20), request).await???;
    assert_eq!(run["fire"]["status"], "RUNNING", "{run}");
    slow.release.notify_one();
    stop.await??;

    let sb = server(&setup.config, &slow).await?;
    let run = ended(&endpoint(&sb, &setup.token)).await?;
    assert_eq!(run["status"], "SUCCEEDED", "{run}");
    assert_eq!(slow.calls.load(Ordering::SeqCst), 1);
    sb.stop().await
}

#[tokio::test]
async fn an_administrator_settles_a_step_over_graphql() -> Result<()> {
    let mut setup = setup()?;
    setup.config.workflow_limits.step_timeout = Duration::from_millis(200);
    let other = identity(&setup.config, "0x000000000000000000000000000000000000afcc")?;
    let slow = Slow::default();
    let sb = server(&setup.config, &slow).await?;
    let api = endpoint(&sb, &setup.token);
    let at = |token: &str| Endpoint {
        url: format!("{}/graphql/workflows", sb.url()),
        token: token.into(),
        http: reqwest::Client::new(),
    };
    let (admin, stranger) = (at(&setup.token), at(&other));
    let run = api.call(FIRE, json!({})).await?["fire"].clone();
    assert_eq!(run["steps"][0]["status"], "INDETERMINATE", "{run}");
    let rerun = "mutation($id:String!){workflowRuntime{rerun(runId:$id){runId status steps{status output}}}}";
    let id = json!({"id":run["runId"]});
    let refused = api.request(rerun, id.clone()).await?["errors"].to_string();
    assert!(refused.contains("settleWorkflowStep"), "{refused}");

    let settle = r#"mutation($id:ID!){settleWorkflowStep(id:$id,path:"call",outcome:SUCCEEDED,output:{ok:true})}"#;
    stranger.deny(settle, id.clone()).await?;
    let settled = admin.request(settle, id.clone()).await?;
    let step = &settled["data"]["settleWorkflowStep"]["steps"][0];
    assert_eq!(step["status"], "SUCCEEDED", "{settled}");
    assert_eq!(step["settled"]["by"], A);
    let done = api.call(rerun, id).await?["rerun"].clone();
    assert_eq!(done["status"], "SUCCEEDED", "{done}");
    assert_eq!(done["steps"][0]["output"], json!({"ok":true}));
    assert_eq!(slow.calls.load(Ordering::SeqCst), 1);

    let run = api.call(FIRE, json!({})).await?["fire"].clone();
    let again =
        r#"mutation($id:ID!){rerunWorkflow(id:$id,delivery:"confirmed",repeatIndeterminate:true)}"#;
    slow.release.notify_one();
    let again = admin.request(again, json!({"id":run["runId"]})).await?;
    assert!(again["errors"].is_null(), "{again}");
    let run = ended(&api).await?;
    assert_eq!(run["status"], "SUCCEEDED", "{run}");
    assert_eq!(slow.calls.load(Ordering::SeqCst), 3);
    sb.stop().await
}
