//! A secret of the settings for more than one workflow.
use super::*;
use ph_switchboard::{
    Builder,
    workflow::{Action, Call, Failure, Outcome, async_trait},
};

/// Says whether its credential is the value in its input.
struct Knows;
#[async_trait]
impl Action for Knows {
    async fn execute(&self, call: Call<'_>) -> Result<Outcome, Failure> {
        let secret = call.credential.map(|secret| secret.expose());
        let right = secret == call.input["guess"].as_str();
        Ok(Outcome::next(json!({"right":right})))
    }
}
fn build(cfg: Config) -> Builder {
    Builder::new(cfg).workflows(|b, _| b.action("local/mail", "1", "knows", Knows))
}
const FIRE: &str = r#"mutation($id:String!,$payload:Unknown){workflowRuntime{fire(workflowId:$id,payload:$payload){status steps{output error}}}}"#;

#[tokio::test]
async fn a_secret_is_for_its_workflow_and_those_on_its_list() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let mut cfg = configuration(tmp.path())?;
    let token = identity(&cfg, A)?;
    let endpoint = |s: &Switchboard| Endpoint {
        url: format!("{}/graphql", s.url()),
        token: token.clone(),
        http: reqwest::Client::new(),
    };
    let sb = build(cfg.clone()).start().await?;
    let create = r#"mutation{workflowRuntime{createSecret(documentId:"qa",value:"first-key",label:"Mail"){ref}}}"#;
    let secret = endpoint(&sb).call(create, json!({})).await?;
    let secret = secret["createSecret"]["ref"].as_str().context("ref")?;
    sb.stop().await?;

    let mut read = json!({"id":"read","key":"read","pieceName":"local/mail","pieceVersion":"1",
        "actionName":"knows","config":{"guess":"{{trigger.payload.guess}}"}});
    read["connectionId"] = json!(secret);
    // The secret belongs to the first one.
    cfg.workflows.clear();
    for id in ["qa", "listed", "other"] {
        cfg.workflows
            .push(serde_json::from_value(json!({"id":id,"definition":{
                "trigger":{"id":"start","triggerName":"manual","pieceName":CORE,"pieceVersion":"1"},
                "steps":[read],"edges":[{"id":"begin","from":"start","to":"read","port":"next"}]
            }}))?);
    }
    cfg.workflow_secrets = [(secret.to_owned(), vec!["listed".to_owned()])].into();
    let gone = vec!["gone".to_owned()];
    for (reference, listed, reason) in [
        ("mail", vec![], "workflowSecrets has \"mail\""),
        (secret, gone, "names the workflow \"gone\", which"),
    ] {
        let mut wrong = cfg.clone();
        wrong.workflow_secrets = [(reference.to_owned(), listed)].into();
        let error = build(wrong).prepare().await.err().context("accepted")?;
        let error = format!("{error:#}");
        assert!(error.contains(reason), "{error}");
    }

    let sb = build(cfg).start().await?;
    let a = endpoint(&sb);
    let works = async |guess: &str| -> Result<()> {
        for id in ["qa", "listed"] {
            let run = a
                .call(FIRE, json!({"id":id,"payload":{"guess":guess}}))
                .await?;
            let run = &run["fire"];
            assert_eq!(run["steps"][0]["output"]["right"], true, "{id}: {run}");
        }
        let run = a
            .call(FIRE, json!({"id":"other","payload":{"guess":guess}}))
            .await?;
        let run = &run["fire"];
        assert_eq!(run["status"], "FAILED", "{run}");
        let error = run["steps"][0]["error"].as_str().context("error")?;
        ensure!(error.contains("connection unavailable"), "{run}");
        Ok(())
    };
    works("first-key").await?;
    // The last workflow of the settings is not on the list.
    let seen = a
        .call("{workflowRuntime{connections{id status}}}", json!({}))
        .await?;
    let expected = json!({"connections":[{"id":secret,"status":"ACTIVE"}]});
    assert_eq!(seen, expected);
    let check = "mutation($id:String!){workflowRuntime{checkConnection(connectionId:$id){ok}}}";
    let seen = a.call(check, json!({"id":secret})).await?;
    let expected = json!({"checkConnection":{"ok":true}});
    assert_eq!(seen, expected);
    let rotate = r#"mutation($ref:String!){workflowRuntime{rotateSecret(ref:$ref,value:"second-key"){version}}}"#;
    a.call(rotate, json!({"ref":secret})).await?;
    works("second-key").await?;
    sb.stop().await?;
    Ok(())
}
