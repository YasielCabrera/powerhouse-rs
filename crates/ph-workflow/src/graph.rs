//! Explicitly enabled management surface. A public OPEN policy grants broad
//! read privileges, so workflow execution always requires an authenticated admin.
use crate::{
    Engine, Result, Settled, Value, async_trait,
    history::{ANSWER, Detail},
    json,
};
use anyhow::{Context, bail, ensure};
use ph_api::{FieldRequest, RequestContext, Subgraph};
use ph_sdk::Fault;

impl Engine {
    /// A run with the first steps of its loop bodies. If it has more of them,
    /// `iterationsTotal` is their number.
    async fn admin_run(&self, id: &str) -> Result<Value> {
        let mut budget = ANSWER;
        let view = self.view(id, Detail::Iterations, &mut budget).await?;
        let mut view = view.context("workflow run not found")?;
        view.shrink_run(&mut budget)?;
        let mut run = json!(view.run);
        if let Some(total) = view.iterations {
            run["iterationsTotal"] = json!(total);
        }
        Ok(run)
    }
}
#[async_trait]
impl Subgraph for Engine {
    fn name(&self) -> &str {
        "workflows"
    }
    fn sdl(&self) -> &str {
        r#"
        scalar JSONObject
        type Query {
            workflows: [String!]!
            workflowRun(id: ID!): JSONObject!
            workflowRuns(after: ID, limit: Int = 50): [JSONObject!]!
            parkedWorkflows: [String!]!
        }
        "What really happened in a step whose outcome was unknown."
        enum WorkflowStepOutcome { SUCCEEDED FAILED }
        type Mutation {
            fireWorkflow(id: ID!, delivery: String!, payload: JSONObject!): JSONObject!
            resumeWorkflow(id: ID!, waitpoint: String!, payload: JSONObject!): JSONObject!
            "With repeatIndeterminate, a call that may have worked is made again."
            rerunWorkflow(id: ID!, delivery: String!, repeatIndeterminate: Boolean = false): JSONObject!
            """
            Settle an INDETERMINATE step of a failed run, by its path. The run
            stays failed. A rerun uses the output of a step that succeeded, and
            repeats a step that failed.
            """
            settleWorkflowStep(id: ID!, path: String!, outcome: WorkflowStepOutcome!, output: JSONObject, port: String = "next"): JSONObject!
            cancelWorkflow(id: ID!): Boolean!
            "Let the triggers of a parked workflow start runs again."
            unparkWorkflow(id: ID!): Boolean!
        }
    "#
    }
    async fn resolve(&self, ctx: &RequestContext, r: FieldRequest) -> Result<Value> {
        ensure!(ctx.user().is_some(), Fault::UNAUTHENTICATED);
        ensure!(ctx.is_operator()?, Fault::FORBIDDEN);
        let a = &r.arguments;
        let arg = |k: &str| a[k].as_str().context("missing argument");
        Ok(match r.field.as_str() {
            "workflows" => {
                self.follow().await?;
                self.flows().iter().map(|flow| json!(flow.id)).collect()
            }
            "workflowRun" => self.admin_run(arg("id")?).await?,
            "workflowRuns" => {
                let limit = a["limit"].as_u64().unwrap_or(50).min(200) as u32;
                let mut budget = ANSWER;
                let mut runs = vec![];
                for listed in self.listed(a["after"].as_str(), limit).await? {
                    let id = &listed.run.id;
                    if let Some(mut view) = self.view(id, Detail::Own, &mut budget).await? {
                        view.shrink_run(&mut budget)?;
                        runs.push(json!(view.run));
                    }
                }
                json!(runs)
            }
            "parkedWorkflows" => json!(self.parked().await?),
            "fireWorkflow" => {
                let (id, delivery) = (arg("id")?, arg("delivery")?);
                self.follow_others().await?;
                let run = self.fire_manually(id, delivery, a["payload"].clone());
                self.admin_run(&run.await?.id).await?
            }
            "resumeWorkflow" => {
                let mut payload = a["payload"].clone();
                let run = self.state(arg("id")?).await?;
                if run
                    .waiting
                    .is_some_and(|w| w.kind == crate::WaitKind::Approval)
                {
                    ensure!(payload.is_object(), "invalid approval decision");
                    let body = if payload.get("body").is_some() {
                        &mut payload["body"]
                    } else {
                        &mut payload
                    };
                    ensure!(body.is_object(), "invalid approval body");
                    body["decidedBy"] = json!(ctx.subject.address);
                }
                let run = self.resume(arg("id")?, arg("waitpoint")?, payload).await?;
                self.admin_run(&run.id).await?
            }
            "rerunWorkflow" => {
                let (id, delivery) = (arg("id")?, arg("delivery")?);
                self.follow_others().await?;
                let run = if a["repeatIndeterminate"] == true {
                    self.rerun_and_repeat(id, delivery).await?
                } else {
                    self.rerun(id, delivery).await?
                };
                self.admin_run(&run.id).await?
            }
            "settleWorkflowStep" => {
                let outcome = if arg("outcome")? == "SUCCEEDED" {
                    let port = a["port"].as_str().unwrap_or("next").to_owned();
                    let output = a["output"].clone();
                    Settled::Succeeded { port, output }
                } else {
                    ensure!(a["output"].is_null(), "a failed step has no output");
                    Settled::Failed
                };
                let by = ctx.subject.address.clone();
                let run = self.settle_step(arg("id")?, arg("path")?, outcome, by);
                self.admin_run(&run.await?.id).await?
            }
            "cancelWorkflow" => {
                self.cancel(arg("id")?).await?;
                json!(true)
            }
            "unparkWorkflow" => {
                self.unpark(arg("id")?).await?;
                json!(true)
            }
            _ => bail!("unexpected workflow field"),
        })
    }
}
