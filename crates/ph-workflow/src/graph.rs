//! Explicitly enabled management surface. A public OPEN policy grants broad
//! read privileges, so workflow execution always requires an authenticated admin.
use crate::{Engine, Result, Value, async_trait, json};
use anyhow::{Context, bail, ensure};
use ph_api::{FieldRequest, RequestContext, Subgraph};
use ph_sdk::Fault;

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
        type Mutation {
            fireWorkflow(id: ID!, delivery: String!, payload: JSONObject!): JSONObject!
            resumeWorkflow(id: ID!, waitpoint: String!, payload: JSONObject!): JSONObject!
            rerunWorkflow(id: ID!, delivery: String!): JSONObject!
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
            "workflows" => json!(self.flows.keys().collect::<Vec<_>>()),
            "workflowRun" => json!(self.get(arg("id")?).await?),
            "workflowRuns" => json!(
                self.list(
                    a["after"].as_str(),
                    a["limit"].as_u64().unwrap_or(50).min(200) as u32
                )
                .await?
            ),
            "parkedWorkflows" => json!(self.parked().await?),
            "fireWorkflow" => json!(
                self.fire(arg("id")?, arg("delivery")?, a["payload"].clone())
                    .await?
            ),
            "resumeWorkflow" => {
                let mut payload = a["payload"].clone();
                let run = self.get(arg("id")?).await?;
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
                json!(self.resume(arg("id")?, arg("waitpoint")?, payload).await?)
            }
            "rerunWorkflow" => json!(self.rerun(arg("id")?, arg("delivery")?).await?),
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
