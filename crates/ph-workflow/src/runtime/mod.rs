//! Application-facing workflowRuntime schema shared by native and web clients.
mod catalog;
mod editor;
mod runs;
use crate::{Engine, Result, Run, Status, Value, async_trait, json};
use anyhow::{Context, bail, ensure};
pub(crate) use editor::Previews;
use ph_api::{FieldRequest, RequestContext, Subgraph};
use ph_extensions::CancellationToken;
use ph_sdk::Fault;
use ph_secrets::{SecretStat, Vault};
use std::time::Duration;
use uuid::Uuid;

#[derive(Clone, Default)]
pub struct RuntimeOptions {
    pub auth_enforcement: bool,
    pub auth_conditions: bool,
    pub identity: Option<(Option<String>, String)>,
    pub public_url: Option<String>,
    pub prefix: String,
    /// How long a request waits for its run. After that, it gets the run as it
    /// is, and the run goes on. Shorter than the limit of the HTTP server, or
    /// the caller does not learn the ID of the run.
    pub wait_limit: Option<Duration>,
    /// Ends the waits of this graph, so that they do not hold up a stop.
    pub shutdown: CancellationToken,
}
#[derive(Clone)]
pub struct RuntimeGraph {
    engine: Engine,
    vault: Vault,
    options: RuntimeOptions,
    hostname: String,
    started: String,
}
fn text<'a>(a: &'a Value, name: &str) -> Result<&'a str> {
    a[name]
        .as_str()
        .filter(|s| !s.trim().is_empty())
        .with_context(|| format!("missing {name}"))
}
impl RuntimeGraph {
    pub fn new(engine: Engine, vault: Vault, options: RuntimeOptions) -> Self {
        let hostname = hostname::get()
            .ok()
            .and_then(|s| s.into_string().ok())
            .unwrap_or_else(|| "localhost".into());
        Self {
            engine,
            vault,
            options,
            hostname,
            started: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
        }
    }
    /// The end of the time that a request may wait for a run.
    async fn limit(&self) {
        let time = async {
            match self.options.wait_limit {
                Some(limit) => tokio::time::sleep(limit).await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            _ = self.options.shutdown.cancelled() => {}
            _ = time => {}
        }
    }
    async fn wait(&self, id: &str) -> Result<Run> {
        self.engine.wait(id, self.limit()).await
    }
    fn read(&self, ctx: &RequestContext, id: &str) -> bool {
        self.engine.flows.contains_key(id) && ctx.can_read(id)
    }
    fn write(&self, ctx: &RequestContext, id: &str) -> Result<()> {
        ensure!(self.engine.flows.contains_key(id), Fault::FORBIDDEN);
        self.write_run(ctx, id)
    }
    /// For the runs of a workflow, which outlive it.
    fn write_run(&self, ctx: &RequestContext, workflow: &str) -> Result<()> {
        ensure!(
            ctx.can_read(workflow) && ctx.can_change(workflow, "EXECUTE_WORKFLOW"),
            Fault::FORBIDDEN
        );
        Ok(())
    }
    fn secret_record(&self, ctx: &RequestContext, stat: &SecretStat) -> Value {
        let Some(owner) = stat.owner_id.as_deref() else {
            return Value::Null;
        };
        if !ctx.can_read(owner) {
            return Value::Null;
        }
        let manageable = stat.can_change(ctx.subject.address.as_deref())
            && ctx.can_change(owner, "UPDATE_SECRET");
        json!({"ref":stat.reference,"ownerId":owner,"label":stat.label,"version":stat.version,
            "status":stat.status,"createdAt":stat.created_at,"updatedAt":stat.updated_at,"manageable":manageable})
    }
    async fn secrets(&self, ctx: &RequestContext, field: &str, a: &Value) -> Result<Value> {
        let actor = ctx.subject.address.as_deref();
        match field {
            "secrets" => Ok(json!(
                self.vault
                    .for_documents(|id| ctx.can_read(id))
                    .await?
                    .iter()
                    .map(|stat| self.secret_record(ctx, stat))
                    .collect::<Vec<_>>()
            )),
            "createSecret" => {
                let owner = text(a, "documentId")?;
                ensure!(
                    ctx.can_read(owner) && ctx.can_change(owner, "UPDATE_SECRET"),
                    Fault::FORBIDDEN
                );
                ensure!(
                    self.engine.flows.contains_key(owner)
                        || ctx.get(&ph_sdk::DocumentKey::main(owner)).await?.is_some(),
                    "missing credential owner"
                );
                let s = self
                    .vault
                    .create(Some(owner), a["label"].as_str(), actor, text(a, "value")?)
                    .await?;
                Ok(self.secret_record(ctx, &s))
            }
            "secret" | "rotateSecret" | "deleteSecret" => {
                let reference = text(a, "ref")?;
                let stat = self.vault.stat(reference).await?;
                let record = self.secret_record(ctx, &stat);
                if field == "secret" {
                    return Ok(record);
                }
                ensure!(record["manageable"] == true, Fault::FORBIDDEN);
                let value = if field == "rotateSecret" {
                    Some(text(a, "value")?)
                } else {
                    None
                };
                let changed = self
                    .vault
                    .update(reference, stat.owner_id.as_deref(), stat.version, value)
                    .await?;
                Ok(if value.is_some() {
                    self.secret_record(ctx, &changed)
                } else {
                    json!(true)
                })
            }
            _ => bail!("unknown secret field"),
        }
    }
}

#[async_trait]
impl Subgraph for RuntimeGraph {
    fn name(&self) -> &str {
        "workflow-runtime"
    }
    fn sdl(&self) -> &str {
        include_str!("../../schema/workflow-runtime.graphql")
    }
    fn custom_field(&self, ty: &str, _: &str) -> bool {
        matches!(ty, "WorkflowRuntimeQueries" | "WorkflowRuntimeMutations")
    }
    async fn resolve(&self, ctx: &RequestContext, req: FieldRequest) -> Result<Value> {
        ctx.valid()?;
        let field = req.field.as_str();
        let a = &req.arguments;
        match field {
            "workflowRuntime" => return Ok(json!({})),
            "health" => return Ok(json!("ok")),
            "authEnforcement" => return Ok(json!(self.options.auth_enforcement)),
            "authConditions" => return Ok(json!(self.options.auth_conditions)),
            "reactorIdentity" => {
                return Ok(json!(
                    self.options
                        .identity
                        .as_ref()
                        .map(|(address, key)| json!({"address":address,"key":key}))
                ));
            }
            _ => {}
        }
        ensure!(ctx.user().is_some(), Fault::UNAUTHENTICATED);
        if matches!(
            field,
            "createSecret" | "rotateSecret" | "deleteSecret" | "secret" | "secrets"
        ) {
            return self.secrets(ctx, field, a).await;
        }
        ensure!(ctx.is_operator()?, Fault::FORBIDDEN);
        if matches!(field, "runs" | "runsPage" | "run" | "waitingRuns") {
            if let Some(id) = a["workflowId"].as_str() {
                ensure!(ctx.can_read(id), "workflow not available");
            }
            return self.runs(ctx, field, a).await;
        }
        if let Some(id) = a["workflowId"].as_str() {
            ensure!(self.read(ctx, id), "workflow not available");
            if let Some(drive) = a["driveId"].as_str() {
                ensure!(
                    self.engine.workflow(id)?.drive_id.as_deref() == Some(drive),
                    "workflow not registered in drive"
                );
            }
        }
        let run = || text(a, "runId");
        let workflow = || text(a, "workflowId");
        Ok(match field {
            "host" => json!({"label":self.hostname,"id":format!("switchboard@{}",self.hostname)}),
            "reactorAccessDenial" => self.access_denial(workflow()?)?,
            "fire" => {
                let id = workflow()?;
                self.write(ctx, id)?;
                let result = self
                    .engine
                    .fire(id, &Uuid::new_v4().to_string(), a["payload"].clone())
                    .await?;
                self.wait(&result.id).await?.runtime_record()?
            }
            "rerun" => {
                let id = run()?;
                self.write(ctx, &self.engine.get(id).await?.workflow_id)?;
                let result = self.engine.rerun(id, &Uuid::new_v4().to_string()).await?;
                self.wait(&result.id).await?.runtime_record()?
            }
            "resolveWaitpoint" => self.resolve_waitpoint(ctx, a).await?,
            "cancelRun" => {
                let id = run()?;
                let state = self.engine.get(id).await?;
                self.write_run(ctx, &state.workflow_id)?;
                if state.status.terminal() {
                    return Ok(Value::Null);
                }
                self.engine.cancel(id).await?;
                // A step that runs now ends first, which can take long.
                let seen = |run: &Run| run.status.terminal() || run.status == Status::Running;
                let state = self.engine.watch(id, self.limit(), seen).await?;
                state.unwrap_or_else(|run| run).runtime_record()?
            }
            "triggerStates" | "webhookEndpoint" | "pollNow" | "testTrigger"
            | "cancelTriggerTest" | "testStep" => self.editor(ctx, field, a).await?,
            "blockDescriptor" | "blockOptions" | "pieceCatalog" | "pieceActions"
            | "pieceTriggers" | "pieceDetail" | "searchPieces" | "blockOutputTree"
            | "stepOutputTree" | "blockResolutions" => self.catalog(field, a).await?,
            "connections" => self.connections(ctx).await?,
            "checkConnection" => self.check_connection(ctx, text(a, "connectionId")?).await?,
            "oauthSignIn" => json!(self.engine.oauth.as_ref().map_or("NONE", |o| o.mode(
                a["appId"].as_str().unwrap_or_default(),
                a["redirectUri"].as_str()
            ))),
            "oauthRedirectUri" => json!(self.engine.oauth.as_ref().map(|o| o.callback_url())),
            "oauthAttempt" => match &self.engine.oauth {
                Some(o) => {
                    o.view(
                        text(a, "state")?,
                        &ctx.user().context(Fault::UNAUTHENTICATED)?.address,
                    )
                    .await?
                }
                None => Value::Null,
            },
            "startOAuth" => {
                let o = self
                    .engine
                    .oauth
                    .as_ref()
                    .context("This host serves no OAuth2 callback")?;
                let c = o
                    .connection(text(a, "connectionId")?)
                    .context("no OAuth connection with this identifier")?;
                self.write(ctx, &c.workflow_id)?;
                o.start(
                    c,
                    &ctx.user().context(Fault::UNAUTHENTICATED)?.address,
                    ctx.origin(),
                    a,
                )
                .await?
            }
            _ => bail!("unknown workflow runtime field"),
        })
    }
}
