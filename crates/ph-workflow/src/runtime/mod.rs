//! Application-facing workflowRuntime schema shared by native and web clients.
mod arrival;
mod catalog;
mod conceal;
mod drafts;
mod editor;
mod outputs;
#[cfg(test)]
pub(crate) use outputs::state_fields;
mod runs;
mod search;
mod tools;
use crate::{Engine, Result, Run, Status, Value, async_trait, json};
use anyhow::{Context, bail, ensure};
pub(crate) use catalog::{Pieces, installed as pieces};
pub(crate) use editor::Previews;
use ph_api::{FieldRequest, RequestContext, Right, Subgraph};
use ph_extensions::CancellationToken;
use ph_sdk::Fault;
use ph_secrets::{SecretStat, Vault};
use std::{sync::Arc, time::Duration};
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
fn hostname() -> Option<String> {
    #[cfg(feature = "native")]
    return hostname::get().ok()?.into_string().ok();
    #[cfg(not(feature = "native"))]
    None
}
impl RuntimeGraph {
    pub fn new(engine: Engine, vault: Vault, options: RuntimeOptions) -> Self {
        Self {
            engine,
            vault,
            options,
            hostname: hostname().unwrap_or_else(|| "localhost".into()),
            started: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
        }
    }
    /// The end of the time that a request may wait for a run.
    async fn limit(&self) {
        let time = async {
            match self.options.wait_limit {
                Some(limit) => ph_rt::time::sleep(limit).await,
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
    /// Whether this workflow is a document, also a deleted one. Then the
    /// permissions of the document decide, and else a grant.
    async fn is_document(&self, ctx: &RequestContext, id: &str) -> Result<bool> {
        let Some(docs) = &self.engine.documents else {
            return Ok(false);
        };
        Ok(docs.covers(id) && (docs.entry(id).is_some() || ctx.is_document(id).await?))
    }
    async fn reads(&self, ctx: &RequestContext, id: &str) -> Result<bool> {
        if self.is_document(ctx, id).await? {
            return ctx.can_open(id).await;
        }
        Ok(ctx.granted(id, Right::Read))
    }
    /// Whether the caller may do this with the runs of a workflow. The workflow
    /// can be one that the settings no longer have.
    async fn may(&self, ctx: &RequestContext, id: &str, what: Change) -> Result<bool> {
        if !self.is_document(ctx, id).await? {
            return Ok(executes(ctx, id));
        }
        Ok(ctx.can_open(id).await?
            && (what == Change::Start || ctx.authorize(id, Right::Write).await?))
    }
    async fn starts(&self, ctx: &RequestContext, id: &str) -> Result<()> {
        ensure!(
            self.engine.is_known(id) && self.may(ctx, id, Change::Start).await?,
            Fault::FORBIDDEN
        );
        Ok(())
    }
    /// Whether the caller can see any run. Do not read all of them for somebody
    /// who can see none.
    fn sees_anything(&self, ctx: &RequestContext) -> bool {
        self.engine.documents.is_some() || ctx.granted_anything()
    }
    /// Whether the caller may see and may change the secrets of this owner. A
    /// workflow of the settings is no document, also after its removal. So
    /// only a grant counts.
    async fn secret_access(&self, ctx: &RequestContext, owner: &str) -> Result<(bool, bool)> {
        let change = Right::Execute("UPDATE_SECRET");
        let document = !self.engine.flows.contains_key(owner) && ctx.is_document(owner).await?;
        let (read, write) = if document {
            (ctx.can_read(owner), ctx.can_change(owner, "UPDATE_SECRET"))
        } else {
            (ctx.granted(owner, Right::Read), ctx.granted(owner, change))
        };
        Ok((read, read && write))
    }
    async fn secret_record(&self, ctx: &RequestContext, stat: &SecretStat) -> Result<Value> {
        let Some(owner) = stat.owner_id.as_deref() else {
            return Ok(Value::Null);
        };
        let (read, change) = self.secret_access(ctx, owner).await?;
        if !read {
            return Ok(Value::Null);
        }
        let manageable = change && stat.can_change(ctx.subject.address.as_deref());
        Ok(
            json!({"ref":stat.reference,"ownerId":owner,"label":stat.label,"version":stat.version,
            "status":stat.status,"createdAt":stat.created_at,"updatedAt":stat.updated_at,"manageable":manageable}),
        )
    }
    async fn secrets(&self, ctx: &RequestContext, field: &str, a: &Value) -> Result<Value> {
        let actor = ctx.subject.address.as_deref();
        match field {
            "secrets" => {
                let mut found = vec![];
                // A first choice. The record decides.
                let possible = |id: &str| ctx.can_read(id) || ctx.granted(id, Right::Read);
                for stat in self.vault.for_documents(possible).await? {
                    found.push(self.secret_record(ctx, &stat).await?);
                }
                found.retain(|record| !record.is_null());
                Ok(json!(found))
            }
            "createSecret" => {
                let owner = text(a, "documentId")?;
                self.owner_arrives(ctx, owner).await?;
                ensure!(self.secret_access(ctx, owner).await?.1, Fault::FORBIDDEN);
                ensure!(
                    self.engine.flows.contains_key(owner)
                        || ctx.get(&ph_sdk::DocumentKey::main(owner)).await?.is_some(),
                    "missing credential owner"
                );
                let s = self
                    .vault
                    .create(Some(owner), a["label"].as_str(), actor, text(a, "value")?)
                    .await?;
                self.secret_record(ctx, &s).await
            }
            "secret" | "rotateSecret" | "deleteSecret" => {
                let reference = text(a, "ref")?;
                let stat = self.vault.stat(reference).await?;
                let record = self.secret_record(ctx, &stat).await?;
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
                    self.secret_record(ctx, &changed).await?
                } else {
                    json!(true)
                })
            }
            _ => bail!("unknown secret field"),
        }
    }
    /// Refuse a workflow that the caller cannot see.
    async fn reach(&self, ctx: &RequestContext, field: &str, a: &Value) -> Result<()> {
        // Options also have an answer for a workflow that is not here yet.
        let options = field == "blockOptions" && self.edits_document(a);
        if let Some(id) = a["workflowId"].as_str().filter(|_| !options) {
            let mut here = self.engine.is_known(id) && self.reads(ctx, id).await?;
            if matches!(field, "testStep" | "testTrigger" | "webhookEndpoint")
                && let Some(drive) = a["driveId"].as_str().filter(|_| !here)
            {
                here = self.arrives(ctx, id, drive).await?;
            }
            ensure!(here, hidden());
            // As in TypeScript, who can read a document needs no drive for it.
            if let Some(drive) = a["driveId"].as_str()
                && !self.engine.is_document(id)
            {
                ensure!(
                    self.engine.drives(id).await?.contains(drive),
                    "workflow not registered in drive"
                );
            }
        }
        Ok(())
    }
    async fn answer(&self, ctx: &RequestContext, field: &str, a: &Value) -> Result<Value> {
        match field {
            "workflowRuntime" => return Ok(json!({})),
            "health" => return Ok(json!("ok")),
            "authEnforcement" => return Ok(json!(self.options.auth_enforcement)),
            // Only a caller with a verified identity learns how this host
            // proves its own.
            "authConditions" | "reactorIdentity" if ctx.user().is_none() => {
                return Ok(Value::Null);
            }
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
        // Somebody can have changed a workflow document a moment ago.
        self.engine.follow().await?;
        if matches!(field, "runs" | "runsPage" | "run" | "waitingRuns") {
            return self.runs(ctx, field, a).await;
        }
        let reach = Box::pin(self.reach(ctx, field, a));
        if field == "fire" {
            let check = Box::pin(async {
                reach.await?;
                self.starts(ctx, text(a, "workflowId")?).await
            });
            self.engine.count_refusal("manual", check).await?;
        } else {
            reach.await?;
        }
        let workflow = || text(a, "workflowId");
        Ok(match field {
            "host" => json!({"label":self.hostname,"id":format!("switchboard@{}",self.hostname)}),
            "reactorAccessDenial" => self.access_denial(workflow()?).await?,
            "fire" => {
                let delivery = Uuid::new_v4().to_string();
                let payload = a["payload"].clone();
                let run = self.engine.fire_manually(workflow()?, &delivery, payload);
                let result = run.await?;
                self.result(ctx, &result.id).await?
            }
            "rerun" => {
                let id = text(a, "runId")?;
                let prior = self.run_to_change(ctx, id, Change::Start).await?;
                let delivery = Uuid::new_v4().to_string();
                let result = self.engine.rerun(&prior.id, &delivery).await?;
                self.result(ctx, &result.id).await?
            }
            "resolveWaitpoint" => self.resolve_waitpoint(ctx, a).await?,
            "cancelRun" => {
                let id = text(a, "runId")?;
                let run = self.run_to_change(ctx, id, Change::Decide).await?;
                if run.status.terminal() {
                    return Ok(Value::Null);
                }
                self.engine.cancel(&run.id).await?;
                // A step that runs now ends first, which can take long.
                let seen = |run: &Run| run.status.terminal() || run.status == Status::Running;
                let _ = self.engine.watch(&run.id, self.limit(), seen).await?;
                self.shown(ctx, &run.id).await?
            }
            "triggerStates" | "webhookEndpoint" | "pollNow" | "testTrigger"
            | "cancelTriggerTest" | "testStep" => self.editor(ctx, field, a).await?,
            "blockDescriptor" | "blockOptions" | "pieceCatalog" | "pieceActions"
            | "pieceTriggers" | "pieceDetail" | "searchPieces" | "blockOutputTree"
            | "stepOutputTree" | "blockResolutions" => self.catalog(ctx, field, a).await?,
            "connections" => self.connections(ctx).await?,
            "checkConnection" => self.check_connection(ctx, text(a, "connectionId")?).await?,
            "oauthSignIn" | "oauthRedirectUri" | "oauthAttempt" | "startOAuth" => {
                self.oauth(ctx, field, a).await?
            }
            _ => bail!("unknown workflow runtime field"),
        })
    }
    async fn oauth(&self, ctx: &RequestContext, field: &str, a: &Value) -> Result<Value> {
        let user = &ctx.user().context(Fault::UNAUTHENTICATED)?.address;
        let oauth = self.engine.oauth.as_ref();
        // Everybody can have a connection document. The sign-ins of the
        // settings are for administrators.
        let documents = self.engine.documents.as_ref();
        ensure!(documents.is_some() || ctx.is_operator()?, Fault::FORBIDDEN);
        Ok(match field {
            "oauthSignIn" => json!(oauth.map_or("NONE", |o| o.mode(
                a["appId"].as_str().unwrap_or_default(),
                a["redirectUri"].as_str()
            ))),
            "oauthRedirectUri" => json!(oauth.map(|o| o.callback_url())),
            "oauthAttempt" => {
                let Some(oauth) = oauth else {
                    return Ok(Value::Null);
                };
                let Some(seen) = oauth.view(text(a, "state")?).await? else {
                    return Ok(Value::Null);
                };
                if seen.document {
                    let docs = documents.context("no workflow documents")?;
                    docs.connection(&seen.connection, Some(&ctx.subject))
                        .await?;
                    return Ok(seen.answer);
                }
                ensure!(ctx.is_operator()?, Fault::FORBIDDEN);
                let known = oauth.connection(&seen.connection).is_some();
                match known && user.to_lowercase() == seen.actor {
                    true => seen.answer,
                    false => Value::Null,
                }
            }
            _ => {
                let o = oauth.context("This host serves no OAuth2 callback")?;
                let id = text(a, "connectionId")?;
                let Some(c) = o.connection(id) else {
                    ensure!(
                        documents.is_some(),
                        "no OAuth connection with this identifier"
                    );
                    return self.engine.sign_in(ctx, id, a).await;
                };
                ensure!(ctx.is_operator()?, Fault::FORBIDDEN);
                for id in c.workflows() {
                    self.starts(ctx, id).await?;
                }
                o.start(c, user, ctx.origin(), a).await?
            }
        })
    }
}
/// What a caller does with a run. As in TypeScript, whoever can read a workflow
/// document can start it. Only an editor can cancel its runs and approve.
#[derive(Clone, Copy, PartialEq)]
enum Change {
    Start,
    Decide,
}
/// The caller may see the workflow and also start it. It can be one that the
/// settings no longer have.
fn executes(ctx: &RequestContext, workflow: &str) -> bool {
    ctx.granted(workflow, Right::Read) && ctx.granted(workflow, Right::Execute("EXECUTE_WORKFLOW"))
}

/// Nobody learns whether a workflow that they cannot see exists.
fn hidden() -> Fault {
    Fault::FORBIDDEN.because("workflow not available")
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
        let mut value = self.answer(ctx, field, &req.arguments).await?;
        // The access of the caller can have changed in the meantime.
        ctx.valid()?;
        // These two exist to hand out an address with a token.
        if !matches!(field, "webhookEndpoint" | "startOAuth") {
            conceal::conceal(&mut value);
        }
        Ok(value)
    }
}
