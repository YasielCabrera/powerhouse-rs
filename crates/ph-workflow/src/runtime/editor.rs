use super::*;
use crate::{CORE, Schedule, Workflow, blocks::iso};
use ph_store::Commit;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::oneshot;

const SAMPLES: &str = "workflow.samples";
type Registrations = BTreeMap<String, (Uuid, oneshot::Sender<Value>)>;
#[derive(Default, Clone)]
pub(crate) struct Previews(Arc<Mutex<Registrations>>);
struct Pending<'a>(&'a Previews, String, Uuid);
impl Drop for Pending<'_> {
    fn drop(&mut self) {
        let mut active = self.0.0.lock().unwrap();
        if active.get(&self.1).is_some_and(|(id, _)| *id == self.2) {
            active.remove(&self.1);
        }
    }
}
impl Previews {
    pub(crate) fn deliver(&self, flow: &str, payload: Value) {
        if let Some((_, tx)) = self.0.lock().unwrap().remove(flow) {
            let _ = tx.send(payload);
        }
    }
    pub(crate) fn cancel(&self, flow: &str) -> bool {
        self.0.lock().unwrap().remove(flow).is_some()
    }
    async fn receive(&self, id: &str, timeout: Duration) -> Result<Value> {
        let (tx, rx) = oneshot::channel();
        let token = Uuid::new_v4();
        let _guard = Pending(self, id.to_owned(), token);
        self.0.lock().unwrap().insert(id.to_owned(), (token, tx));
        tokio::time::timeout(timeout, rx)
            .await
            .context("trigger test timed out")?
            .context("trigger test cancelled")
    }
}
impl Workflow {
    pub(crate) fn test_definition(&self, id: &str) -> Result<Self> {
        let mut flow = self.clone();
        let d = &mut flow.definition;
        d.trigger = None;
        d.edges.clear();
        d.steps.retain(|s| s.id == id);
        let s = d.steps.first_mut().context("step not found")?;
        ensure!(
            !s.is_core("loop"),
            "test the loop with its body in a workflow run"
        );
        s.skip = None;
        Ok(flow)
    }
}
impl Engine {
    /// Show what a running step has reported so far.
    pub(super) fn live(&self, mut run: Run) -> Run {
        let progress = self.progress.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((path, value)) = progress.get(&run.id)
            && let Some(step) = run
                .steps
                .iter_mut()
                .rev()
                .find(|s| &s.path == path && s.status == crate::StepStatus::Running)
        {
            step.output = value.clone();
        }
        run
    }
    /// Ask the piece whether it accepts a credential. A piece without a check
    /// only proves that the credential exists.
    async fn check_credential(&self, flow: &str, piece: &str, id: &str) -> Result<Value> {
        let secret = self
            .secrets
            .resolve(flow, piece, id)
            .await
            .map_err(|_| anyhow::anyhow!("Credential unavailable"))?;
        let versions = self.workflow(flow)?.definition.versions_of(piece);
        let node = self
            .piece_blocks()
            .find(|(name, version, _)| *name == piece && versions.contains(version))
            .map(|(_, _, block)| block);
        let Some(block) = node else {
            return Ok(json!({"ok":true,"detail":"Credential available"}));
        };
        let result = block.check_auth(&secret).await;
        let mut result = result.map_err(|e| anyhow::anyhow!("{}", secret.redact(&e.message)))?;
        secret.scrub(&mut result);
        let detail = match (&result["ok"], &result["checked"]) {
            (Value::Bool(false), _) => result["detail"].clone(),
            (_, Value::Bool(true)) => json!("The piece accepted this credential"),
            _ => json!("Credential available"),
        };
        Ok(json!({"ok":result["ok"],"detail":detail,"accountLabel":result["label"].as_str()}))
    }
    async fn save_sample(&self, id: &str, step: Option<&str>, out: &Value) -> Result<()> {
        ensure!(
            serde_json::to_vec(out)?.len() <= self.limits.output_bytes,
            "sample too large"
        );
        let key = crate::digest(&(id, step))?;
        let mut commit = Commit::default();
        commit.put(SAMPLES, key, out.clone());
        self.store.commit(commit).await?;
        Ok(())
    }
    pub(crate) async fn discard_samples(&self, flow: &str, document: &str) -> Result<()> {
        let id = crate::digest(&(flow, None::<&str>))?;
        let trigger = self.store.get(SAMPLES, &id).await?;
        if trigger.value.is_some_and(|v| v["documentId"] == document) {
            let mut batch = Commit::default();
            batch
                .guard(SAMPLES, &id, trigger.revision)
                .delete(SAMPLES, id);
            for step in &self.workflow(flow)?.definition.steps {
                batch.delete(SAMPLES, crate::digest(&(flow, Some(&step.id)))?);
            }
            self.store.commit(batch).await?;
        }
        Ok(())
    }
    pub(crate) async fn sample(&self, id: &str, step: Option<&str>) -> Result<Option<Value>> {
        Ok(self
            .store
            .get(SAMPLES, &crate::digest(&(id, step))?)
            .await?
            .value)
    }
    /// Start a run of one step, with the latest samples as its input. Use
    /// [`Self::wait`] for the result.
    pub async fn test_step(&self, flow: &str, step: &str) -> Result<Run> {
        let definition = self.workflow(flow)?;
        let selected = definition.test_definition(step)?;
        self.block(&selected.definition.steps[0])?
            .validate(flow, &selected.definition.steps[0])?;
        let trigger = self.sample(flow, None).await?.unwrap_or(Value::Null);
        let mut outputs = json!({});
        for s in &definition.definition.steps {
            if let Some(out) = self.sample(flow, Some(&s.id)).await? {
                outputs[&s.key] = json!({"output":out});
            }
        }
        self.preview(flow, step, trigger, outputs).await
    }
    /// The output of a finished test is the sample for the tests of later
    /// steps. The values that it stored were its own.
    pub(crate) async fn keep_test(&self, run: &Run) -> Result<()> {
        self.clear_values(&run.workflow_id, Some(&run.id)).await?;
        if let Some(s) = run
            .steps
            .last()
            .filter(|s| s.status == crate::StepStatus::Succeeded)
        {
            self.save_sample(&run.workflow_id, Some(&s.step_id), &s.output)
                .await?;
        }
        Ok(())
    }
}
impl RuntimeGraph {
    pub(super) fn access_denial(&self, id: &str) -> Result<Value> {
        let flow = self.engine.workflow(id)?;
        let requires = flow
            .definition
            .steps
            .iter()
            .any(|s| s.reactor_connection_id.is_some())
            || flow
                .definition
                .trigger
                .as_ref()
                .is_some_and(|t| t.reactor_connection_id.is_some());
        Ok(if requires && self.options.identity.is_none() {
            json!("No reactor identity on this runtime")
        } else {
            Value::Null
        })
    }
    pub(super) async fn connections(&self, ctx: &RequestContext) -> Result<Value> {
        let mut found = BTreeMap::new();
        for flow in self.engine.flows.values().filter(|f| self.read(ctx, &f.id)) {
            for (id, piece) in self.bindings(flow) {
                let oauth = self.engine.oauth.as_ref().and_then(|m| m.connection(id));
                let stat = self
                    .vault
                    .stat(id)
                    .await
                    .ok()
                    .filter(|s| s.owned_by(Some(&flow.id)));
                let name = oauth
                    .map(|c| c.name.as_str())
                    .or_else(|| stat.as_ref().and_then(|s| s.label.as_deref()))
                    .unwrap_or(piece);
                let ok = self
                    .engine
                    .secrets
                    .resolve(&flow.id, piece, id)
                    .await
                    .is_ok();
                found.insert(
                    id,
                    json!({"id":id,"name":name,"connectorId":piece,"authType":if oauth.is_some(){"OAUTH2"}else{"SECRET"},
                    "status":if ok{"ACTIVE"}else{"MISSING"}}),
                );
            }
        }
        Ok(json!(found.into_values().collect::<Vec<_>>()))
    }
    fn bindings<'a>(&self, f: &'a Workflow) -> impl Iterator<Item = (&'a str, &'a str)> {
        f.definition
            .steps
            .iter()
            .filter_map(|s| Some((s.connection_id.as_deref()?, s.piece_name.as_str())))
            .chain(
                f.definition
                    .trigger
                    .iter()
                    .filter_map(|t| Some((t.connection_id.as_deref()?, t.piece_name.as_str()))),
            )
    }
    pub(super) async fn check_connection(&self, ctx: &RequestContext, id: &str) -> Result<Value> {
        for flow in self.engine.flows.values().filter(|f| self.read(ctx, &f.id)) {
            if let Some((_, piece)) = self.bindings(flow).find(|(x, _)| *x == id) {
                return Ok(
                    match self.engine.check_credential(&flow.id, piece, id).await {
                        Ok(result) => result,
                        Err(error) => json!({"ok":false,"detail":error.to_string()}),
                    },
                );
            }
        }
        bail!("no connection with this identifier")
    }
    pub(super) async fn editor(
        &self,
        ctx: &RequestContext,
        field: &str,
        a: &Value,
    ) -> Result<Value> {
        let e = &self.engine;
        let now = e.store.now_ms().await?;
        if field == "triggerStates" {
            let mut states = vec![];
            let parked = e.parked().await?;
            for flow in e.flows.values().filter(|f| self.read(ctx, &f.id)) {
                let Some(t) = &flow.definition.trigger else {
                    continue;
                };
                if e.piece_trigger(&flow.id).is_some() {
                    let row = e.source(&flow.id).await?;
                    let row = row.as_ref();
                    let status = match row.map(|r| r.status) {
                        Some(_) if parked.contains(&flow.id) => json!("PARKED"),
                        Some(status) => json!(status),
                        None => json!("PENDING"),
                    };
                    let time = |at: Option<u64>| at.map(iso).transpose();
                    states.push(json!({"workflowId":flow.id,"pieceName":t.piece_name,"triggerName":t.trigger_name,
                        "pieceVersion":t.piece_version,"pieceSource":"local","versionMatch":"exact","status":status,
                        "intervalMs":row.map_or(0,|r|r.interval.min(i32::MAX as u64)),
                        "nextPollAt":time(row.and_then(|r|r.next))?,"lastPollAt":time(row.and_then(|r|r.last))?,
                        "lastError":row.and_then(|r|r.error.as_ref()),"consecutiveFailures":row.map_or(0,|r|r.failures),
                        "nextRenewAt":time(row.and_then(|r|r.renew_at))?,"renewError":row.and_then(|r|r.renew_error.as_ref()),
                        "renewFailures":row.map_or(0,|r|r.renew_failures)}));
                    continue;
                }
                let next = e
                    .store
                    .get(crate::triggers::SCHEDULES, &flow.id)
                    .await?
                    .value
                    .and_then(|v| v["next"].as_u64());
                let interval = if t.piece_name == CORE && t.trigger_name == "schedule" {
                    Schedule::parse(&t.config)?
                        .next(now)?
                        .saturating_sub(now)
                        .min(i32::MAX as u64)
                } else {
                    0
                };
                states.push(json!({"workflowId":flow.id,"pieceName":t.piece_name,"triggerName":t.trigger_name,
                    "intervalMs":interval,"nextPollAt":next.map(iso).transpose()?,"consecutiveFailures":0,"renewFailures":0,
                    "pieceVersion":t.piece_version,"pieceSource":"local","versionMatch":"exact",
                    "status":if parked.contains(&flow.id){"PARKED"}else{"ENABLED"}}));
            }
            return Ok(json!(states));
        }
        let id = text(a, "workflowId")?;
        let flow = e.workflow(id)?;
        let trigger = flow.definition.trigger.as_ref();
        let kind = trigger.map_or("manual", |t| t.trigger_name.as_str());
        if field == "webhookEndpoint" {
            if let Some((_, block)) = e.piece_trigger(id) {
                let row = e.source(id).await?;
                let Some(token) = row.as_ref().and_then(|r| r.token.as_ref()) else {
                    return Ok(Value::Null);
                };
                let url = e.hook_url(token).filter(|_| block.webhook());
                let armed = row
                    .as_ref()
                    .is_some_and(|r| r.status == crate::sources::SourceStatus::Enabled);
                return Ok(url.map_or(Value::Null, |url| {
                    json!({"workflowId":id,"url":url,"absoluteUrl":true,"armed":armed,
                        "createdAt":row.and_then(|r|iso(r.created).ok())})
                }));
            }
            let Some(path) = e.webhook_path(id).await? else {
                return Ok(Value::Null);
            };
            let origin = self
                .options
                .public_url
                .as_deref()
                .unwrap_or("")
                .trim_end_matches('/');
            let path = format!("{origin}{}{path}", self.options.prefix);
            return Ok(
                json!({"workflowId":id,"url":path,"absoluteUrl":!origin.is_empty(),
                "armed":!e.parked().await?.contains(id),"createdAt":self.started}),
            );
        }
        self.write(ctx, id)?;
        Ok(match field {
            "testStep" => {
                let run = e.test_step(id, text(a, "stepId")?).await?;
                let run = self.wait(&run.id).await?;
                let step = run.steps.last();
                let open = !run.status.terminal() && !run.paused();
                let error = run.error.as_deref().or(open
                    .then_some("The test is still running. The run history will show its result"));
                let ms = run
                    .finished_at
                    .unwrap_or(e.store.now_ms().await?)
                    .saturating_sub(run.fired_at);
                // An unknown outcome is not the failure of the step.
                let unknown = step.map(|s| s.status) == Some(crate::StepStatus::Indeterminate);
                let status = if unknown {
                    json!("INDETERMINATE")
                } else {
                    json!(run.status)
                };
                json!({"runId":run.id,"status":status,"durationMs":ms.min(i32::MAX as u64),
                    "error":error,"errorName":step.and_then(|s|s.error_name.as_ref()),"output":step.map(|s|&s.output)})
            }
            "cancelTriggerTest" => json!(e.previews.cancel(id)),
            "pollNow" if e.piece_trigger(id).is_some() => {
                e.poll_now(id).await?;
                json!(true)
            }
            "testTrigger" | "pollNow" => {
                let sample = if let Some(v) = a.get("payload").filter(|v| !v.is_null()) {
                    v.clone()
                } else {
                    match kind {
                        "manual" => json!({}),
                        "schedule" => {
                            Schedule::parse(&trigger.unwrap().config)?.payload(now, now)?
                        }
                        _ if e.piece_trigger(id).is_some() => {
                            let found = e.test_hook(id).await?;
                            match found {
                                Value::Array(items) => {
                                    items.into_iter().next().unwrap_or(Value::Null)
                                }
                                sample => sample,
                            }
                        }
                        _ if field == "testTrigger"
                            && (kind == "webhook" || trigger.is_some_and(crate::events::kind)) =>
                        {
                            let timeout = a["timeoutSeconds"].as_u64().unwrap_or(30).clamp(1, 300);
                            e.previews.receive(id, Duration::from_secs(timeout)).await?
                        }
                        _ => bail!("trigger cannot be polled"),
                    }
                };
                if field == "pollNow" {
                    e.fire(id, &format!("schedule/{}", Uuid::new_v4()), sample)
                        .await?;
                    json!(true)
                } else {
                    e.save_sample(id, None, &sample).await?;
                    sample
                }
            }
            _ => bail!("unknown workflow editor request"),
        })
    }
}
