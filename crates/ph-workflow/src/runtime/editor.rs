use super::*;
use crate::{
    CORE, Schedule, Step, Trigger, VersionMatch, Workflow,
    blocks::iso,
    erasure::{began_with, mentions},
    journal::{Job, RUNS, Test},
    redact::Known,
    versions::Fit,
};
use ph_sdk::{GLOBAL, system_models::connection};
use ph_store::Commit;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::oneshot;

/// The outputs of tests, each with the documents that it has data of.
const SAMPLES: &str = "workflow.test.samples";
/// Of earlier versions, which did not record the documents.
const OLD_SAMPLES: &str = "workflow.samples";
/// `documents` is `None` if they are unknown.
pub(crate) struct Sample {
    pub output: Value,
    pub documents: Option<BTreeSet<String>>,
}
/// What a test of a trigger waits for.
pub(crate) enum Webhook {
    /// Something that also starts the workflow.
    Live,
    /// A delivery to the webhook of a draft, which has this configuration.
    Draft(Value),
}
struct Listener {
    token: Uuid,
    hook: Webhook,
    answer: oneshot::Sender<std::result::Result<Value, String>>,
}
#[derive(Default, Clone)]
pub(crate) struct Previews(Arc<Mutex<BTreeMap<String, Listener>>>);
struct Pending<'a>(&'a Previews, String, Uuid);
impl Drop for Pending<'_> {
    fn drop(&mut self) {
        let mut active = self.0.0.lock().unwrap();
        if active.get(&self.1).is_some_and(|l| l.token == self.2) {
            active.remove(&self.1);
        }
    }
}
impl Previews {
    pub(crate) fn deliver(&self, flow: &str, payload: Value) {
        self.answer(flow, Ok(payload));
    }
    /// Something arrived that starts no run.
    pub(crate) fn refuse(&self, flow: &str, reason: &str) {
        self.answer(flow, Err(format!("failed: {reason}")));
    }
    /// Whether a test waited for it.
    fn answer(&self, flow: &str, answer: std::result::Result<Value, String>) -> bool {
        let listener = self.0.lock().unwrap().remove(flow);
        let waited = listener.is_some();
        if let Some(listener) = listener {
            let _ = listener.answer.send(answer);
        }
        waited
    }
    /// The configuration of the webhook that a test of a draft waits for.
    pub(crate) fn webhook(&self, flow: &str) -> Option<Value> {
        match &self.0.lock().unwrap().get(flow)?.hook {
            Webhook::Draft(config) => Some(config.clone()),
            Webhook::Live => None,
        }
    }
    pub(crate) fn cancel(&self, flow: &str) -> bool {
        self.answer(flow, Err("cancelled".into()))
    }
    pub(super) async fn receive(&self, id: &str, hook: Webhook, limit: Duration) -> Result<Value> {
        let (answer, result) = oneshot::channel();
        let token = Uuid::new_v4();
        let _guard = Pending(self, id.to_owned(), token);
        let listener = Listener {
            token,
            hook,
            answer,
        };
        let before = self.0.lock().unwrap().insert(id.to_owned(), listener);
        if let Some(before) = before {
            let _ = before.answer.send(Err("superseded by a newer test".into()));
        }
        let seconds = limit.as_secs();
        ph_rt::time::timeout(limit, result)
            .await
            .with_context(|| format!("No webhook delivery arrived within {seconds}s"))?
            .unwrap_or_else(|_| Err("cancelled".into()))
            .map_err(|reason| anyhow::anyhow!("Trigger test {reason}"))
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
/// The version that runs a trigger, how it fits and why.
fn version_of(engine: &Engine, t: &Trigger) -> (String, VersionMatch, Option<String>) {
    let fit = engine.trigger_version(t);
    let core = fit.is_none().then_some(VersionMatch::Installed);
    let (version, matched, note) = Fit::parts(fit, &t.piece_version);
    let matched = matched.or(core).unwrap_or(VersionMatch::Exact);
    (version, matched, note)
}
impl Engine {
    /// Show what a running step has reported so far.
    pub(super) fn live(&self, mut run: Run) -> Run {
        let progress = self.progress.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((path, value)) = progress.get(&run.id)
            && let Some(index) = run
                .steps
                .iter()
                .rposition(|s| &s.path == path && s.status == crate::StepStatus::Running)
        {
            run.steps.change(index).output = value.clone();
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
        let flow = self.workflow(flow)?;
        let d = &flow.definition;
        let steps = d.steps.iter().filter(|step| step.piece_name == piece);
        let trigger = d.trigger.iter().filter(|t| t.piece_name == piece);
        let versions = steps.filter_map(|step| self.step_version(step)?.version);
        let versions = versions.chain(trigger.filter_map(|t| self.trigger_version(t)?.version));
        let versions: BTreeSet<_> = versions.collect();
        let installed = self.installed();
        let mut blocks = installed.pieces.iter();
        let node = blocks
            .find(|((name, version), _)| name == piece && versions.contains(version))
            .map(|(_, block)| block);
        let Some(block) = node else {
            return Ok(json!({"ok":true,"detail":"Credential available"}));
        };
        let result = block.check_auth(Some(&secret)).await;
        let result = result.map_err(|e| anyhow::anyhow!("{}", secret.known().text(&e.message)))?;
        let result = secret.known().value(&result);
        let detail = match (&result["ok"], &result["checked"]) {
            (Value::Bool(false), _) => match &result["detail"] {
                Value::Null => json!("The piece refused it"),
                detail => detail.clone(),
            },
            (_, Value::Bool(true)) => json!("The piece accepted this credential"),
            _ => json!("Credential available"),
        };
        Ok(json!({"ok":result["ok"],"detail":detail,"accountLabel":result["label"].as_str()}))
    }
    async fn save_sample(
        &self,
        id: &str,
        step: Option<&str>,
        output: &Value,
        documents: Option<BTreeSet<String>>,
        test: Option<&Run>,
    ) -> Result<()> {
        ensure!(
            serde_json::to_vec(output)?.len() <= self.limits.output_bytes,
            "sample too large"
        );
        let key = crate::digest(&(id, step))?;
        let mut commit = Commit::default();
        if let Some(run) = test {
            // A purge that deletes the test also looks for its sample.
            let row = self.store.get(RUNS, &run.id).await?;
            ensure!(row.value.is_some(), "workflow run not found");
            commit.guard(RUNS, &run.id, row.revision);
        }
        commit
            .put(
                SAMPLES,
                &key,
                json!({"output":output,"documents":documents}),
            )
            .delete(OLD_SAMPLES, key);
        self.store.commit(commit).await?;
        Ok(())
    }
    /// Delete the samples that have data of an erased document.
    pub(crate) async fn discard_samples(&self, document: &str) -> Result<()> {
        for flow in self.flows() {
            let trigger = self.sample(&flow.id, None).await?;
            if trigger.is_some_and(|sample| began_with(&sample.output, document)) {
                let mut batch = Commit::default();
                let steps = flow.definition.steps.iter().map(|step| Some(&step.id));
                for step in [None].into_iter().chain(steps) {
                    let key = crate::digest(&(&flow.id, step))?;
                    batch.delete(SAMPLES, &key).delete(OLD_SAMPLES, key);
                }
                self.store.commit(batch).await?;
            }
        }
        for namespace in [SAMPLES, OLD_SAMPLES] {
            let mut after = None;
            loop {
                let rows = self.store.scan(namespace, "", after.as_deref(), 64).await?;
                let last = rows.len() < 64;
                let mut batch = Commit::default();
                for row in rows {
                    let recorded = row.value["documents"].as_array();
                    let has = match recorded.filter(|_| namespace == SAMPLES) {
                        Some(documents) => documents.iter().any(|id| id == document),
                        None => mentions(&row.value, document),
                    };
                    if has {
                        batch.guard(namespace, &row.key, row.revision);
                        batch.delete(namespace, &row.key);
                    }
                    after = Some(row.key);
                }
                if !batch.changes.is_empty() {
                    self.store.commit(batch).await?;
                }
                if last {
                    break;
                }
            }
        }
        Ok(())
    }
    pub(crate) async fn sample(&self, id: &str, step: Option<&str>) -> Result<Option<Sample>> {
        let key = crate::digest(&(id, step))?;
        if let Some(mut row) = self.store.get(SAMPLES, &key).await?.value {
            return Ok(Some(Sample {
                output: row["output"].take(),
                documents: serde_json::from_value(row["documents"].take())?,
            }));
        }
        let old = self.store.get(OLD_SAMPLES, &key).await?.value;
        Ok(old.map(|output| Sample {
            output,
            documents: None,
        }))
    }
    /// The samples of the trigger (`None`) and of the steps.
    async fn samples<'a>(&self, flow: &'a Workflow) -> Result<Vec<(Option<&'a Step>, Sample)>> {
        let mut found = vec![];
        let steps = flow.definition.steps.iter().map(Some);
        for step in [None].into_iter().chain(steps) {
            let id = step.map(|s| s.id.as_str());
            if let Some(sample) = self.sample(&flow.id, id).await? {
                found.push((step, sample));
            }
        }
        Ok(found)
    }
    /// Start a run of one step, with the latest samples as its input. Use
    /// [`Self::wait`] for the result.
    pub async fn test_step(&self, flow: &str, step: &str) -> Result<Run> {
        let definition = self.workflow(flow)?;
        let samples = self.samples(&definition).await?;
        self.test_step_with(flow, step, samples).await
    }
    async fn test_step_with(
        &self,
        flow: &str,
        step: &str,
        samples: Vec<(Option<&Step>, Sample)>,
    ) -> Result<Run> {
        let definition = self.workflow(flow)?;
        let selected = definition.test_definition(step)?;
        self.block(&selected.definition.steps[0])?
            .validate(flow, &selected.definition.steps[0])?;
        let mut trigger = Value::Null;
        let mut outputs = json!({});
        let mut documents = Some(BTreeSet::new());
        for (step, sample) in samples {
            match step {
                None => trigger = sample.output,
                Some(step) => outputs[&step.key] = json!({"output":sample.output}),
            }
            documents = documents
                .zip(sample.documents)
                .map(|(known, more)| &known | &more);
        }
        let test = Test {
            flow: definition,
            step: step.to_owned(),
            outputs,
            documents,
            person: None,
        };
        self.preview(trigger, test).await
    }
    /// The output of a finished test is the sample for the tests of later
    /// steps. The values that it stored were its own.
    pub(crate) async fn keep_test(&self, job: &Job) -> Result<()> {
        let run = &job.entry.run;
        self.clear_values(&run.workflow_id, Some(&run.id)).await?;
        if run.tests_draft() {
            // The document will name the run, and the run has the output.
            return Ok(());
        }
        if let Some(s) = run
            .steps
            .last()
            .filter(|s| s.status == crate::StepStatus::Succeeded)
        {
            let documents = self.documents_of(run).await?;
            // Like the history, a sample is without secrets.
            let output = job.known.value(&s.output);
            self.save_sample(
                &run.workflow_id,
                Some(&s.step_id),
                &output,
                documents,
                Some(run),
            )
            .await?;
        }
        Ok(())
    }
}
impl RuntimeGraph {
    pub(super) async fn access_denial(&self, id: &str) -> Result<Value> {
        if let (Some(docs), true) = (&self.engine.documents, self.engine.is_document(id)) {
            return Ok(json!(docs.denial_of(id).await?));
        }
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
    /// The workflows whose credentials the caller may use.
    fn executable<'a>(&'a self, ctx: &'a RequestContext) -> impl Iterator<Item = &'a Workflow> {
        let flows = self.engine.flows.values().map(Arc::as_ref);
        flows.filter(|flow| executes(ctx, &flow.id))
    }
    pub(super) async fn connections(&self, ctx: &RequestContext) -> Result<Value> {
        let mut found = BTreeMap::new();
        for flow in self.executable(ctx) {
            for (id, piece) in self.bindings(flow) {
                let oauth = self.engine.oauth.as_ref().and_then(|m| m.connection(id));
                let secrets = &self.engine.secrets;
                let ok = secrets.resolve(&flow.id, piece, id).await.is_ok();
                // A workflow that may use it says more than one that may not.
                if !ok && found.contains_key(id) {
                    continue;
                }
                let stat = self.vault.stat(id).await.ok();
                // Its label is for those who may use it.
                let stat = stat.filter(|s| ok || s.owned_by(Some(&flow.id)));
                let name = oauth
                    .map(|c| c.name.as_str())
                    .or_else(|| stat.as_ref().and_then(|s| s.label.as_deref()))
                    .unwrap_or(piece);
                let mut status = if ok { "ACTIVE" } else { "MISSING" };
                // The next refresh cannot work, also if the token still does.
                if let (Some(manager), Some(c)) = (&self.engine.oauth, oauth)
                    && manager.is_refused(c).await
                {
                    status = "ERROR";
                }
                found.insert(
                    id,
                    json!({"id":id,"name":name,"connectorId":piece,"authType":if oauth.is_some(){"OAUTH2"}else{"SECRET"},
                    "status":status}),
                );
            }
        }
        let mut found = found.into_values().collect::<Vec<_>>();
        if let Some(docs) = &self.engine.documents {
            let filter = ph_sdk::Filter {
                branch: Some("main".into()),
                document_type: Some(connection::ID.into()),
                ..Default::default()
            };
            for doc in ctx.find(&filter).await? {
                // The signed policy can hide only this part.
                let state = doc.state.get(GLOBAL).filter(|state| state.is_object());
                let Some(state) = state.filter(|_| docs.covers(&doc.header.id)) else {
                    continue;
                };
                found.push(json!({"id":doc.header.id,"name":state["name"],
                    "connectorId":state["connectorId"],"authType":state["authType"],
                    "status":state["status"],"accountLabel":state["accountLabel"]}));
            }
        }
        Ok(json!(found))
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
        let mut refused = None;
        for flow in self.executable(ctx) {
            if let Some((_, piece)) = self.bindings(flow).find(|(x, _)| *x == id) {
                match self.engine.check_credential(&flow.id, piece, id).await {
                    Ok(result) => return Ok(result),
                    // Another workflow can have the right to use it.
                    Err(error) => refused = refused.or(Some(error)),
                }
            }
        }
        if let Some(error) = refused {
            return Ok(json!({"ok":false,"detail":error.to_string()}));
        }
        let Some(docs) = &self.engine.documents else {
            bail!("no connection with this identifier");
        };
        let doc = docs.connection(id, Some(&ctx.subject)).await?;
        let id = &doc.header.id;
        // A check writes its result to the connection.
        ensure!(ctx.authorize(id, Right::Write).await?, Fault::FORBIDDEN);
        let checked = self.engine.check_connection(id).await?;
        Ok(json!({"ok":checked.ok,"detail":checked.detail,"accountLabel":checked.label}))
    }
    /// The result of a step test. It waits for the run.
    pub(super) async fn tested(
        &self,
        ctx: &RequestContext,
        run: &str,
        known: &mut runs::Known,
    ) -> Result<Value> {
        let mut run = self.wait(run).await?;
        if !self.sees_data(ctx, &run, known).await? {
            run.error = Some(runs::HIDDEN.into());
            for index in 0..run.steps.len() {
                let step = run.steps.change(index);
                step.output = Value::Null;
                step.error_name = None;
            }
        }
        let step = run.steps.last();
        let open = !run.status.terminal() && !run.paused();
        let error = run
            .error
            .as_deref()
            .or(open.then_some("The test is still running. The run history will show its result"));
        let ms = run
            .finished_at
            .unwrap_or(self.engine.store.now_ms().await?)
            .saturating_sub(run.fired_at);
        // An unknown outcome is not the failure of the step.
        let unknown = step.map(|s| s.status) == Some(crate::StepStatus::Indeterminate);
        let status = if unknown {
            json!("INDETERMINATE")
        } else {
            json!(run.status)
        };
        Ok(
            json!({"runId":run.id,"status":status,"durationMs":ms.min(i32::MAX as u64),
            "error":error,"errorName":step.and_then(|s|s.error_name.as_ref()),"output":step.map(|s|&s.output)}),
        )
    }
    pub(super) fn webhook_record(&self, id: &str, path: &str, armed: bool) -> Value {
        let origin = self.options.public_url.as_deref().unwrap_or_default();
        let origin = origin.trim_end_matches('/');
        let url = format!("{origin}{}{path}", self.options.prefix);
        json!({"workflowId":id,"url":url,"absoluteUrl":!origin.is_empty(),"armed":armed,
            "createdAt":self.started})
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
            for flow in e.flows() {
                let Some(t) = &flow.definition.trigger else {
                    continue;
                };
                if !self.reads(ctx, &flow.id).await? {
                    continue;
                }
                let (version, matched, note) = version_of(e, t);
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
                        "pieceVersion":version,"pieceSource":"local","versionMatch":matched,"versionNote":note,"status":status,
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
                let missing = matched == VersionMatch::Missing;
                let status = match parked.contains(&flow.id) {
                    true => "PARKED",
                    false if missing => "ERROR",
                    false => "ENABLED",
                };
                states.push(json!({"workflowId":flow.id,"pieceName":t.piece_name,"triggerName":t.trigger_name,
                    "lastError":note.as_ref().filter(|_| missing),"intervalMs":interval,"nextPollAt":next.map(iso).transpose()?,"consecutiveFailures":0,"renewFailures":0,
                    "pieceVersion":version,"pieceSource":"local","versionMatch":matched,"versionNote":note,
                    "status":status}));
            }
            for (flow, reason) in e.refused() {
                let Some(t) = &flow.definition.trigger else {
                    continue;
                };
                if self.reads(ctx, &flow.id).await? {
                    let (version, matched, note) = version_of(e, t);
                    states.push(json!({"workflowId":flow.id,"pieceName":t.piece_name,"triggerName":t.trigger_name,
                        "pieceVersion":version,"pieceSource":"local","versionMatch":matched,"versionNote":note,"status":"ERROR",
                        "intervalMs":0,"lastError":reason,"consecutiveFailures":0,"renewFailures":0}));
                }
            }
            return Ok(json!(states));
        }
        let id = text(a, "workflowId")?;
        // The address of a webhook is all that somebody needs to start a run.
        self.starts(ctx, id).await?;
        if e.is_document(id) {
            match field {
                "cancelTriggerTest" => return Ok(json!(e.previews.cancel(id))),
                // The published version can have another trigger.
                "webhookEndpoint"
                    if e.flow(id).is_none()
                        || (e.piece_trigger(id).is_none()
                            && e.webhook_path(id).await?.is_none()) =>
                {
                    return self.draft_webhook(ctx, id).await;
                }
                // Nothing runs, so there is nothing to poll.
                "pollNow" if e.flow(id).is_none() => return Ok(json!(false)),
                "testStep" => {
                    return self.test_draft_step(ctx, id, text(a, "stepId")?).await;
                }
                "testTrigger" => return self.test_draft_trigger(ctx, id, a).await,
                _ => {}
            }
        }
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
            let armed = !e.parked().await?.contains(id);
            return Ok(self.webhook_record(id, &path, armed));
        }
        Ok(match field {
            "testStep" => {
                let mut known = runs::Known::new();
                let mut samples = vec![];
                for (step, sample) in e.samples(&flow).await? {
                    if self
                        .sees_documents(ctx, sample.documents.as_ref(), &mut known)
                        .await?
                    {
                        samples.push((step, sample));
                    }
                }
                let run = e.test_step_with(id, text(a, "stepId")?, samples).await?;
                self.tested(ctx, &run.id, &mut known).await?
            }
            "cancelTriggerTest" => json!(e.previews.cancel(id)),
            "pollNow" if e.parked().await?.contains(id) => json!(false),
            "pollNow" if e.piece_trigger(id).is_some() => {
                e.poll_now(id).await?;
                json!(true)
            }
            "testTrigger" | "pollNow" => {
                let mut documents = BTreeSet::new();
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
                            let timeout = Duration::from_secs(timeout);
                            let event = e.previews.receive(id, Webhook::Live, timeout).await?;
                            if trigger.is_some_and(crate::events::kind) {
                                documents.extend(crate::events::documents(&event));
                                ensure!(
                                    self.sees_documents(
                                        ctx,
                                        Some(&documents),
                                        &mut Default::default()
                                    )
                                    .await?,
                                    "The event is about a document that you cannot read"
                                );
                            }
                            event
                        }
                        _ => bail!("trigger cannot be polled"),
                    }
                };
                if field == "pollNow" {
                    e.fire(id, &format!("schedule/{}", Uuid::new_v4()), sample)
                        .await?;
                    json!(true)
                } else {
                    let sample = Known::default().value(&sample);
                    e.save_sample(id, None, &sample, Some(documents), None)
                        .await?;
                    sample
                }
            }
            _ => bail!("unknown workflow editor request"),
        })
    }
}
