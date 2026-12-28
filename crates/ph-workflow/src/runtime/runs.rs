use super::*;
use crate::{
    CORE, Definition, Resolution, StepRecord, VersionMatch, WaitKind,
    blocks::iso,
    history::{ANSWER, Detail, View},
    index::{Feed, List, Place},
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD as B64};
use std::collections::{BTreeMap, BTreeSet};

pub(super) const HIDDEN: &str =
    "This run has data of a document that you cannot read, so only its status is shown";

/// `path` is empty for a step outside loops.
fn step_record(s: &StepRecord, path: Option<&str>) -> Result<Value> {
    let matched = match s.version_match {
        None if s.piece_name == CORE => VersionMatch::Installed,
        matched => matched.unwrap_or(VersionMatch::Exact),
    };
    Ok(json!({
        "stepId":s.step_id,"stepKey":s.key,"key":s.key,"path":path,
        "pieceName":s.piece_name,"blockName":s.block_name,"pieceVersion":s.piece_version,
        "pieceSource":"local","versionMatch":matched,"versionNote":s.version_note,"status":s.status,"input":s.input,"output":s.output,
        "port":s.port,"error":s.error,"errorName":s.error_name,
        "startedAt":iso(s.started_at)?,"endedAt":s.ended_at.map(iso).transpose()?
    }))
}
/// Whether a router with these settings has this port. An expression gives the
/// branches only in a run, so there each number can be one.
fn routes(config: &Value, port: &str) -> bool {
    let Some(number) = port.strip_prefix("branch_") else {
        return matches!(port, "otherwise" | "error");
    };
    if !number.starts_with(|c: char| matches!(c, '1'..='9'))
        || !number.bytes().all(|b| b.is_ascii_digit())
    {
        return false;
    }
    match &config["branches"] {
        Value::Null => false,
        Value::Array(branches) => number.parse::<usize>().is_ok_and(|n| n <= branches.len()),
        _ => true,
    }
}
impl View {
    /// `unused` has the edges that this run can never take.
    fn runtime_record(&self, unused: &[String]) -> Result<Value> {
        let run = &self.run;
        let mut steps = vec![];
        for step in &run.steps {
            let path = (!step.is_own()).then_some(step.path.as_str());
            steps.push(step_record(step, path)?);
            if step.is_own() && step.is_core_loop() {
                let body = format!("{}[", step.path);
                let last = self.latest.iter().filter(|s| s.path.starts_with(&body));
                for step in last {
                    steps.push(step_record(step, None)?);
                }
            }
        }
        let mut waits = vec![];
        for wait in run.waitpoints.iter().chain(&run.waiting) {
            if wait.kind != WaitKind::Retry {
                let other = self.waited.iter().find(|step| wait.is_of(step));
                let step = other.map_or_else(|| wait.step(run), Ok)?;
                waits.push(wait.record_of(run, step)?);
            }
        }
        let name = if run.workflow_name.is_empty() {
            &run.workflow_id
        } else {
            &run.workflow_name
        };
        let shown = run.steps.iter().chain(&self.latest);
        let fallbacks = shown.filter(|s| s.version_match == Some(VersionMatch::Fallback));
        let fallbacks: BTreeSet<_> = fallbacks
            .map(|s| {
                let (key, version) = (&s.key, &s.piece_version);
                format!("Step \"{key}\" ran {version}, a fallback for the version it pins")
            })
            .collect();
        let warnings: Vec<_> = fallbacks.iter().chain(unused).collect();
        let error_name = run.error_name.as_ref().or(self.error_name.as_ref());
        Ok(json!({
            "id":run.id,"runId":run.id,"workflowId":run.workflow_id,"workflowName":name,
            "workflowVersion":run.workflow_version.max(1),
            "triggerKind":run.trigger_kind,"triggerPayload":run.trigger,"status":run.status,
            "error":run.error,"errorName":error_name,
            "startedAt":iso(run.fired_at)?,"endedAt":run.finished_at.map(iso).transpose()?,
            "rerunOf":run.previous,"warnings":warnings.len(),"warningNotes":warnings,"steps":steps,"waitpoints":waits,
            "iterationsTotal":self.iterations
        }))
    }
}
impl Run {
    /// The answer of the runtime schema, with all steps that this value has. It
    /// has no warnings about the edges of the workflow.
    pub fn runtime_record(&self) -> Result<Value> {
        View::of(self.clone()).runtime_record(&[])
    }
    fn cursor(&self) -> Result<String> {
        Ok(B64.encode(serde_json::to_vec(&(iso(self.fired_at)?, &self.id))?))
    }
}
fn decode(s: &str) -> Result<(u64, String)> {
    ensure!(s.len() <= 4096, "Invalid runs cursor");
    let (time, id): (String, String) = serde_json::from_slice(&B64.decode(s)?)?;
    Ok((
        chrono::DateTime::parse_from_rfc3339(&time)?
            .timestamp_millis()
            .try_into()?,
        id,
    ))
}

/// Which documents the caller can read, for the time of one request.
pub(super) type Known = BTreeMap<String, bool>;
/// The edges that no run can take, by the ID and the revision of the workflow.
type Unused = BTreeMap<(String, String), Vec<String>>;
async fn opens(ctx: &RequestContext, id: &str, known: &mut Known) -> Result<bool> {
    if let Some(answer) = known.get(id) {
        return Ok(*answer);
    }
    let answer = ctx.can_open(id).await?;
    known.insert(id.to_owned(), answer);
    Ok(answer)
}

impl RuntimeGraph {
    /// Whether the caller may see the data of these documents. Data of unknown
    /// documents is only for administrators.
    pub(super) async fn sees_documents(
        &self,
        ctx: &RequestContext,
        documents: Option<&BTreeSet<String>>,
        known: &mut Known,
    ) -> Result<bool> {
        if ctx.is_operator()? {
            return Ok(true);
        }
        let Some(documents) = documents else {
            return Ok(false);
        };
        for id in documents {
            if !opens(ctx, id, known).await? {
                return Ok(false);
            }
        }
        Ok(true)
    }
    /// The workflow is not checked here. A caller must have read `run` before,
    /// because the documents are recorded before the run gets their data.
    pub(super) async fn sees_data(
        &self,
        ctx: &RequestContext,
        run: &Run,
        known: &mut Known,
    ) -> Result<bool> {
        let documents = self.engine.documents_of(run).await?;
        if !self.sees_documents(ctx, documents.as_ref(), known).await? {
            return Ok(false);
        }
        if run.fired_from_outside() && !ctx.is_operator()? {
            // Whoever started the run chose these names, so they need not be
            // documents.
            for id in crate::events::documents(&run.trigger) {
                if !opens(ctx, &id, known).await? && ctx.is_document(&id).await? {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }
    async fn may_see(&self, ctx: &RequestContext, run: &Run, known: &mut Known) -> Result<bool> {
        Ok(self.reads(ctx, &run.workflow_id).await? && self.sees_data(ctx, run, known).await?)
    }
    /// A sentence of TypeScript for each edge on a port that its block never
    /// takes. The steps behind such an edge do not run, and the run can succeed.
    fn unused_edges(&self, flow: &Definition) -> Vec<String> {
        let mut notes = vec![];
        for edge in &flow.edges {
            let trigger = flow.trigger.as_ref().filter(|t| t.id == edge.from);
            let step = |id: &str| flow.steps.iter().find(|step| step.id == id);
            let (key, block, config) = if let Some(t) = trigger {
                let block = [&*t.piece_name, &*t.piece_version, &*t.trigger_name];
                ("trigger", block, &Value::Null)
            } else if let Some(s) = step(&edge.from) {
                let block = [&*s.piece_name, &*s.piece_version, &*s.action_name];
                (&*s.key, block, &s.config)
            } else {
                continue;
            };
            let [piece, version, name] = block;
            let kind = if trigger.is_some() {
                "trigger"
            } else {
                "action"
            };
            let port = &edge.port;
            let takes = match (piece, name, kind) {
                (CORE, "router", "action") => Some(routes(config, port)),
                _ => {
                    let ports = self.ports([piece, version, name, kind]);
                    ports.map(|ports| ports.contains(port))
                }
            };
            if takes == Some(false) {
                let target = step(&edge.to).map_or("trigger", |step| step.key.as_str());
                let note = format!(
                    "Edge from \"{key}\" to \"{target}\" leaves on port \"{port}\", which {piece}@{version} {kind} \"{name}\" never takes"
                );
                // Two edges can differ only in their conditions.
                if !notes.contains(&note) {
                    notes.push(note);
                }
            }
        }
        notes
    }
    /// The answer of the runtime schema for a run that the caller may see. As in
    /// TypeScript, only a run that waits or ended has warnings about its edges.
    /// A run whose definition the store no longer has gets none.
    async fn record(&self, view: &View, unused: &mut Unused) -> Result<Value> {
        let run = &view.run;
        if run.test_step.is_some() || !(run.status.terminal() || run.paused()) {
            return view.runtime_record(&[]);
        }
        let key = (run.workflow_id.clone(), run.revision.clone());
        if let Some(notes) = unused.get(&key) {
            return view.runtime_record(notes);
        }
        let flow = self.engine.pinned(run).await?;
        let notes = flow.map(|flow| self.unused_edges(&flow.definition));
        let notes = notes.unwrap_or_default();
        let record = view.runtime_record(&notes);
        unused.insert(key, notes);
        record
    }
    /// A run, if the caller may see it.
    async fn visible(
        &self,
        ctx: &RequestContext,
        id: &str,
        detail: Detail,
        budget: &mut usize,
        known: &mut Known,
    ) -> Result<Option<View>> {
        let before = *budget;
        let Some(mut view) = self.engine.view(id, detail, budget).await? else {
            return Ok(None);
        };
        view.run = self.engine.live(view.run);
        if !self.may_see(ctx, &view.run, known).await? {
            *budget = before;
            return Ok(None);
        }
        view.shrink_run(budget)?;
        Ok(Some(view))
    }
    /// The answer for a run that the caller must not see is the same as for one
    /// that does not exist. The run has no steps.
    pub(super) async fn run_to_change(
        &self,
        ctx: &RequestContext,
        id: &str,
        what: Change,
    ) -> Result<Run> {
        let run = self.engine.find(id).await?;
        let run = run.context("workflow run not found")?;
        ensure!(
            self.may_see(ctx, &run, &mut Known::new()).await?,
            "workflow run not found"
        );
        ensure!(
            self.may(ctx, &run.workflow_id, what).await?,
            Fault::FORBIDDEN
        );
        Ok(run)
    }
    /// The state of a run after the time that a request may wait for it.
    pub(super) async fn result(&self, ctx: &RequestContext, id: &str) -> Result<Value> {
        let settled = |run: &Run| run.status.terminal() || run.paused();
        let _ = self.engine.watch(id, self.limit(), settled).await?;
        self.shown(ctx, id).await
    }
    /// The result of an action. The workflow can have read documents that the
    /// caller may not read.
    pub(super) async fn shown(&self, ctx: &RequestContext, id: &str) -> Result<Value> {
        let mut budget = ANSWER;
        let view = self.engine.view(id, Detail::Iterations, &mut budget);
        let mut view = view.await?.context("workflow run not found")?;
        if !self.sees_data(ctx, &view.run, &mut Known::new()).await? {
            let run = &mut view.run;
            run.trigger = Value::Null;
            run.steps.clear();
            run.waiting = None;
            run.waitpoints.clear();
            run.error = Some(HIDDEN.into());
            run.error_name = None;
            view.error_name = None;
            view.iterations = None;
            view.shrink_run(&mut budget)?;
            return view.runtime_record(&[]);
        }
        view.shrink_run(&mut budget)?;
        self.record(&view, &mut Unused::new()).await
    }
    /// Whether the caller can read the workflow of a run, and it is in the
    /// requested drive. A document can have moved since the run.
    async fn wants(&self, ctx: &RequestContext, run: &Place, drive: Option<&str>) -> Result<bool> {
        if !self.reads(ctx, &run.workflow_id).await? {
            return Ok(false);
        }
        let Some(drive) = drive else { return Ok(true) };
        if self.engine.entry(&run.workflow_id).is_none() {
            return Ok(run.drive_id.as_deref() == Some(drive));
        }
        Ok(ctx.can_open(drive).await?
            && self.engine.drives(&run.workflow_id).await?.contains(drive))
    }
    /// The runs that the filters of a list choose. None for a caller who can see
    /// no run.
    async fn matching(
        &self,
        ctx: &RequestContext,
        list: List,
        a: &Value,
        end: Option<(u64, String)>,
    ) -> Result<Option<Feed>> {
        if !self.sees_anything(ctx) {
            return Ok(None);
        }
        let kinds = a["excludeTriggerKinds"].as_array();
        let mut runs = self.engine.groups(list, a["workflowId"].as_str()).await?;
        // For each workflow, whether its runs are in the answer.
        let mut wanted = BTreeMap::new();
        for group in std::mem::take(&mut runs.groups) {
            let place = &group.place;
            if kinds.is_some_and(|kinds| kinds.iter().any(|v| v == &place.trigger_kind)) {
                continue;
            }
            let scope = (place.workflow_id.clone(), place.drive_id.clone());
            let want = match wanted.get(&scope) {
                Some(want) => *want,
                None => self.wants(ctx, place, a["driveId"].as_str()).await?,
            };
            wanted.insert(scope, want);
            if want {
                runs.groups.push(group);
            }
        }
        runs.feed(end).await.map(Some)
    }
    /// Only the runs of one page are read, and those before its end that the
    /// caller must not see. The cursor uses the same timestamp and id pair as
    /// the TypeScript runtime.
    pub(super) async fn runs(&self, ctx: &RequestContext, field: &str, a: &Value) -> Result<Value> {
        // One answer for each document of this request.
        let mut known = Known::new();
        let mut budget = ANSWER;
        let mut unused = Unused::new();
        if field == "run" {
            let (id, detail) = (text(a, "id")?, Detail::Iterations);
            let view = self.visible(ctx, id, detail, &mut budget, &mut known);
            return match view.await? {
                Some(view) => self.record(&view, &mut unused).await,
                None => Ok(Value::Null),
            };
        }
        if let Some(id) = a["workflowId"].as_str() {
            ensure!(self.reads(ctx, id).await?, super::hidden());
        }
        let paging = field == "runsPage";
        let size = match field {
            "runsPage" => &a["paging"]["limit"],
            "waitingRuns" => &a["first"],
            _ => &a["limit"],
        }
        .as_i64()
        .unwrap_or(match field {
            "runsPage" => 25,
            "waitingRuns" => 50,
            _ => 100,
        })
        .clamp(1, if paging { 100 } else { 1000 }) as usize;
        let cursor = a["paging"]["cursor"]
            .as_str()
            .map(decode)
            .transpose()
            .context("Invalid runs cursor")?;
        let list = match field {
            "waitingRuns" => List::Waiting,
            _ => List::All,
        };
        let paged = cursor.is_some();
        let mut runs = self.matching(ctx, list, a, cursor).await?;
        // Neither the size of the page nor its cursor counts a hidden run. As in
        // TypeScript, a list leaves out the steps of loop bodies.
        let mut page = vec![];
        while page.len() <= size
            && let Some(runs) = &mut runs
            && let Some(place) = runs.next().await?
        {
            let view = self.visible(ctx, &place.id, Detail::Own, &mut budget, &mut known);
            if let Some(view) = view.await?
                && (field != "waitingRuns" || view.run.waiting.is_some())
            {
                page.push(view);
            }
        }
        let more = page.len() > size;
        page.truncate(size);
        let next = page.last().map(|view| view.run.cursor()).transpose()?;
        let mut rows = vec![];
        for view in &page {
            rows.push(self.record(view, &mut unused).await?);
        }
        if paging {
            Ok(json!({"items":rows,"hasPreviousPage":paged,"hasNextPage":more,"cursor":next}))
        } else {
            Ok(json!(rows))
        }
    }
    pub(super) async fn resolve_waitpoint(&self, ctx: &RequestContext, a: &Value) -> Result<Value> {
        let id = text(a, "waitpointId")?;
        let run = if self.sees_anything(ctx) {
            self.engine.waiting_for(id).await?
        } else {
            None
        };
        let visible = match &run {
            Some(run) => {
                self.reads(ctx, &run.workflow_id).await?
                    && self.sees_data(ctx, run, &mut Known::new()).await?
            }
            None => false,
        };
        let run = run
            .filter(|_| visible)
            .context("pending waitpoint not found")?;
        ensure!(
            self.may(ctx, &run.workflow_id, Change::Decide).await?,
            Fault::FORBIDDEN
        );
        let approved = a["approved"].as_bool().context("missing decision")?;
        let payload = json!({"body":{"approved":approved,"reason":a["reason"],"decidedBy":ctx.subject.address},
            "queryParams":{"action":if approved{"approve"}else{"disapprove"}},"headers":{}});
        let resumed = self.engine.resume(&run.id, id, payload).await?;
        let w = resumed
            .waitpoints
            .iter()
            .find(|w| w.waitpoint_id == id && w.resolution == Some(Resolution::Consumed))
            .context("decision not persisted")?;
        let step = self.engine.waited_step(&resumed.id, w).await?;
        w.record_of(&resumed, &step)
    }
}
