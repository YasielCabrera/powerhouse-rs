use super::*;
use crate::{Resolution, StepRecord, StepStatus, WaitKind, blocks::iso};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD as B64};
use std::collections::{BTreeMap, BTreeSet};

pub(super) const HIDDEN: &str =
    "This run has data of a document that you cannot read, so only its status is shown";

fn step_record(s: &StepRecord) -> Result<Value> {
    Ok(json!({
        "stepId":s.step_id,"stepKey":s.key,"key":s.key,"path":(s.path!=s.step_id).then_some(&s.path),
        "pieceName":s.piece_name,"blockName":s.block_name,"pieceVersion":s.piece_version,
        "pieceSource":"local","versionMatch":"exact","status":s.status,"input":s.input,"output":s.output,
        "port":s.port,"error":s.error,"errorName":s.error_name,
        "startedAt":iso(s.started_at)?,"endedAt":s.ended_at.map(iso).transpose()?
    }))
}
impl Run {
    pub fn runtime_record(&self) -> Result<Value> {
        let steps = self
            .steps
            .iter()
            .map(step_record)
            .collect::<Result<Vec<_>>>()?;
        let waits = self
            .waitpoints
            .iter()
            .chain(&self.waiting)
            .filter(|w| w.kind != WaitKind::Retry)
            .map(|w| w.record(self))
            .collect::<Result<Vec<_>>>()?;
        let failed = self
            .steps
            .iter()
            .rev()
            .find(|s| matches!(s.status, StepStatus::Failed | StepStatus::Indeterminate));
        let name = if self.workflow_name.is_empty() {
            &self.workflow_id
        } else {
            &self.workflow_name
        };
        let iterations = self
            .steps
            .iter()
            .filter_map(|s| s.output.get("iterations").and_then(Value::as_array))
            .map(Vec::len)
            .sum::<usize>();
        Ok(json!({
            "id":self.id,"runId":self.id,"workflowId":self.workflow_id,"workflowName":name,
            "workflowVersion":self.workflow_version.max(1),
            "triggerKind":self.trigger_kind,"triggerPayload":self.trigger,"status":self.status,
            "error":self.error,"errorName":self.error_name.as_deref().or_else(||failed?.error_name.as_deref()),
            "startedAt":iso(self.fired_at)?,"endedAt":self.finished_at.map(iso).transpose()?,
            "rerunOf":self.previous,"warnings":0,"warningNotes":[],"steps":steps,"waitpoints":waits,
            "iterationsTotal":(iterations>0).then_some(iterations)
        }))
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
    /// A run, if the caller may see it.
    async fn visible(
        &self,
        ctx: &RequestContext,
        id: &str,
        known: &mut Known,
    ) -> Result<Option<Run>> {
        let Some(run) = self.engine.find(id).await? else {
            return Ok(None);
        };
        let run = self.engine.live(run);
        let visible =
            self.reads(ctx, &run.workflow_id).await? && self.sees_data(ctx, &run, known).await?;
        Ok(visible.then_some(run))
    }
    /// The answer for a run that the caller must not see is the same as for one
    /// that does not exist.
    pub(super) async fn run_to_change(
        &self,
        ctx: &RequestContext,
        id: &str,
        what: Change,
    ) -> Result<Run> {
        let run = self.visible(ctx, id, &mut Known::new()).await?;
        let run = run.context("workflow run not found")?;
        ensure!(
            self.may(ctx, &run.workflow_id, what).await?,
            Fault::FORBIDDEN
        );
        Ok(run)
    }
    pub(super) async fn result(&self, ctx: &RequestContext, id: &str) -> Result<Value> {
        self.shown(ctx, self.wait(id).await?).await
    }
    /// The result of an action. The workflow can have read documents that the
    /// caller may not read.
    pub(super) async fn shown(&self, ctx: &RequestContext, mut run: Run) -> Result<Value> {
        if !self.sees_data(ctx, &run, &mut Known::new()).await? {
            run.trigger = Value::Null;
            run.steps.clear();
            run.waiting = None;
            run.waitpoints.clear();
            run.error = Some(HIDDEN.into());
            run.error_name = None;
        }
        run.runtime_record()
    }
    /// Whether the caller can read the workflow of a run, and it is in the
    /// requested drive. A document can have moved since the run.
    async fn wants(&self, ctx: &RequestContext, run: &Run, drive: Option<&str>) -> Result<bool> {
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
    /// Only the keys of the matching runs and one page of runs are in memory.
    /// The cursor uses the same timestamp and id pair as the TypeScript runtime.
    pub(super) async fn runs(&self, ctx: &RequestContext, field: &str, a: &Value) -> Result<Value> {
        // One answer for each document of this request.
        let mut known = Known::new();
        if field == "run" {
            let run = self.visible(ctx, text(a, "id")?, &mut known).await?;
            return run.map_or(Ok(Value::Null), |run| run.runtime_record());
        }
        if let Some(id) = a["workflowId"].as_str() {
            ensure!(self.reads(ctx, id).await?, "workflow not available");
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
        // For each workflow, whether its runs are in the answer.
        let mut wanted = BTreeMap::new();
        let mut keys = vec![];
        let mut after = None;
        while self.sees_anything(ctx) {
            let chunk = self.engine.list(after.as_deref(), 128).await?;
            let done = chunk.len() < 128;
            for run in chunk {
                after = Some(run.id.clone());
                let key = (run.fired_at, run.id.clone());
                if cursor.as_ref().is_some_and(|end| &key >= end)
                    || a["workflowId"]
                        .as_str()
                        .is_some_and(|id| id != run.workflow_id)
                    || a["excludeTriggerKinds"]
                        .as_array()
                        .is_some_and(|kinds| kinds.iter().any(|v| v == &run.trigger_kind))
                    || (field == "waitingRuns" && run.waiting.is_none())
                {
                    continue;
                }
                let scope = (run.workflow_id.clone(), run.drive_id.clone());
                let want = match wanted.get(&scope) {
                    Some(want) => *want,
                    None => self.wants(ctx, &run, a["driveId"].as_str()).await?,
                };
                wanted.insert(scope, want);
                if want {
                    keys.push(key);
                }
            }
            if done {
                break;
            }
        }
        // Neither the size of the page nor its cursor counts a hidden run.
        keys.sort_unstable();
        if field == "waitingRuns" {
            // Whoever waits longest comes first.
            keys.reverse();
        }
        let mut page = vec![];
        while page.len() <= size
            && let Some((_, id)) = keys.pop()
        {
            if let Some(run) = self.visible(ctx, &id, &mut known).await?
                && (field != "waitingRuns" || run.waiting.is_some())
            {
                page.push(run);
            }
        }
        let more = page.len() > size;
        page.truncate(size);
        let next = page.last().map(Run::cursor).transpose()?;
        let rows = page
            .iter()
            .map(Run::runtime_record)
            .collect::<Result<Vec<_>>>()?;
        if paging {
            Ok(
                json!({"items":rows,"hasPreviousPage":cursor.is_some(),"hasNextPage":more,"cursor":next}),
            )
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
        w.record(&resumed)
    }
}
