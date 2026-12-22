use super::*;
use crate::{Resolution, Run, StepRecord, StepStatus, WaitKind, blocks::iso};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD as B64};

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

impl RuntimeGraph {
    /// One bounded store page and one result page in memory. The cursor
    /// uses the same timestamp and id pair as the TypeScript runtime.
    pub(super) async fn runs(&self, ctx: &RequestContext, field: &str, a: &Value) -> Result<Value> {
        if field == "run" {
            let id = text(a, "id")?;
            if !self.engine.contains_run(id).await? {
                return Ok(Value::Null);
            }
            let run = self.engine.get(id).await?;
            return if ctx.can_read(&run.workflow_id) {
                self.engine.live(run).runtime_record()
            } else {
                Ok(Value::Null)
            };
        }
        let paging = field == "runsPage";
        let size = match field {
            "runsPage" => &a["paging"]["limit"],
            "waitingRuns" => &a["first"],
            _ => &a["limit"],
        }
        .as_i64()
        .unwrap_or(if paging { 25 } else { 100 })
        .clamp(1, if paging { 100 } else { 1000 }) as usize;
        let cursor = a["paging"]["cursor"]
            .as_str()
            .map(decode)
            .transpose()
            .context("Invalid runs cursor")?;
        let mut page = std::collections::BTreeMap::new();
        let mut after = None;
        loop {
            let chunk = self.engine.list(after.as_deref(), 128).await?;
            let done = chunk.len() < 128;
            for run in chunk {
                after = Some(run.id.clone());
                let key = (run.fired_at, run.id.clone());
                if cursor.as_ref().is_some_and(|end| &key >= end)
                    || a["workflowId"]
                        .as_str()
                        .is_some_and(|id| id != run.workflow_id)
                    || a["driveId"]
                        .as_str()
                        .is_some_and(|id| Some(id) != run.drive_id.as_deref())
                    || a["excludeTriggerKinds"]
                        .as_array()
                        .is_some_and(|kinds| kinds.iter().any(|v| v == &run.trigger_kind))
                    || (field == "waitingRuns" && run.waiting.is_none())
                    || !ctx.can_read(&run.workflow_id)
                {
                    continue;
                }
                page.insert(key, run);
                if page.len() > size + 1 {
                    page.pop_first();
                }
            }
            if done {
                break;
            }
        }
        let more = page.len() > size;
        if more {
            page.pop_first();
        }
        let next = page
            .first_key_value()
            .map(|(_, run)| run.cursor())
            .transpose()?;
        let rows = page
            .into_values()
            .rev()
            .map(|run| self.engine.live(run).runtime_record())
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
        let run = self
            .engine
            .waiting_for(id)
            .await?
            .context("pending waitpoint not found")?;
        self.write_run(ctx, &run.workflow_id)?;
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
