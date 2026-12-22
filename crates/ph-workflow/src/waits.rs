use crate::{Resolution, Run, StepRecord, Value, WaitKind, Waitpoint, blocks::iso, json};
use anyhow::{Context, Result, bail, ensure};

/// When a wait configured with `expiresAfter` and `expiresUnit` ends.
pub(crate) fn expiry(input: &Value, now: u64) -> Result<Option<u64>> {
    let Some(amount) = input.get("expiresAfter").filter(|v| !v.is_null()) else {
        return Ok(None);
    };
    let amount = amount
        .as_f64()
        .or_else(|| amount.as_str()?.parse::<f64>().ok())
        .context("invalid expiration")?;
    ensure!(amount.is_finite() && amount > 0., "invalid expiration");
    let factor = match input["expiresUnit"].as_str().unwrap_or("days") {
        "seconds" => 1000.,
        "minutes" => 60000.,
        "hours" => 3600000.,
        "days" => 86400000.,
        _ => bail!("invalid expiration unit"),
    };
    Ok(Some(now.saturating_add((amount * factor).ceil() as u64)))
}
impl Waitpoint {
    pub(crate) fn new(
        step: &StepRecord,
        kind: WaitKind,
        resume_at: Option<u64>,
        now: u64,
        limit: Option<u64>,
    ) -> Result<Self> {
        let input = &step.input;
        let mut expiry = None;
        if matches!(kind, WaitKind::Approval | WaitKind::Webhook) {
            expiry = self::expiry(input, now)?.into_iter().chain(limit).min();
            if kind == WaitKind::Approval {
                if let Some(approvers) = input.get("approvers").filter(|v| !v.is_null()) {
                    ensure!(
                        approvers.as_array().is_some_and(|v| v
                            .iter()
                            .all(|s| s.as_str().is_some_and(|id| !id.trim().is_empty()))),
                        "invalid approver list"
                    );
                }
                ensure!(
                    matches!(
                        input["reasonRequiredOn"].as_str(),
                        None | Some("none" | "both" | "reject")
                    ),
                    "invalid approval condition"
                );
            }
        }
        Ok(Self {
            step_id: step.step_id.clone(),
            step_path: step.path.clone(),
            kind,
            waitpoint_id: uuid::Uuid::new_v4().to_string(),
            resume_at,
            created_at: now,
            expires_at: expiry,
            decided_by: None,
            resolution: None,
            resolved_at: None,
            response: None,
        })
    }
    /// What a run says that this wait ended without an answer.
    pub(crate) fn expiry_reason(&self, run: &Run) -> Result<String> {
        let what = match self.kind {
            WaitKind::Approval => "approval",
            _ => "wait for a resume",
        };
        let at = self.expires_at.map(iso).transpose()?.unwrap_or_default();
        let key = &self.step(run)?.key;
        Ok(format!(
            "The {what} at step \"{key}\" expired at {at} without being resolved"
        ))
    }
    pub fn step<'a>(&self, run: &'a Run) -> Result<&'a StepRecord> {
        run.steps
            .iter()
            .rev()
            .find(|s| {
                s.step_id == self.step_id && (self.step_path.is_empty() || self.step_path == s.path)
            })
            .context("waitpoint step missing")
    }
    pub fn record(&self, run: &Run) -> Result<Value> {
        let s = self.step(run)?;
        let config = &s.input;
        let approval = if self.kind == WaitKind::Approval {
            json!({"title":config["title"].as_str().unwrap_or("Approval"),"body":config["body"],
                "approveLabel":config["approveLabel"].as_str().unwrap_or("Approve"),
                "rejectLabel":config["rejectLabel"].as_str().unwrap_or("Reject"),
                "reasonRequiredOn":config["reasonRequiredOn"].as_str().unwrap_or("none"),
                "approvers":config["approvers"].as_array().cloned().unwrap_or_default()})
        } else {
            Value::Null
        };
        let kind = match self.kind {
            WaitKind::Delay | WaitKind::Retry => "delay",
            WaitKind::Webhook => "webhook",
            WaitKind::Approval => "approval",
        };
        Ok(
            json!({"id":self.waitpoint_id,"runId":run.id,"workflowId":run.workflow_id,
            "stepId":s.step_id,"stepKey":s.key,"stepPath":s.path,"pieceName":s.piece_name,"blockName":s.block_name,
            "type":if kind=="delay"{"DELAY"}else{"WEBHOOK"},"kind":kind,
            "status":self.resolution.map(|v|json!(v)).unwrap_or(json!("PENDING")),
            "createdAt":iso(self.created_at.max(s.started_at))?,"resumeAt":self.resume_at.map(iso).transpose()?,
            "expiresAt":self.expires_at.map(iso).transpose()?,"resolvedAt":self.resolved_at.map(iso).transpose()?,
            "decidedBy":self.decided_by,"approval":approval}),
        )
    }
}
impl Run {
    pub(crate) fn resolve_wait(&mut self, result: Resolution, now: u64, actor: Option<String>) {
        if let Some(mut wait) = self.waiting.take() {
            wait.resolution = Some(result);
            wait.resolved_at = Some(now);
            wait.decided_by = actor;
            self.waitpoints.push(wait);
        }
    }
    pub(crate) fn approval_payload(&self, payload: &Value, now: u64) -> Result<Value> {
        let config = &self
            .waiting
            .as_ref()
            .context("missing approval")?
            .step(self)?
            .input;
        let body = payload.get("body").unwrap_or(payload);
        let actor = body["decidedBy"].as_str();
        let approved = body["approved"]
            .as_bool()
            .or_else(|| match body["decision"].as_str() {
                Some("approve") => Some(true),
                Some("reject" | "disapprove") => Some(false),
                _ => None,
            })
            .context("approval must specify a decision")?;
        if let Some(allowed) = config["approvers"].as_array().filter(|a| !a.is_empty()) {
            let actor = actor.context("a listed approver is required")?;
            let tail = actor.rsplit(':').next().unwrap_or_default();
            ensure!(
                !tail.is_empty()
                    && allowed.iter().filter_map(Value::as_str).any(|a| a
                        .rsplit(':')
                        .next()
                        .is_some_and(|id| id.eq_ignore_ascii_case(tail))),
                "not one of this approval's approvers"
            );
        }
        let reason = body["reason"]
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        ensure!(
            reason.is_some()
                || !(config["reasonRequiredOn"] == "both"
                    || !approved && config["reasonRequiredOn"] == "reject"),
            "a reason is required for this decision"
        );
        Ok(
            json!({"body":{"approved":approved,"reason":reason,"decidedBy":actor,"decidedAt":iso(now)?}}),
        )
    }
}
