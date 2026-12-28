use crate::{
    Failure, Resolution, Run, Step, StepRecord, Value, WaitKind, Waitpoint, blocks::iso, ecma, json,
};
use anyhow::{Context, Result, bail, ensure};

/// The title of a core step that waits.
fn title(action: &str) -> &'static str {
    match action {
        "delay" => "Delay",
        "approval" => "Request approval",
        _ => "Respond and wait for webhook",
    }
}
/// The milliseconds of `amount` and `unit`, or None for a blank amount.
pub(crate) fn duration(amount: &Value, unit: &Value, action: &str) -> Result<Option<f64>> {
    let title = title(action);
    let number = match amount {
        Value::Null => return Ok(None),
        Value::String(text) if text.is_empty() => return Ok(None),
        Value::String(text) if ecma::trim(text).is_empty() => Some(0.),
        Value::String(text) => ecma::to_number(text),
        Value::Bool(value) => Some(f64::from(u8::from(*value))),
        amount => amount.as_f64(),
    };
    let number = number
        .filter(|n| n.is_finite() && *n >= 0.)
        .with_context(|| format!("{title}: {} is not a duration", ecma::json(amount)))?;
    let factor = match unit.as_str() {
        Some("seconds") => 1000.,
        Some("minutes") => 60_000.,
        Some("hours") => 3_600_000.,
        Some("days") => 86_400_000.,
        _ => bail!("{title}: unknown unit {}", ecma::json(unit)),
    };
    Ok(Some(number * factor))
}
/// When a wait configured with `expiresAfter` and `expiresUnit` ends. An empty
/// setting and 0 give no end.
pub(crate) fn expiry(input: &Value, now: u64, action: &str) -> Result<Option<u64>> {
    let days = json!("days");
    let unit = Some(&input["expiresUnit"]).filter(|unit| !unit.is_null());
    let duration = duration(&input["expiresAfter"], unit.unwrap_or(&days), action)?;
    let duration = duration.filter(|ms| *ms > 0.);
    Ok(duration.map(|ms| now.saturating_add(ms as u64)))
}
/// Who may decide an approval: a list, or text with spaces or commas between
/// the addresses. A single expression in the settings gives either one.
fn approvers(value: &Value) -> Result<Vec<String>> {
    let entries: Vec<String> = match value {
        Value::Array(list) => list
            .iter()
            .map(|entry| match entry {
                Value::Null => Ok(String::new()),
                Value::String(text) => Ok(text.trim().to_owned()),
                Value::Array(_) | Value::Object(_) => {
                    bail!("an approver must be an address, not a list or an object")
                }
                other => Ok(other.to_string()),
            })
            .collect::<Result<_>>()?,
        Value::String(text) => text
            .split(|c: char| c == ',' || c.is_whitespace())
            .map(str::to_owned)
            .collect(),
        _ => vec![],
    };
    let mut found = vec![];
    for entry in entries {
        if !entry.is_empty() && !found.contains(&entry) {
            found.push(entry);
        }
    }
    Ok(found)
}
/// When a decision needs a reason. An unknown rule is no rule.
fn reason_rule(config: &Value) -> &str {
    match config["reasonRequiredOn"].as_str() {
        Some(rule @ ("reject" | "both")) => rule,
        _ => "none",
    }
}
/// Refuse a waiting step whose settings make no sense, before it waits.
/// `input` is the configuration of the step after its expressions.
pub(crate) fn check(step: &Step, input: &Value, now: u64) -> Result<(), Failure> {
    let approval = step.is_core("approval");
    if !approval && !step.is_core("waitForWebhook") {
        return Ok(());
    }
    let refuse = |error: anyhow::Error| Failure::new("CoreActionError", error.to_string());
    expiry(input, now, &step.action_name).map_err(refuse)?;
    if !approval {
        return Ok(());
    }
    check_approvers(step, input).map_err(refuse)
}
/// Nobody could answer the test of a draft step that waits.
pub(crate) fn check_test(step: &Step, run: &Run) -> Result<(), Failure> {
    let waits = [
        ("delay", "Delay"),
        ("approval", "Request approval"),
        ("waitForWebhook", "Wait for Webhook"),
    ];
    match waits.iter().find(|(name, _)| step.is_core(name)) {
        Some((_, title)) if run.tests_draft() => Err(Failure::new(
            "RunCannotPauseError",
            format!("{title} suspends the run, which only a workflow run can do, not a step test"),
        )),
        _ => Ok(()),
    }
}
/// Refuse an approval that names nobody although its author limits it.
pub(crate) fn check_approvers(step: &Step, input: &Value) -> Result<()> {
    let list = approvers(&input["approvers"])?;
    let limited = match &step.config {
        Value::Object(config) => config.get("approvers").is_some_and(|v| match v {
            Value::Null => false,
            Value::String(text) => !text.is_empty(),
            Value::Array(items) => !items.is_empty(),
            _ => true,
        }),
        // One expression gives the whole configuration.
        _ => input.get("approvers").is_some(),
    };
    ensure!(
        !limited || !list.is_empty(),
        "the approvers setting names nobody. Remove it if everyone who may start this workflow may decide"
    );
    Ok(())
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
            expiry = self::expiry(input, now, &step.block_name)?
                .into_iter()
                .chain(limit)
                .min();
        }
        Ok(Self {
            step_id: step.step_id.clone(),
            step_path: step.path.clone(),
            step_index: None,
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
    pub(crate) fn expiry_reason(&self, step: &StepRecord) -> Result<String> {
        let what = match self.kind {
            WaitKind::Approval => "approval",
            _ => "wait for a resume",
        };
        let at = self.expires_at.map(iso).transpose()?.unwrap_or_default();
        let key = &step.key;
        Ok(format!(
            "The {what} at step \"{key}\" expired at {at} without being resolved"
        ))
    }
    pub(crate) fn is_of(&self, step: &StepRecord) -> bool {
        step.step_id == self.step_id && (self.step_path.is_empty() || self.step_path == step.path)
    }
    pub fn step<'a>(&self, run: &'a Run) -> Result<&'a StepRecord> {
        run.steps
            .iter()
            .rev()
            .find(|s| self.is_of(s))
            .context("waitpoint step missing")
    }
    pub fn record(&self, run: &Run) -> Result<Value> {
        self.record_of(run, self.step(run)?)
    }
    /// `s` is the step that waited.
    pub(crate) fn record_of(&self, run: &Run, s: &StepRecord) -> Result<Value> {
        let config = &s.input;
        let text = |name: &str| config[name].as_str().filter(|v| !ecma::trim(v).is_empty());
        let approval = if self.kind == WaitKind::Approval {
            json!({"title":text("title").unwrap_or("Approval"),
                "body":config["body"].as_str().filter(|body| !body.is_empty()),
                "approveLabel":text("approveLabel").unwrap_or("Approve"),
                "rejectLabel":text("rejectLabel").unwrap_or("Reject"),
                "reasonRequiredOn":reason_rule(config),
                "approvers":approvers(&config["approvers"])?})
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
}
/// What an approval step gets for a decision. `config` is its input.
pub(crate) fn approval_payload(config: &Value, payload: &Value, now: u64) -> Result<Value> {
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
    let allowed = approvers(&config["approvers"])?;
    if !allowed.is_empty() {
        let actor = actor.context("a listed approver is required")?;
        let tail = actor.rsplit(':').next().unwrap_or_default();
        ensure!(
            !tail.is_empty()
                && allowed.iter().any(|a| a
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
    let rule = reason_rule(config);
    ensure!(
        reason.is_some() || !(rule == "both" || !approved && rule == "reject"),
        "a reason is required for this decision"
    );
    Ok(
        json!({"body":{"approved":approved,"reason":reason,"decidedBy":actor,"decidedAt":iso(now)?}}),
    )
}
