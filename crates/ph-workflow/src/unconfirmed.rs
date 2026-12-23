//! Steps whose outcome nobody knows: the call was sent, and its answer never
//! came. The engine repeats such a call only with permission. Otherwise the
//! step is INDETERMINATE until an administrator settles or repeats it.
use crate::{
    Action, Effect, Engine, Result, Run, Step, StepRecord, StepStatus, Value, Workflow,
    journal::{RUNS, conflict},
    json,
};
use anyhow::{Context, bail, ensure};
use serde::{Deserialize, Serialize};

/// Who settled a step, and why its outcome was unknown.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Settlement {
    pub at: u64,
    pub by: Option<String>,
    pub reason: Option<String>,
}
/// What really happened in a step that was INDETERMINATE.
#[derive(Debug, Clone)]
pub enum Settled {
    /// A rerun uses this output and does not repeat the step.
    Succeeded { port: String, output: Value },
    /// The call had no effect, so a rerun repeats the step.
    Failed,
}

impl Step {
    /// What a second call would do. The step's own statement comes first.
    pub(crate) fn effect_of(&self, action: &dyn Action, input: &Value) -> Effect {
        self.effect.unwrap_or_else(|| action.effect_for(input))
    }
}
impl StepRecord {
    pub(crate) fn give_up(&mut self, reason: &str, now: u64) {
        self.status = StepStatus::Indeterminate;
        self.error = Some(reason.into());
        self.ended_at = Some(now);
    }
    /// The error of the run that ends with this step.
    pub(crate) fn unconfirmed(&self, flow: Option<&Workflow>) -> String {
        let reason = self.error.as_deref().unwrap_or("its answer was lost");
        let unused = flow.and_then(|flow| {
            let mut steps = flow.definition.steps.iter();
            flow.recovery(steps.find(|step| step.id == self.step_id)?)
        });
        let advice = unused.map_or(String::new(), |unused| {
            format!(
                " Its {unused} did not apply. If the call is safe to repeat, set \"effect\": \"IDEMPOTENT\" on the step."
            )
        });
        format!(
            "Step \"{}\" is INDETERMINATE: {reason}. The call may have worked, so it was not repeated.{advice} An administrator can settle the step with settleWorkflowStep, or repeat it with rerunWorkflow and repeatIndeterminate",
            self.key
        )
    }
}
impl Workflow {
    /// What the author set up for a failure of this step.
    fn recovery(&self, step: &Step) -> Option<&'static str> {
        let retry = step.retry.as_ref().or(self.policy.retry());
        let retry = retry.is_some_and(|retry| retry.max_attempts > 1);
        let mut edges = self.definition.edges.iter();
        let branch = edges.any(|edge| edge.from == step.id && edge.port == "error");
        match (retry, branch) {
            (true, true) => Some("retry and `error` branch"),
            (true, false) => Some("retry"),
            (false, true) => Some("`error` branch"),
            (false, false) => None,
        }
    }
}
impl Engine {
    /// Tell the operator at the start that a lost answer goes past what the
    /// author set up.
    pub(crate) fn warn_unconfirmed(&self, flow: &Workflow) -> Result<()> {
        for step in &flow.definition.steps {
            if step.skip == Some(true) {
                continue;
            }
            let effect = step.effect_of(self.block(step)?.as_ref(), &step.config);
            if let Some(unused) = flow.recovery(step).filter(|_| effect == Effect::External) {
                tracing::warn!(
                    workflow = flow.id,
                    step = step.key,
                    "the {unused} of this step does not apply when its call ends without an answer, for example after a timeout, because the call may have worked. If it is safe to repeat, set \"effect\": \"IDEMPOTENT\" on the step"
                );
            }
        }
        Ok(())
    }
    /// Record what really happened in an INDETERMINATE step. The run stays
    /// failed, and a rerun goes on from there.
    pub async fn settle_step(
        &self,
        id: &str,
        path: &str,
        outcome: Settled,
        by: Option<String>,
    ) -> Result<Run> {
        for _ in 0..32 {
            let settled = self.settle(id, path, outcome.clone(), by.clone()).await;
            match settled {
                Err(e) if conflict(&e) => {}
                settled => return settled,
            }
        }
        bail!("workflow run busy")
    }
    /// One attempt. The caller reads the run again after a conflict.
    async fn settle(
        &self,
        id: &str,
        path: &str,
        outcome: Settled,
        by: Option<String>,
    ) -> Result<Run> {
        let mut job = self.read(id).await?;
        let run = &mut job.entry.run;
        ensure!(run.status.terminal(), "run is still active");
        let index = run.steps.iter().position(|step| step.path == path);
        let index = index.with_context(|| format!("this run has no step \"{path}\""))?;
        let step = run.steps.change(index);
        ensure!(
            step.status == StepStatus::Indeterminate,
            "only an INDETERMINATE step can be settled, and \"{path}\" is {}",
            json!(step.status).as_str().unwrap_or_default()
        );
        step.settled = Some(Settlement {
            at: self.store.now_ms().await?,
            by,
            reason: step.error.clone(),
        });
        match outcome {
            Settled::Succeeded { port, output } => {
                // A rerun would skip what follows a port without an edge.
                let known = self.definition(&run.workflow_id).is_none_or(|flow| {
                    let mut edges = flow.definition.edges.iter();
                    edges.any(|edge| edge.from == step.step_id && edge.port == port)
                });
                ensure!(
                    port == "next" || known,
                    "nothing follows the port \"{port}\" of this step"
                );
                ensure!(
                    serde_json::to_vec(&output)?.len() + port.len() <= self.limits.output_bytes,
                    "step output too large"
                );
                step.status = StepStatus::Succeeded;
                step.port = Some(port);
                step.output = output;
                step.error = None;
                step.error_name = None;
            }
            Settled::Failed => step.status = StepStatus::Failed,
        }
        let mut batch = job.changes()?;
        batch.guard(RUNS, id, job.revision);
        self.store.commit(batch).await?;
        job.entry.run.conceal();
        Ok(job.entry.run)
    }
}
