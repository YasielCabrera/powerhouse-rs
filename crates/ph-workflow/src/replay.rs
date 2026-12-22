//! Which outputs of the run before it a rerun may use again.
use crate::{
    Definition, Engine, Journal, Result, Run, Step, StepRecord, StepStatus, dag, digest, json,
};

/// What a step runs from: its block, input, connections and dynamic schemas.
/// A loop also covers the shape of its body. Names, timeouts and retries are
/// left out, because a change to them does not change the result.
pub(crate) fn fingerprint(d: &Definition, step: &Step) -> Result<String> {
    let schemas = step
        .property_settings
        .iter()
        .flatten()
        .filter_map(|s| Some(json!([s.prop, s.schema.as_ref().filter(|v| !v.is_null())?])))
        .collect::<Vec<_>>();
    let own = json!({"piece":step.piece_name,"version":step.piece_version,"action":step.action_name,
        "config":if step.config.is_null() {json!({})} else {step.config.clone()},
        "connection":step.connection_id,"reactorConnection":step.reactor_connection_id,"schemas":schemas});
    if !step.is_core("loop") {
        return digest(&own);
    }
    let body = dag::body(d, &step.id);
    let mut edges = d
        .edges
        .iter()
        .filter(|e| body.contains(&e.from) || (e.from == step.id && e.port == "each"))
        .map(|e| (&e.from, &e.to, &e.port, &e.condition))
        .collect::<Vec<_>>();
    edges.sort();
    digest(&(own, body, edges))
}
impl Engine {
    /// The earlier result that a rerun uses for `record`. As in TypeScript, it
    /// comes from the run directly before. What an administrator settled also
    /// counts when no run in between reached the step.
    pub(crate) async fn finished(
        &self,
        journal: &Journal,
        previous: &Run,
        step: &Step,
        record: &StepRecord,
    ) -> Result<Option<StepRecord>> {
        if let Some(old) = journal.repeats(previous, step, record)? {
            return Ok(Some(old.clone()));
        }
        let mut run = previous.clone();
        while earlier(&run, record).is_none_or(|old| old.status == StepStatus::Skipped) {
            let Some(id) = &run.previous else { break };
            if !self.contains_run(id).await? {
                break;
            }
            run = self.get(id).await?;
            let old = journal.repeats(&run, step, record)?;
            if let Some(old) = old.filter(|old| old.settled.is_some()) {
                return Ok(Some(old.clone()));
            }
        }
        Ok(None)
    }
}
impl Journal {
    /// The finished step of `previous` that `record` repeats, if neither the
    /// step nor a loop around it changed.
    pub(crate) fn repeats<'a>(
        &self,
        previous: &'a Run,
        step: &Step,
        record: &StepRecord,
    ) -> Result<Option<&'a StepRecord>> {
        let Some(old) = earlier(previous, record) else {
            return Ok(None);
        };
        // Earlier versions recorded a digest that covers the whole workflow.
        let same = self.unchanged(previous, old, record)
            || old.config_hash == digest(&(step, &record.input, &previous.revision))?;
        let finished = matches!(old.status, StepStatus::Succeeded | StepStatus::Replayed);
        Ok((finished && same && self.same_items(previous)).then_some(old))
    }
    fn unchanged(&self, previous: &Run, old: &StepRecord, record: &StepRecord) -> bool {
        previous.revision == self.run.revision || old.config_hash == record.config_hash
    }
    /// Every loop around the current step is the same and has the same item.
    fn same_items(&self, previous: &Run) -> bool {
        let mut loops = self.frames.iter().filter_map(|f| f.owner.as_ref());
        loops.all(|it| {
            let now = &self.run.steps[it.record];
            let item = |s: &StepRecord| s.input["items"].get(it.index - 1).cloned();
            earlier(previous, now).is_some_and(|old| {
                self.unchanged(previous, old, now) && item(old).is_some() && item(old) == item(now)
            })
        })
    }
}
fn earlier<'a>(previous: &'a Run, record: &StepRecord) -> Option<&'a StepRecord> {
    let mut steps = previous.steps.iter();
    steps.find(|old| old.path == record.path && old.key == record.key)
}
