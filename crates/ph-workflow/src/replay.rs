//! Which outputs of the run before it a rerun may use again.
use crate::{
    Definition, Effect, Engine, Journal, Result, Run, Step, StepRecord, StepStatus, Value, dag,
    digest, json,
    redact::{Known, is_marked, was_marked},
    references,
};
use anyhow::ensure;
use std::collections::HashMap;

/// The history has a result only without its secrets, so nobody can use it
/// again. The step must not run twice either, because it had effects.
#[derive(Debug)]
pub(crate) struct Redacted(String);
impl std::fmt::Display for Redacted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} and cannot be replayed; fire the workflow again instead of rerunning it",
            self.0
        )
    }
}
impl std::error::Error for Redacted {}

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
        before: &mut Before,
        step: &Step,
        record: &StepRecord,
        known: &Known,
    ) -> Result<Option<StepRecord>> {
        for depth in 0.. {
            if depth == before.runs.len() && !self.look_back(before).await? {
                break;
            }
            let run = &before.runs[depth];
            let old = journal.repeats(run, step, record, known)?;
            if let Some(old) = old.filter(|old| depth == 0 || old.settled.is_some()) {
                // The author can say that a read has an effect. It reads the
                // document again all the same, because the history has no data.
                if references::has_any(&old.output) && self.block(step)?.effect() == Effect::Read {
                    return Ok(None);
                }
                let (old, items) = (old.clone(), journal.redacted_items(run));
                let port = old
                    .port
                    .as_ref()
                    .is_some_and(|port| (run.marked)(&json!(port)));
                ensure!(
                    !port && !(run.marked)(&old.output),
                    Redacted(format!(
                        "Journaled output of step \"{}\" was redacted",
                        old.key
                    ))
                );
                ensure!(
                    !items,
                    Redacted(format!(
                        "Journaled items of the loop around step \"{}\" were redacted",
                        old.key
                    ))
                );
                return Ok(Some(old));
            }
            let old = run.step(record);
            if old.is_some_and(|old| old.status != StepStatus::Skipped) {
                break;
            }
        }
        Ok(None)
    }
    /// Read the next earlier run. False if there is none.
    async fn look_back(&self, before: &mut Before) -> Result<bool> {
        let Some(id) = before.next.take() else {
            return Ok(false);
        };
        if !before.runs.is_empty() && !self.contains_run(&id).await? {
            return Ok(false);
        }
        let job = self.read(&id).await?;
        let (sealed, run) = (job.entry.sealed, job.entry.run);
        before.next.clone_from(&run.previous);
        let direct = before.runs.is_empty();
        let steps = run.steps.iter().map(|step| {
            let mut step = step.clone();
            if !direct && step.settled.is_none() && !step.is_core_loop() {
                // Only its status counts.
                step.input = Value::Null;
                step.output = Value::Null;
            }
            (step.path.clone(), step)
        });
        before.runs.push(Earlier {
            steps: steps.collect(),
            revision: run.revision,
            marked: if sealed { is_marked } else { was_marked },
        });
        Ok(true)
    }
}
/// The runs that a rerun repeats, the latest first. They are read when a step
/// needs them, and then stay in memory until the run pauses or ends.
#[derive(Default)]
pub(crate) struct Before {
    runs: Vec<Earlier>,
    next: Option<String>,
    /// The size of the records of the run directly before.
    pub bytes: usize,
}
impl Before {
    pub fn new(run: &Run, bytes: usize) -> Self {
        Self {
            runs: vec![],
            next: run.previous.clone(),
            bytes,
        }
    }
}
pub(crate) struct Earlier {
    revision: String,
    /// Whether the history has a value of this run only without its secrets.
    marked: fn(&Value) -> bool,
    /// By path. A run has only one record for each.
    steps: HashMap<String, StepRecord>,
}
impl Earlier {
    fn step(&self, record: &StepRecord) -> Option<&StepRecord> {
        let step = self.steps.get(&record.path)?;
        (step.key == record.key).then_some(step)
    }
}
impl Journal {
    /// The finished step of `previous` that `record` repeats, if neither the
    /// step nor a loop around it changed.
    pub(crate) fn repeats<'a>(
        &self,
        previous: &'a Earlier,
        step: &Step,
        record: &StepRecord,
        known: &Known,
    ) -> Result<Option<&'a StepRecord>> {
        let Some(old) = previous.step(record) else {
            return Ok(None);
        };
        // Earlier versions recorded a digest that covers the whole workflow.
        let same = self.unchanged(previous, old, record)
            || old.config_hash == digest(&(step, &record.input, &previous.revision))?;
        let finished = matches!(old.status, StepStatus::Succeeded | StepStatus::Replayed);
        Ok((finished && same && self.same_items(previous, known)).then_some(old))
    }
    fn unchanged(&self, previous: &Earlier, old: &StepRecord, record: &StepRecord) -> bool {
        previous.revision == self.run.revision || old.config_hash == record.config_hash
    }
    /// Every loop around the current step is the same and has the same item.
    fn same_items(&self, previous: &Earlier, known: &Known) -> bool {
        let mut loops = self.frames.iter().filter_map(|f| f.owner.as_ref());
        loops.all(|it| {
            let now = &self.run.steps[it.record];
            let item = |s: &StepRecord| s.input["items"].get(it.index - 1).cloned();
            previous.step(now).is_some_and(|old| {
                let same = |old: &Value, new: &Value| {
                    old == new || ((previous.marked)(old) && *old == known.value(new))
                };
                self.unchanged(previous, old, now)
                    && item(old).zip(item(now)).is_some_and(|(a, b)| same(&a, &b))
            })
        })
    }
    /// The current items look like those of `previous`, but nobody can say
    /// whether their secrets are the same.
    fn redacted_items(&self, previous: &Earlier) -> bool {
        let mut loops = self.frames.iter().filter_map(|f| f.owner.as_ref());
        loops.any(|it| {
            let old = previous.step(&self.run.steps[it.record]);
            old.and_then(|old| old.input["items"].get(it.index - 1))
                .is_some_and(previous.marked)
        })
    }
}
