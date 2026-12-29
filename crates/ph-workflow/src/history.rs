//! The history of a run in the store: a row for the run with its payload, a
//! row for its position in the workflow, and a row for each step record and
//! each wait that ended. A save writes only what changed, so the last step of
//! a long loop costs as much as the first one.
use crate::{
    Engine, Journal, Result, Run, StepRecord, StepStatus, Value, Waitpoint, index,
    journal::{Job, RUNS},
    json,
    redact::{Known, is_marked},
    references,
    refused::REFUSED,
    sealed::{Keeper, step_part},
    services::find_documents,
};
use anyhow::{Context, bail, ensure};
use ph_store::{Commit, Entry, Keys, Receipt, StoreError};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::{
    collections::{BTreeMap, BTreeSet},
    ops::Deref,
};

/// Where a run is in its workflow. This changes with each step.
const PROGRESS: &str = "workflow.progress";
const STEPS: &str = "workflow.steps";
const WAITS: &str = "workflow.waits";
/// Runs whose other rows are still to be deleted.
const REMOVED: &str = "workflow.removed";
/// As in TypeScript, the number of step records of loop bodies in one answer.
const ITERATIONS: usize = 1000;
const SHOWN_WAITS: usize = 1000;
/// The same for each run of a list.
const LISTED_WAITS: usize = 100;
/// The most bytes of step data in one answer.
pub(crate) const ANSWER: usize = 64 * 1024 * 1024;
/// A value of this size is in the answer in any case.
const SHORT: usize = 1024;

/// The step records of a run, in the order in which the steps started.
#[derive(Debug, Clone, Default)]
pub struct Steps {
    list: Vec<StepRecord>,
    /// Those that the store does not have yet.
    changed: BTreeSet<usize>,
    /// The records without their values, see [`Steps::release`].
    released: Released,
}
#[derive(Debug, Clone, Default)]
struct Released {
    /// The size of what is left of these records.
    bytes: usize,
    /// The documents that their outputs named, which the run may still read.
    documents: Vec<String>,
}
impl Deref for Steps {
    type Target = [StepRecord];
    fn deref(&self) -> &[StepRecord] {
        &self.list
    }
}
impl<'a> IntoIterator for &'a Steps {
    type Item = &'a StepRecord;
    type IntoIter = std::slice::Iter<'a, StepRecord>;
    fn into_iter(self) -> Self::IntoIter {
        self.list.iter()
    }
}
impl Serialize for Steps {
    fn serialize<S: Serializer>(&self, to: S) -> std::result::Result<S::Ok, S::Error> {
        self.list.serialize(to)
    }
}
impl<'de> Deserialize<'de> for Steps {
    fn deserialize<D: Deserializer<'de>>(from: D) -> std::result::Result<Self, D::Error> {
        let list = Vec::<StepRecord>::deserialize(from)?;
        let changed = (0..list.len()).collect();
        Ok(Self {
            list,
            changed,
            released: Released::default(),
        })
    }
}
impl Steps {
    pub(crate) fn push(&mut self, step: StepRecord) {
        self.changed.insert(self.list.len());
        self.list.push(step);
    }
    /// The next save writes this record.
    pub(crate) fn change(&mut self, index: usize) -> &mut StepRecord {
        self.changed.insert(index);
        &mut self.list[index]
    }
    /// The store does not need this change.
    pub(crate) fn quietly(&mut self, index: usize) -> &mut StepRecord {
        &mut self.list[index]
    }
    /// The store has these records. Only the last output of each step can still
    /// be read, and [`Journal::scope`] has that one. So the run keeps no values
    /// of the steps that ended, or a loop would need more memory for each item.
    pub(crate) fn release(&mut self, records: impl IntoIterator<Item = usize>) -> Result<()> {
        for index in records {
            let step = &mut self.list[index];
            if step.ended_at.is_none() {
                continue;
            }
            step.input = Value::Null;
            let output = step.output.take();
            find_documents(&output, &mut self.released.documents);
            self.released.bytes += size(step)?;
        }
        self.released.documents.sort();
        self.released.documents.dedup();
        Ok(())
    }
    /// The same for a run that comes from the store. One that this server kept
    /// has no such values any more. The next save still has to write those that
    /// changed, which are all for a run of an earlier version in one row.
    pub(crate) fn release_all(&mut self) -> Result<()> {
        if self.released.bytes > 0 {
            return Ok(());
        }
        let stored = (0..self.list.len()).filter(|index| !self.changed.contains(index));
        self.release(stored.collect::<Vec<_>>())
    }
    pub(crate) fn documents(&self) -> &[String] {
        &self.released.documents
    }
    pub(crate) fn released_bytes(&self) -> usize {
        self.released.bytes
    }
    pub(crate) fn all_quietly(&mut self) -> &mut [StepRecord] {
        &mut self.list
    }
    pub(crate) fn clear(&mut self) {
        *self = Self::default();
    }
}

/// What the store has of a run apart from its own row.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub(crate) struct Kept {
    steps: usize,
    /// Of those, the ones that are not in a loop body.
    own: usize,
    waits: usize,
    /// The size of the step records that ended.
    pub bytes: usize,
    /// The last record that failed.
    failed: Option<usize>,
}
impl Kept {
    /// Whether these are all records and former waits of the run.
    pub fn fits(&self, steps: usize, waits: usize) -> bool {
        (self.steps, self.waits) == (steps, waits)
    }
}

impl StepRecord {
    /// Not in the body of a loop.
    pub(crate) fn is_own(&self) -> bool {
        self.path == self.step_id
    }
    pub(crate) fn is_core_loop(&self) -> bool {
        self.piece_name == crate::CORE && self.block_name == "loop"
    }
    fn failed(&self) -> bool {
        matches!(self.status, StepStatus::Failed | StepStatus::Indeterminate)
    }
}
/// The steps outside loops are apart, because lists of runs show only them.
fn step_key(run: &str, index: usize, own: bool) -> String {
    format!("{run}/{}/{index:08}", if own { "own" } else { "each" })
}
fn wait_key(run: &str, index: usize) -> String {
    format!("{run}/{index:08}")
}
fn index_of(key: &str) -> Result<usize> {
    let index = key.rsplit('/').next().unwrap_or_default();
    index.parse().context("invalid step row")
}
fn keys<'a>(namespace: &'a str, prefix: String) -> Keys<'a> {
    // The character after "/".
    let end = format!("{}0", prefix.trim_end_matches('/'));
    Keys {
        namespace,
        start: prefix,
        end,
    }
}
fn row<'a>(namespace: &'a str, key: &str) -> Keys<'a> {
    Keys {
        namespace,
        start: key.to_owned(),
        end: format!("{key}!"),
    }
}
pub(crate) fn size(value: &impl Serialize) -> Result<usize> {
    Ok(serde_json::to_vec(value)?.len())
}
/// The records that show what the body of a loop did in this iteration.
pub(crate) fn iteration(steps: &[StepRecord], index: usize, count: usize) -> Vec<usize> {
    let body = format!("{}[", steps[index].path);
    let last = format!("{body}{count}]/");
    let mut found = BTreeMap::new();
    let records = steps.iter().enumerate().skip(index + 1);
    for (at, step) in records.take_while(|(_, step)| step.path.starts_with(&body)) {
        if step.path.starts_with(&last) {
            found.insert(&step.step_id, at);
        }
    }
    let mut found: Vec<_> = found.into_values().collect();
    found.retain(|at| steps[*at].status != StepStatus::Skipped);
    found.sort_unstable();
    found
}

/// The row of a run alone.
pub(crate) struct Listed {
    /// Without its steps and its former waits, if `complete` is false.
    pub run: Run,
    pub claim: String,
    pub revision: u64,
    /// An earlier version stored this run, and everything is in this row.
    pub complete: bool,
    /// An earlier version started it, and may not know all of its documents.
    pub earlier: bool,
    /// Its row in [`REFUSED`], if a payload of a refused call is in this row.
    refused: Option<String>,
}
impl Listed {
    pub(crate) fn decode(mut row: Value, revision: u64) -> Result<Self> {
        let complete = is_complete(&row);
        let earlier = started_earlier(&row);
        let mut run: Run = serde_json::from_value(row["run"].take())?;
        if complete {
            run.note_plain();
        }
        Ok(Self {
            complete,
            earlier,
            refused: row["refused"].as_str().map(str::to_owned),
            run,
            claim: serde_json::from_value(row["claim"].take())?,
            revision,
        })
    }
}
fn is_complete(row: &Value) -> bool {
    row.get("frames").is_some()
}
fn started_earlier(row: &Value) -> bool {
    row["earlier"] == true || row["run"]["documentsRecorded"] != true
}
/// The fields of a run that can change. The payload never does.
fn state_of(row: &mut Value) -> Value {
    let payload = row["run"]["trigger"].take();
    let state = row.clone();
    row["run"]["trigger"] = payload;
    state
}
impl Job {
    /// Read the row of a run, and the row of its progress. A row of an earlier
    /// version has everything.
    fn decode(
        mut row: Value,
        progress: Option<Entry>,
        revision: u64,
        keeper: Keeper,
    ) -> Result<Self> {
        let progressed = progress.as_ref().map_or(0, |entry| entry.revision);
        let complete = is_complete(&row);
        let earlier = started_earlier(&row);
        let state = state_of(&mut row);
        if !complete {
            let progress = progress.context("the progress of this run is missing")?;
            let Value::Object(progress) = progress.value else {
                bail!("invalid progress of a run")
            };
            row.as_object_mut().context("invalid run")?.extend(progress);
        }
        if complete && row["run"]["testStep"].is_string() {
            let outputs = row.pointer_mut("/frames/0/scope/steps").map(Value::take);
            row["samples"] = outputs.unwrap_or_default();
        }
        let mut entry: Journal = serde_json::from_value(row)?;
        if complete {
            entry.run.note_plain();
            let steps = &entry.run.steps;
            let loops = (0..steps.len()).filter(|i| {
                let step = &steps[*i];
                // A loop that still runs adds its last iteration later.
                step.is_own() && step.is_core_loop() && step.ended_at.is_some()
            });
            let latest = loops.flat_map(|i| {
                let body = format!("{}[", steps[i].path);
                let last = steps.iter().rfind(|step| step.path.starts_with(&body));
                let count = last.and_then(|step| step.path[body.len()..].split(']').next());
                let count = count.and_then(|count| count.parse().ok());
                iteration(steps, i, count.unwrap_or(0))
            });
            entry.latest = latest.collect();
        }
        let undocumented = !entry.run.documents_recorded;
        Ok(Self {
            saved: entry.kept.clone(),
            entry,
            revision,
            progressed,
            complete,
            waits: 0,
            undocumented,
            state,
            next: None,
            keeper,
            known: Known::default(),
            learned: false,
            // An earlier version stored the values as they were.
            real: complete,
            answered: false,
            earlier,
            copy: None,
            trigger_kept: false,
        })
    }
    /// Everything that the store does not have yet. If the row of the run is
    /// part of it, that is the first change. A caller that cannot store it can
    /// change the run further and ask again.
    pub(crate) fn changes(&mut self) -> Result<Commit> {
        let mut rows = Commit::default();
        let (known, keeper) = (&self.known, &self.keeper);
        let run = &mut self.entry.run;
        let id = run.id.clone();
        let goes_on = !run.status.terminal();
        let real = self.real && goes_on;
        if self.undocumented {
            // An earlier version started this run.
            Engine::note_documents(&mut rows, &id, None)?;
            run.documents_recorded = true;
        }
        let mut kept = self.saved.clone();
        for index in &run.steps.changed {
            let step = &run.steps.list[*index];
            if *index >= kept.steps {
                kept.steps = index + 1;
                kept.own += usize::from(step.is_own());
            }
            if step.failed() {
                kept.failed = kept.failed.max(Some(*index));
            } else if kept.failed == Some(*index) {
                kept.failed = run.steps.iter().rposition(StepRecord::failed);
            }
            let mut row = serde_json::to_value(step)?;
            if step.ended_at.is_some() {
                // With the documents, because the values that are sealed and
                // those in memory have them.
                kept.bytes += size(&row)?;
            }
            references::shorten(&mut row["output"]);
            known.record(&mut row);
            let partial = is_marked(&row["output"]) || references::has_any(&row["output"]);
            if real && (partial || is_marked(&row["input"])) {
                let key = format!("{id}/{}", step_part(*index));
                let values = json!({"input":step.input,"output":step.output});
                keeper.put(&mut rows, key, &values)?;
            }
            rows.put(STEPS, step_key(&id, *index, step.is_own()), row);
        }
        for wait in run.waitpoints.iter_mut().chain(&mut run.waiting) {
            if wait.step_index.is_none() {
                wait.step_index = run.steps.list.iter().rposition(|step| wait.is_of(step));
            }
        }
        for wait in &run.waitpoints[self.waits..] {
            let mut row = serde_json::to_value(wait)?;
            known.record(&mut row);
            rows.put(WAITS, wait_key(&id, kept.waits), row);
            kept.waits += 1;
        }
        // The payload can be large, so it is not copied for each step.
        let steps = std::mem::take(&mut run.steps);
        let waits = std::mem::take(&mut run.waitpoints);
        let payload = std::mem::take(&mut run.trigger);
        self.entry.kept = kept;
        let progress = serde_json::to_value(&self.entry);
        let run = &mut self.entry.run;
        run.steps = steps;
        run.waitpoints = waits;
        run.trigger = payload;
        let mut progress = progress?;
        known.record(&mut progress["run"]);
        known.record(&mut progress["run"]["waiting"]);
        if let Some(samples) = progress.get_mut("samples") {
            // They can have documents, and only a step that still runs reads them.
            let copy = match goes_on {
                true => known.value(samples),
                false => Value::Null,
            };
            // A state has `auth`, and its other fields can be sensitive, too.
            if real && self.state.is_null() && copy != *samples {
                keeper.put(&mut rows, format!("{id}/samples"), samples)?;
            }
            *samples = copy;
        }
        if let Some(resume) = &self.entry.resume {
            let copy = known.value(resume);
            if goes_on && (self.real || self.answered) && is_marked(&copy) {
                let part = self.entry.answer.as_deref().unwrap_or_default();
                keeper.put(&mut rows, format!("{id}/resume/{part}"), resume)?;
            }
            progress["resume"] = copy;
        }
        if goes_on && self.learned {
            let known: Vec<_> = known.values().collect();
            keeper.put(&mut rows, format!("{id}/known"), &json!(known))?;
        }
        let mut state = json!({"run":progress["run"].take(),"claim":progress["claim"].take()});
        if self.earlier {
            state["earlier"] = json!(true);
        }
        // An earlier version refuses a row without them, so it cannot take the
        // run for one that has no steps.
        for part in ["steps", "waitpoints"] {
            state["run"]
                .as_object_mut()
                .context("invalid run")?
                .remove(part);
        }
        for part in ["run", "claim"] {
            progress
                .as_object_mut()
                .context("invalid run")?
                .remove(part);
        }
        if state != self.state {
            let mut row = state.clone();
            let copy = self.copy.take();
            let copy = copy.unwrap_or_else(|| self.known.value(&run.trigger));
            if real && !self.trigger_kept && is_marked(&copy) {
                let key = format!("{id}/trigger");
                self.keeper.put(&mut rows, key, &run.trigger)?;
            }
            row["run"]["trigger"] = copy.clone();
            self.copy = self.real.then_some(copy);
            rows.changes.insert(0, (RUNS.into(), id.clone(), Some(row)));
            index::follow(&mut rows, &self.state["run"], run)?;
            self.next = Some(state);
        }
        rows.guard(PROGRESS, &id, self.progressed)
            .put(PROGRESS, id, progress);
        Ok(rows)
    }
    /// The store has these changes now.
    pub(crate) fn stored(&mut self, changes: &Commit, receipt: &Receipt) -> Result<()> {
        if changes
            .changes
            .first()
            .is_some_and(|(name, ..)| name == RUNS)
        {
            self.revision = receipt.revisions[0];
            self.trigger_kept |= self.copy.as_ref().is_some_and(is_marked);
        }
        let mut rows = changes.changes.iter().zip(&receipt.revisions);
        if let Some((_, revision)) = rows.find(|((name, ..), _)| name == PROGRESS) {
            self.progressed = *revision;
        }
        if let Some(state) = self.next.take() {
            self.state = state;
        }
        self.undocumented = false;
        self.learned = false;
        self.answered = false;
        self.saved = self.entry.kept.clone();
        self.waits = self.entry.run.waitpoints.len();
        let run = &mut self.entry.run;
        let saved = std::mem::take(&mut run.steps.changed);
        // The test of a step keeps its output as a sample when it ends.
        if run.test_step.is_none() {
            run.steps.release(saved)?;
        }
        Ok(())
    }
}
impl Run {
    /// Only pieces read documents, and only a piece calls a workflow. So the
    /// documents of such a run are known, also if an earlier version did not
    /// record them. This needs all steps of the run.
    fn note_plain(&mut self) {
        self.documents_recorded |= self.parent.is_none()
            && self.test_step.is_none()
            && self.steps.iter().all(|step| step.piece_name == crate::CORE);
    }
}

/// How much of a run an answer shows.
#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Detail {
    /// The steps outside loops.
    Own,
    /// Also the first steps of loop bodies.
    Iterations,
}
/// The part of a run that an answer shows.
pub(crate) struct View {
    pub run: Run,
    /// What the bodies of finished loops did last. TypeScript shows them like
    /// steps outside the loop.
    pub latest: Vec<StepRecord>,
    /// The number of records of loop bodies, if `run` does not have all.
    pub iterations: Option<usize>,
    /// The error name of the last step that failed.
    pub error_name: Option<String>,
    /// The steps of the waits, if `run` does not have them.
    pub waited: Vec<StepRecord>,
}
impl View {
    /// Only after the check of who may see the run, because that needs the
    /// payload.
    pub fn shrink_run(&mut self, budget: &mut usize) -> Result<()> {
        if let Some(error) = &mut self.run.error {
            shrink_text(error, budget);
        }
        if let Some(wait) = &mut self.run.waiting {
            shrink_wait(wait, budget)?;
        }
        shrink(&mut self.run.trigger, budget)
    }
    pub fn of(run: Run) -> Self {
        let failed = run.steps.iter().rfind(|step| step.failed());
        Self {
            error_name: failed.and_then(|step| step.error_name.clone()),
            run,
            latest: vec![],
            iterations: None,
            waited: vec![],
        }
    }
}
/// In TypeScript, this key marks a value that was too large to show.
const TRUNCATED: &str = "@powerhousedao/reactor-workflow:runJournal";
pub(crate) fn too_large(bytes: usize) -> Value {
    json!({TRUNCATED:"truncated-payload/v1","bytes":bytes,"prefix":""})
}
/// The history kept a run that was refused, and not its payload.
pub(crate) fn lost_payload(run: &Run) -> bool {
    run.status == crate::Status::Cancelled && run.trigger[TRUNCATED] == "truncated-payload/v1"
}
/// Leave out what no longer fits in the answer.
fn shrink(value: &mut Value, budget: &mut usize) -> Result<()> {
    let bytes = size(value)?;
    match budget.checked_sub(bytes) {
        Some(rest) => *budget = rest,
        // An answer can still show a short title or a number.
        None if bytes <= SHORT => {}
        None => *value = too_large(bytes),
    }
    Ok(())
}
fn shrink_text(text: &mut String, budget: &mut usize) {
    match budget.checked_sub(text.len()) {
        Some(rest) => *budget = rest,
        None => text.truncate(text.floor_char_boundary(SHORT)),
    }
}
fn shown_step(row: Value, budget: &mut usize) -> Result<StepRecord> {
    let mut step: StepRecord = serde_json::from_value(row)?;
    // Earlier versions stored it as it was.
    step.conceal(&Known::default());
    shrink_step(&mut step, budget)?;
    Ok(step)
}
fn shrink_step(step: &mut StepRecord, budget: &mut usize) -> Result<()> {
    if let Some(error) = &mut step.error {
        shrink_text(error, budget);
    }
    shrink(&mut step.input, budget)?;
    shrink(&mut step.output, budget)
}
fn shrink_wait(wait: &mut Waitpoint, budget: &mut usize) -> Result<()> {
    match &mut wait.response {
        Some(response) => shrink(&mut response.body, budget),
        None => Ok(()),
    }
}

impl Engine {
    /// The state of a run without its steps and its former waits.
    pub(crate) async fn state(&self, id: &str) -> Result<Run> {
        let run = self.find(id).await?;
        run.context("workflow run not found")
    }
    pub(crate) async fn find(&self, id: &str) -> Result<Option<Run>> {
        let row = self.store.get(RUNS, id).await?;
        let run = row.value.map(|value| Listed::decode(value, row.revision));
        Ok(run.transpose()?.map(|listed| listed.run))
    }
    pub(crate) async fn listed(&self, after: Option<&str>, limit: u32) -> Result<Vec<Listed>> {
        let rows = self.store.scan(RUNS, "", after, limit).await?;
        let runs = rows.into_iter();
        runs.map(|row| Listed::decode(row.value, row.revision))
            .collect()
    }
    /// A run without its steps and its former waits, to change it. It has them
    /// if an earlier version stored it, and then `complete` is true.
    pub(crate) async fn head(&self, id: &str) -> Result<Job> {
        let (mut run, mut progress) = (None, None);
        self.rows(&[row(RUNS, id), row(PROGRESS, id)], |range, entry| {
            if range == 0 {
                run = Some((entry.value, entry.revision));
            } else {
                progress = Some(entry);
            }
            Ok(())
        })
        .await?;
        let (run, revision) = run.context("workflow run not found")?;
        Job::decode(run, progress, revision, self.keeper())
    }
    /// Visit the rows of these ranges. All of them show the same commit.
    async fn rows(
        &self,
        ranges: &[Keys<'_>],
        mut each: impl FnMut(usize, Entry) -> Result<()> + Send,
    ) -> Result<()> {
        let mut result = Ok(());
        let mut visitor = |range, entry| {
            if result.is_ok() {
                result = each(range, entry);
            }
        };
        self.store.visit(ranges, &mut visitor).await?;
        result
    }
    /// A run with all of its steps and waits.
    pub(crate) async fn read(&self, id: &str) -> Result<Job> {
        self.read_with(id, true).await
    }
    /// The same. Without `values`, only the steps that did not end have theirs.
    async fn read_with(&self, id: &str, values: bool) -> Result<Job> {
        let ranges = [
            row(RUNS, id),
            row(PROGRESS, id),
            keys(STEPS, format!("{id}/")),
            keys(WAITS, format!("{id}/")),
        ];
        let (mut run, mut progress) = (None, None);
        let mut steps = BTreeMap::new();
        let mut waits = vec![];
        self.rows(&ranges, |range, entry| {
            match range {
                0 => run = Some((entry.value, entry.revision)),
                1 => progress = Some(entry),
                2 => {
                    let mut step: StepRecord = serde_json::from_value(entry.value)?;
                    if !values && step.ended_at.is_some() {
                        (step.input, step.output) = (Value::Null, Value::Null);
                    }
                    steps.insert(index_of(&entry.key)?, step);
                }
                _ => waits.push(serde_json::from_value(entry.value)?),
            }
            Ok(())
        })
        .await?;
        let (run, revision) = run.context("workflow run not found")?;
        let mut job = Job::decode(run, progress, revision, self.keeper())?;
        if !job.complete {
            ensure!(
                steps.len() == job.saved.steps && waits.len() == job.saved.waits,
                "the history of this run is not complete"
            );
            job.waits = waits.len();
            job.entry.run.waitpoints = waits;
            job.entry.run.steps.list = steps.into_values().collect();
            job.complete = true;
        }
        Ok(job)
    }
    /// The same run with all of its steps and waits.
    pub(crate) async fn complete(&self, job: Job) -> Result<Job> {
        self.complete_with(job, true).await
    }
    /// The same run with all that its end needs. Its records can have more
    /// values than the runs may have in memory, and only those of the steps
    /// that did not end are written again.
    pub(crate) async fn complete_to_end(&self, job: Job) -> Result<Job> {
        let tests = job.entry.run.test_step.is_some();
        self.complete_with(job, tests).await
    }
    async fn complete_with(&self, mut job: Job, values: bool) -> Result<Job> {
        if job.complete || self.rested(&mut job).await? {
            return Ok(job);
        }
        self.resting.forget(&job.entry.run.id);
        let full = self.read_with(&job.entry.run.id, values).await?;
        if (full.revision, full.progressed) != (job.revision, job.progressed) {
            return Err(StoreError::Conflict(job.entry.run.id).into());
        }
        Ok(full)
    }
    /// The size of the step records that the store has of a run.
    pub(crate) async fn recorded_bytes(&self, id: &str) -> Result<usize> {
        let row = self.store.get(PROGRESS, id).await?;
        let bytes = row.value.and_then(|row| row["kept"]["bytes"].as_u64());
        Ok(bytes.unwrap_or(0) as usize)
    }
    /// The step that a run waits for.
    pub(crate) async fn waiting_step(&self, job: &Job, wait: &Waitpoint) -> Result<StepRecord> {
        let run = &job.entry.run;
        if job.complete {
            return wait.step(run).cloned();
        }
        self.waited_step(&run.id, wait).await
    }
    pub(crate) async fn waited_step(&self, run: &str, wait: &Waitpoint) -> Result<StepRecord> {
        let index = wait.step_index.context("waitpoint step missing")?;
        let own = wait.step_path == wait.step_id;
        let row = self.store.get(STEPS, &step_key(run, index, own)).await?;
        let row = row.value.context("waitpoint step missing")?;
        Ok(serde_json::from_value(row)?)
    }
    /// What an answer shows of a run. `budget` is the number of bytes of step
    /// data that still fit in the answer.
    pub(crate) async fn view(
        &self,
        id: &str,
        detail: Detail,
        budget: &mut usize,
    ) -> Result<Option<View>> {
        let ranges = [
            row(RUNS, id),
            row(PROGRESS, id),
            keys(STEPS, format!("{id}/own/")),
        ];
        let (mut run, mut progress) = (None, None);
        let mut steps = BTreeMap::new();
        self.rows(&ranges, |range, entry| {
            match range {
                0 => run = Some((entry.value, entry.revision)),
                1 => progress = Some(entry),
                _ => {
                    let step = shown_step(entry.value, budget)?;
                    steps.insert(index_of(&entry.key)?, step);
                }
            }
            Ok(())
        })
        .await?;
        let Some((run, revision)) = run else {
            return Ok(None);
        };
        let job = Job::decode(run, progress, revision, self.keeper())?;
        if job.complete {
            return old_view(job, detail, budget).map(Some);
        }
        let Journal {
            mut run,
            kept,
            latest,
            ..
        } = job.entry;
        run.conceal();
        if detail == Detail::Iterations {
            let prefix = format!("{id}/each/");
            let mut after: Option<String> = None;
            let mut left = ITERATIONS;
            while left > 0 && *budget > 0 {
                let limit = left.min(32);
                let page = self
                    .store
                    .scan(STEPS, &prefix, after.as_deref(), limit as u32);
                let page = page.await?;
                left = if page.len() < limit { 0 } else { left - limit };
                after = page.last().map(|row| row.key.clone());
                for row in page {
                    let step = shown_step(row.value, budget)?;
                    steps.insert(index_of(&row.key)?, step);
                }
            }
        }
        let shown = match detail {
            Detail::Own => LISTED_WAITS,
            Detail::Iterations => SHOWN_WAITS,
        };
        let first = kept.waits.saturating_sub(shown);
        let mut waits = keys(WAITS, format!("{id}/"));
        waits.start = wait_key(id, first);
        let mut ended: Vec<Waitpoint> = vec![];
        self.rows(&[waits], |_, entry| {
            let mut wait: Waitpoint = serde_json::from_value(entry.value)?;
            wait.conceal();
            shrink_wait(&mut wait, budget)?;
            ended.push(wait);
            Ok(())
        })
        .await?;
        let shown = ended.iter().chain(&run.waiting);
        let shown = shown.filter(|wait| wait.kind != crate::WaitKind::Retry);
        let mut others: BTreeSet<_> = shown.filter_map(|wait| wait.step_index).collect();
        others.retain(|index| !steps.contains_key(index));
        let wanted = others.iter().chain(&latest).chain(&kept.failed).copied();
        let found = self.step_rows(id, wanted, &steps, budget).await?;
        let pick = |index: &usize| found.get(index).or_else(|| steps.get(index)).cloned();
        let waited = others.iter().filter_map(pick).collect();
        let last = latest.iter().filter_map(pick).collect();
        let failed = kept.failed.as_ref().and_then(pick);
        let error_name = failed.as_ref().and_then(|step| step.error_name.clone());
        if detail == Detail::Iterations
            && let (Some(index), Some(step)) = (kept.failed, failed)
        {
            // Whoever settles it needs its path.
            steps.insert(index, step);
        }
        let each = steps.values().filter(|step| !step.is_own()).count();
        let total = kept.steps - kept.own;
        run.steps.list = steps.into_values().collect();
        run.waitpoints = ended;
        Ok(Some(View {
            run,
            latest: last,
            iterations: (detail == Detail::Iterations && total > each).then_some(total),
            error_name,
            waited,
        }))
    }
    /// The records of loop bodies at these positions, apart from the known ones.
    async fn step_rows(
        &self,
        run: &str,
        wanted: impl Iterator<Item = usize>,
        known: &BTreeMap<usize, StepRecord>,
        budget: &mut usize,
    ) -> Result<BTreeMap<usize, StepRecord>> {
        let wanted: BTreeSet<_> = wanted.filter(|index| !known.contains_key(index)).collect();
        let keys: Vec<_> = wanted.iter().map(|i| step_key(run, *i, false)).collect();
        let mut found = BTreeMap::new();
        for keys in keys.chunks(32) {
            let keys: Vec<_> = keys.iter().map(String::as_str).collect();
            for row in self.store.lookup(STEPS, &keys).await? {
                let step = shown_step(row.value, budget)?;
                found.insert(index_of(&row.key)?, step);
            }
        }
        Ok(found)
    }
    /// Whether nobody else changed the run since.
    pub(crate) async fn owns(&self, job: &Job) -> Result<bool> {
        let id = &job.entry.run.id;
        let mut found = (0, 0);
        self.rows(&[row(RUNS, id), row(PROGRESS, id)], |range, entry| {
            if range == 0 {
                found.0 = entry.revision;
            } else {
                found.1 = entry.revision;
            }
            Ok(())
        })
        .await?;
        Ok(found == (job.revision, job.progressed))
    }
    /// Take a run out of the store. The caller commits `batch` and then calls
    /// [`Self::clear_removed`].
    pub(crate) fn remove_run(batch: &mut Commit, job: &Listed) -> Result<()> {
        let id = &job.run.id;
        batch
            .guard(RUNS, id, job.revision)
            .delete(RUNS, id)
            .delete(PROGRESS, id)
            .put(REMOVED, id, json!(true));
        if let Some(key) = &job.refused {
            batch.delete(REFUSED, key);
        }
        index::remove(batch, &job.run)
    }
    /// Delete the other rows of removed runs, also after an interruption.
    pub(crate) async fn clear_removed(&self) -> Result<()> {
        loop {
            let rows = self.store.scan(REMOVED, "", None, 128).await?;
            if rows.is_empty() {
                return Ok(());
            }
            for row in rows {
                self.clear_run(&row.key).await?;
                let prefix = format!("{}/", row.key);
                self.clear(STEPS, &prefix).await?;
                self.clear(WAITS, &prefix).await?;
                let mut batch = Commit::default();
                batch.delete(REMOVED, row.key);
                self.store.commit(batch).await?;
            }
        }
    }
}
/// The same for a run that an earlier version stored in one row.
fn old_view(job: Job, detail: Detail, budget: &mut usize) -> Result<View> {
    let Journal {
        mut run, latest, ..
    } = job.entry;
    run.conceal();
    let failed = run.steps.iter().rfind(|step| step.failed());
    let error_name = failed.and_then(|step| step.error_name.clone());
    let failed = failed.map(|step| step.path.clone());
    let mut latest: Vec<_> = latest.iter().map(|i| run.steps[*i].clone()).collect();
    let waits = run.waitpoints.iter().chain(&run.waiting);
    let waited = waits.filter_map(|wait| wait.step(&run).ok().cloned());
    let mut waited: Vec<_> = waited.filter(|step| !step.is_own()).collect();
    let total = run.steps.iter().filter(|step| !step.is_own()).count();
    let mut left = if detail == Detail::Own { 0 } else { ITERATIONS };
    let mut steps = std::mem::take(&mut run.steps.list);
    steps.retain(|step| {
        let failed = detail == Detail::Iterations && failed.as_ref() == Some(&step.path);
        let shown = step.is_own() || left > 0 || failed;
        if !step.is_own() {
            left = left.saturating_sub(1);
        }
        shown
    });
    for step in steps.iter_mut().chain(&mut latest).chain(&mut waited) {
        shrink_step(step, budget)?;
    }
    for wait in &mut run.waitpoints {
        shrink_wait(wait, budget)?;
    }
    let each = steps.iter().filter(|step| !step.is_own()).count();
    run.steps.list = steps;
    Ok(View {
        run,
        latest,
        iterations: (detail == Detail::Iterations && total > each).then_some(total),
        error_name,
        waited,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Builder, Workflow, links::LINKS};
    use ph_store::{MemoryStore, Store};
    use std::sync::Arc;

    async fn waiting() -> Result<(Arc<dyn Store>, Engine, Run)> {
        let store: Arc<dyn Store> = Arc::new(MemoryStore::default());
        let ask = json!({"id":"ask","key":"ask","pieceName":crate::CORE,"pieceVersion":"1",
            "actionName":"approval","config":{"title":"Go"}});
        let flow: Workflow =
            serde_json::from_value(json!({"id":"flow","definition":{"steps":[ask]}}))?;
        let engine = Builder::new(store.clone()).workflow(flow)?.build()?;
        let run = engine.run("flow", "one", json!({})).await?;
        Ok((store, engine, run))
    }
    /// A delivery that comes just before a pause lets the first save fail.
    #[tokio::test]
    async fn a_save_that_is_repeated_has_everything() -> Result<()> {
        let (store, engine, run) = waiting().await?;
        let mut job = engine.read(&run.id).await?;
        job.entry.run.status = crate::Status::Running;
        job.undocumented = true;
        let first = job.changes()?;
        let again = job.changes()?;
        assert_eq!(first.changes, again.changes);
        assert!(again.changes.iter().any(|(name, ..)| name == RUNS));
        let receipt = store.commit(again.clone()).await?;
        job.stored(&again, &receipt)?;
        assert_eq!(job.changes()?.changes.len(), 1);
        Ok(())
    }
    #[tokio::test]
    async fn a_run_has_more_links_than_a_page() -> Result<()> {
        let (store, engine, run) = waiting().await?;
        let id = &run.id;
        let mut batch = Commit::default();
        for n in 0..1100 {
            let link = json!({"run":id,"waitpoint":format!("{n:04}"),"path":"ask","leg":0,"kind":"WEBHOOK",
                "state":"OPEN","tokens":[],"expiresAt":null,"resumeAt":null});
            batch.put(LINKS, format!("{id}/{n:04}"), link);
        }
        store.commit(batch).await?;
        assert_eq!(engine.links(id).await?.len(), 1100);
        Ok(())
    }
}
