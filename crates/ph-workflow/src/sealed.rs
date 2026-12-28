//! The real values of runs that have not ended. The history has them without
//! their secrets, so a run that goes on after a pause or a restart takes them
//! from here. The vault encrypts them, and they are deleted when the run ends.
use crate::{
    Engine, Failure, Journal, Result, Run, RunResponse, StepRecord, Value, Waitpoint,
    history::Listed,
    journal::{Job, RUNS},
    json,
    redact::{Known, is_marked, marks, unavailable, was_marked, withhold},
    references,
    template::UNAVAILABLE_VALUE,
};
use ph_rt::time::Instant;
use ph_secrets::{RUN_VALUES, Vault};
use ph_store::{Commit, Store};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

/// `<run>/trigger`, `<run>/step/<index>`, `<run>/resume/<id>`, `<run>/known`
/// and `<run>/early/<id>`, or `batch/<id>/` for what a trigger found.
pub(crate) type Memory = Arc<Mutex<BTreeMap<String, Value>>>;
/// The answers of runs to the requests that they hold, by run and leg.
pub(crate) type Answers = Arc<Mutex<BTreeMap<(String, u32), (Instant, RunResponse)>>>;

/// Without a vault the values stay in memory, so they end with the process.
#[derive(Clone)]
pub(crate) enum Keeper {
    Vault(Vault),
    Memory(Memory),
}
impl Keeper {
    /// Part of the commit that stores the copy without secrets.
    pub fn put(&self, batch: &mut Commit, key: String, value: &Value) -> Result<()> {
        match self {
            Self::Vault(vault) => {
                let text = value.to_string();
                let sealed = vault.seal_record(RUN_VALUES, &key, &text)?;
                // The cleanup of unused files cannot read the sealed text.
                let row = json!({"sealed":sealed,"files":files(&text)});
                batch.put(RUN_VALUES, key, row);
            }
            Self::Memory(memory) => {
                let mut memory = memory.lock().unwrap_or_else(PoisonError::into_inner);
                let mut value = value.clone();
                if let Some(list) = value.as_array_mut().filter(|_| key.ends_with("/known")) {
                    // Another answer to this run can have added some.
                    let before = memory.get(&key).and_then(Value::as_array);
                    list.extend(before.into_iter().flatten().cloned());
                }
                memory.insert(key, value);
            }
        }
        Ok(())
    }
    /// The commit failed. The store has nothing of it, so neither has this.
    pub fn undo(&self, prefix: &str) {
        if let Self::Memory(memory) = self {
            let mut memory = memory.lock().unwrap_or_else(PoisonError::into_inner);
            memory.retain(|key, _| !key.starts_with(prefix));
        }
    }
    /// The values below `prefix`, by the rest of their keys. One that does not
    /// open is missing.
    async fn load(&self, store: &dyn Store, prefix: &str) -> Result<BTreeMap<String, Value>> {
        let mut found = BTreeMap::new();
        let vault = match self {
            Self::Vault(vault) => vault,
            Self::Memory(memory) => {
                let memory = memory.lock().unwrap_or_else(PoisonError::into_inner);
                let rows = memory.range(prefix.to_owned()..);
                let rows = rows.map_while(|(key, value)| Some((key.strip_prefix(prefix)?, value)));
                found.extend(rows.map(|(key, value)| (key.to_owned(), value.clone())));
                return Ok(found);
            }
        };
        let mut after = None;
        loop {
            let rows = store.scan(RUN_VALUES, prefix, after.as_deref(), 64).await?;
            let last = rows.len() < 64;
            for row in rows {
                let sealed = row.value["sealed"].as_str().unwrap_or_default();
                let value = vault.open_record(RUN_VALUES, &row.key, sealed);
                match value.and_then(|text| Ok(serde_json::from_str(text.expose())?)) {
                    Ok(value) => {
                        found.insert(row.key[prefix.len()..].to_owned(), value);
                    }
                    Err(_) => tracing::warn!(
                        key = row.key,
                        "a sealed value of a workflow run cannot be opened with this master key"
                    ),
                }
                after = Some(row.key);
            }
            if last {
                return Ok(found);
            }
        }
    }
}
/// The hashes of the attachments that a text names.
pub(crate) fn files(text: &str) -> BTreeSet<String> {
    let text = text.to_ascii_lowercase();
    text.match_indices("v1:")
        .filter_map(|(at, _)| text.get(at..at + 67))
        .filter(|name| name[3..].bytes().all(|b| b.is_ascii_hexdigit()))
        .map(str::to_owned)
        .collect()
}
pub(crate) fn step_part(index: usize) -> String {
    format!("step/{index:08}")
}
pub(crate) fn texts(value: &Value) -> impl Iterator<Item = String> {
    let texts = value.as_array().into_iter().flatten();
    texts.filter_map(|text| text.as_str().map(str::to_owned))
}

pub(crate) fn withhold_all(copy: Value, what: &str, former: bool) -> Value {
    let what = format!("{what} is unavailable: the run journal holds it redacted");
    withhold(copy, &what, marks(former))
}
/// What a source brings for a new run, or for one that waits.
#[derive(Clone)]
pub(crate) struct Given {
    pub payload: Value,
    /// Secrets that it can have in it.
    pub known: Known,
    /// It is only the copy without secrets.
    pub partial: bool,
    /// The bytes of an item that is too large for a run. The payload only says
    /// so, and the run fails.
    pub too_large: Option<usize>,
}
impl From<Value> for Given {
    fn from(payload: Value) -> Self {
        Self::new(payload, Known::default())
    }
}
impl Given {
    pub fn new(payload: Value, known: Known) -> Self {
        Self {
            payload,
            known,
            partial: false,
            too_large: None,
        }
    }
    pub fn too_large(bytes: usize) -> Self {
        Self {
            too_large: Some(bytes),
            ..crate::history::too_large(bytes).into()
        }
    }
    /// Whether `run` started with the same payload.
    pub fn started(&self, run: &Run) -> bool {
        resembles(&run.trigger, &self.payload)
    }
}
/// The history can hide more of a payload later, when its run opens a secret.
fn resembles(copy: &Value, payload: &Value) -> bool {
    match (copy, payload) {
        (Value::Array(a), Value::Array(b)) => {
            a.len() == b.len() && a.iter().zip(b).all(|(a, b)| resembles(a, b))
        }
        (Value::Object(a), Value::Object(b)) => {
            a.len() == b.len()
                && a.iter().all(|(name, a)| match b.get(name) {
                    Some(b) => resembles(a, b),
                    None => was_marked(&json!(name)),
                })
        }
        _ => copy == payload || was_marked(copy) || was_marked(payload),
    }
}

impl Known {
    pub fn response(&self, response: &RunResponse) -> RunResponse {
        let copy = self.value(&json!(response));
        serde_json::from_value(copy).unwrap_or_default()
    }
    pub fn failure(&self, failure: Failure) -> Failure {
        Failure {
            name: self.text(&failure.name),
            message: self.text(&failure.message),
            ..failure
        }
    }
    /// What the history shows of a step, or of a run.
    pub fn record(&self, row: &mut Value) {
        for part in ["input", "output", "response"] {
            if let Some(value) = row.get_mut(part).filter(|value| !value.is_null()) {
                *value = self.value(value);
            }
        }
        for part in ["port", "error", "errorName"] {
            if let Some(Value::String(text)) = row.get_mut(part) {
                *text = self.text(text);
            }
        }
    }
}
impl Waitpoint {
    pub(crate) fn conceal(&mut self) {
        let known = Known::default();
        self.response = self.response.as_ref().map(|r| known.response(r));
    }
}
impl StepRecord {
    pub(crate) fn conceal(&mut self, known: &Known) {
        self.input = known.value(&self.input);
        references::shorten(&mut self.output);
        self.output = known.value(&self.output);
        self.error = self.error.as_deref().map(|text| known.text(text));
    }
}
impl Run {
    /// Earlier versions stored more than an answer may show.
    pub(crate) fn conceal(&mut self) {
        let known = Known::default();
        self.trigger = known.value(&self.trigger);
        self.error = self.error.as_deref().map(|text| known.text(text));
        self.response = self.response.as_ref().map(|r| known.response(r));
        for wait in self.waitpoints.iter_mut().chain(&mut self.waiting) {
            wait.conceal();
        }
        conceal(self.steps.all_quietly());
    }
}
pub(crate) fn conceal(steps: &mut [StepRecord]) {
    for step in steps {
        step.conceal(&Known::default());
    }
}

impl Job {
    /// These values must not show in the history from now on.
    pub fn learn(&mut self, known: &Known) {
        if self.known.join(known) {
            self.learned = true;
            // The payload can have them, too.
            self.copy = None;
        }
    }
}
impl Journal {
    /// Put the real values back. Those that are gone become errors for the
    /// steps that read them, because the copy without secrets is no data.
    fn reveal(&mut self, mut kept: BTreeMap<String, Value>) {
        let former = !self.sealed;
        let marked: fn(&Value) -> bool = if former { was_marked } else { is_marked };
        let real = |copy: &mut Value, part: Option<Value>, what: &str| {
            if !marked(copy) {
                return;
            }
            *copy = match part {
                // The value of an earlier version can have its mark.
                Some(value) if former => withhold_all(value, what, former),
                Some(value) => value,
                None => withhold_all(copy.take(), what, former),
            };
        };
        let run = &mut self.run;
        real(
            &mut run.trigger,
            kept.remove("trigger"),
            "The trigger payload",
        );
        for index in 0..run.steps.len() {
            let step = &run.steps[index];
            let referenced = references::has_any(&step.output);
            if !marked(&step.input) && !marked(&step.output) && !referenced {
                continue;
            }
            let mut part = kept.remove(&step_part(index));
            let mut take = |name: &str| part.as_mut().map(|part| part[name].take());
            let (input, output) = (take("input"), take("output"));
            let step = run.steps.quietly(index);
            let what = format!("Input of step \"{}\"", step.key);
            real(&mut step.input, input, &what);
            let what = format!("Output of step \"{}\"", step.key);
            match output {
                Some(output) if referenced && former => {
                    step.output = withhold_all(output, &what, former);
                }
                Some(output) if referenced => step.output = output,
                output => {
                    real(&mut step.output, output, &what);
                    references::withhold(&mut step.output, &what);
                }
            }
        }
        if let Some(resume) = &mut self.resume {
            let what = "The answer that this run waited for";
            let id = self.answer.as_deref().unwrap_or_default();
            real(resume, kept.remove(&format!("resume/{id}")), what);
        }
        if let Some(samples) = kept.remove("samples") {
            self.samples = samples;
        }
        if let (Some(tested), Some(samples)) = (&run.test_step, self.samples.as_object_mut()) {
            // The tests of other steps keep only the copy without secrets.
            for (key, sample) in samples {
                if marked(sample) {
                    let what =
                        format!("\"{tested}\" reads a value redacted from the last test of {key}");
                    *sample = withhold(sample.take(), &what, marks(former));
                }
            }
        }
    }
}
impl Engine {
    pub(crate) fn keeper(&self) -> Keeper {
        match self.secrets.vault() {
            Some(vault) => Keeper::Vault(vault.clone()),
            None => Keeper::Memory(self.memory.clone()),
        }
    }
    pub(crate) async fn kept(&self, prefix: &str) -> Result<BTreeMap<String, Value>> {
        self.keeper().load(self.store.as_ref(), prefix).await
    }
    /// The secret values that a run has used until its last save.
    pub(crate) async fn known_to(&self, run: &str) -> Result<Known> {
        let kept = self.kept(&format!("{run}/known")).await?;
        Ok(Known::of(kept.values().flat_map(texts)))
    }
    /// Give a run that goes on its real values.
    pub(crate) async fn reveal(&self, job: &mut Job) -> Result<()> {
        if job.real {
            if job.complete && !job.entry.sealed {
                // An earlier version stored values with its own mark in them.
                job.entry.reveal(BTreeMap::new());
            }
            return Ok(());
        }
        let mut kept = self.kept(&format!("{}/", job.entry.run.id)).await?;
        if let Some(known) = kept.remove("known") {
            job.known.extend(texts(&known));
        }
        if is_marked(&job.entry.run.trigger) {
            job.trigger_kept = true;
        }
        job.entry.reveal(kept);
        job.real = true;
        Ok(())
    }
    pub(crate) async fn forget_values(&self, prefix: &str) -> Result<()> {
        self.keeper().undo(prefix);
        self.resting.forget(prefix.trim_end_matches('/'));
        self.clear(RUN_VALUES, prefix).await
    }
    /// Delete what an interruption left behind. `batches` are the ones whose
    /// runs did not start yet.
    pub(crate) async fn sweep_values(&self) -> Result<()> {
        let mut after: Option<String> = None;
        loop {
            let after_key = after.as_deref();
            let rows = self.store.scan(RUN_VALUES, "", after_key, 1).await?;
            let Some(row) = rows.into_iter().next() else {
                return Ok(());
            };
            let (owner, rest) = row.key.split_once('/').unwrap_or((&row.key, ""));
            let prefix = if owner == "batch" {
                let id = rest.split('/').next().unwrap_or_default();
                format!("batch/{id}/")
            } else {
                format!("{owner}/")
            };
            let needed = if owner == "batch" {
                self.owes(&prefix).await?
            } else {
                let run = self.store.get(RUNS, owner).await?;
                let run = run
                    .value
                    .map(|value| Listed::decode(value, run.revision))
                    .transpose()?;
                run.is_some_and(|listed| !listed.run.status.terminal())
            };
            if !needed {
                self.clear(RUN_VALUES, &prefix).await?;
            }
            // Behind every key with this prefix.
            after = Some(format!("{}0", &prefix[..prefix.len() - 1]));
        }
    }

    /// Keep the real answer for the request that this run holds, if the
    /// history gets another one. A request and its run are in one process.
    pub(crate) fn hold_answer(&self, job: &Job) {
        let run = &job.entry.run;
        let Some(response) = run.held_response().filter(|_| job.real) else {
            return;
        };
        if !is_marked(&job.known.value(&json!(response))) {
            return;
        }
        let limit = self.limits.webhook_timeout + Duration::from_secs(60);
        let mut answers = self.answers.lock().unwrap_or_else(PoisonError::into_inner);
        answers.retain(|_, (since, _)| since.elapsed() < limit);
        let answer = (Instant::now(), response.clone());
        answers.insert((run.id.clone(), run.leg), answer);
    }
    /// The answer of a run for the request that holds this leg of it. The
    /// answer of a later leg is for somebody else.
    pub(crate) fn real_answer(&self, run: &mut Run, leg: u32) {
        let marked = |response| is_marked(&json!(response));
        if run.leg <= leg && !run.held_response().is_some_and(marked) {
            return;
        }
        let answers = self.answers.lock().unwrap_or_else(PoisonError::into_inner);
        let held = answers.get(&(run.id.clone(), leg));
        if held.is_none() && !run.held_response().is_some_and(marked) {
            return;
        }
        run.response = Some(held.map_or_else(
            || RunResponse {
                status: Some(500),
                body: json!({"error":"The answer of this run has a secret, and the server that has it did not send it"}),
                ..Default::default()
            },
            |(_, response)| response.clone(),
        ));
    }
}
/// The error of a step that would read a value which is gone.
pub(crate) fn missing(input: &Value, resume: Option<&Value>) -> Option<Failure> {
    let why = unavailable(input).or_else(|| resume.and_then(unavailable))?;
    Some(Failure::new(UNAVAILABLE_VALUE, why))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Builder;
    use ph_store::MemoryStore;

    #[tokio::test]
    async fn a_request_gets_only_the_answer_of_its_own_leg() -> Result<()> {
        let flow =
            serde_json::from_value(json!({"id":"flow","definition":{"steps":[],"edges":[]}}))?;
        let store = Arc::new(MemoryStore::default());
        let engine = Builder::new(store).workflow(flow)?.build()?;
        let mut run = engine.run("flow", "1", json!({})).await?;
        let answer = |token: &str| RunResponse {
            body: json!({"token":token}),
            ..Default::default()
        };
        run.leg = 1;
        run.response = Some(answer("[redacted:token]"));
        for (leg, token) in [(0, "first"), (1, "second")] {
            let answer = (Instant::now(), answer(token));
            engine
                .answers
                .lock()
                .unwrap()
                .insert((run.id.clone(), leg), answer);
        }
        let body = |leg| {
            let mut run = run.clone();
            engine.real_answer(&mut run, leg);
            run.response.unwrap()
        };
        assert_eq!(body(0).body["token"], "first");
        assert_eq!(body(1).body["token"], "second");
        engine.answers.lock().unwrap().remove(&(run.id.clone(), 0));
        assert_eq!(body(0).status, Some(500));
        Ok(())
    }
}
