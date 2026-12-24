//! Durable admission, delivery deduplication, concurrency slots and waits.
use crate::{
    Answer, Concurrency, Engine, Journal, OnFailure, Parent, Result, Run, Status, Value, WaitKind,
    Workflow, automatic,
    definitions::DEFINITIONS,
    digest,
    history::{Kept, Listed},
    index::{List, Place},
    json,
    links::{CALLBACKS, LINKS, StoredLink, failure_callback},
    observe::Leg,
    queue_of,
    redact::{Known as Secrets, is_marked, was_marked},
    sealed::{Given, Keeper},
};
use anyhow::{Context, bail, ensure};
use ph_sdk::Subject;
use ph_store::{Commit, Lease};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};
use uuid::Uuid;
pub(crate) const POOL: &str = "workflow.scheduler";
pub(crate) const RUNS: &str = "workflow.runs";
const CLAIMS: &str = "workflow.claims";
pub(crate) const CANCEL: &str = "workflow.cancel";
pub(crate) const EVERY_QUEUE_FULL: &str = "workflow queue full";
pub(crate) const QUEUE_FULL: &str = "too many runs of this workflow are queued";
pub(crate) const PARKED: &str = "Skipped: this workflow is PARKED";
pub(crate) const PARKED_NAME: &str = "WorkflowParked";
/// The payload of this run is lost, because it was larger than a run may have.
const TOO_LARGE: &str = "TriggerItemTooLarge";

#[derive(Default, Serialize, Deserialize)]
pub(crate) struct Pool {
    pending: Vec<(String, String)>,
    active: BTreeMap<String, String>,
    pub waiting: BTreeMap<String, Option<u64>>,
    parked: BTreeSet<String>,
    /// The revision that failed. Earlier versions did not record it.
    #[serde(default)]
    parked_revisions: BTreeMap<String, String>,
    /// The lists of runs have a row for each run. An earlier version drops this
    /// when it starts a run, because it writes no such row.
    #[serde(default)]
    pub indexed: bool,
}
/// What it means that a delivery already has a run.
#[derive(Clone, Copy)]
enum Known {
    /// The same request again. It gets that run.
    Same,
    /// A repeated event, for this many milliseconds.
    For(u64),
}
pub(crate) enum Slot {
    Taken,
    Busy,
    /// The workflow is parked, and a trigger started this run.
    Parked,
}
impl Pool {
    pub fn unfinished(&self) -> impl Iterator<Item = &String> {
        let pending = self.pending.iter().map(|(id, _)| id);
        pending.chain(self.active.keys()).chain(self.waiting.keys())
    }
    pub fn counts(&self) -> crate::RunCounts {
        crate::RunCounts {
            in_flight: self.active.len(),
            waiting: self.pending.len(),
            suspended: self.waiting.len(),
        }
    }
    pub fn remove(&mut self, id: &str) {
        self.active.remove(id);
        self.pending.retain(|(k, _)| k != id);
        self.waiting.remove(id);
    }
    fn unpark(&mut self, id: &str) {
        self.parked.remove(id);
        self.parked_revisions.remove(id);
    }
    fn busy(&self, id: &str) -> usize {
        self.active.values().filter(|s| s.as_str() == id).count()
    }
}

/// The run of one step, with the outputs of others.
pub(crate) struct Test {
    pub flow: Arc<Workflow>,
    pub step: String,
    pub outputs: Value,
    /// Those that the outputs have data of. None if they are unknown.
    pub documents: Option<BTreeSet<String>>,
    /// Who tests the draft of a document. The step has the access of this
    /// person.
    pub person: Option<Subject>,
}
#[derive(Clone)]
pub(crate) struct Job {
    pub entry: Journal,
    pub(crate) revision: u64,
    /// The revision of the progress.
    pub(crate) progressed: u64,
    /// `entry` has all steps and former waits, and not only those that the
    /// store does not have yet.
    pub(crate) complete: bool,
    pub(crate) saved: Kept,
    /// How many of the former waits in `entry` the store has.
    pub(crate) waits: usize,
    /// An earlier version started this run and did not say of which documents
    /// it has data.
    pub(crate) undocumented: bool,
    /// The row of the run in the store, without the payload.
    pub(crate) state: Value,
    /// The same after the next commit, if that changes it.
    pub(crate) next: Option<Value>,
    pub(crate) keeper: Keeper,
    /// What must not show in the history.
    pub(crate) known: Secrets,
    /// `known` has more than the store.
    pub(crate) learned: bool,
    /// `entry` has the values that steps get. Otherwise it has the copies of
    /// the history, which are no data.
    pub(crate) real: bool,
    /// The answer in `entry` is new, also if the rest is not real.
    pub(crate) answered: bool,
    /// An earlier version started this run, so the record of its documents can
    /// be incomplete.
    pub(crate) earlier: bool,
    /// The payload as the history shows it.
    pub(crate) copy: Option<Value>,
    /// The real payload needs no further row.
    pub(crate) trigger_kept: bool,
}
impl Job {
    /// A run that the store does not have yet.
    fn new(entry: Journal, keeper: Keeper, given: &Given) -> Self {
        Self {
            keeper,
            known: given.known.clone(),
            learned: given.known.values().next().is_some(),
            real: true,
            answered: false,
            earlier: false,
            copy: given.partial.then(|| given.payload.clone()),
            trigger_kept: given.partial,
            revision: 0,
            progressed: 0,
            complete: true,
            saved: Kept::default(),
            waits: 0,
            undocumented: !entry.run.documents_recorded,
            state: Value::Null,
            next: None,
            entry,
        }
    }
    /// Not the next attempt at a step, which belongs to work that began.
    pub fn begins(&self) -> bool {
        !self.entry.started || self.entry.resume.is_some()
    }
}
impl Engine {
    pub(crate) async fn delivered(&self, flow: &str, delivery: &str) -> Result<bool> {
        Ok(self
            .store
            .get(CLAIMS, &digest(&(flow, delivery))?)
            .await?
            .value
            .is_some())
    }
    /// The claim goes with its run, unless a later run has it by now.
    pub(crate) async fn release_claim(&self, job: &Listed, batch: &mut Commit) -> Result<()> {
        let claim = self.store.get(CLAIMS, &job.claim).await?;
        if claim.value.is_some_and(|run| run == job.run.id.as_str()) {
            batch
                .guard(CLAIMS, &job.claim, claim.revision)
                .delete(CLAIMS, &job.claim);
        }
        Ok(())
    }
    /// Without the parked state of workflows that changed since.
    pub(crate) async fn pool(&self) -> Result<(u64, Pool)> {
        let (revision, mut pool) = self.stored_pool().await?;
        self.unpark_changed(&mut pool)?;
        Ok((revision, pool))
    }
    /// True when it changed the pool.
    pub(crate) fn unpark_changed(&self, pool: &mut Pool) -> Result<bool> {
        let mut changed = false;
        for id in pool.parked.clone() {
            let Some(current) = self.marker(&id)? else {
                continue;
            };
            let failed = pool.parked_revisions.get(&id);
            if failed.is_some_and(|failed| *failed == current) {
                continue;
            }
            if failed.is_some() {
                pool.unpark(&id);
            } else {
                // Parked by an earlier version. The next change clears it.
                pool.parked_revisions.insert(id, current);
            }
            changed = true;
        }
        Ok(changed)
    }
    /// Whether the failure of this run parks its workflow. A run of a former
    /// definition says nothing about the current one.
    pub(crate) fn parks(&self, run: &Run) -> Result<bool> {
        Ok(match self.flow(&run.workflow_id) {
            Some(flow) if run.status == Status::Failed && run.automatic() => {
                flow.policy.on_failure == OnFailure::Park && digest(flow.as_ref())? == run.revision
            }
            _ => false,
        })
    }
    fn park_after(&self, run: &Run, pool: &mut Pool) -> Result<()> {
        if self.parks(run)? {
            let id = &run.workflow_id;
            pool.parked.insert(id.clone());
            if let Some(marker) = self.marker(id)? {
                pool.parked_revisions.insert(id.clone(), marker);
            }
        }
        Ok(())
    }
    pub(crate) async fn stored_pool(&self) -> Result<(u64, Pool)> {
        let row = self.store.get(POOL, "slots").await?;
        Ok((
            row.revision,
            row.value
                .map(serde_json::from_value)
                .transpose()?
                // No run has started yet.
                .unwrap_or(Pool {
                    indexed: true,
                    ..Pool::default()
                }),
        ))
    }
    /// A run as its history shows it, without secrets.
    pub async fn get(&self, id: &str) -> Result<Run> {
        let mut run = self.read(id).await?.entry.run;
        run.conceal();
        Ok(run)
    }
    pub(crate) async fn contains_run(&self, id: &str) -> Result<bool> {
        Ok(self.store.get(RUNS, id).await?.value.is_some())
    }
    /// The run that has this pending waitpoint, without its steps.
    pub(crate) async fn waiting_for(&self, waitpoint: &str) -> Result<Option<Run>> {
        for id in self.pool().await?.1.waiting.keys() {
            let run = self.state(id).await?;
            if run
                .waiting
                .as_ref()
                .is_some_and(|w| w.waitpoint_id == waitpoint)
            {
                return Ok(Some(run));
            }
        }
        Ok(None)
    }
    pub async fn list(&self, after: Option<&str>, limit: u32) -> Result<Vec<Run>> {
        let mut runs = vec![];
        for mut listed in self.listed(after, limit).await? {
            if listed.complete {
                listed.run.conceal();
                runs.push(listed.run);
            } else {
                runs.push(self.get(&listed.run.id).await?);
            }
        }
        Ok(runs)
    }
    /// The definition that a new run gets. An error says why none can start.
    pub fn workflow(&self, id: &str) -> Result<Arc<Workflow>> {
        if let Some(flow) = self.flows.get(id) {
            return Ok(flow.clone());
        }
        match (&self.documents, self.entry(id)) {
            (Some(docs), Some(entry)) => docs.armed(&entry),
            _ => bail!("workflow not registered"),
        }
    }
    /// A source must reuse the same delivery id following a lost response.
    pub async fn fire(&self, id: &str, delivery: &str, payload: Value) -> Result<Run> {
        self.fire_with(id, delivery, payload.into()).await
    }
    pub(crate) async fn fire_with(&self, id: &str, delivery: &str, given: Given) -> Result<Run> {
        self.admit(id, delivery, given, None, None, None).await
    }
    /// Start a run unless this delivery started one within `ttl`. What it
    /// brings does not matter then.
    pub(crate) async fn fire_once(
        &self,
        id: &str,
        delivery: &str,
        ttl: Duration,
        given: Given,
    ) -> Result<Option<Run>> {
        let known = Known::For(u64::try_from(ttl.as_millis()).unwrap_or(u64::MAX));
        self.admit_as(id, delivery, given, None, None, None, known)
            .await
    }
    pub(crate) async fn preview(&self, payload: Value, test: Test) -> Result<Run> {
        let delivery = format!("test/{}", Uuid::new_v4());
        let id = test.flow.id.clone();
        let mut given = Given::from(payload);
        // The sample of the trigger is a copy, too.
        given.partial = was_marked(&given.payload);
        let documents = test.documents.clone().unwrap_or_default();
        let run = self
            .admit(&id, &delivery, given, None, Some(test), None)
            .await?;
        ensure!(
            !self.forget_erased(&documents).await?,
            "a document of the samples was erased"
        );
        Ok(run)
    }
    /// Keep the test of a trigger as a run that is over, unless one of its
    /// documents was erased in the meantime.
    pub(crate) async fn keep_run(&self, run: Run, documents: &BTreeSet<String>) -> Result<()> {
        let id = run.id.clone();
        let claim = digest(&(&run.workflow_id, &id))?;
        let given = Given::from(run.trigger.clone());
        let journal = Journal {
            frames: vec![],
            started: true,
            ..Journal::new(run, claim, &Default::default(), Value::Null)
        };
        let mut batch = Job::new(journal, self.keeper(), &given).changes()?;
        Self::note_documents(&mut batch, &id, Some(documents))?;
        batch.guard(RUNS, &id, 0);
        self.store.commit(batch).await?;
        ensure!(
            !self.forget_erased(documents).await?,
            "a document of the sample was erased"
        );
        Ok(())
    }
    pub async fn rerun(&self, prior: &str, delivery: &str) -> Result<Run> {
        self.start_again(prior, delivery, false).await
    }
    /// A rerun that also repeats an INDETERMINATE step, which can do its work a
    /// second time. Only a person can decide that.
    pub async fn rerun_and_repeat(&self, prior: &str, delivery: &str) -> Result<Run> {
        self.start_again(prior, delivery, true).await
    }
    async fn start_again(&self, prior: &str, delivery: &str, repeat: bool) -> Result<Run> {
        let job = self.read(prior).await?;
        let marked = if job.entry.sealed {
            is_marked
        } else {
            was_marked
        };
        let prev = job.entry.run;
        ensure!(prev.status.terminal(), "run is still active");
        ensure!(prev.test_step.is_none(), "rerun a preview using testStep");
        ensure!(
            prev.error_name.as_deref() != Some(TOO_LARGE),
            "Trigger payload of run \"{prior}\" was too large to keep and cannot be replayed; fire the workflow again instead of rerunning it"
        );
        let mut steps = prev.steps.iter();
        let unknown = steps.find(|step| step.status == crate::StepStatus::Indeterminate);
        if let Some(step) = unknown.filter(|_| !repeat) {
            bail!(
                "Step \"{}\" is INDETERMINATE, so a rerun could do its work twice. Settle it with settleWorkflowStep, or confirm with rerunWorkflow and repeatIndeterminate",
                step.key
            );
        }
        ensure!(
            !marked(&prev.trigger),
            "Trigger payload of run \"{prior}\" was redacted and cannot be replayed; fire the workflow again instead of rerunning it"
        );
        self.admit(
            &prev.workflow_id,
            delivery,
            prev.trigger.into(),
            Some(prior.to_string()),
            None,
            None,
        )
        .await
    }
    pub(crate) async fn admit(
        &self,
        id: &str,
        delivery: &str,
        given: Given,
        previous: Option<String>,
        test: Option<Test>,
        parent: Option<Parent>,
    ) -> Result<Run> {
        self.admit_as(id, delivery, given, previous, test, parent, Known::Same)
            .await?
            .context("a delivery without a run")
    }
    /// None only for a delivery that [`Known::For`] refuses.
    #[allow(clippy::too_many_arguments)]
    async fn admit_as(
        &self,
        id: &str,
        delivery: &str,
        given: Given,
        previous: Option<String>,
        test: Option<Test>,
        parent: Option<Parent>,
        known: Known,
    ) -> Result<Option<Run>> {
        ensure!(
            !delivery.trim().is_empty() && delivery.len() <= 2048,
            "missing delivery identifier"
        );
        self.limits.admits(&given.payload, "workflow input")?;
        let (flow, publisher) = match &test {
            Some(test) => (test.flow.clone(), test.person.clone()),
            None => {
                let kind = trigger_kind(delivery, previous.is_some());
                self.count_refusal(kind, Box::pin(self.ready(id))).await?
            }
        };
        let flow = flow.as_ref();
        let claim = digest(&(id, delivery))?;
        let version = digest(flow)?;
        let now = self.store.now_ms().await?;
        let run_id = Uuid::now_v7().to_string();
        let policy = &flow.policy;
        let kind = trigger_kind(delivery, previous.is_some());
        let deadline = policy.deadline(now);
        let drive_id = self.drives(id).await?.pop_first();
        // The new run starts with data of these documents.
        let source = previous.as_ref().or(parent.as_ref().map(|p| &p.run_id));
        let inherited = match (&test, source) {
            (Some(test), _) => test.documents.clone(),
            (None, Some(source)) => self.documents_of(&self.state(source).await?).await?,
            (None, None) => Some(BTreeSet::new()),
        };
        for _ in 0..32 {
            let prior = self.store.get(CLAIMS, &claim).await?;
            if let Some(v) = &prior.value {
                let claimed = v.as_str().context("invalid delivery claim")?;
                match known {
                    Known::Same => {
                        let mut stored = self.read(claimed).await?.entry.run;
                        // The limit for an item can have changed since.
                        let lost = given.too_large.is_some()
                            || stored.error_name.as_deref() == Some(TOO_LARGE);
                        ensure!(
                            (lost || given.started(&stored)) && stored.previous == previous,
                            "delivery reused with different input"
                        );
                        stored.conceal();
                        return Ok(Some(stored));
                    }
                    Known::For(ttl) => {
                        let stored = self.find(claimed).await?;
                        // Nothing happened for an event that a parked workflow
                        // refused, so somebody can send it again later.
                        let done = |run: Run| {
                            run.error_name.as_deref() != Some(PARKED_NAME)
                                && now <= run.fired_at.saturating_add(ttl)
                        };
                        if stored.is_some_and(done) {
                            return Ok(None);
                        }
                    }
                }
            }
            let source = match source {
                Some(id) => {
                    let row = self.store.get(RUNS, id).await?;
                    ensure!(row.value.is_some(), "workflow run not found");
                    Some((id, row.revision))
                }
                None => None,
            };
            let (revision, mut pool) = self.pool().await?;
            let queue = queue_of(id, test.as_ref().is_some_and(|test| test.person.is_some()));
            let queued = pool.pending.iter().filter(|(_, w)| *w == queue).count();
            // The history shows a firing that was dropped.
            let lost;
            let parked = pool.parked.contains(id) && automatic(kind);
            let refused = if let Some(size) = given.too_large {
                // It never gets a place, so it holds up no other run.
                lost = format!(
                    "The trigger gave an item of {size} bytes. A run can have {} (inputBytes), so this item is lost",
                    self.limits.input_bytes
                );
                Some(lost.as_str())
            } else if parked {
                Some(PARKED)
            } else if policy.concurrency == Concurrency::Singleton
                && (pool.busy(&queue) > 0 || queued > 0)
            {
                Some("SINGLETON workflow is busy")
            } else if previous.is_none() && queued >= self.limits.max_queued_per_workflow {
                Some(QUEUE_FULL)
            } else {
                None
            };
            if refused.is_none() {
                ensure!(
                    pool.pending.len() + pool.waiting.len() < self.limits.max_queued,
                    "{EVERY_QUEUE_FULL}"
                );
                pool.pending.push((run_id.clone(), queue));
            }
            let mut run = Run {
                id: run_id.clone(),
                workflow_id: id.to_owned(),
                workflow_name: self.title(flow),
                drive_id: drive_id.clone(),
                workflow_version: flow.version.unwrap_or(1),
                trigger_kind: kind.into(),
                revision: version.clone(),
                status: match refused {
                    Some(_) if given.too_large.is_some() => Status::Failed,
                    Some(_) => Status::Cancelled,
                    None => Status::Pending,
                },
                fired_at: now,
                deadline,
                finished_at: refused.map(|_| now),
                steps: Default::default(),
                error: refused.map(str::to_owned),
                error_name: match given.too_large {
                    Some(_) => Some(TOO_LARGE.to_owned()),
                    None => parked.then(|| PARKED_NAME.to_owned()),
                },
                trigger: given.payload.clone(),
                test_step: test.as_ref().map(|test| test.step.clone()),
                waiting: None,
                waitpoints: vec![],
                previous: previous.clone(),
                response: None,
                leg: 0,
                parent: parent.clone(),
                documents_recorded: true,
                publisher: publisher.clone(),
            };
            let journal = if let Some(test) = &test {
                let one = flow.test_definition(&test.step)?;
                let outputs = test.outputs.clone();
                // An earlier version can have stored the samples.
                let former = was_marked(&outputs) || was_marked(&run.trigger);
                Journal {
                    sealed: !former,
                    ..Journal::new(run.clone(), claim.clone(), &one.definition, outputs)
                }
            } else {
                Journal::new(run.clone(), claim.clone(), &flow.definition, Value::Null)
            };
            let mut b = Job::new(journal, self.keeper(), &given).changes()?;
            if refused.is_none() {
                let stored = self.store.get(DEFINITIONS, &version).await?;
                b.guard(DEFINITIONS, &version, stored.revision);
                if stored.value.is_none() {
                    b.put(DEFINITIONS, &version, serde_json::to_value(flow)?);
                }
            }
            Self::note_documents(&mut b, &run_id, inherited.as_ref())?;
            if let Some((id, revision)) = source {
                // A purge that deletes it has to see this run as well.
                b.guard(RUNS, id, revision);
            }
            self.park_after(&run, &mut pool)?;
            // A workflow that waits for a refused call has to go on.
            if let Some((key, callback)) = failure_callback(&run)? {
                b.put(CALLBACKS, key, callback);
            }
            b.guard(POOL, "slots", revision)
                .guard(CLAIMS, &claim, prior.revision)
                .guard(RUNS, &run_id, 0)
                .put(POOL, "slots", json!(pool))
                .put(CLAIMS, &claim, json!(run_id));
            match self.store.commit(b).await {
                Ok(_) => {
                    if run.status.terminal() {
                        self.leg_ended(Leg::of(&run), run.status, now);
                        Box::pin(self.report_failure(&run)).await?;
                    }
                    self.wake.notify_one();
                    run.conceal();
                    return Ok(Some(run));
                }
                Err(e) => {
                    self.keeper().undo(&format!("{run_id}/"));
                    if !e.is_conflict() {
                        return Err(e.into());
                    }
                }
            }
        }
        bail!("workflow admission busy")
    }
    pub(crate) async fn queued(&self, id: &str) -> Result<usize> {
        let (_, pool) = self.pool().await?;
        Ok(pool.pending.iter().filter(|(_, flow)| flow == id).count())
    }
    pub async fn parked(&self) -> Result<BTreeSet<String>> {
        Ok(self.pool().await?.1.parked)
    }
    pub async fn unpark(&self, id: &str) -> Result<()> {
        ensure!(self.is_known(id), "workflow not registered");
        for _ in 0..32 {
            let (rev, mut pool) = self.pool().await?;
            pool.unpark(id);
            let mut b = Commit::default();
            b.guard(POOL, "slots", rev).put(POOL, "slots", json!(pool));
            match self.store.commit(b).await {
                Ok(_) => {
                    self.wake.notify_one();
                    return Ok(());
                }
                Err(e) if e.is_conflict() => {}
                Err(e) => return Err(e.into()),
            }
        }
        bail!("workflow scheduler busy")
    }
    /// Go on with a run that waits. The answer does not have its steps.
    pub async fn resume(&self, id: &str, waitpoint: &str, payload: Value) -> Result<Run> {
        let mut run = self.resume_run(id, waitpoint, payload).await?;
        run.conceal();
        Ok(run)
    }
    async fn resume_run(&self, id: &str, waitpoint: &str, payload: Value) -> Result<Run> {
        ensure!(
            self.can_continue(id).await?,
            "this run cannot continue, because its workflow changed or was removed. Cancel the run"
        );
        if self.link(id, waitpoint).await?.is_some() {
            let given = payload.into();
            return match self.answer_waitpoint(id, waitpoint, given).await? {
                Answer::Resumed { run, .. } => Ok(*run),
                Answer::Already => bail!("this waitpoint was already resolved"),
                Answer::Gone | Answer::Unknown => bail!("no pending waitpoint"),
            };
        }
        for _ in 0..32 {
            let job = self.head(id).await?;
            let run = &job.entry.run;
            let waiting = run.waiting.as_ref().context("no pending waitpoint")?;
            ensure!(
                matches!(waiting.kind, WaitKind::Approval | WaitKind::Webhook)
                    && waitpoint == waiting.waitpoint_id,
                "invalid waitpoint"
            );
            self.limits.admits(&payload, "resume payload")?;
            // The record and the output of the step show the same time.
            let now = self.store.now_ms().await?;
            let payload = if waiting.kind == WaitKind::Approval {
                // Earlier versions let such a run wait.
                let flow = self.pinned(run).await?;
                let input = self.waiting_step(&job, waiting).await?.input;
                let steps = flow.iter().flat_map(|flow| &flow.definition.steps);
                for step in steps.filter(|step| step.id == waiting.step_id) {
                    crate::waits::check_approvers(step, &input)?;
                }
                crate::waits::approval_payload(&input, &payload, now)?
            } else {
                payload.clone()
            };
            match self.requeue(job, Some(payload.into()), None, now).await {
                Err(e) if conflict(&e) => continue,
                result => return result,
            }
        }
        bail!("workflow resume busy")
    }
    pub(crate) async fn resume_with(
        &self,
        job: Job,
        link: &StoredLink,
        given: Given,
    ) -> Result<Run> {
        let now = self.store.now_ms().await?;
        self.requeue(job, Some(given), Some(link), now).await
    }
    /// Continue a run whose delay or retry pause has ended.
    pub(crate) async fn resume_due(&self, id: &str) -> Result<()> {
        for _ in 0..32 {
            let job = self.head(id).await?;
            // Somebody else may have resumed it a moment ago.
            let Some(waiting) = &job.entry.run.waiting else {
                return Ok(());
            };
            let now = self.store.now_ms().await?;
            ensure!(
                waiting.resume_at.is_some_and(|due| due <= now),
                "waitpoint not due"
            );
            let payload = (waiting.kind != WaitKind::Retry)
                .then(|| json!({"body":{},"headers":{},"queryParams":{}}).into());
            let link = self
                .link(id, &waiting.waitpoint_id)
                .await?
                .filter(|row| row.link.usable());
            match self.requeue(job, payload, link.as_ref(), now).await {
                Ok(_) => return Ok(()),
                Err(e) if conflict(&e) => continue,
                Err(e) => return Err(e),
            }
        }
        bail!("workflow resume busy")
    }
    /// One attempt. The caller reads the run again after a conflict.
    async fn requeue(
        &self,
        mut job: Job,
        given: Option<Given>,
        link: Option<&StoredLink>,
        now: u64,
    ) -> Result<Run> {
        let (revision, mut pool) = self.pool().await?;
        let run = &job.entry.run;
        let waiting = run.waiting.as_ref().context("no pending waitpoint")?;
        ensure!(!run.overdue(now), "workflow deadline passed");
        ensure!(
            waiting.expires_at.is_none_or(|t| now < t),
            "waitpoint expired"
        );
        if let Some(given) = &given {
            job.known.join(&self.known_to(&run.id).await?);
            job.learn(&given.known);
            job.answered = true;
        }
        job.entry.resumed(given.map(|given| given.payload), now);
        let changes = job.changes()?;
        let mut b = changes.clone();
        let run = &job.entry.run;
        pool.remove(&run.id);
        pool.pending.push((run.id.clone(), run.queue()));
        b.guard(POOL, "slots", revision)
            .guard(RUNS, &run.id, job.revision)
            .put(POOL, "slots", json!(pool));
        if let Some(row) = link {
            b.guard(LINKS, &row.key, row.revision).put(
                LINKS,
                &row.key,
                row.link.clone().consumed()?,
            );
        }
        let receipt = self.store.commit(b).await?;
        let (before, known) = ((job.revision, job.progressed), job.waits);
        job.stored(&changes, &receipt);
        let waits = &job.entry.run.waitpoints[known..];
        self.resting.resumed(before, &job, waits);
        self.wake.notify_one();
        Ok(job.entry.run)
    }
    pub async fn cancel(&self, id: &str) -> Result<()> {
        for _ in 0..32 {
            let job = self.head(id).await?;
            if job.entry.run.status.terminal() {
                return Ok(());
            }
            let mut batch = Commit::default();
            batch
                .guard(RUNS, id, job.revision)
                .put(CANCEL, id, json!(true));
            match self.store.commit(batch).await {
                Ok(_) => {
                    self.wake.notify_one();
                    return Ok(());
                }
                // The run went on in the meantime.
                Err(e) if e.is_conflict() => {}
                Err(e) => return Err(e.into()),
            }
        }
        bail!("workflow cancellation busy")
    }
    pub(crate) async fn cancelled(&self, id: &str) -> Result<bool> {
        Ok(self.store.get(CANCEL, id).await?.value.is_some())
    }
    /// The runs that somebody cancelled and that have not ended yet.
    pub(crate) async fn cancellations(&self) -> Result<BTreeSet<String>> {
        let mut found = BTreeSet::new();
        loop {
            let after = found.last().map(String::as_str);
            let rows = self.store.scan(CANCEL, "", after, 256).await?;
            let last = rows.len() < 256;
            found.extend(rows.into_iter().map(|row| row.key));
            if last {
                return Ok(found);
            }
        }
    }
    pub(crate) async fn due(&self, cancelled: &BTreeSet<String>) -> Result<Vec<String>> {
        let pool = self.pool().await?.1;
        let now = self.store.now_ms().await?;
        let mut due = pool.active.into_keys().collect::<Vec<_>>();
        due.extend(pool.pending.into_iter().map(|p| p.0));
        for (id, at) in pool.waiting {
            if at.is_some_and(|t| t <= now) || cancelled.contains(&id) {
                due.push(id)
            }
        }
        Ok(due)
    }
    /// `flow` is the definition of the run, for a workflow that starts no more.
    pub(crate) async fn reserve(&self, job: &Job, flow: &Workflow, lease: &Lease) -> Result<Slot> {
        let r = &job.entry.run;
        let begins = job.begins();
        let current = self.flow(&r.workflow_id).filter(|_| !r.tests_draft());
        let flow = current.as_deref().unwrap_or(flow);
        let name = &r.queue();
        let limit = match flow.policy.concurrency {
            Concurrency::Parallel => flow.policy.max_parallel_runs.unwrap_or(usize::MAX),
            _ => 1,
        };
        for _ in 0..32 {
            let (rev, mut pool) = self.pool().await?;
            if pool.active.get(&r.id) == Some(name) {
                return Ok(Slot::Taken);
            }
            if begins && r.automatic() && pool.parked.contains(name) {
                return Ok(Slot::Parked);
            }
            let ahead = pool
                .pending
                .iter()
                .take_while(|(id, _)| id != &r.id)
                .filter(|(_, w)| w == name)
                .count();
            if pool.busy(name).saturating_add(ahead) >= limit
                || pool.active.len() >= self.limits.max_parallel
            {
                return Ok(Slot::Busy);
            }
            pool.remove(&r.id);
            pool.active.insert(r.id.clone(), name.to_owned());
            let mut b = Commit::default();
            b.fence(lease)
                .guard(POOL, "slots", rev)
                .put(POOL, "slots", json!(pool));
            match self.store.commit(b).await {
                Ok(_) => return Ok(Slot::Taken),
                Err(e) if e.is_conflict() => continue,
                Err(e) => return Err(e.into()),
            }
        }
        bail!("workflow slots busy")
    }
    pub(crate) async fn save(&self, job: &mut Job, lease: &Lease) -> Result<()> {
        ensure!(
            self.checkpoint(job, lease, &[]).await?,
            "workflow checkpoint busy"
        );
        Ok(())
    }
    /// Pause a run. A delivery that came before the pause resumes it at once,
    /// so nobody has to send it again.
    pub(crate) async fn suspend(&self, job: &mut Job, lease: &Lease) -> Result<()> {
        for _ in 0..32 {
            let links = self.open_links(&job.entry.run.id).await?;
            let early = links
                .iter()
                .find_map(|row| Some((row, row.link.pending(&job.entry.run)?)));
            let Some((row, payload)) = early else {
                if self.checkpoint(job, lease, &links).await? {
                    return Ok(());
                }
                continue;
            };
            let (payload, known) = row.link.early(self, payload).await?;
            let now = self.store.now_ms().await?;
            let mut next = job.clone();
            next.learn(&known);
            next.entry.resumed(Some(payload), now);
            next.entry.run.status = Status::Running;
            let changes = next.changes()?;
            let mut b = changes.clone();
            b.fence(lease)
                .guard(RUNS, &next.entry.run.id, job.revision)
                .guard(LINKS, &row.key, row.revision)
                .put(LINKS, &row.key, row.link.clone().consumed()?);
            match self.store.commit(b).await {
                Ok(receipt) => {
                    next.stored(&changes, &receipt);
                    *job = next;
                    return Ok(());
                }
                Err(e) if e.is_conflict() && self.owns(job).await? => continue,
                Err(e) => return Err(e.into()),
            }
        }
        bail!("workflow checkpoint busy")
    }
    /// False when one of `links` changed first.
    async fn checkpoint(&self, job: &mut Job, lease: &Lease, links: &[StoredLink]) -> Result<bool> {
        self.hold_answer(job);
        let changes = job.changes()?;
        let run = &job.entry.run;
        for _ in 0..32 {
            let mut b = changes.clone();
            b.fence(lease).guard(RUNS, &run.id, job.revision);
            for row in links {
                b.guard(LINKS, &row.key, row.revision);
            }
            if run.status.terminal() && run.parent.is_some() {
                // Written by the Callable Flow trigger when the run started.
                let key = format!("callableFlow_{}", run.id);
                b.delete(
                    crate::services::VALUES,
                    self.value_key(&run.workflow_id, &key)?,
                );
            }
            if let Some((key, callback)) = failure_callback(run)? {
                b.put(CALLBACKS, key, callback);
            }
            if run.status.terminal() || run.status == Status::Waiting {
                let (rev, mut pool) = self.pool().await?;
                pool.remove(&run.id);
                if run.status == Status::Waiting {
                    let due = run
                        .waiting
                        .as_ref()
                        .and_then(|w| w.resume_at)
                        .into_iter()
                        .chain(run.waiting.as_ref().and_then(|w| w.expires_at))
                        .chain(run.deadline)
                        .min();
                    pool.waiting.insert(run.id.clone(), due);
                } else {
                    self.park_after(run, &mut pool)?;
                    b.delete(CANCEL, &run.id);
                }
                b.guard(POOL, "slots", rev).put(POOL, "slots", json!(pool));
            }
            match self.store.commit(b).await {
                Ok(receipt) => {
                    job.stored(&changes, &receipt);
                    return Ok(true);
                }
                Err(e) if e.is_conflict() && self.owns(job).await? => {
                    for row in links {
                        if self.store.get(LINKS, &row.key).await?.revision != row.revision {
                            return Ok(false);
                        }
                    }
                }
                Err(e) => return Err(e.into()),
            }
        }
        Ok(false)
    }
    /// Remove terminal runs and their delivery claims together. The caller
    /// chooses the deduplication horizon through the retention cutoff.
    pub async fn expire(&self, before: u64) -> Result<usize> {
        self.clear_removed().await?;
        let mut count = 0;
        // A run that ended before this time also started before it.
        let runs = self.groups(List::All, None).await?;
        let mut runs = runs.feed(Some((before, String::new()))).await?;
        loop {
            let mut places = vec![];
            while places.len() < 256
                && let Some(place) = runs.next().await?
            {
                places.push(place);
            }
            let last = places.len() < 256;
            let ids: Vec<_> = places.iter().map(|place| place.id.as_str()).collect();
            let mut batch = Commit::default();
            let rows = self.store.lookup(RUNS, &ids).await?;
            let found: BTreeSet<_> = rows.iter().map(|row| row.key.as_str()).collect();
            let gone = |place: &&Place| !found.contains(place.id.as_str());
            let gone: Vec<_> = places.iter().filter(gone).collect();
            self.unlist(&gone, &mut batch).await?;
            for row in rows {
                let job = Listed::decode(row.value, row.revision)?;
                let run = &job.run;
                if run.finished_at.is_some_and(|t| t < before) && run.status.terminal() {
                    self.remove_links(&run.id, &mut batch).await?;
                    self.release_claim(&job, &mut batch).await?;
                    Self::remove_run(&mut batch, &job)?;
                    count += 1;
                }
            }
            if !batch.changes.is_empty() {
                self.store.commit(batch).await?;
                self.clear_removed().await?;
            }
            if last {
                return Ok(count);
            }
        }
    }
}
fn trigger_kind(delivery: &str, rerun: bool) -> &str {
    let mut parts = delivery.split('/');
    match (parts.next(), parts.next()) {
        _ if rerun => "rerun",
        (Some(kind @ ("webhook" | "schedule" | "test" | "piece")), Some(_)) => kind,
        (Some("reactor"), Some(kind)) => kind,
        _ => "manual",
    }
}
pub(crate) fn conflict(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<ph_store::StoreError>()
        .is_some_and(ph_store::StoreError::is_conflict)
}
impl Journal {
    /// End the current wait. A retry stays in the same leg, because it goes on
    /// serving the request that the first attempt held.
    fn resumed(&mut self, payload: Option<Value>, now: u64) {
        let run = &mut self.run;
        let (kind, actor) = match &run.waiting {
            Some(wait) => (
                Some(wait.kind.clone()),
                payload
                    .as_ref()
                    .filter(|_| wait.kind == WaitKind::Approval)
                    .and_then(|v| v["body"]["decidedBy"].as_str())
                    .map(str::to_owned),
            ),
            None => (None, None),
        };
        run.status = Status::Pending;
        if kind != Some(WaitKind::Retry) {
            run.leg += 1;
            // The next leg gets a new one when it has a slot.
            run.deadline = None;
            run.response = None;
        }
        run.resolve_wait(crate::Resolution::Consumed, now, actor);
        // A stored null reads back as no payload, which would repeat the wait.
        // Two answers can come at the same time, and only one counts.
        self.answer = payload.is_some().then(|| Uuid::new_v4().to_string());
        self.resume = payload.map(|p| if p.is_null() { json!({}) } else { p });
    }
}
