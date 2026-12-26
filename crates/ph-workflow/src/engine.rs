use crate::{
    Action, CORE, Call, Effect, Environment, Failure, Files, Journal, OnFailure, Outcome, Result,
    Run, Secrets, Services, Status, Step, StepRecord, StepStatus, Value, WaitKind, Waitpoint,
    Workflow,
    blocks::{Core, TIMEOUT},
    digest,
    documents::Documents,
    journal::{Job, PARKED, PARKED_NAME, Slot},
    observe::Leg,
    redact::Known,
    replay::{Before, Redacted},
    sealed::missing,
    template::step_input,
};
use anyhow::{Context, bail, ensure};
use futures::future::BoxFuture;
use ph_extensions::{CancellationToken, Task, async_trait};
use ph_sdk::reactor::{Observation, Observer, is_outage};
use ph_store::{Lease, Store};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{sync::Notify, task::JoinSet, time::Instant};
use uuid::Uuid;

/// The names that TypeScript gives to runs that were stopped.
const DEADLINE: &str = "RunDeadlineExceeded";
const EXPIRED: &str = "WaitpointExpired";
const DISABLED: &str = "WorkflowDisabled";
const OVERDUE: &str = "Run exceeded its runTimeoutSeconds and was cancelled";
/// The levels that remain for the records that hold the output of a step.
const AROUND_OUTPUT: u8 = 20;
/// Why an outcome is unknown after a crash or a lost lease.
const LOST: &str = "the server stopped before the call was answered";
fn cancelled() -> Option<String> {
    Some("Cancelled".into())
}

type Blocks = BTreeMap<(String, String, String), Arc<dyn Action>>;
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct Limits {
    /// How long a run stays reserved after its server stops.
    pub lease_ms: u64,
    /// Runs executing at once, over all workflows of the store. Only one server
    /// can write to a store, so more servers do not add places.
    pub max_parallel: usize,
    /// Runs in the line, over all workflows. A run that waits for a person, a
    /// delay or its next attempt is not in the line.
    pub max_queued: usize,
    /// More queued runs of one workflow are recorded as cancelled.
    pub max_queued_per_workflow: usize,
    /// The largest input of a run.
    pub input_bytes: usize,
    /// The largest output of a step.
    pub output_bytes: usize,
    /// The size of the step records of one run at which its loops stop. The
    /// steps outside loops can use as much again.
    pub journal_bytes: usize,
    /// The largest file of a piece.
    pub file_bytes: usize,
    /// The number of step records of one run at which its loops stop.
    pub max_steps: usize,
    /// The time for a step that sets none.
    #[serde(with = "millis", rename = "stepTimeoutMs")]
    pub step_timeout: Duration,
    /// How long a synchronous webhook or resume request is held.
    #[serde(with = "millis", rename = "webhookTimeoutMs")]
    pub webhook_timeout: Duration,
    /// The time between two polls of a trigger.
    #[serde(with = "millis", rename = "pollIntervalMs")]
    pub poll_interval: Duration,
    /// Webhook triggers also poll, to find deliveries their sender dropped.
    #[serde(with = "millis", rename = "webhookReconcileMs")]
    pub webhook_reconcile: Duration,
    /// Days to keep a finished run. `null` keeps every run.
    pub retention_days: Option<u32>,
    /// Private addresses every piece may connect to, as IPs or CIDR ranges.
    pub allow_addresses: Vec<String>,
    /// JavaScript heap of each piece worker.
    pub worker_memory_mb: Option<u32>,
}
impl Limits {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            (100..=86_400_000).contains(&self.lease_ms)
                && (1..=1024).contains(&self.max_parallel)
                && self.max_queued > 0
                && self.max_queued_per_workflow > 0
                && self.file_bytes > 0
                && !self.webhook_timeout.is_zero()
                && self.poll_interval >= crate::sources::MIN_INTERVAL
                && self.webhook_reconcile >= crate::sources::MIN_INTERVAL
                && self.max_steps > 0
                && !self.step_timeout.is_zero()
                && self.worker_memory_mb.is_none_or(|mb| mb >= 32),
            "invalid workflow limits"
        );
        Ok(())
    }
}
mod millis {
    use super::Duration;
    use serde::{Deserialize, Deserializer, Serializer};
    pub fn serialize<S: Serializer>(value: &Duration, to: S) -> Result<S::Ok, S::Error> {
        to.serialize_u64(value.as_millis() as u64)
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(from: D) -> Result<Duration, D::Error> {
        u64::deserialize(from).map(Duration::from_millis)
    }
}
/// This input of a run is larger than [`Limits::input_bytes`].
#[derive(Debug)]
pub(crate) struct TooLarge(&'static str);
impl std::fmt::Display for TooLarge {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} too large", self.0)
    }
}
impl std::error::Error for TooLarge {}
impl Limits {
    pub(crate) fn admits(&self, input: &Value, what: &'static str) -> Result<()> {
        let size = serde_json::to_vec(input)?.len();
        ensure!(size <= self.input_bytes, TooLarge(what));
        Ok(())
    }
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            lease_ms: 60_000,
            max_parallel: 16,
            max_queued: 1024,
            max_queued_per_workflow: 100,
            input_bytes: 1024 * 1024,
            output_bytes: 1024 * 1024,
            journal_bytes: 128 * 1024 * 1024,
            file_bytes: 8 * 1024 * 1024,
            max_steps: 100_000,
            step_timeout: Duration::from_secs(30),
            webhook_timeout: Duration::from_secs(30),
            poll_interval: Duration::from_secs(60),
            webhook_reconcile: Duration::from_secs(900),
            retention_days: Some(30),
            allow_addresses: vec![],
            worker_memory_mb: None,
        }
    }
}
#[derive(Clone)]
pub struct Engine {
    pub(crate) store: Arc<dyn Store>,
    /// The workflows of the settings.
    pub(crate) flows: BTreeMap<String, Arc<Workflow>>,
    /// The workflows that are documents, if this server runs them.
    pub(crate) documents: Option<Documents>,
    pub(crate) blocks: Blocks,
    pub(crate) piece_triggers: BTreeMap<(String, String, String), crate::pieces::Block>,
    pub(crate) pieces: BTreeMap<(String, String), crate::pieces::Block>,
    /// The pieces of the host in Rust, for the editor.
    pub(crate) described: BTreeMap<(String, String), Value>,
    pub(crate) workers: Vec<ph_extensions::Node>,
    pub(crate) secrets: Arc<dyn Secrets>,
    pub(crate) oauth: Option<crate::oauth::Manager>,
    pub(crate) limits: Limits,
    pub(crate) wake: Arc<Notify>,
    pub(crate) sources_wake: Arc<Notify>,
    pub(crate) files: Option<Arc<dyn Files>>,
    pub(crate) public_url: Option<String>,
    /// The latest update of each running step. Lost with the process.
    pub(crate) progress: Arc<Mutex<BTreeMap<String, (String, Value)>>>,
    pub(crate) previews: crate::runtime::Previews,
    pub(crate) observer: Option<Arc<dyn Observer>>,
    /// The real values of unfinished runs, on a server without a vault.
    pub(crate) memory: crate::sealed::Memory,
    pub(crate) answers: crate::sealed::Answers,
    pub(crate) resting: crate::resting::Resting,
}
pub struct Builder(pub(crate) Engine, Option<ph_api::Host>);
impl Builder {
    pub fn new(store: Arc<dyn Store>) -> Self {
        let engine = Engine {
            store,
            flows: BTreeMap::new(),
            documents: None,
            blocks: BTreeMap::new(),
            piece_triggers: BTreeMap::new(),
            pieces: BTreeMap::new(),
            described: BTreeMap::new(),
            workers: vec![],
            secrets: Arc::new(Environment::default()),
            oauth: None,
            limits: Limits::default(),
            wake: Arc::new(Notify::new()),
            sources_wake: Arc::new(Notify::new()),
            files: None,
            public_url: None,
            progress: Default::default(),
            previews: Default::default(),
            observer: None,
            memory: Default::default(),
            answers: Default::default(),
            resting: Default::default(),
        };
        Self(engine, None)
    }
    /// Also run the published versions of `powerhouse/workflow` documents. A
    /// workflow of the settings wins over a document with the same ID.
    pub fn documents(mut self, host: ph_api::Host) -> Self {
        self.1 = Some(host);
        self
    }
    pub fn limits(mut self, limits: Limits) -> Self {
        self.0.limits = limits;
        self
    }
    /// Receives the times and results of runs, for metrics.
    pub fn observer(mut self, observer: Option<Arc<dyn Observer>>) -> Self {
        self.0.observer = observer;
        self
    }
    pub fn workflow(mut self, mut flow: Workflow) -> Result<Self> {
        flow.validate()?;
        flow.definition.convert()?;
        ensure!(
            self.0
                .flows
                .insert(flow.id.clone(), Arc::new(flow))
                .is_none(),
            "duplicate workflow id"
        );
        Ok(self)
    }
    /// Where the outside world reaches this server, including any path prefix.
    /// Resume links and webhook triggers need it.
    pub fn public_url(mut self, url: &str) -> Result<Self> {
        let parsed = oauth2::url::Url::parse(url)?;
        ensure!(
            matches!(parsed.scheme(), "http" | "https")
                && parsed.query().is_none()
                && parsed.fragment().is_none(),
            "invalid public URL"
        );
        self.0.public_url = Some(url.trim_end_matches('/').to_owned());
        Ok(self)
    }
    pub fn files(mut self, files: impl Files) -> Self {
        self.0.files = Some(Arc::new(files));
        self
    }
    pub fn secrets(mut self, secrets: impl Secrets) -> Self {
        self.0.secrets = Arc::new(secrets);
        self
    }
    pub fn oauth(mut self, oauth: crate::oauth::Manager) -> Self {
        self.0.oauth = Some(oauth);
        self
    }
    pub fn action(
        mut self,
        piece: &str,
        version: &str,
        action: &str,
        block: impl Action,
    ) -> Result<Self> {
        ensure!(
            piece != CORE
                && self
                    .0
                    .blocks
                    .insert(
                        (piece.into(), version.into(), action.into()),
                        Arc::new(block)
                    )
                    .is_none(),
            "reserved or duplicate workflow block"
        );
        Ok(self)
    }
    pub fn build(mut self) -> Result<Engine> {
        if let Some(manager) = &self.0.oauth {
            manager.validate(&self.0.flows)?;
            self.0.secrets = Arc::new(crate::oauth::Provider(manager.clone(), self.0.secrets));
        }
        self.0.limits.validate()?;
        for f in self.0.flows.values() {
            self.0.check(f)?;
            self.0.warn_unconfirmed(f)?;
        }
        if let Some(host) = self.1 {
            let documents = Documents::new(host, self.0.flows.keys().cloned().collect());
            for (_, _, block) in self.0.piece_blocks() {
                block.access.run_documents(&documents);
            }
            self.0.documents = Some(documents);
        }
        Ok(self.0)
    }
}
impl Engine {
    /// Whether this server has every block of a workflow.
    fn check(&self, f: &Workflow) -> Result<()> {
        self.check_references(&f.definition)?;
        crate::triggers::validate(&f.definition.trigger)?;
        if let Some(t) = &f.definition.trigger {
            if let Some(block) = self.trigger_block(t) {
                block.check_piece(&t.piece_name)?;
                block.check(&f.id, t.reactor_connection_id.as_deref())?;
            } else {
                ensure!(
                    t.reactor_connection_id.is_none(),
                    "unregistered Reactor trigger connection"
                );
            }
        }
        for s in &f.definition.steps {
            if s.skip != Some(true) {
                self.block(s)?.validate(&f.id, s)?;
            }
        }
        self.report_versions(f);
        Ok(())
    }
    /// The same for a document. Its editor needs the names of what is missing.
    pub(crate) fn check_flow(&self, flow: &Workflow) -> Result<()> {
        flow.validate()?;
        let trigger = flow.definition.trigger.as_ref();
        let trigger = trigger.context("Workflow has no trigger binding")?;
        ensure!(
            trigger.piece_name == CORE || self.trigger_block(trigger).is_some(),
            "this server does not have the trigger {} of {} {}",
            trigger.trigger_name,
            trigger.piece_name,
            trigger.piece_version
        );
        for step in &flow.definition.steps {
            ensure!(
                step.skip == Some(true) || step.piece_name == CORE || self.block(step).is_ok(),
                "this server does not have the action {} of {} {}",
                step.action_name,
                step.piece_name,
                step.piece_version
            );
        }
        self.check(flow)
    }
    pub(crate) fn block(&self, s: &Step) -> Result<Arc<dyn Action>> {
        if s.piece_name == CORE {
            ensure!(
                matches!(
                    s.action_name.as_str(),
                    "branch"
                        | "assert"
                        | "router"
                        | "loop"
                        | "delay"
                        | "stop"
                        | "waitForWebhook"
                        | "approval"
                ),
                "unsupported core action"
            );
            ensure!(
                s.connection_id.is_none(),
                "core steps do not take credentials"
            );
            ensure!(s.effect.is_none(), "core steps do not take an effect");
            Ok(Arc::new(Core(s.action_name.clone())))
        } else {
            let version = self.step_version(s).and_then(|found| found.version);
            let key = |version| (s.piece_name.clone(), version, s.action_name.clone());
            version
                .and_then(|version| self.blocks.get(&key(version)).cloned())
                .context("unregistered workflow block or version")
        }
    }
    /// Start a run and execute it here, as [`Self::drive`] does.
    pub async fn run(&self, flow: &str, delivery: &str, payload: Value) -> Result<Run> {
        let r = self.fire(flow, delivery, payload).await?;
        self.drive(&r.id).await
    }
    /// Wait for `work` without losing the lease. None when time ran out.
    pub(crate) async fn holding<T>(
        &self,
        lease: &mut Lease,
        timeout: Duration,
        work: impl Future<Output = T>,
    ) -> Result<Option<T>> {
        let work = tokio::time::timeout(timeout, work);
        tokio::pin!(work);
        loop {
            tokio::select! {
                result = &mut work => return Ok(result.ok()),
                _ = tokio::time::sleep(Duration::from_millis(self.limits.lease_ms / 3)) => {
                    self.renew(lease).await?;
                }
            }
        }
    }
    pub(crate) async fn renew(&self, lease: &mut Lease) -> Result<()> {
        if lease
            .expires_at_ms
            .saturating_sub(self.store.now_ms().await?)
            <= self.limits.lease_ms * 2 / 3
        {
            *lease = self.store.renew_lease(lease, self.limits.lease_ms).await?;
        }
        Ok(())
    }
    /// Execute a run inside the caller's future, for a host without the
    /// scheduler. Dropping the future abandons the step that it is in, so a
    /// request must leave the run to the scheduler and use [`Self::wait`].
    pub async fn drive(&self, id: &str) -> Result<Run> {
        self.drive_until(id, &CancellationToken::new()).await?;
        // What the history shows, and also the steps of a run that waits.
        self.get(id).await
    }
    /// Stops between steps when `stop` is cancelled. The run stays active and
    /// the next start goes on with it.
    async fn drive_until(&self, id: &str, stop: &CancellationToken) -> Result<Status> {
        let status = self.state(id).await?.status;
        if status.terminal() {
            return Ok(status);
        }
        let mut lease = match self
            .store
            .acquire_lease(
                &format!("workflow/run/{id}"),
                &Uuid::new_v4().to_string(),
                self.limits.lease_ms,
            )
            .await
        {
            Ok(lease) => lease,
            Err(e) if e.is_conflict() => return Ok(self.state(id).await?.status),
            Err(e) => return Err(e.into()),
        };
        self.resting.settle(id);
        // The whole work of a run is large, and a caller can start several.
        let result = Box::pin(self.execute(id, &mut lease, stop)).await;
        self.resting.settle(id);
        if result.is_err() && !self.contains_run(id).await? {
            // Its last step still stored something after a purge.
            self.clear_run(id).await?;
        }
        let release = self.store.release_lease(&lease).await;
        let result = result?;
        release?;
        Ok(result)
    }
    async fn execute(
        &self,
        id: &str,
        lease: &mut Lease,
        stop: &CancellationToken,
    ) -> Result<Status> {
        // A run that waits is looked at often, and needs no steps for that.
        let mut job = self.head(id).await?;
        if job.entry.run.status.terminal() {
            return Ok(job.entry.run.status);
        }
        let now = self.store.now_ms().await?;
        if job.entry.run.status == Status::Running {
            job = self.complete(job).await?;
        }
        if let Some(index) = job.entry.working.filter(|_| job.complete) {
            let step = job.entry.run.steps.change(index);
            if step.status == StepStatus::Running && step.effect == Effect::External {
                step.give_up(LOST, now);
                let step = step.clone();
                let flow = self.pinned(&job.entry.run).await?;
                let error = step.unconfirmed(flow.as_ref());
                return self.finish(job, lease, Status::Failed, Some(error)).await;
            }
        }
        if self.cancelled(id).await? {
            return self
                .finish(job, lease, Status::Cancelled, cancelled())
                .await;
        }
        // A run in the middle of its steps can be over by now. The loop below
        // looks at that first.
        let overdue = job.entry.run.overdue(now);
        if overdue && job.entry.run.status != Status::Running {
            return self.stop_run(job, lease, DEADLINE, OVERDUE).await;
        }
        if let Some(wait) = &job.entry.run.waiting {
            if wait.expires_at.is_some_and(|d| d <= now) {
                let step = self.waiting_step(&job, wait).await?;
                let reason = wait.expiry_reason(&step)?;
                return self.stop_run(job, lease, EXPIRED, reason).await;
            }
            let due = wait.resume_at.is_some_and(|t| t <= now);
            if job.entry.run.paused() && job.entry.run.deadline.take().is_some() {
                // From an earlier version. The scheduler looks for it no more.
                self.save(&mut job, lease).await?;
            }
            if !due {
                return Ok(job.entry.run.status);
            }
        }
        // Only now, so that a run without its definition can still be cancelled.
        let loading = self.runnable(&job.entry.run);
        let Some(mut flow) = self.phase("load", loading).await? else {
            if overdue {
                return self.stop_run(job, lease, DEADLINE, OVERDUE).await;
            }
            self.set_aside(&job.entry.run, lease).await?;
            return Ok(job.entry.run.status);
        };
        if let Some(step) = &job.entry.run.test_step {
            flow = flow.test_definition(step)?;
        }
        if job.entry.run.waiting.is_some() {
            self.resume_due(id).await?;
            job = self.head(id).await?;
        }
        if job.begins()
            && job.entry.run.test_step.is_none()
            && let Some(reason) = self.stopped(&job.entry.run, job.entry.started).await?
        {
            if job.entry.started {
                return self.stop_run(job, lease, DISABLED, reason).await;
            }
            return self
                .finish(job, lease, Status::Cancelled, Some(reason))
                .await;
        }
        match self.reserve(&job, &flow, lease).await? {
            Slot::Taken => {}
            Slot::Busy => return Ok(job.entry.run.status),
            Slot::Parked => {
                return self.stop_run(job, lease, PARKED_NAME, PARKED).await;
            }
        }
        job = self.complete(job).await?;
        self.reveal(&mut job).await?;
        let variables = &flow.definition.variables;
        match self.open_variables(&flow.id, variables).await {
            Ok((variables, known)) => {
                job.learn(&known);
                flow.definition.variables = variables;
            }
            Err(error) if is_outage(&error) => return Err(error),
            Err(error) => {
                return self
                    .finish(job, lease, Status::Failed, Some(error.to_string()))
                    .await;
            }
        }
        job.entry.restore(&flow.definition);
        if !job.entry.started
            && let Err(error) = job.entry.enter(&flow.definition)
        {
            return self
                .finish(job, lease, Status::Failed, Some(error.to_string()))
                .await;
        }
        let mut before = Before::new(&job.entry.run);
        job.entry.run.status = Status::Running;
        self.phase("journal.start", self.save(&mut job, lease))
            .await?;
        if !job.entry.started {
            if let Err(failure) = self.start_trigger(&job, &flow, lease).await? {
                let error = format!("the trigger could not start this run: {failure}");
                return self.finish(job, lease, Status::Failed, Some(error)).await;
            }
            job.entry.started = true;
        }
        loop {
            if stop.is_cancelled() {
                return Ok(job.entry.run.status);
            }
            self.renew(lease).await?;
            let now = self.store.now_ms().await?;
            if self.cancelled(id).await? {
                return self
                    .finish(job, lease, Status::Cancelled, cancelled())
                    .await;
            }
            if job.entry.run.deadline.is_none() {
                // The first step after a pause.
                job.entry.run.deadline = flow.policy.deadline(now);
            }
            let transition = self
                .transition(&mut job, &flow, &mut before, now, lease)
                .await;
            match transition {
                Ok(Next::End) => return self.finish(job, lease, Status::Succeeded, None).await,
                Ok(Next::Late) => return self.stop_run(job, lease, DEADLINE, OVERDUE).await,
                Ok(Next::Step) => {}
                Err(e) if is_outage(&e) => return Err(e),
                Err(e) => {
                    // The deadline of the run cuts a step that is safe to repeat.
                    let cut = job.entry.run.steps.last().is_some_and(|step| {
                        step.status == StepStatus::Failed
                            && step.error_name.as_deref() == Some(TIMEOUT)
                    });
                    if cut && job.entry.run.overdue(self.store.now_ms().await?) {
                        return self.stop_run(job, lease, DEADLINE, OVERDUE).await;
                    }
                    return self
                        .finish(job, lease, Status::Failed, Some(e.to_string()))
                        .await;
                }
            }
            if job.entry.run.paused() {
                job.entry.run.deadline = None;
                let leg = Leg::of(&job.entry.run);
                self.phase("journal.step", self.suspend(&mut job, lease))
                    .await?;
                self.leg_ended(leg, Status::Waiting, self.store.now_ms().await?);
            } else {
                self.phase("journal.step", self.save(&mut job, lease))
                    .await?;
            }
            if job.entry.run.status == Status::Waiting {
                self.rest(job).await?;
                return Ok(Status::Waiting);
            }
        }
    }
    /// End a run because of its workflow's state or policy, not its work.
    fn stop_run<'a>(
        &'a self,
        job: Job,
        lease: &'a Lease,
        name: &'a str,
        reason: impl Into<String>,
    ) -> BoxFuture<'a, Result<Status>> {
        let reason = reason.into();
        Box::pin(async move {
            let mut job = self.complete(job).await?;
            job.entry.run.error_name = Some(name.into());
            self.finish(job, lease, Status::Cancelled, Some(reason))
                .await
        })
    }
    /// Tell the operator about a failed run, as `onFailure` asks.
    pub(crate) async fn report_failure(&self, run: &Run) -> Result<()> {
        if run.status != Status::Failed || !run.automatic() {
            return Ok(());
        }
        let error = run.error.as_deref().unwrap_or("the run failed");
        let flow = self.pinned(run).await?;
        match flow.map(|flow| flow.policy.on_failure) {
            Some(OnFailure::Notify) => tracing::error!(
                workflow = run.workflow_id,
                run = run.id,
                error,
                "a workflow run failed, and its onFailure policy is NOTIFY"
            ),
            Some(OnFailure::Park) if self.parks(run)? => tracing::error!(
                workflow = run.workflow_id,
                run = run.id,
                error,
                "a workflow is parked after a failed run. Its trigger starts no runs until the workflow changes or unparkWorkflow is called"
            ),
            _ => {}
        }
        Ok(())
    }
    /// Boxed, so that it takes no room on the stack below a step.
    fn finish<'a>(
        &'a self,
        job: Job,
        lease: &'a Lease,
        status: Status,
        error: Option<String>,
    ) -> BoxFuture<'a, Result<Status>> {
        Box::pin(self.record_end(job, lease, status, error))
    }
    async fn record_end(
        &self,
        job: Job,
        lease: &Lease,
        status: Status,
        error: Option<String>,
    ) -> Result<Status> {
        let mut job = self.complete(job).await?;
        let now = self.store.now_ms().await?;
        if status == Status::Succeeded {
            job.entry.stopped(now)?;
        }
        let loops = job.entry.open_loops();
        let error = error.map(|error| job.known.text(&error));
        let r = &mut job.entry.run;
        // The leg of a paused run ended with its pause.
        let leg = if r.paused() { None } else { Leg::of(r) };
        for index in 0..r.steps.len() {
            if !matches!(
                r.steps[index].status,
                StepStatus::Running | StepStatus::Waiting
            ) {
                continue;
            }
            let step = r.steps.change(index);
            let overdue = r.error_name.as_deref() == Some(DEADLINE);
            match (step.status, loops.get(&index)) {
                // As in TypeScript, each loop says at which item it was.
                (StepStatus::Running, Some(item)) if status == Status::Failed || overdue => {
                    let error = error.as_deref().unwrap_or("the run failed");
                    step.status = StepStatus::Failed;
                    step.error = Some(format!("Item {item}: {error}"));
                }
                (StepStatus::Running, _) if status == Status::Cancelled => {
                    step.status = StepStatus::Skipped;
                }
                // The step did its part, so its record says why the wait ended.
                _ => {
                    step.status = StepStatus::Failed;
                    if step.error.is_none() {
                        step.error.clone_from(&error);
                        step.error_name.clone_from(&r.error_name);
                    }
                }
            }
            step.ended_at = Some(now);
        }
        r.status = status;
        r.error = error;
        r.finished_at = Some(now);
        let resolution = match r.error_name.as_deref() {
            Some(EXPIRED | DEADLINE) => crate::Resolution::Expired,
            _ => crate::Resolution::Cancelled,
        };
        r.resolve_wait(resolution, now, None);
        job.entry.working = None;
        job.entry.interrupted();
        job.entry.resume = None;
        if job.entry.run.test_step.is_some() {
            self.keep_test(&job).await?;
        }
        self.phase("journal.finish", self.save(&mut job, lease))
            .await?;
        // Nothing reads them any more. The cleanup repeats what fails here.
        if let Err(error) = self.forget_values(&format!("{}/", job.entry.run.id)).await {
            tracing::warn!(%error, "sealed values of an ended run could not be deleted");
        }
        // An editor reads the run as soon as the document names it.
        let run = &job.entry.run;
        if let Some(step) = run.steps.last().filter(|_| run.tests_draft()) {
            self.note_test(&run.workflow_id, &step.step_id, &run.id)
                .await;
        }
        self.leg_ended(leg, status, now);
        self.wake.notify_one();
        self.report_failure(&job.entry.run).await?;
        Ok(status)
    }
    async fn transition(
        &self,
        job: &mut Job,
        flow: &Workflow,
        before: &mut Before,
        now: u64,
        lease: &mut Lease,
    ) -> Result<Next> {
        let d = &flow.definition;
        // As in TypeScript, only a step or an iteration that would start now is
        // too late. A run whose last step ended after the deadline succeeded.
        let overdue = job.entry.run.overdue(now);
        if job.entry.working.is_some() && overdue {
            return Ok(Next::Late);
        }
        if job.entry.working.is_none() {
            let state = &mut job.entry;
            let (idx, active) = loop {
                let current = state.frames.last_mut().context("lost workflow frame")?;
                let next = current.ready(d);
                let looping = current.owner.is_some();
                if next.is_none() && looping {
                    let depth = state.frames.len();
                    state.end_iteration(d, now)?;
                    if overdue && state.frames.len() == depth {
                        return Ok(Next::Late);
                    }
                } else if let Some(error) = next.and(self.exhausted(state, looping)) {
                    ensure!(looping, "{}", error.message);
                    state.fail_loops(d, &error, now)?;
                } else if let Some(next) = next {
                    break next;
                } else {
                    return Ok(Next::End);
                }
            };
            let current = state.frames.last().context("lost workflow frame")?;
            let step = &d.steps[idx];
            let path = format!("{}{}", current.prefix, step.id);
            let skip = step.skip == Some(true) || !active;
            if overdue && active {
                return Ok(Next::Late);
            }
            let key = digest(&(&state.run.id, &path))?;
            let mut input = Value::Null;
            let mut refused = None;
            if !skip {
                match step_input(&state.scope, step) {
                    Ok(value) => {
                        refused = crate::dynamic::check(&value, step.property_settings.as_deref())
                            .and_then(|()| crate::waits::check(step, &value, now))
                            .and_then(|()| crate::waits::check_test(step, &state.run))
                            .err();
                        input = value;
                    }
                    Err(failure) => refused = Some(failure),
                }
            }
            let effect = if skip {
                Effect::Pure
            } else {
                step.effect_of(self.block(step)?.as_ref(), &input)
            };
            let hash = crate::replay::fingerprint(d, step)?;
            let fits = (!skip).then(|| self.step_version(step)).flatten();
            let (version, version_match, version_note) =
                crate::versions::Fit::parts(fits, &step.piece_version);
            let mut entry = StepRecord {
                step_id: step.id.clone(),
                piece_name: step.piece_name.clone(),
                piece_version: version,
                block_name: step.action_name.clone(),
                key: step.key.clone(),
                status: StepStatus::Running,
                path: path.clone(),
                input,
                output: Value::Null,
                port: None,
                error: None,
                error_name: None,
                attempts: 0,
                started_at: now,
                ended_at: None,
                effect,
                config_hash: hash,
                idempotency_key: key,
                settled: None,
                version_match,
                version_note,
            };
            let repeats = !skip && !step.is_core("loop") && effect != Effect::Read;
            let old = if repeats {
                match self.finished(state, before, step, &entry, &job.known).await {
                    Err(error) if error.is::<Redacted>() => {
                        entry.fail(Failure::new("Error", error.to_string()));
                        entry.ended_at = Some(now);
                        state.run.steps.push(entry);
                        return Err(error);
                    }
                    old => old?,
                }
            } else {
                None
            };
            if skip {
                entry.status = StepStatus::Skipped;
                entry.port = active.then(|| "next".into());
            } else if let Some(old) = old {
                entry.status = StepStatus::Replayed;
                entry.output = old.output.clone();
                entry.port = old.port.clone();
            } else if let Some(failure) = refused {
                entry.fail(job.known.failure(failure));
            }
            let i = state.run.steps.len();
            let invoke = entry.status == StepStatus::Running;
            state.run.steps.push(entry);
            if !invoke {
                state.completed(d, i, now)?;
                let stopped =
                    step.is_core("stop") && state.run.steps[i].status == StepStatus::Replayed;
                return Ok(if stopped { Next::End } else { Next::Step });
            }
            state.working = Some(i);
        }
        let i = job.entry.working.context("missing active step")?;
        let step = job.entry.step(d)?;
        let record = job.entry.run.steps.change(i);
        let block = self.block(step)?;
        // The access of this server can have changed since the run started.
        block.validate(&flow.id, step)?;
        // The statement about this call can have changed since the last attempt.
        record.effect = step.effect_of(block.as_ref(), &record.input);
        let lost = record.status == StepStatus::Running && record.attempts > 0;
        if lost && record.effect == Effect::External {
            record.give_up(LOST, now);
            bail!("{}", record.unconfirmed(Some(flow)));
        }
        let resumed = record.status == StepStatus::Waiting;
        if record.attempts == 0 || (resumed && job.entry.resume.is_none()) {
            record.attempts += 1;
        }
        record.status = StepStatus::Running;
        record.error = None;
        record.error_name = None;
        // The answer is all that a built-in step still needs.
        let answered = resumed && record.piece_name == CORE;
        let gone = missing(&record.input, None).filter(|_| !answered);
        // The intent, resolved input and stable key are durable before calling out.
        self.phase("journal.step", self.save(job, lease)).await?;
        let started = Instant::now();
        let gone = gone.or_else(|| missing(&Value::Null, job.entry.resume.as_ref()));
        let outcome = match gone {
            Some(failure) => Err(failure),
            None => {
                let used = Mutex::new(job.known.clone());
                let outcome = self.invoke(job, step, block.as_ref(), lease, &used).await;
                job.learn(&used.into_inner().unwrap_or_else(|e| e.into_inner()));
                outcome?
            }
        };
        if !matches!(outcome, Ok(Outcome::Loop)) {
            self.observe(Observation::WorkflowStep {
                piece: &step.piece_name,
                succeeded: outcome.is_ok(),
                duration: started.elapsed(),
            });
        }
        let now = self.store.now_ms().await?;
        self.progress
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&job.entry.run.id);
        job.entry.resume = None;
        let outcome = match outcome {
            Ok(Outcome::Suspend {
                waitpoint,
                value,
                response,
            }) => match self.link(&job.entry.run.id, &waitpoint).await? {
                Some(row) if row.link.usable() => {
                    let link = row.link;
                    let record = job.entry.run.steps.change(i);
                    record.status = StepStatus::Waiting;
                    record.output = value;
                    let mut wait = Waitpoint::new(record, link.kind, link.resume_at, now, None)?;
                    wait.waitpoint_id = link.waitpoint;
                    wait.expires_at = link.expires_at;
                    wait.response = response.or(link.response);
                    job.entry.run.waiting = Some(wait);
                    job.entry.run.status = Status::Waiting;
                    return Ok(Next::Step);
                }
                _ => Err(Failure::new(
                    "UnknownWaitpoint",
                    "the step waits for a waitpoint this run doesn't have",
                )),
            },
            Ok(Outcome::Wait {
                kind: WaitKind::Delay,
                resume_at,
            }) if resume_at > flow.policy.wait_limit(now).or(resume_at) => Err(Failure::new(
                "Error",
                "the delay is longer than this workflow's maxSuspensionDays",
            )),
            outcome => outcome,
        };
        let record = job.entry.run.steps.change(i);
        let mut stop = false;
        match outcome {
            Ok(Outcome::Loop) => {
                ensure!(step.is_core("loop"), "only a core loop can own a body");
                job.entry.begin_loop(d, i, now)?;
                return Ok(Next::Step);
            }
            Ok(Outcome::Wait { kind, resume_at }) => {
                record.status = StepStatus::Waiting;
                job.entry.run.status = Status::Waiting;
                job.entry.run.waiting = Some(Waitpoint::new(
                    record,
                    kind,
                    resume_at,
                    now,
                    flow.policy.wait_limit(now),
                )?);
                return Ok(Next::Step);
            }
            Ok(Outcome::Suspend { .. }) => bail!("unhandled suspension"),
            Ok(Outcome::Stop(value)) => {
                record.status = StepStatus::Succeeded;
                record.output = value;
                stop = true;
                job.entry.run.response.get_or_insert_default();
            }
            Ok(Outcome::Respond {
                value,
                response,
                stop: end,
            }) => {
                record.status = StepStatus::Succeeded;
                record.output = value;
                record.port = Some("next".into());
                stop = end;
                // One request gets one answer.
                job.entry.run.response.get_or_insert(response);
            }
            Ok(Outcome::Output { port, value }) => {
                record.status = StepStatus::Succeeded;
                record.output = value;
                record.port = Some(port);
            }
            Err(f) => {
                // A step test shows its failure. Only the step's own retry applies.
                let testing = job.entry.run.test_step.is_some();
                let default = (!testing).then(|| flow.policy.retry().cloned());
                let default = default.and_then(|retry| retry.or_else(|| block.default_retry()));
                let delay = step
                    .retry
                    .as_ref()
                    .or(default.as_ref())
                    .and_then(|r| r.delay(record.attempts, &f.name, &f.message));
                // As in TypeScript, later steps read the text of the history.
                let f = job.known.failure(f);
                record.error = Some(f.message);
                record.error_name = Some(f.name);
                if f.indeterminate {
                    record.status = StepStatus::Indeterminate;
                    record.ended_at = Some(now);
                    bail!("{}", record.unconfirmed(Some(flow)));
                } else if let Some(delay) = delay {
                    record.status = StepStatus::Waiting;
                    let due = now.saturating_add(delay);
                    if delay == 0 {
                        return Ok(Next::Step);
                    }
                    job.entry.run.waiting = Some(Waitpoint::new(
                        record,
                        WaitKind::Retry,
                        Some(due),
                        now,
                        None,
                    )?);
                    job.entry.run.status = Status::Waiting;
                    return Ok(Next::Step);
                } else {
                    record.status = StepStatus::Failed;
                    record.port = Some("error".into());
                }
            }
        }
        job.entry.completed(d, i, now)?;
        Ok(if stop { Next::End } else { Next::Step })
    }
}

/// What a run does after a transition.
enum Next {
    Step,
    End,
    /// The deadline passed before the next step.
    Late,
}
impl Engine {
    /// Why this run gets no further step record. A loop stops at the limit. The
    /// steps outside loops, of which there are only a few, can still run then,
    /// so that the error branch of the loop works.
    fn exhausted(&self, journal: &Journal, looping: bool) -> Option<Failure> {
        let (records, bytes) = (self.limits.max_steps, self.limits.journal_bytes);
        let reached = if looping && journal.run.steps.len() >= records {
            format!("{records} step records (maxSteps)")
        } else if looping && journal.kept.bytes >= bytes {
            format!("{bytes} bytes of step records (journalBytes)")
        } else if journal.kept.bytes >= bytes.saturating_mul(2) {
            format!("two times {bytes} bytes of step records (journalBytes)")
        } else {
            return None;
        };
        let at = journal.progress().map_or(String::new(), |(item, count)| {
            format!("Loop: stopped at item {item} of {count}, because ")
        });
        Some(Failure::new(
            "RunLimitExceeded",
            format!(
                "{at}this run reached the limit of {reached}. A server can set another one in workflowLimits"
            ),
        ))
    }
    async fn invoke(
        &self,
        job: &Job,
        step: &Step,
        action: &dyn Action,
        lease: &mut Lease,
        used: &Mutex<Known>,
    ) -> Result<std::result::Result<Outcome, Failure>> {
        let run = &job.entry.run;
        let record = &run.steps[job.entry.working.context("missing active step")?];
        // Nothing was sent yet, so this failure is no unknown outcome.
        let ready = self.holding(lease, Duration::MAX, action.prepare()).await?;
        let process = match ready.transpose() {
            Ok(process) => process.flatten(),
            Err(error) => return Ok(Err(Failure::new("WorkerError", error.to_string()))),
        };
        let now = self.store.now_ms().await?;
        let timeout = step
            .timeout_seconds
            .filter(|v| *v > 0)
            .map(Duration::from_secs)
            .or_else(|| action.default_timeout())
            .unwrap_or(self.limits.step_timeout)
            .min(crate::pieces::MAX_TIMEOUT);
        // Set if the deadline of the run comes before the limit of the step. It
        // never cuts a call whose outcome would then be unknown.
        let cut = run.deadline.filter(|at| {
            let left = Duration::from_millis(at.saturating_sub(now));
            record.effect != Effect::External && left <= timeout
        });
        let timeout = cut.map_or(timeout, |at| Duration::from_millis(at.saturating_sub(now)));
        let invoke = async {
            let secret = if let Some(id) = &step.connection_id {
                let publisher = run.publisher.clone().unwrap_or_default();
                self.credential(&run.workflow_id, &step.piece_name, id, Some(&publisher))
                    .await?
            } else {
                None
            };
            let known = {
                let mut used = used.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(secret) = &secret {
                    used.join(secret.known());
                }
                used.clone()
            };
            let services = Services {
                known,
                answer: Default::default(),
                secret: secret.as_ref(),
                engine: self,
                flow: &run.workflow_id,
                sandbox: run.test_step.is_some().then_some(run.id.as_str()),
                step: Some((run, record)),
                pending: None,
                access: action.reactor_access(),
                connection: step.reactor_connection_id.as_deref(),
                person: Some(run.publisher.clone().unwrap_or_default()),
                handed: Default::default(),
            };
            let call = Call {
                workflow_id: &run.workflow_id,
                run_id: &run.id,
                path: &record.path,
                idempotency_key: &record.idempotency_key,
                input: &record.input,
                property_settings: step.property_settings.as_deref(),
                attempt: record.attempts,
                credential: secret.as_ref(),
                resume: job.entry.resume.as_ref(),
                now_ms: now,
                timeout,
                services: &services,
                process,
            };
            let mut outcome = action.execute(call).await;
            if let Ok(Outcome::Suspend { response, .. }) = &mut outcome
                && response.is_none()
            {
                // The link of the waitpoint has it only without secrets.
                let given = services.answer.into_inner();
                *response = given.unwrap_or_else(|e| e.into_inner());
            }
            let size = match &outcome {
                Ok(Outcome::Output { value, port }) => serde_json::to_vec(value)
                    .map(|v| v.len() + port.len())
                    .unwrap_or(usize::MAX),
                Ok(Outcome::Stop(v)) => {
                    serde_json::to_vec(v).map(|v| v.len()).unwrap_or(usize::MAX)
                }
                Ok(Outcome::Suspend {
                    value, response, ..
                }) => serde_json::to_vec(&(value, response))
                    .map(|v| v.len())
                    .unwrap_or(usize::MAX),
                Ok(Outcome::Respond {
                    value, response, ..
                }) => serde_json::to_vec(&(value, response))
                    .map(|v| v.len())
                    .unwrap_or(usize::MAX),
                Err(e) => e.name.len() + e.message.len(),
                _ => 0,
            };
            // The journal would refuse the record of the step each time.
            let (value, response) = match &outcome {
                Ok(Outcome::Output { value, .. } | Outcome::Stop(value)) => (Some(value), None),
                Ok(Outcome::Suspend {
                    value, response, ..
                }) => (Some(value), response.as_ref()),
                Ok(Outcome::Respond {
                    value, response, ..
                }) => (Some(value), Some(response)),
                _ => (None, None),
            };
            let mut values = value.into_iter().chain(response.map(|r| &r.body));
            if values.any(|value| !ph_store::fits(value, AROUND_OUTPUT)) {
                return Err(Failure {
                    indeterminate: true,
                    ..Failure::new("OutputLimit", "action returned output with too many levels")
                });
            }
            if size > self.limits.output_bytes {
                return Err(Failure {
                    indeterminate: true,
                    ..Failure::new("OutputLimit", "action returned oversized output")
                });
            }
            outcome
        };
        let done = self.holding(lease, timeout, invoke).await?;
        if done.is_none()
            && let Some(deadline) = cut
        {
            // A computer that corrects its time can reach the deadline a little
            // later than this timer did.
            let left = deadline.saturating_sub(self.store.now_ms().await?);
            if left < 1_000 {
                tokio::time::sleep(Duration::from_millis(left + 1)).await;
            }
        }
        let outcome = done.unwrap_or_else(|| Err(Failure::timeout(timeout)));
        Ok(outcome.map_err(|failure| Failure {
            indeterminate: failure.indeterminate && record.effect == Effect::External,
            ..failure
        }))
    }
    pub async fn tick(&self) -> Result<usize> {
        use futures::{StreamExt, stream};
        self.follow().await?;
        let mut results = self.schedules(|_| false).await?;
        self.sources().await?;
        results.extend(self.callbacks(|_| false).await?);
        let due = self.due(&self.cancellations().await?).await?;
        let count = due.len();
        let errors = stream::iter(due)
            .map(|id| async move {
                self.drive_until(&id, &CancellationToken::new())
                    .await
                    .map(|_| ())
            })
            .buffer_unordered(self.limits.max_parallel)
            .filter_map(|r| async move { r.err() })
            .collect::<Vec<_>>()
            .await;
        let failed = results.into_iter().filter_map(|(name, result)| {
            let error = result.err()?;
            Some(error.context(format!("{name} failed")))
        });
        if let Some(error) = failed.chain(errors).next() {
            return Err(error);
        }
        Ok(count)
    }
}
#[async_trait]
impl Task for Engine {
    fn name(&self) -> &str {
        "workflows"
    }
    async fn run(&self, stop: CancellationToken) -> Result<()> {
        tokio::join!(
            self.work(&stop),
            self.watch_sources(&stop),
            self.clean(&stop)
        );
        Ok(())
    }
}
/// Longest pause after repeated failures, such as an unreachable store.
const MAX_PAUSE: Duration = Duration::from_secs(30);
pub(crate) fn pause(failures: u32) -> Duration {
    Duration::from_millis(500)
        .saturating_mul(1 << failures.min(8))
        .min(MAX_PAUSE)
}
/// What became of each schedule or callback, by its name.
pub(crate) type Results = Vec<(String, Result<()>)>;
/// Runs that this process drives. A long step in one never holds up another.
#[derive(Default)]
struct Active {
    running: BTreeSet<String>,
    /// Nothing to do until a slot is freed or a second has passed.
    held: BTreeSet<String>,
    /// Runs, schedules and callbacks, and when to try them again.
    failing: BTreeMap<String, (u32, Instant)>,
}
impl Engine {
    async fn work(&self, stop: &CancellationToken) {
        let mut jobs = JoinSet::new();
        let mut active = Active::default();
        let mut failures = 0;
        while !stop.is_cancelled() {
            let next = match self.dispatch(&mut active, &mut jobs, stop).await {
                Ok(()) => {
                    failures = 0;
                    Duration::from_secs(1)
                }
                Err(error) => {
                    failures += 1;
                    tracing::warn!(%error, "some workflow runs could not be started or continued");
                    pause(failures)
                }
            };
            tokio::select! {
                _ = stop.cancelled() => {}
                _ = self.wake.notified() => active.held.clear(),
                _ = tokio::time::sleep(next) => active.held.clear(),
                Some(done) = jobs.join_next() => active.finished(done),
            }
        }
        // Each run stops after the step it is in.
        while jobs.join_next().await.is_some() {}
    }
    /// Apart from `work`, because requests wait for the runs that it starts.
    async fn clean(&self, stop: &CancellationToken) {
        let mut failures = 0;
        while !stop.is_cancelled() {
            let next = match self.retain(stop).await {
                Ok(()) => {
                    failures = 0;
                    Duration::from_secs(3600)
                }
                Err(error) => {
                    failures += 1;
                    tracing::warn!(%error, "old workflow runs could not be removed");
                    pause(failures)
                }
            };
            tokio::select! {
                _ = stop.cancelled() => {}
                _ = tokio::time::sleep(next) => {}
            }
        }
    }
    async fn retain(&self, stop: &CancellationToken) -> Result<()> {
        self.tidy().await?;
        self.index_runs(stop).await?;
        if stop.is_cancelled() {
            return Ok(());
        }
        if let Some(days) = self.limits.retention_days.filter(|n| *n > 0) {
            let now = self.store.now_ms().await?;
            self.expire(now.saturating_sub(u64::from(days) * 86_400_000))
                .await?;
        }
        Ok(())
    }
    async fn dispatch(
        &self,
        active: &mut Active,
        jobs: &mut JoinSet<(String, Result<Status>)>,
        stop: &CancellationToken,
    ) -> Result<()> {
        self.follow().await?;
        // A run that can't start, for example because the queue is full, must
        // not hold up the others or a cancellation that would make room.
        let schedules = self.schedules(|name| active.rests(name)).await;
        let callbacks = self.callbacks(|name| active.rests(name)).await;
        let started = active.note(schedules).and(active.note(callbacks));
        let cancelled = self.cancellations().await?;
        for id in self.due(&cancelled).await? {
            // A cancelled run executes nothing, so it needs no free place.
            if active.running.len() >= self.limits.max_parallel && !cancelled.contains(&id) {
                continue;
            }
            if active.rests(&id) || active.held.contains(&id) || !active.running.insert(id.clone())
            {
                continue;
            }
            let (engine, stop) = (self.clone(), stop.clone());
            jobs.spawn(async move {
                let result = engine.drive_until(&id, &stop).await;
                (id, result)
            });
        }
        started
    }
}
impl Active {
    /// It failed a moment ago.
    fn rests(&self, name: &str) -> bool {
        let failed = self.failing.get(name);
        failed.is_some_and(|(_, until)| *until > Instant::now())
    }
    fn failed(&mut self, name: String) {
        let failures = self.failing.get(&name).map_or(1, |(n, _)| n + 1);
        self.failing
            .insert(name, (failures, Instant::now() + pause(failures)));
    }
    fn note(&mut self, results: Result<Results>) -> Result<()> {
        for (name, result) in results? {
            match result {
                Ok(()) => {
                    self.failing.remove(&name);
                }
                Err(error) => {
                    tracing::warn!(%error, "workflow {name} failed and is tried again later");
                    self.failed(name);
                }
            }
        }
        Ok(())
    }
    fn finished(
        &mut self,
        done: std::result::Result<(String, Result<Status>), tokio::task::JoinError>,
    ) {
        match done {
            Ok((id, result)) => {
                self.running.remove(&id);
                match result {
                    Ok(status) => {
                        self.failing.remove(&id);
                        if !status.terminal() {
                            self.held.insert(id);
                        }
                    }
                    Err(error) => {
                        tracing::warn!(run = id, %error, "workflow run could not continue");
                        self.failed(id);
                    }
                }
            }
            Err(error) => {
                // The panicking run's name is lost, so look at all of them again.
                tracing::error!(%error, "a workflow run crashed");
                self.running.clear();
            }
        }
    }
}
