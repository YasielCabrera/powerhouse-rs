use crate::{
    Action, CORE, Call, Effect, Environment, Failure, Files, Journal, OnFailure, Outcome, Result,
    Run, Secrets, Services, Status, Step, StepRecord, StepStatus, Value, WaitKind, Waitpoint,
    Workflow,
    blocks::{Core, TIMEOUT},
    digest,
    documents::Documents,
    installed::Shared,
    journal::{Job, PARKED, PARKED_NAME, Slot},
    observe::Leg,
    redact::Known,
    replay::{Before, Redacted},
    room::Share,
    sealed::missing,
    template::step_input,
};
use anyhow::{Context, anyhow, bail, ensure};
use futures::future::BoxFuture;
use ph_extensions::{CancellationToken, PieceProcess};
use ph_rt::{duty::Changes, time::Instant};
use ph_sdk::reactor::{Observation, Observer, is_outage};
use ph_store::{Lease, Store};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::Notify;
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

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct Limits {
    /// How long a run stays reserved after its server stops.
    pub lease_ms: u64,
    /// Runs executing at once, over all workflows of the store. One server
    /// executes them, so more servers do not add places.
    pub max_parallel: usize,
    /// Runs in the line, over all workflows. A run that waits for a person, a
    /// delay or its next attempt is not in the line.
    pub max_queued: usize,
    /// More queued runs of one workflow are recorded as cancelled.
    pub max_queued_per_workflow: usize,
    /// The size of the payloads of refused runs that the history keeps for each
    /// workflow. The oldest go first, and their runs stay in the list.
    pub refused_bytes: usize,
    /// The largest input of a run. The input of a step can have this size or
    /// that of `outputBytes`, if that is larger.
    pub input_bytes: usize,
    /// The largest output of a step. A step with a larger one fails with
    /// `OutputLimit`.
    pub output_bytes: usize,
    /// The size of the step records of one run at which its loops stop. The
    /// steps outside loops can use as much again.
    pub journal_bytes: usize,
    /// The size of the step records that all running runs have in memory
    /// together. A run waits before its next step while the others leave no
    /// room. If all of them wait, the one that began first goes on.
    pub record_bytes: usize,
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
    /// JavaScript heap of each piece worker. One that uses more than 80 % of it
    /// after a call is replaced before the next call.
    pub worker_memory_mb: Option<u32>,
    /// The calls after which a piece worker is replaced.
    pub worker_max_requests: u32,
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
                && self.worker_memory_mb.is_none_or(|mb| mb >= 32)
                && self.worker_max_requests > 0,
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
    /// What the input of a step can have, so that it can pass on an output.
    pub(crate) fn resolved(&self) -> usize {
        self.input_bytes.max(self.output_bytes)
    }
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
            refused_bytes: 64 * 1024 * 1024,
            input_bytes: 1024 * 1024,
            output_bytes: 1024 * 1024,
            journal_bytes: 128 * 1024 * 1024,
            record_bytes: 256 * 1024 * 1024,
            file_bytes: 8 * 1024 * 1024,
            max_steps: 100_000,
            step_timeout: Duration::from_secs(30),
            webhook_timeout: Duration::from_secs(30),
            poll_interval: Duration::from_secs(60),
            webhook_reconcile: Duration::from_secs(900),
            retention_days: Some(30),
            allow_addresses: vec![],
            worker_memory_mb: None,
            worker_max_requests: 1000,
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
    pub(crate) installed: Shared,
    /// Pieces can come and go while the engine runs.
    pub(crate) changing: bool,
    pub(crate) secrets: Arc<dyn Secrets>,
    pub(crate) oauth: Option<crate::oauth::Manager>,
    pub(crate) limits: Limits,
    pub(crate) wake: Arc<Notify>,
    pub(crate) sources_wake: Arc<Notify>,
    /// For the number of webhook calls that wait.
    pub(crate) calls: Arc<tokio::sync::Mutex<()>>,
    /// See [`Engine::pool_turn`].
    pub(crate) turns: Arc<tokio::sync::Mutex<()>>,
    pub(crate) room: crate::room::Room,
    pub(crate) states: crate::watching::States,
    pub(crate) around: Option<Around>,
    /// The longest time for one attempt of a step.
    pub(crate) step_limit: Duration,
    pub(crate) changes: Changes,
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
    /// Ends the hook of a trigger. Its items were not committed, so the next
    /// start polls or delivers again.
    pub(crate) ending: CancellationToken,
}
pub struct Builder(pub(crate) Engine, Option<ph_api::Host>);
/// The task that executes a run, see [`Builder::around_runs`].
#[cfg(not(target_arch = "wasm32"))]
pub type Drive = futures::future::BoxFuture<'static, ()>;
/// The task that executes a run, see [`Builder::around_runs`].
#[cfg(target_arch = "wasm32")]
pub type Drive = futures::future::LocalBoxFuture<'static, ()>;
pub(crate) type Around = Arc<dyn Fn(Drive) -> Drive + Send + Sync>;
impl Builder {
    pub fn new(store: Arc<dyn Store>) -> Self {
        let engine = Engine {
            store,
            flows: BTreeMap::new(),
            documents: None,
            installed: Shared::new(),
            changing: false,
            secrets: Arc::new(Environment::default()),
            oauth: None,
            limits: Limits::default(),
            wake: Arc::new(Notify::new()),
            sources_wake: Arc::new(Notify::new()),
            calls: Default::default(),
            turns: Default::default(),
            room: Default::default(),
            states: Default::default(),
            around: None,
            step_limit: crate::pieces::MAX_TIMEOUT,
            changes: Changes::default(),
            files: None,
            public_url: None,
            progress: Default::default(),
            previews: Default::default(),
            observer: None,
            memory: Default::default(),
            answers: Default::default(),
            resting: Default::default(),
            ending: CancellationToken::new(),
        };
        Self(engine, None)
    }
    /// Also run the published versions of `powerhouse/workflow` documents. A
    /// workflow of the settings wins over a document with the same ID.
    pub fn documents(mut self, host: ph_api::Host) -> Self {
        self.1 = Some(host);
        self
    }
    /// The changes of the store, which also decide whether this server or
    /// another one with the same store runs the background work.
    pub fn following(mut self, changes: &Changes) -> Self {
        self.0.changes = changes.clone();
        self
    }
    pub fn limits(mut self, limits: Limits) -> Self {
        self.0.limits = limits;
        self
    }
    /// Call this when a request begins to wait for a run. It is for a host that
    /// runs the engine only at certain times, and it must not wait itself.
    pub fn on_wait(mut self, wake: Arc<dyn Fn() + Send + Sync>) -> Self {
        self.0.states.on_wait = Some(wake);
        self
    }
    /// Put something around the task of each run, for example to know what ran
    /// when the program ended.
    pub fn around_runs(mut self, around: impl Fn(Drive) -> Drive + Send + Sync + 'static) -> Self {
        self.0.around = Some(Arc::new(around));
        self
    }
    /// The longest time for one attempt of a step on this host, whatever the
    /// step asks for.
    pub fn step_limit(mut self, limit: Duration) -> Self {
        self.0.step_limit = limit.min(crate::pieces::MAX_TIMEOUT);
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
        self,
        piece: &str,
        version: &str,
        action: &str,
        block: impl Action,
    ) -> Result<Self> {
        let key = (piece.into(), version.into(), action.into());
        let block = Arc::new(block);
        self.0.installed.change(|now| now.action(key, block))?;
        Ok(self)
    }
    /// Pieces come and go while the engine runs, with
    /// [`Engine::replace_pieces`]. So a workflow whose piece is not there does
    /// not stop the start.
    pub fn changing_pieces(mut self) -> Self {
        self.0.changing = true;
        self
    }
    pub fn build(mut self) -> Result<Engine> {
        if let Some(manager) = &self.0.oauth {
            manager.validate(&self.0.flows)?;
            self.0.secrets = Arc::new(crate::oauth::Provider(manager.clone(), self.0.secrets));
        }
        self.0.limits.validate()?;
        for f in self.0.flows.values() {
            // The host reports it when its packages are there.
            if self.0.changing && !self.0.has_blocks(f) {
                continue;
            }
            let checked = self.0.check(f).and_then(|()| self.0.warn_unconfirmed(f));
            // The server does not start, so its operator has to find the place.
            checked.map_err(|error| {
                anyhow!(
                    "\"workflows\" has a workflow \"{}\" that cannot run: {error:#}",
                    f.id
                )
            })?;
        }
        if let Some(host) = self.1 {
            let documents = Documents::new(host, self.0.flows.keys().cloned().collect());
            for block in self.0.installed().pieces.values() {
                block.access.run_documents(&documents);
            }
            self.0.documents = Some(documents);
        }
        Ok(self.0)
    }
}
impl Engine {
    fn has_blocks(&self, f: &Workflow) -> bool {
        let trigger = f.definition.trigger.iter();
        let mut trigger = trigger.filter(|t| t.piece_name != CORE);
        let steps = f.definition.steps.iter();
        let mut steps = steps.filter(|s| s.skip != Some(true) && s.piece_name != CORE);
        trigger.all(|t| self.trigger_block(t).is_some()) && steps.all(|s| self.block(s).is_ok())
    }
    /// Whether this server has every block of a workflow.
    pub(crate) fn check(&self, f: &Workflow) -> Result<()> {
        crate::dag::check_loops(&f.definition)?;
        self.check_references(&f.definition)?;
        crate::triggers::validate(f)?;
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
        // Its runs wait, and this looks again when the piece is there. It must
        // not lose what happens until then.
        if self.absent_piece(flow).is_some() {
            return Ok(());
        }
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
                .and_then(|version| self.installed().blocks.get(&key(version)).cloned())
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
        let work = ph_rt::time::timeout(timeout, work);
        tokio::pin!(work);
        loop {
            tokio::select! {
                result = &mut work => return Ok(result.ok()),
                _ = self.ending.cancelled() => bail!("the server stops"),
                _ = ph_rt::time::sleep(Duration::from_millis(self.limits.lease_ms / 3)) => {
                    // The work goes on. In the middle of a read it has a connection
                    // to the store, and the renewal can wait for that.
                    let mut renewal = std::pin::pin!(self.renew(lease));
                    tokio::select! {
                        biased;
                        renewed = &mut renewal => renewed?,
                        result = &mut work => {
                            renewal.await?;
                            return Ok(result.ok());
                        }
                    }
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
    pub(crate) async fn drive_until(&self, id: &str, stop: &CancellationToken) -> Result<Status> {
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
        let share = self.room.enter();
        let before = match &job.entry.run.previous {
            Some(run) => self.recorded_bytes(run).await?,
            None => 0,
        };
        let mut late = false;
        if job.entry.run.status == Status::Running {
            let opened = self.open(job, &share, before, lease, stop).await?;
            late = matches!(opened, Opened::Late(_));
            job = match opened {
                Opened::Whole(job) | Opened::Cancelled(job) | Opened::Late(job) => *job,
                Opened::Stopped(status) => return Ok(status),
            };
        }
        let now = self.store.now_ms().await?;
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
        if late || overdue && job.entry.run.status != Status::Running {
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
            self.set_aside(&job.entry.run, lease, false).await?;
            return Ok(job.entry.run.status);
        };
        if let Some(absent) = self.absent_piece(&flow).filter(|_| !overdue) {
            self.set_aside(&job.entry.run, lease, absent.starts).await?;
            return Ok(job.entry.run.status);
        }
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
        job = match self.open(job, &share, before, lease, stop).await? {
            Opened::Whole(job) => *job,
            Opened::Cancelled(job) => {
                return self
                    .finish(*job, lease, Status::Cancelled, cancelled())
                    .await;
            }
            Opened::Late(job) => return self.stop_run(*job, lease, DEADLINE, OVERDUE).await,
            Opened::Stopped(status) => return Ok(status),
        };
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
        job.entry.restore(&flow.definition)?;
        if job.entry.run.test_step.is_none() {
            job.entry.run.steps.release_all()?;
        }
        if !job.entry.started
            && let Err(error) = job.entry.enter(&flow.definition)
        {
            return self
                .finish(job, lease, Status::Failed, Some(error.to_string()))
                .await;
        }
        // This does not change until the run pauses.
        let fixed = job.entry.run.fixed_bytes()?;
        let mut before = Before::new(&job.entry.run, before);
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
            let bytes = job.entry.held() + fixed + before.bytes;
            let wanted = (bytes, self.limits.output_bytes);
            let deadline = job.entry.run.deadline;
            self.make_room(id, &share, wanted, deadline, lease, stop)
                .await?;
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
    /// Read the records of a run that goes on, as soon as there is room.
    /// `before` is the size of those of the run that it repeats.
    async fn open(
        &self,
        job: Job,
        share: &Share,
        before: usize,
        lease: &mut Lease,
        stop: &CancellationToken,
    ) -> Result<Opened> {
        let id = job.entry.run.id.clone();
        let own = self.resting.bytes(&id).unwrap_or(job.saved.bytes);
        if !job.complete && own + before > 0 {
            let deadline = job.entry.run.deadline.filter(|_| !job.entry.run.paused());
            let fits = self
                .make_room(&id, share, (0, own + before), deadline, lease, stop)
                .await?;
            if stop.is_cancelled() {
                return Ok(Opened::Stopped(job.entry.run.status));
            }
            if self.cancelled(&id).await? {
                let job = self.complete_to_end(job).await?;
                return Ok(Opened::Cancelled(job.into()));
            }
            if !fits {
                let job = self.complete_to_end(job).await?;
                return Ok(Opened::Late(job.into()));
            }
        }
        Ok(Opened::Whole(self.complete(job).await?.into()))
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
            let mut job = self.complete_to_end(job).await?;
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
        let mut job = self.complete_to_end(job).await?;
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
                match step_input(&state.scope, step, self.limits.resolved()) {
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
        // Nothing was sent while a step waits for its place. So the journal must
        // not know the attempt yet, or the end of the server makes it unknown.
        let ready = match &gone {
            Some(_) => Ok(None),
            None => {
                let ready = self.holding(lease, Duration::MAX, block.prepare()).await?;
                ready.transpose().map(Option::flatten)
            }
        };
        // The intent, resolved input and stable key are durable before calling out.
        self.phase("journal.step", self.save(job, lease)).await?;
        let started = Instant::now();
        let gone = gone.or_else(|| missing(&Value::Null, job.entry.resume.as_ref()));
        let outcome = match gone {
            Some(failure) => Err(failure),
            None => {
                let used = Mutex::new(job.known.clone());
                let invoked = self.invoke(job, step, block.as_ref(), ready, lease, &used);
                let outcome = invoked.await;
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
                record.output = match resume_at {
                    Some(at) => json!({"resumeAt":crate::blocks::iso(at)?}),
                    None => json!({}),
                };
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
                    // The action would do its work again for the same output.
                    .filter(|_| f.name != OUTPUT_LIMIT)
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

/// The error of a step whose action returned more than the history can keep.
const OUTPUT_LIMIT: &str = "OutputLimit";
/// What became of a run whose records were wanted.
enum Opened {
    Whole(Box<Job>),
    /// Somebody cancelled it. The job has only what its end needs.
    Cancelled(Box<Job>),
    /// Its deadline passed. The same.
    Late(Box<Job>),
    /// The server stops, and the next one goes on.
    Stopped(Status),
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
        ready: Result<Option<PieceProcess>>,
        lease: &mut Lease,
        used: &Mutex<Known>,
    ) -> Result<std::result::Result<Outcome, Failure>> {
        let run = &job.entry.run;
        let record = &run.steps[job.entry.working.context("missing active step")?];
        // Nothing was sent yet, so this failure is no unknown outcome.
        let process = match ready {
            Ok(process) => process,
            Err(error) => return Ok(Err(Failure::new("WorkerError", error.to_string()))),
        };
        let now = self.store.now_ms().await?;
        let wanted = step
            .timeout_seconds
            .filter(|v| *v > 0)
            .map(Duration::from_secs)
            .or_else(|| action.default_timeout())
            .unwrap_or(self.limits.step_timeout)
            .min(crate::pieces::MAX_TIMEOUT);
        let timeout = wanted.min(self.step_limit);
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
                _ => 0,
            };
            // The action has returned, so nothing about its result is unknown.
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
                return Err(Failure::new(
                    OUTPUT_LIMIT,
                    "action returned output with too many levels",
                ));
            }
            if size > self.limits.output_bytes {
                return Err(Failure::new(
                    OUTPUT_LIMIT,
                    format!(
                        "The action did its work, but its output of {size} bytes is lost. A step can return {} (workflowLimits.outputBytes)",
                        self.limits.output_bytes
                    ),
                ));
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
                ph_rt::time::sleep(Duration::from_millis(left + 1)).await;
            }
        }
        let outcome = done.unwrap_or_else(|| Err(Failure::timeout(timeout)));
        let shortened = cut.is_none() && wanted > timeout;
        Ok(outcome.map_err(|mut failure| {
            for text in [&mut failure.name, &mut failure.message] {
                if text.len() > self.limits.output_bytes {
                    text.truncate(text.floor_char_boundary(self.limits.output_bytes));
                    text.push('…');
                }
            }
            if shortened && failure.name == TIMEOUT {
                failure.message += &format!(
                    ". The step asks for {} seconds, and this server permits no more than {}",
                    wanted.as_secs(),
                    timeout.as_secs_f64()
                );
            }
            failure.indeterminate &= record.effect == Effect::External;
            failure
        }))
    }
    pub async fn tick(&self) -> Result<usize> {
        use futures::{StreamExt, stream};
        self.follow().await?;
        let parked = self.parked().await?;
        let mut results = vec![];
        for flow in self.scheduled() {
            results.push(self.schedule_of(&flow, &parked, |_| false).await);
        }
        self.sources().await?;
        let mut after = None;
        loop {
            let (told, next) = self.callbacks(after, 128, |_| false).await?;
            results.extend(told.into_iter().map(Some));
            match next {
                None => break,
                next => after = next,
            }
        }
        let now = self.store.now_ms().await?;
        let due = self.due(&self.cancellations().await?, now).await?;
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
        let failed = results.into_iter().flatten().filter_map(|(name, result)| {
            let error = result.err()?;
            Some(error.context(format!("{name} failed")))
        });
        if let Some(error) = failed.chain(errors).next() {
            return Err(error);
        }
        Ok(count)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Builder, Limits};
    use ph_store_sqlite::SqliteStore;

    #[tokio::test]
    async fn a_renewal_does_not_wait_for_a_read_of_the_work() -> Result<()> {
        // It has one connection.
        let store = Arc::new(SqliteStore::memory().await?);
        let limits = Limits {
            lease_ms: 1000,
            ..Limits::default()
        };
        let engine = Builder::new(store.clone()).limits(limits).build()?;
        let mut lease = store.acquire_lease("work", "test", 1000).await?;
        let before = lease.expires_at_ms;
        let reads = async || {
            for _ in 0.. {
                store.get("test", "a").await?;
                if store.now_ms().await? > before {
                    break;
                }
            }
            anyhow::Ok(())
        };
        // One of them always reads.
        let work = async { tokio::try_join!(reads(), reads(), reads()) };
        let done = engine.holding(&mut lease, Duration::from_secs(10), work);
        done.await?.context("the renewal waits for the work")??;
        assert!(lease.expires_at_ms > before);
        Ok(())
    }
}
