//! Triggers provided by pieces. Each workflow owns one source: it is enabled
//! once for a configuration, then polled or fed with webhook deliveries. The
//! items a hook returns are committed together with the values it stored, so a
//! crash neither loses an item nor starts it twice.
use crate::{
    CORE, Definition, Engine, Failure, Parent, Result, Schedule, Services, Trigger, Value,
    Workflow,
    calls::{UNREADABLE, Waiting},
    digest,
    duty::Serving,
    journal::Job,
    json,
    links::random_token,
    pieces::{Block, Reply},
    pool::Pool,
    redact::{Known, is_marked},
    sealed::{Given, missing, texts},
    services::{POSITION, VALUES, is_lost},
};
use anyhow::{Context, bail, ensure};
use ph_rt::duty::Budget;
use ph_sdk::Subject;
use ph_store::{Commit, Lease};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};
use uuid::Uuid;

const SOURCES: &str = "workflow.sources";
const TOKENS: &str = "workflow.sources.tokens";
const SEEN: &str = "workflow.sources.seen";
/// The shortest time between two polls, as in TypeScript.
pub(crate) const MIN_INTERVAL: Duration = Duration::from_secs(1);
/// A hundred years. The time of the next poll has to stay a date.
const MAX_INTERVAL: Duration = Duration::from_secs(100 * 365 * 86_400);
const MAX_BACKOFF: u64 = 30 * 60_000;
const DEDUPE_MS: u64 = 30_000;
const DELIVERY_ATTEMPTS: u32 = 8;
const PARALLEL: usize = 8;
/// How many deliveries of a workflow one look takes.
const DELIVERIES: usize = 32;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub(crate) enum SourceStatus {
    Enabled,
    Error,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Source {
    /// Digest of what it was enabled with. Any difference enables it again.
    version: String,
    /// The version of the piece that enabled it. A row of an earlier server
    /// ran the one that the trigger names.
    #[serde(default)]
    piece_version: Option<String>,
    trigger: Trigger,
    pub status: SourceStatus,
    webhook: bool,
    pub interval: u64,
    /// The next poll, or the next attempt to enable. None: not by itself.
    pub next: Option<u64>,
    /// When its hook last ran, for a poll or a delivery.
    #[serde(default)]
    pub last: Option<u64>,
    pub error: Option<String>,
    pub failures: u32,
    pub token: Option<String>,
    pub created: u64,
    pub renew_at: Option<u64>,
    pub renew_error: Option<String>,
    pub renew_failures: u32,
    /// Items waiting to become runs.
    batch: Option<Batch>,
    /// The hook may have registered with its provider before it failed.
    release: bool,
}
impl Source {
    fn polled(&self, batch: &Batch) -> bool {
        let known = batch.polled;
        known.unwrap_or(!self.webhook && batch.parent.is_none())
    }
    fn is_from(&self, version: &str, piece_version: Option<&str>) -> bool {
        let named = &self.trigger.piece_version;
        let own = self.piece_version.as_ref().unwrap_or(named);
        self.version == version && Some(&**own) == piece_version
    }
}
#[derive(Clone, Serialize, Deserialize)]
struct Batch {
    id: String,
    items: Vec<Value>,
    parent: Option<Parent>,
    /// A poll found the items. They wait while a SINGLETON workflow is busy,
    /// and are not refused as the items of a delivery. An earlier version did
    /// not store it.
    #[serde(default)]
    polled: Option<bool>,
    /// How many of the items need nothing more.
    #[serde(default)]
    fired: usize,
    /// The items in the store are without their secrets.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    sealed: bool,
    #[serde(skip)]
    known: Known,
}
impl Batch {
    fn prefix(&self) -> String {
        format!("batch/{}/", self.id)
    }
}
struct Hook<'a> {
    task: &'a str,
    payload: Value,
    /// The run that starts.
    run: Option<&'a str>,
    /// None is the installed one.
    definition: Option<&'a Definition>,
    token: Option<&'a str>,
    /// What the run that starts knows.
    known: Known,
    /// Who tests the trigger of a draft. None is the publisher.
    person: Option<&'a Subject>,
    /// Gets the documents that the trigger has data of, also if it fails.
    documents: Option<&'a mut BTreeSet<String>>,
    /// The trigger was on until now and keeps its position.
    republish: bool,
}
impl Hook<'_> {
    fn new(task: &str) -> Hook<'_> {
        Hook {
            task,
            payload: Value::Null,
            run: None,
            definition: None,
            token: None,
            known: Known::default(),
            person: None,
            documents: None,
            republish: false,
        }
    }
}
/// Pieces such as Catch Webhook hand on the whole request. What proved the
/// sender's identity has no place in the journal.
fn caller_secrets(headers: &Value) -> impl Iterator<Item = String> {
    let private = |name: &str| {
        [
            "authorization",
            "cookie",
            "signature",
            "token",
            "secret",
            "api-key",
        ]
        .iter()
        .any(|part| name.contains(part))
    };
    headers
        .as_object()
        .into_iter()
        .flatten()
        .filter(move |(name, _)| private(name))
        .filter_map(|(_, value)| value.as_str().map(str::to_owned))
}
type Values = BTreeMap<String, Option<Value>>;
/// When a source has something to do. A time that is over by now waits for
/// something else, such as a free place.
#[derive(Default)]
struct Times {
    /// A poll and its items wait while the workflow is busy.
    poll: Option<u64>,
    other: Option<u64>,
    /// Whether it takes the calls of its webhook now.
    takes_calls: bool,
}
impl Times {
    fn first(&self) -> Option<u64> {
        self.poll.into_iter().chain(self.other).min()
    }
}

/// A workflow another workflow calls. It has no schedule and no public URL.
pub(crate) fn callable(t: &Trigger) -> bool {
    t.piece_name == crate::SUBFLOWS && t.trigger_name == "callableFlow"
}
/// `pollEverySeconds` belongs to the host. The piece never sees it.
fn poll_every(trigger: &Trigger) -> Option<u64> {
    let raw = &trigger.config["pollEverySeconds"];
    let seconds = raw.as_f64().or_else(|| raw.as_str()?.parse().ok())?;
    (seconds.is_finite() && seconds > 0.).then_some((seconds * 1000.) as u64)
}
pub(crate) fn cron(expression: &str, timezone: &str) -> Result<Schedule> {
    Schedule::of_piece(expression, timezone)
}
/// The milliseconds between two polls if somebody asks for so many.
fn interval(ms: u64) -> u64 {
    ms.clamp(
        MIN_INTERVAL.as_millis() as u64,
        MAX_INTERVAL.as_millis() as u64,
    )
}
fn backoff(interval: u64, failures: u32) -> u64 {
    interval
        .saturating_mul(1 << failures.min(20))
        .min(MAX_BACKOFF)
}
/// Whether both are the same trigger, as TypeScript compares them: its piece,
/// its name and its settings. Its connection, its version and the time between
/// two polls can differ.
pub(crate) fn same_trigger(a: &Trigger, b: &Trigger) -> bool {
    let settings = |t: &Trigger| {
        let mut config = t.config.as_object().cloned().unwrap_or_default();
        config.remove("pollEverySeconds");
        digest(&(&t.piece_name, &t.trigger_name, config)).ok()
    };
    settings(a) == settings(b)
}
/// Trying again can't help until somebody edits the workflow or the host.
fn permanent(failure: &Failure) -> bool {
    matches!(
        failure.name.as_str(),
        "PropsValidationError"
            | "DynamicPropertiesError"
            | "UnsupportedContextMemberError"
            | "UnsupportedPieceFeatureError"
            | "Configuration"
    ) || failure.message.ends_with("is not supported by this host")
}
fn config(message: impl Into<String>) -> Failure {
    Failure::new("Configuration", message)
}

impl Engine {
    pub(crate) fn trigger_block(&self, t: &Trigger) -> Option<Arc<Block>> {
        let version = self.runs(t)?;
        let key = (t.piece_name.clone(), version, t.trigger_name.clone());
        self.installed().triggers.get(&key).cloned()
    }
    /// The trigger of a workflow that a piece hook serves.
    pub(crate) fn piece_trigger(&self, flow: &str) -> Option<(Trigger, Arc<Block>)> {
        let flow = self.flow(flow)?;
        let trigger = self.piece_trigger_of(&flow.definition)?.0.clone();
        let block = self.trigger_block(&trigger)?;
        Some((trigger, block))
    }
    pub(crate) fn piece_trigger_of<'a>(
        &self,
        d: &'a Definition,
    ) -> Option<(&'a Trigger, Arc<Block>)> {
        let t = d.trigger.as_ref()?;
        if t.piece_name == CORE || crate::events::kind(t) {
            return None;
        }
        Some((t, self.trigger_block(t)?))
    }
    /// Whether the trigger of a workflow waits for the code of its piece. Its
    /// position and its deliveries stay as they are.
    fn is_suspended(&self, flow: &str, row: Option<&Source>) -> bool {
        let now = self.definition(flow);
        let now = now.as_ref().filter(|flow| {
            let on = self.entry(&flow.id).is_none_or(|entry| entry.enabled());
            let trigger = flow.definition.trigger.iter();
            let absent = || trigger.clone().any(|t| self.absent_trigger(t).is_some());
            absent() || (on && self.absent_piece(flow).is_some())
        });
        // The former trigger still has to let go of what it registered.
        now.is_some()
            || row.is_some_and(|row| self.absent_trigger(&row.trigger).is_some_and(|a| a.starts))
    }
    fn source_version(&self, flow: &str, t: &Trigger, block: &Block) -> Result<String> {
        let base = block.webhook().then_some(self.public_url.as_ref());
        // Somebody can disable a document and enable it again between two looks.
        if let Some(entry) = self.entry(flow) {
            return digest(&(t, base, entry.enabled.as_ref().map(|(id, _)| id)));
        }
        digest(&(t, base))
    }
    /// The installed version of the piece that runs a trigger.
    fn runs(&self, t: &Trigger) -> Option<String> {
        self.trigger_version(t)?.version
    }
    pub(crate) async fn has_source(&self, flow: &str) -> Result<bool> {
        Ok(self.store.get(SOURCES, flow).await?.value.is_some())
    }
    pub(crate) async fn source(&self, flow: &str) -> Result<Option<Source>> {
        Ok(self.source_row(flow).await?.1)
    }
    async fn source_row(&self, flow: &str) -> Result<(u64, Option<Source>)> {
        let row = self.store.get(SOURCES, flow).await?;
        Ok((
            row.revision,
            row.value.map(serde_json::from_value).transpose()?,
        ))
    }
    /// Where a workflow's webhook trigger is reached from outside. None without
    /// a public URL, and until a piece has registered its webhook.
    pub async fn webhook_address(&self, flow: &str) -> Result<Option<String>> {
        if let Some(path) = self.webhook_path(flow).await? {
            return Ok(self.public_url.as_ref().map(|base| format!("{base}{path}")));
        }
        let source = self.source(flow).await?;
        let source = source.filter(|s| s.webhook && s.status == SourceStatus::Enabled);
        Ok(source.and_then(|s| self.hook_url(s.token.as_ref()?)))
    }
    pub(crate) fn hook_url(&self, token: &str) -> Option<String> {
        Some(format!(
            "{}/workflows/hooks/{token}",
            self.public_url.as_ref()?
        ))
    }
    async fn call_hook(
        &self,
        flow: &str,
        t: &Trigger,
        hook: Hook<'_>,
        sandbox: Option<&str>,
    ) -> std::result::Result<(Reply, Values, Known), Failure> {
        let block = self
            .trigger_block(t)
            .ok_or_else(|| config("this trigger's piece is no longer installed"))?;
        block
            .check(flow, t.reactor_connection_id.as_deref())
            .map_err(|e| config(e.to_string()))?;
        let secret = match &t.connection_id {
            Some(id) => {
                let person = hook.person.cloned().or_else(|| self.publisher(flow));
                let person = person.unwrap_or_default();
                let person = (hook.task != "onDisable").then_some(&person);
                self.credential(flow, &t.piece_name, id, person).await?
            }
            None => None,
        };
        let installed = self.definition(flow);
        let installed = installed.as_ref().map(|flow| &flow.definition);
        let variables = hook.definition.or(installed);
        let variables = variables.map_or(&[][..], |definition| &definition.variables);
        let opened = self.open_variables(flow, variables).await;
        // Teardown is never refused.
        let teardown = hook.task == "onDisable";
        let (variables, mut known) = match opened {
            Err(_) if teardown => (variables.to_vec(), Known::default()),
            opened => opened.map_err(|error| config(error.to_string()))?,
        };
        known.join(&hook.known);
        if let Some(secret) = &secret {
            known.join(secret.known());
        }
        let services = Services {
            known: known.clone(),
            answer: Default::default(),
            secret: secret.as_ref(),
            engine: self,
            flow,
            sandbox,
            step: None,
            // A poll only moves its cursor together with the items it found.
            pending: (hook.task == "run").then(Default::default),
            access: None,
            connection: t.reactor_connection_id.as_deref(),
            person: hook.person.cloned(),
            handed: Default::default(),
        };
        let variables: Value = variables.into_iter().map(|v| (v.key, v.value)).collect();
        let mut props = crate::resolve(
            &json!({"variables":variables}),
            &t.config,
            self.limits.resolved(),
        )
        .map_err(|e| config(e.to_string()))?;
        if let Some(map) = props.as_object_mut() {
            map.remove("pollEverySeconds");
        }
        let settings = t.property_settings.as_deref();
        if !teardown {
            crate::dynamic::check(&props, settings)?;
        }
        let context = json!({"workflowId":flow,"runId":hook.run,"stepPath":t.id,"propsValue":props,
            "schemas":crate::dynamic::schemas(settings),
            "credential":secret.as_ref().map(|secret| block.reads(secret)),"payload":hook.payload,
            "webhookUrl":hook.token.and_then(|token|self.hook_url(token)),"isRepublish":hook.republish,
            "publicUrl":self.public_url,"maxFileBytes":self.limits.file_bytes});
        let reply = block
            .invoke(
                hook.task,
                context,
                None,
                Some(&services),
                Some(self.limits.step_timeout),
                None,
            )
            .await;
        if let Some(documents) = hook.documents {
            let handed = services.handed.lock();
            documents.extend(handed.unwrap_or_else(|e| e.into_inner()).iter().cloned());
        }
        match reply {
            Ok(reply) => {
                let values = services
                    .pending
                    .map(|p| p.into_inner().unwrap_or_else(|e| e.into_inner()))
                    .unwrap_or_default();
                Ok((reply, values, known))
            }
            Err(failure) => Err(known.failure(failure)),
        }
    }
    /// Give the trigger its chance to prepare a run, before the first step.
    pub(crate) async fn start_trigger(
        &self,
        job: &Job,
        flow: &Workflow,
        lease: &mut Lease,
    ) -> Result<std::result::Result<(), Failure>> {
        let run = &job.entry.run;
        let Some((t, block)) = self
            .piece_trigger_of(&flow.definition)
            .filter(|_| run.test_step.is_none())
        else {
            return Ok(Ok(()));
        };
        if !block.hook("onStart") {
            return Ok(Ok(()));
        }
        if let Some(gone) = missing(&run.trigger, None) {
            return Ok(Err(gone));
        }
        let hook = Hook {
            payload: run.trigger.clone(),
            run: Some(&run.id),
            definition: Some(&flow.definition),
            known: job.known.clone(),
            ..Hook::new("onStart")
        };
        let work = self.call_hook(&run.workflow_id, t, hook, None);
        let timeout = self.limits.step_timeout + Duration::from_secs(5);
        Ok(match self.holding(lease, timeout, work).await? {
            Some(result) => result.map(|_| ()),
            None => Err(Failure::new("TimeoutError", "onStart took too long")),
        })
    }

    /// One pass over every source that has something to do.
    pub(crate) async fn sources(&self) -> Result<()> {
        let mut serving = self.serving().await?;
        let budget = Budget::unlimited();
        while !serving.flows.is_empty() {
            self.serve_some(&mut serving, &budget).await?;
        }
        Ok(())
    }
    /// Which triggers of pieces have something to do now, and when the next one
    /// has. The number of reads does not grow with each trigger.
    pub(crate) async fn serving(&self) -> Result<Serving> {
        // Before the rows are read: a source without a workflow is released.
        self.follow().await?;
        let flows = self.flows().into_iter();
        let flows = flows.filter(|flow| self.piece_trigger_of(&flow.definition).is_some());
        let mut rows: BTreeMap<_, _> = flows.map(|flow| (flow.id.clone(), None)).collect();
        let mut after = None;
        loop {
            let page = self.store.scan(SOURCES, "", after.as_deref(), 256).await?;
            let done = page.len() < 256;
            for row in page {
                after = Some(row.key.clone());
                // Its own turn tells what is wrong with one that cannot be read.
                rows.insert(row.key, serde_json::from_value::<Source>(row.value).ok());
            }
            if done {
                break;
            }
        }
        let former = self.called_before().await?;
        let mut calls = self.called().await?;
        calls.extend(former.iter().cloned());
        for flow in calls.iter().filter(|flow| !rows.contains_key(*flow)) {
            // The server ended between the release of the trigger and this.
            self.clear_calls(flow).await?;
        }
        let pool = self.pool().await?.1;
        let now = self.store.now_ms().await?;
        let mut serving = Serving::default();
        for (flow, row) in rows {
            let mut times = self.times(&flow, row.as_ref(), pool.parked.contains(&flow))?;
            if self.holds_polls(&pool, &flow) {
                // It cannot take another run, so this look writes nothing.
                serving.due = times.poll.take().into_iter().chain(serving.due).min();
            }
            if times.takes_calls && calls.contains(&flow) {
                if self.is_full(&pool, &flow) {
                    serving.due = Some(0);
                } else {
                    let first = self.first_call(&flow).await?;
                    let old = former.contains(&flow);
                    // What cannot be read stays, and is told only once.
                    let at_once = match row.is_some_and(|row| row.error.is_some()) {
                        true => old && self.adoptable(&flow).await?,
                        false => first.unreadable || old,
                    };
                    let due = first.call.map(|call| call.due);
                    let due = due.into_iter().chain(at_once.then_some(0));
                    times.other = due.chain(times.other).min();
                }
            }
            match times.first() {
                Some(due) if due <= now => serving.flows.push_back(flow),
                due => serving.due = due.into_iter().chain(serving.due).min(),
            }
        }
        Ok(serving)
    }
    /// Serve the next workflows, some of them at the same time. After a stop,
    /// this ends soon, also in a hook.
    pub(crate) async fn serve_some(&self, serving: &mut Serving, budget: &Budget) -> Result<()> {
        use futures::{StreamExt, stream};
        let parked = self.parked().await?;
        let count = budget.batch(serving.flows.len());
        let flows: Vec<_> = serving.flows.drain(..count).collect();
        let dues = stream::iter(flows)
            .map(|flow| {
                let parked = parked.contains(&flow);
                async move {
                    if budget.stop().is_cancelled() {
                        return (None, false);
                    }
                    let served = self.serve(&flow).await;
                    budget.item();
                    let next = async || {
                        let more = served?;
                        Ok((self.source_next(&flow, parked).await?, more))
                    };
                    next().await.unwrap_or_else(|error: anyhow::Error| {
                        if !budget.stop().is_cancelled() {
                            tracing::warn!(workflow = flow, %error, "workflow trigger failed");
                        }
                        // Soon.
                        (Some(0), false)
                    })
                }
            })
            .buffer_unordered(PARALLEL)
            .collect::<Vec<_>>()
            .await;
        budget.rows(count);
        for (due, more) in dues {
            serving.due = due.into_iter().chain(serving.due).min();
            serving.more |= more;
        }
        Ok(())
    }
    /// When a source has something to do again.
    async fn source_next(&self, flow: &str, parked: bool) -> Result<Option<u64>> {
        let row = self.source(flow).await?;
        let times = self.times(flow, row.as_ref(), parked)?;
        let call = match times.takes_calls {
            true => self.first_call(flow).await?.call.map(|call| call.due),
            false => None,
        };
        Ok(call.into_iter().chain(times.first()).min())
    }
    fn times(&self, flow: &str, row: Option<&Source>, parked: bool) -> Result<Times> {
        let at_once = |due: bool| Times {
            other: due.then_some(0),
            ..Default::default()
        };
        if self.is_suspended(flow, row) {
            // Who brings the piece also wakes the triggers.
            return Ok(at_once(false));
        }
        let Some((t, block)) = self.piece_trigger(flow) else {
            // Who releases the workflow also wakes the triggers.
            let known = self.flow(flow).is_some();
            let waits = |row: &Source| parked && known && row.batch.is_some();
            return Ok(at_once(row.is_some_and(|row| !waits(row))));
        };
        let version = self.source_version(flow, &t, &block)?;
        let runs = self.runs(&t);
        let Some(row) = row.filter(|row| row.is_from(&version, runs.as_deref())) else {
            return Ok(at_once(true));
        };
        let mut times = Times {
            other: row.renew_at,
            ..Default::default()
        };
        let enabled = row.status == SourceStatus::Enabled;
        if !enabled {
            times.other = row.next.into_iter().chain(times.other).min();
        }
        if parked {
            return Ok(times);
        }
        match &row.batch {
            Some(batch) if row.polled(batch) => times.poll = Some(0),
            Some(_) => times.other = Some(0),
            None if enabled => {
                times.poll = row.next;
                times.takes_calls = true;
            }
            None => {}
        }
        Ok(times)
    }
    async fn source_lease(&self, flow: &str) -> Result<Option<Lease>> {
        let name = format!("workflow/source/{flow}");
        match self
            .store
            .acquire_lease(&name, &Uuid::new_v4().to_string(), self.limits.lease_ms)
            .await
        {
            Ok(lease) => Ok(Some(lease)),
            Err(e) if e.is_conflict() => Ok(None),
            Err(e) => Err(e.into()),
        }
    }
    /// For a command. The scheduler looks at the triggers after it, however it
    /// ends.
    async fn own_source(&self, flow: &str) -> Result<(Lease, impl Drop + use<>)> {
        struct Wake(std::sync::Arc<tokio::sync::Notify>);
        impl Drop for Wake {
            fn drop(&mut self) {
                self.0.notify_one();
            }
        }

        let deadline = ph_rt::time::Instant::now() + self.limits.step_timeout;
        loop {
            if let Some(lease) = self.source_lease(flow).await? {
                return Ok((lease, Wake(self.sources_wake.clone())));
            }
            ensure!(
                ph_rt::time::Instant::now() < deadline,
                "the trigger of this workflow is busy"
            );
            ph_rt::time::sleep(Duration::from_millis(20)).await;
        }
    }
    /// Whether a workflow can be called. A trigger that is not on yet, because
    /// the workflow is new or the server just started, is enabled right away.
    pub(crate) async fn enabled(&self, flow: &str) -> Result<bool> {
        let on = async || -> Result<bool> {
            let source = self.source(flow).await?;
            Ok(source.is_some_and(|s| s.status == SourceStatus::Enabled))
        };
        if on().await? {
            return Ok(true);
        }
        let (mut lease, _wake) = self.own_source(flow).await?;
        let result = Box::pin(self.advance(flow, &mut lease)).await;
        self.store.release_lease(&lease).await?;
        result?;
        on().await
    }
    async fn serve(&self, flow: &str) -> Result<bool> {
        let Some(mut lease) = self.source_lease(flow).await? else {
            return Ok(false);
        };
        let result = self.advance(flow, &mut lease).await;
        self.store.release_lease(&lease).await?;
        result
    }
    /// Whether a poll has to wait, as in TypeScript: the workflow cannot take
    /// another run, and the position of the trigger moves with the poll.
    fn holds_polls(&self, pool: &Pool, flow: &str) -> bool {
        let places = self.flow(flow).map_or(1, |flow| flow.policy.places());
        let queued = pool.queued(flow);
        pool.busy(flow).saturating_add(queued) >= places
            || self.is_full(pool, flow)
            || pool.pending.len() >= self.limits.max_queued
    }
    /// Whether the line of a workflow has no place.
    fn is_full(&self, pool: &Pool, flow: &str) -> bool {
        pool.queued(flow) >= self.limits.max_queued_per_workflow
    }
    async fn poll_held(&self, flow: &str) -> Result<bool> {
        Ok(self.holds_polls(&self.whole_pool().await?.1, flow))
    }
    /// Whether a source still has to start runs for this batch.
    pub(crate) async fn owes(&self, prefix: &str) -> Result<bool> {
        let mut after = None;
        loop {
            let rows = self.store.scan(SOURCES, "", after.as_deref(), 256).await?;
            let last = rows.len() < 256;
            for row in rows {
                let source: Source = serde_json::from_value(row.value)?;
                if source.batch.is_some_and(|batch| batch.prefix() == prefix) {
                    return Ok(true);
                }
                after = Some(row.key);
            }
            if last {
                return Ok(false);
            }
        }
    }
    async fn put_source(&self, flow: &str, source: &Source, lease: &Lease) -> Result<()> {
        let mut batch = Commit::default();
        batch.fence(lease).put(SOURCES, flow, json!(source));
        self.store.commit(batch).await?;
        Ok(())
    }
    /// True if it left calls that are due.
    ///
    /// Its parts are in boxes, because a step that calls another workflow gets
    /// here when it is already deep in the stack.
    async fn advance(&self, flow: &str, lease: &mut Lease) -> Result<bool> {
        let mut row = self.source(flow).await?;
        if self.is_suspended(flow, row.as_ref()) {
            return Ok(false);
        }
        let parked = self.parked().await?.contains(flow);
        // Items a former configuration found are still owed their runs.
        if let Some(source) = &mut row
            && source.batch.is_some()
            && self.flow(flow).is_some()
        {
            if !parked {
                self.fire_batch(flow, source, lease).await?;
            }
            // They wait in this row, so it stays.
            if source.batch.is_some() && self.piece_trigger(flow).is_none() {
                return Ok(false);
            }
        }
        let Some((t, block)) = self.piece_trigger(flow) else {
            if let Some(source) = row {
                self.release(flow, &source, lease).await?;
                self.clear_values(flow, None).await?;
                let mut batch = Commit::default();
                batch.fence(lease).delete(SOURCES, flow);
                if let Some(token) = source.token {
                    batch.delete(TOKENS, digest(&token)?);
                }
                self.store.commit(batch).await?;
                self.clear_calls(flow).await?;
            }
            return Ok(false);
        };
        let (t, block) = (&t, block.as_ref());
        let version = self.source_version(flow, t, block)?;
        let now = self.store.now_ms().await?;
        let piece_version = self.runs(t);
        let current = row.filter(|row| {
            row.is_from(&version, piece_version.as_deref())
                && (row.status == SourceStatus::Enabled || row.next.is_none_or(|at| at > now))
        });
        let mut source = match current {
            Some(source) => source,
            None => Box::pin(self.enable(flow, t, block, version, lease)).await?,
        };
        if source.status != SourceStatus::Enabled {
            return Ok(false);
        }
        if source.renew_at.is_some_and(|at| at <= now) {
            Box::pin(self.renew_source(flow, t, block, &mut source, lease)).await?;
        }
        if parked || source.batch.is_some() {
            return Ok(false);
        }
        let more = Box::pin(self.deliver_calls(flow, t, &mut source, lease)).await?;
        if source.next.is_some_and(|at| at <= now)
            && source.batch.is_none()
            && !self.poll_held(flow).await?
            && !self.parked().await?.contains(flow)
        {
            Box::pin(self.poll(flow, t, &mut source, lease)).await?;
        }
        Ok(more)
    }
    /// Tell a trigger to let go of what it registered. A provider that can't
    /// be reached must not keep a workflow from changing.
    async fn release(&self, flow: &str, source: &Source, lease: &mut Lease) -> Result<()> {
        if source.status != SourceStatus::Enabled && !source.release {
            return Ok(());
        }
        let known = self.trigger_block(&source.trigger);
        if !known.is_some_and(|block| block.hook("onDisable")) {
            return Ok(());
        }
        let hook = Hook {
            token: source.token.as_deref(),
            ..Hook::new("onDisable")
        };
        let work = self.call_hook(flow, &source.trigger, hook, None);
        let result = self
            .holding(
                lease,
                self.limits.step_timeout + Duration::from_secs(5),
                work,
            )
            .await?;
        if let Some(Err(error)) = result {
            tracing::warn!(workflow = flow, %error, "a former trigger could not be released");
        }
        Ok(())
    }
    async fn enable(
        &self,
        flow: &str,
        t: &Trigger,
        block: &Block,
        version: String,
        lease: &mut Lease,
    ) -> Result<Source> {
        let previous = self.source(flow).await?;
        let failures = previous
            .as_ref()
            .filter(|p| p.version == version)
            .map_or(0, |p| p.failures);
        // The same trigger, maybe with another version of its piece. It keeps
        // its cursor and its registration, and the piece brings them up to date.
        let republish = match &previous {
            Some(p) if p.status == SourceStatus::Enabled => {
                p.version == version || self.keeps_position(flow, p, t, block)?
            }
            _ => false,
        };
        if !republish {
            if let Some(previous) = &previous {
                self.release(flow, previous, lease).await?;
            }
            // A new configuration never inherits another one's cursor.
            self.clear_values(flow, None).await?;
        }
        let webhook = block.webhook() && !callable(t);
        let now = self.store.now_ms().await?;
        // The address survives an edit, so a provider that only knows the URL
        // keeps working.
        let before = previous.as_ref().filter(|_| republish).map(|p| p.created);
        // Items that wait for a parked workflow are still owed their runs.
        let (known, batch) = previous.map_or((None, None), |p| (p.token, p.batch));
        let token = match (webhook, known) {
            (false, _) => None,
            (true, Some(token)) => Some(token),
            // Also while the document was disabled.
            (true, None) if self.entry(flow).is_some() => Some(self.address(flow).await?),
            (true, None) => Some(random_token()),
        };
        let mut source = Source {
            version,
            piece_version: self.runs(t),
            trigger: t.clone(),
            status: SourceStatus::Error,
            webhook,
            interval: interval(poll_every(t).unwrap_or(self.poll_interval())),
            next: None,
            last: None,
            error: None,
            failures,
            token,
            created: before.unwrap_or(now),
            renew_at: None,
            renew_error: None,
            renew_failures: 0,
            batch,
            release: true,
        };
        let result = if let Some(reason) = block.unsupported() {
            source.release = false;
            Err(Failure::new("UnsupportedPieceFeatureError", reason))
        } else if webhook && self.public_url.is_none() {
            source.release = false;
            Err(config("Webhook triggers need the server's public URL"))
        } else {
            // Durable first: a provider may call back while it is registered.
            source.next = Some(now);
            let mut batch = Commit::default();
            batch.fence(lease).put(SOURCES, flow, json!(source));
            if let Some(token) = &source.token {
                batch.put(TOKENS, digest(token)?, json!(flow));
            }
            // Until the piece answers, the old registration counts.
            if !republish {
                self.store.commit(batch).await?;
            }
            source.next = None;
            let hook = Hook {
                token: source.token.as_deref(),
                republish,
                ..Hook::new("onEnable")
            };
            let work = self.call_hook(flow, t, hook, None);
            self.holding(
                lease,
                self.limits.step_timeout + Duration::from_secs(5),
                work,
            )
            .await?
            .unwrap_or_else(|| Err(Failure::new("TimeoutError", "onEnable took too long")))
        };
        let now = self.store.now_ms().await?;
        match result {
            Ok((reply, ..)) => {
                source.status = SourceStatus::Enabled;
                source.failures = 0;
                if webhook {
                    source.interval = interval(self.limits.webhook_reconcile.as_millis() as u64);
                    if let Some(expression) = block.renewal() {
                        source.renew_at = Some(cron(expression, "UTC")?.next(now)?);
                    }
                } else if poll_every(t).is_none()
                    && let Some(asked) = reply.schedules.last()
                {
                    source.interval = self.asked_interval(asked, now);
                }
                source.next = (!callable(t)).then(|| now + source.interval);
                tracing::info!(workflow = flow, "workflow trigger enabled");
            }
            Err(failure) => {
                source.failures += 1;
                source.next =
                    (!permanent(&failure)).then(|| now + backoff(source.interval, source.failures));
                if failure.name == "ConnectionUnavailable" {
                    // Nothing was registered with it.
                    source.release = false;
                }
                tracing::warn!(workflow = flow, error = %failure, "workflow trigger could not be enabled");
                source.error = Some(failure.message);
            }
        }
        self.put_source(flow, &source, lease).await?;
        Ok(source)
    }
    /// Whether an edit left a polling trigger the same. A webhook trigger has
    /// no position to keep, and its provider has to hear of the change.
    fn keeps_position(&self, flow: &str, p: &Source, t: &Trigger, block: &Block) -> Result<bool> {
        Ok(!p.webhook
            && !block.webhook()
            && same_trigger(&p.trigger, t)
            // Nobody disabled the workflow since then.
            && p.version == self.source_version(flow, &p.trigger, block)?)
    }
    fn asked_interval(&self, asked: &Value, now: u64) -> u64 {
        if let Some(ms) = asked["intervalMs"].as_u64() {
            return interval(ms);
        }
        let gap = || -> Result<u64> {
            let text = |name: &str| asked[name].as_str().context("incomplete schedule");
            let cron = cron(text("cronExpression")?, text("timezone")?)?;
            let first = cron.next(now)?;
            Ok(cron.next(first)?.saturating_sub(first))
        };
        interval(gap().unwrap_or(self.poll_interval()))
    }
    fn poll_interval(&self) -> u64 {
        self.limits.poll_interval.as_millis() as u64
    }
    async fn renew_source(
        &self,
        flow: &str,
        t: &Trigger,
        block: &Block,
        source: &mut Source,
        lease: &mut Lease,
    ) -> Result<()> {
        let hook = Hook {
            token: source.token.as_deref(),
            ..Hook::new("onRenew")
        };
        let work = self.call_hook(flow, t, hook, None);
        let limit = self.limits.step_timeout + Duration::from_secs(5);
        let result = self
            .holding(lease, limit, work)
            .await?
            .unwrap_or_else(|| Err(Failure::new("TimeoutError", "onRenew took too long")));
        let now = self.store.now_ms().await?;
        let slot = block
            .renewal()
            .map(|expression| cron(expression, "UTC")?.next(now))
            .transpose()?;
        match result {
            Ok(_) => {
                source.renew_at = slot;
                source.renew_error = None;
                source.renew_failures = 0;
            }
            // The registration may still be live, so the trigger stays on.
            Err(failure) => {
                source.renew_failures += 1;
                let retry = now + backoff(60_000, source.renew_failures);
                source.renew_at = slot.map(|at| at.min(retry));
                source.renew_error = Some(failure.message);
            }
        }
        self.put_source(flow, source, lease).await
    }
    async fn saturated(&self, flow: &str) -> Result<bool> {
        Ok(self.is_full(&self.whole_pool().await?.1, flow))
    }
    async fn poll(
        &self,
        flow: &str,
        t: &Trigger,
        source: &mut Source,
        lease: &mut Lease,
    ) -> Result<()> {
        if let Some(position) = self.stored_value(flow, POSITION).await?
            && is_lost(&position, self.store.now_ms().await?)
            && let Some(block) = self.trigger_block(t)
        {
            // An earlier version stored it. The piece starts again from now, as
            // in TypeScript after a restart.
            tracing::warn!(workflow = flow, %position, "a trigger lost its position");
            let mut batch = Commit::default();
            // No version of the piece. If this server stops before the piece
            // has a new position, the next one enables the trigger again.
            source.piece_version = Some(String::new());
            batch
                .fence(lease)
                .delete(VALUES, self.value_key(flow, POSITION)?)
                .put(SOURCES, flow, json!(source));
            self.store.commit(batch).await?;
            let version = source.version.clone();
            *source = Box::pin(self.enable(flow, t, &block, version, lease)).await?;
            if source.status != SourceStatus::Enabled {
                return Ok(());
            }
        }
        let result = self
            .run_hook(flow, t, source, Value::Null, None, lease)
            .await?;
        let now = self.store.now_ms().await?;
        source.last = Some(now);
        match result {
            Ok((mut batch, values)) => {
                batch.polled = Some(true);
                source.failures = 0;
                source.error = None;
                source.next = Some(now + interval(source.interval));
                source.batch = Some(batch);
                self.commit_batch(flow, source, values, None, lease).await?;
                self.fire_batch(flow, source, lease).await?;
            }
            Err(failure) => {
                source.failures += 1;
                source.next = Some(now + backoff(source.interval, source.failures));
                tracing::warn!(workflow = flow, error = %failure, "a workflow poll failed");
                source.error = Some(failure.message);
                self.put_source(flow, source, lease).await?;
            }
        }
        Ok(())
    }
    async fn run_hook(
        &self,
        flow: &str,
        t: &Trigger,
        source: &Source,
        payload: Value,
        parent: Option<Parent>,
        lease: &mut Lease,
    ) -> Result<std::result::Result<(Batch, Values), Failure>> {
        let hook = Hook {
            payload,
            token: source.token.as_deref(),
            ..Hook::new("run")
        };
        let work = self.call_hook(flow, t, hook, None);
        // The piece has its own limit, and can wait for a place before that.
        let limit = self.limits.step_timeout + Duration::from_secs(35);
        let done = self.holding(lease, limit, work).await?;
        Ok(match done {
            None => Err(Failure::new("TimeoutError", "the trigger took too long")),
            Some(Err(failure)) => Err(failure),
            Some(Ok((reply, values, known))) => match reply.value {
                Value::Array(items) => {
                    let batch = Batch {
                        id: Uuid::now_v7().to_string(),
                        items,
                        parent,
                        polled: Some(false),
                        fired: 0,
                        sealed: false,
                        known,
                    };
                    Ok((batch, values))
                }
                _ => Err(Failure::new(
                    "InvalidTriggerResult",
                    "the trigger returned something other than a list",
                )),
            },
        })
    }
    async fn commit_batch(
        &self,
        flow: &str,
        source: &Source,
        values: Values,
        call: Option<&Waiting>,
        lease: &Lease,
    ) -> Result<()> {
        let mut commit = Commit::default();
        let mut stored = source.clone();
        if let Some(batch) = &mut stored.batch {
            let items = json!(batch.items);
            let copy = batch.known.value(&items);
            let known: Vec<_> = batch.known.values().collect();
            if is_marked(&copy) || !known.is_empty() {
                let key = format!("{}items", batch.prefix());
                let real = json!({"items":items,"known":known});
                self.keeper().put(&mut commit, key, &real)?;
                batch.items = serde_json::from_value(copy)?;
                batch.sealed = true;
            }
        }
        commit.fence(lease).put(SOURCES, flow, json!(stored));
        for (key, value) in values {
            match value {
                Some(value) => commit.put(VALUES, key, value),
                None => commit.delete(VALUES, key),
            };
        }
        match call {
            Some(call) => self.end_call(call, commit).await,
            None => {
                self.store.commit(commit).await?;
                Ok(())
            }
        }
    }
    /// Start a run for each item. While the workflow is parked, the batch stays
    /// in `source`, and the next pass goes on with it. Only a call from another
    /// workflow gets its refusal at once, because somebody waits for it. The
    /// items of a poll also stay while a SINGLETON workflow is busy.
    async fn fire_batch(
        &self,
        flow: &str,
        source: &mut Source,
        lease: &mut Lease,
    ) -> Result<Vec<String>> {
        let Some(mut batch) = source.batch.clone() else {
            return Ok(vec![]);
        };
        let polled = source.polled(&batch);
        let prefix = batch.prefix();
        if let Some(parent) = &batch.parent
            && !self.contains_run(&parent.run_id).await?
        {
            // Nobody waits for these runs, and their documents are unknown.
            source.batch = None;
            self.put_source(flow, source, lease).await?;
            self.forget_values(&prefix).await?;
            return Ok(vec![]);
        }
        let mut partial = false;
        if batch.sealed {
            // From before a restart.
            match self.kept(&prefix).await?.remove("items") {
                Some(mut real) => {
                    batch.items = serde_json::from_value(real["items"].take())?;
                    batch.known = Known::of(texts(&real["known"]));
                }
                None => partial = true,
            }
        }
        let called = self.piece_trigger(flow).is_some_and(|(t, _)| callable(&t));
        let mut runs = vec![];
        for (index, mut item) in batch.items.into_iter().enumerate().skip(batch.fired) {
            self.renew(lease).await?;
            if !called && self.parked().await?.contains(flow) {
                return Ok(runs);
            }
            let now = self.store.now_ms().await?;
            if let Some(key) = item
                .as_object_mut()
                .and_then(|item| item.remove("_dedupe_key"))
                .filter(|key| !partial || !is_marked(key))
                .and_then(|key| key.as_str().map(str::to_owned))
            {
                let key = format!("{}/{}", digest(&flow)?, digest(&key)?);
                let last = self.store.get(SEEN, &key).await?.value;
                let mark = format!("{}/{index}", batch.id);
                if last.is_some_and(|last| {
                    last["until"].as_u64().is_some_and(|until| until > now)
                        && last["item"] != mark.as_str()
                }) {
                    continue;
                }
                let mut commit = Commit::default();
                commit.put(SEEN, &key, json!({"until":now+DEDUPE_MS,"item":mark}));
                self.store.commit(commit).await?;
            }
            let id = format!("piece/{}/{index}", batch.id);
            let given = Given {
                partial: partial && is_marked(&item),
                ..Given::new(item, batch.known.clone())
            };
            let given = self.item(flow, given)?;
            let fits = given.too_large.is_none();
            let copy = fits.then(|| batch.known.value(&given.payload));
            let run = if polled {
                let Some(run) = self.fire_item(flow, &id, given).await? else {
                    self.note_fired(flow, index, lease).await?;
                    return Ok(runs);
                };
                run
            } else {
                self.admit(flow, &id, given, None, None, batch.parent.clone())
                    .await?
            };
            if let Some(copy) = copy {
                self.previews.deliver(flow, copy);
            }
            runs.push(run.id);
        }
        source.batch = None;
        self.put_source(flow, source, lease).await?;
        self.forget_values(&prefix).await?;
        self.forget_seen(flow).await?;
        Ok(runs)
    }
    /// What nobody can send again with another size. If it is too large for a
    /// run, the history shows the loss, and the trigger goes on.
    pub(crate) fn item(&self, flow: &str, given: Given) -> Result<Given> {
        let size = serde_json::to_vec(&given.payload)?.len();
        if size <= self.limits.input_bytes {
            return Ok(given);
        }
        tracing::warn!(workflow = flow, size, "a trigger item is too large");
        Ok(Given::too_large(size))
    }
    /// Why an item of this size starts no run.
    pub(crate) fn loss(&self, size: usize) -> String {
        format!(
            "The trigger gave an item of {size} bytes. A run can have {} (inputBytes), so this item is lost",
            self.limits.input_bytes
        )
    }
    /// The next pass goes on with this item. `source` can have the secrets of
    /// the items, so this changes only the row in the store.
    async fn note_fired(&self, flow: &str, index: usize, lease: &Lease) -> Result<()> {
        if let Some(mut source) = self.source(flow).await?
            && let Some(batch) = source.batch.as_mut().filter(|batch| batch.fired < index)
        {
            batch.fired = index;
            self.put_source(flow, &source, lease).await?;
        }
        Ok(())
    }
    async fn forget_seen(&self, flow: &str) -> Result<()> {
        let now = self.store.now_ms().await?;
        let mut commit = Commit::default();
        let prefix = format!("{}/", digest(&flow)?);
        for row in self.store.scan(SEEN, &prefix, None, 512).await? {
            if row.value["until"].as_u64().is_none_or(|until| until <= now) {
                commit
                    .guard(SEEN, &row.key, row.revision)
                    .delete(SEEN, &row.key);
            }
        }
        if !commit.changes.is_empty()
            && let Err(e) = self.store.commit(commit).await
            && !e.is_conflict()
        {
            return Err(e.into());
        }
        Ok(())
    }

    /// Whose webhook address this is.
    pub(crate) async fn hook_owner(&self, token: &str) -> Result<Option<(String, Source)>> {
        let Some(flow) = self.store.get(TOKENS, &digest(&token)?).await?.value else {
            return Ok(None);
        };
        let flow = flow.as_str().context("invalid webhook record")?.to_owned();
        let source = self.source(&flow).await?;
        Ok(source
            .filter(|s| s.token.as_deref() == Some(token) && s.webhook)
            .map(|source| (flow, source)))
    }
    /// Answer a sender's probe with what the piece says. None: not a probe.
    pub(crate) async fn handshake(&self, flow: &str, request: &Value) -> Result<Option<Value>> {
        let Some((t, block)) = self.piece_trigger(flow) else {
            return Ok(None);
        };
        let rule = &block.descriptor["handshake"];
        let name = rule["paramName"].as_str().filter(|name| !name.is_empty());
        let probe = match (rule["strategy"].as_str(), name) {
            (Some("HEAD_REQUEST"), _) => request["method"] == "HEAD",
            (Some("HEADER_PRESENT"), Some(name)) => {
                request["headers"].get(name.to_ascii_lowercase()).is_some()
            }
            (Some("QUERY_PRESENT"), Some(name)) => request["queryParams"].get(name).is_some(),
            (Some("BODY_PARAM_PRESENT"), Some(name)) => {
                request["body"].is_object() && request["body"].get(name).is_some()
            }
            _ => false,
        };
        if !probe {
            return Ok(None);
        }
        let hook = Hook {
            payload: request.clone(),
            ..Hook::new("onHandshake")
        };
        match self.call_hook(flow, &t, hook, None).await {
            Ok((reply, ..)) => Ok(Some(reply.value)),
            Err(failure) => bail!("the trigger could not answer a probe: {failure}"),
        }
    }
    /// Keep a delivery. Its sender is answered before any piece code runs, so
    /// a slow piece can't make the sender try again.
    pub(crate) async fn receive_hook(&self, flow: &str, payload: Value) -> Result<()> {
        self.add_call(flow, payload).await?;
        self.sources_wake.notify_one();
        Ok(())
    }
    /// True if it took as many as it may in one look.
    async fn deliver_calls(
        &self,
        flow: &str,
        t: &Trigger,
        source: &mut Source,
        lease: &mut Lease,
    ) -> Result<bool> {
        let mut unreadable = self.adopt_calls(flow, lease).await?;
        for _ in 0..DELIVERIES {
            // A run of an earlier delivery can have parked the workflow.
            if source.batch.is_some()
                || self.saturated(flow).await?
                || self.parked().await?.contains(flow)
            {
                return Ok(false);
            }
            let first = self.first_call(flow).await?;
            unreadable |= first.unreadable;
            if unreadable && source.error.is_none() {
                tracing::warn!(workflow = flow, "{UNREADABLE}");
                source.error = Some(UNREADABLE.into());
                self.put_source(flow, source, lease).await?;
            }
            let Some(call) = first.call else {
                return Ok(false);
            };
            let now = self.store.now_ms().await?;
            if call.due > now || self.ending.is_cancelled() {
                return Ok(false);
            }
            let ran = match self.payload_of(&call).await? {
                Ok(payload) => {
                    let secrets: Vec<_> = caller_secrets(&payload["headers"]).collect();
                    let ran = self.run_hook(flow, t, source, payload, None, lease).await?;
                    ran.map(|(mut batch, values)| {
                        batch.known.extend(secrets);
                        (batch, values)
                    })
                }
                Err(failure) => Err(failure),
            };
            match ran {
                Ok((batch, values)) => {
                    source.last = Some(now);
                    source.error = unreadable.then(|| UNREADABLE.into());
                    source.batch = Some(batch);
                    self.commit_batch(flow, source, values, Some(&call), lease)
                        .await?;
                    self.fire_batch(flow, source, lease).await?;
                }
                Err(failure) => {
                    let counts = failure.name != crate::pieces::CROWDED;
                    let attempts = call.attempts() + u32::from(counts);
                    let give_up = attempts >= DELIVERY_ATTEMPTS || permanent(&failure);
                    tracing::warn!(workflow = flow, error = %failure, give_up, "a webhook delivery failed");
                    source.error = Some(failure.message);
                    let mut commit = Commit::default();
                    commit.fence(lease).put(SOURCES, flow, json!(source));
                    if give_up {
                        self.end_call(&call, commit).await?;
                    } else {
                        call.again(attempts, now + backoff(1_000, attempts), &mut commit);
                        self.store.commit(commit).await?;
                    }
                }
            }
        }
        Ok(true)
    }
    /// Run the trigger for a call from another workflow and return its runs.
    pub(crate) async fn deliver_now(
        &self,
        flow: &str,
        given: Given,
        parent: Option<Parent>,
    ) -> Result<Vec<String>> {
        let (mut lease, _wake) = self.own_source(flow).await?;
        let result = async {
            let (t, _) = self
                .piece_trigger(flow)
                .context("the workflow has no callable trigger")?;
            let mut source = self
                .source(flow)
                .await?
                .filter(|s| s.status == SourceStatus::Enabled)
                .context("the called workflow is not enabled")?;
            self.fire_batch(flow, &mut source, &mut lease).await?;
            // Items of a former trigger that still wait for this workflow.
            ensure!(source.batch.is_none(), "the called workflow is busy");
            let (mut batch, values) = self
                .run_hook(flow, &t, &source, given.payload, parent, &mut lease)
                .await?
                .map_err(|failure| anyhow::anyhow!("{failure}"))?;
            batch.known.join(&given.known);
            source.batch = Some(batch);
            self.commit_batch(flow, &source, values, None, &lease)
                .await?;
            self.fire_batch(flow, &mut source, &mut lease).await
        }
        .await;
        self.store.release_lease(&lease).await?;
        result
    }
    /// Poll without waiting for the next slot, and report what went wrong.
    pub async fn poll_now(&self, flow: &str) -> Result<()> {
        let (t, _) = self
            .piece_trigger(flow)
            .filter(|(t, _)| !callable(t))
            .context("trigger cannot be polled")?;
        let (mut lease, _wake) = self.own_source(flow).await?;
        let result = async {
            self.advance(flow, &mut lease).await?;
            let mut source = self.source(flow).await?.context("trigger not enabled")?;
            if source.status == SourceStatus::Enabled {
                ensure!(!self.parked().await?.contains(flow), "workflow parked");
                if source.batch.is_some() || self.poll_held(flow).await? {
                    // As in TypeScript, it polls as soon as it can.
                    source.next = Some(self.store.now_ms().await?);
                    self.put_source(flow, &source, &lease).await?;
                } else {
                    self.poll(flow, &t, &mut source, &mut lease).await?;
                }
            }
            match source.error {
                Some(error) => bail!("{error}"),
                None => Ok(()),
            }
        }
        .await;
        self.store.release_lease(&lease).await?;
        result
    }
    /// A sample from the piece itself, without touching the live cursor.
    pub(crate) async fn test_hook(&self, flow: &str) -> Result<Value> {
        let (t, _) = self.piece_trigger(flow).context("no piece trigger")?;
        match self.sample_of(flow, &t, Hook::new("test")).await? {
            Ok(sample) => Ok(sample),
            Err(failure) => bail!("{failure}"),
        }
    }
    /// The same for the trigger of a draft, with the access of this person.
    pub(crate) async fn test_draft_hook(
        &self,
        draft: &Workflow,
        t: &Trigger,
        person: &Subject,
        documents: &mut BTreeSet<String>,
    ) -> Result<std::result::Result<Value, Failure>> {
        let hook = Hook {
            definition: Some(&draft.definition),
            person: Some(person),
            documents: Some(documents),
            ..Hook::new("test")
        };
        self.sample_of(&draft.id, t, hook).await
    }
    async fn sample_of(
        &self,
        flow: &str,
        t: &Trigger,
        hook: Hook<'_>,
    ) -> Result<std::result::Result<Value, Failure>> {
        let sandbox = Uuid::new_v4().to_string();
        let result = Box::pin(self.call_hook(flow, t, hook, Some(&sandbox))).await;
        self.clear_values(flow, Some(&sandbox)).await?;
        Ok(result.map(|(reply, _, known)| known.value(&reply.value)))
    }
}
