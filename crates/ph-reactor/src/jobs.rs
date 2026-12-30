use crate::attached::Waiting;
use crate::execution::{Head, Made};
use crate::{
    Action, BATCH, Boxed, ConsistencyToken, Document, DocumentKey, Event, HEAD, INPUT, JOB,
    MAX_TRIES, Operation, PROJECT, QUEUE, Reactor, State, Subject,
    admission::Input,
    conflict,
    damage::parse,
    executors::{Caller, Executor},
    is_outage,
    links::{Arrival, Published},
    news::Told,
    over_limit,
    readonly::is_unavailable,
    receipts::Logged,
    refusal,
    scheduler::{Direct, Unsure},
    states::Kept,
    wait,
};
use anyhow::{Context, Result, bail, ensure};
use ph_model::ModelError;
use ph_rt::{duty::Holder, time::Instant};
use ph_signing::SignatureError;
use ph_store::{Commit, StoreError};
use ph_wire::Fault;
use ph_wire::{parse_millis, timestamp};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet, VecDeque, btree_map::Entry};
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use uuid::Uuid;

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum JobStatus {
    #[default]
    Pending,
    Running,
    WriteReady,
    ReadReady,
    Failed,
}
impl JobStatus {
    pub fn written(self) -> bool {
        matches!(self, Self::WriteReady | Self::ReadReady)
    }
    pub fn finished(self) -> bool {
        self.written() || self == Self::Failed
    }
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub enum Outcome {
    Applied,
    Denied {
        reason: String,
    },
    ReducerError {
        message: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        code: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        name: Option<String>,
    },
}
impl From<&Operation> for Outcome {
    fn from(op: &Operation) -> Self {
        if let Some(reason) = &op.denied_reason {
            Self::Denied {
                reason: reason.clone(),
            }
        } else if let Some(message) = &op.error {
            Self::ReducerError {
                message: message.clone(),
                code: op.error_code.clone(),
                name: op.error_name.clone(),
            }
        } else {
            Self::Applied
        }
    }
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResultSet {
    pub operations: Vec<Operation>,
    pub outcomes: BTreeMap<String, Outcome>,
    pub appended: usize,
    pub duplicates: usize,
    /// Where the log has the operations that a stored receipt leaves out.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) logged: Vec<Logged>,
    /// The document is read only, so these are its stored rows. Nothing was
    /// computed again.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub read_only: bool,
}
impl ResultSet {
    /// Add what became of an action. An import can have very many, and its
    /// caller only asks for the refused ones.
    pub(crate) fn add(&mut self, id: String, op: &Operation, import: bool) {
        let outcome = Outcome::from(op);
        if import && matches!(outcome, Outcome::Applied) {
            return;
        }
        self.outcomes.insert(id, outcome);
        if !import {
            self.operations.push(op.clone());
        }
    }
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BatchMeta {
    pub batch_id: String,
    pub batch_job_ids: Arc<[String]>,
}
impl BatchMeta {
    pub(crate) fn of(ids: Vec<String>) -> Self {
        Self {
            batch_id: Uuid::now_v7().to_string(),
            batch_job_ids: ids.into(),
        }
    }
}
// Every receipt exposes the original batch in admission order. Store its
// immutable list once, in the same transaction as the jobs, and release it
// when the last receipt is purged. Single jobs and old stores stay inline.
#[derive(Serialize, Deserialize)]
pub(crate) struct BatchIndex {
    pub ids: Arc<[String]>,
    pub remaining: usize,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Job {
    pub id: String,
    pub document_id: String,
    pub branch: String,
    pub status: JobStatus,
    pub created_at: String,
    pub completed_at: Option<String>,
    pub result: Option<ResultSet>,
    pub error: Option<String>,
    pub error_name: Option<String>,
    pub consistency_token: ConsistencyToken,
    pub meta: BatchMeta,
    /// Why earlier attempts failed. Each one was followed by a retry.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub failed_attempts: Vec<String>,
    /// The next attempt starts at this time, in milliseconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) retry_at: Option<i64>,
    /// What to tell the followers in every process of the store.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) told: Vec<Told>,
    /// The account that asked for this. It is in no answer to anybody else.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) submitter: Option<String>,
    /// When the change arrived, if it came together with others.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) arrived: Option<Arrival>,
}
impl Job {
    pub fn key(&self) -> DocumentKey {
        DocumentKey::new(&self.document_id, &self.branch)
    }
    /// Whether this account asked for the job. It can read the status, also when
    /// the job took away its right to read the document.
    pub fn is_submitted_by(&self, subject: &Subject) -> bool {
        let accounts = self.submitter.as_ref().zip(subject.address.as_ref());
        accounts.is_some_and(|(own, other)| own.eq_ignore_ascii_case(other))
    }
    /// Whether this document is as the job left it. A scope that the job did
    /// not change is still as in the read view then.
    pub(crate) fn left(&self, document: &Document, view: Option<&Published>) -> bool {
        let key = document.key();
        let own = self.consistency_token.coordinates.iter();
        let own = own.filter(|at| at.document_id == key.document_id && at.branch == key.branch);
        let mut revisions = view.map_or_else(BTreeMap::new, |view| view.document.revisions.clone());
        for at in own {
            let next = at.operation_index + 1;
            let revision = revisions.entry(at.scope.clone()).or_default();
            *revision = next.max(*revision);
        }
        revisions == document.revisions
    }
    /// The new job number `n` of a batch.
    pub(crate) fn of(input: &Input, meta: &BatchMeta, n: usize) -> Self {
        let id = meta.batch_job_ids[n].clone();
        let mut job = Self::pending(id, &input.key, meta.clone());
        if meta.batch_job_ids.len() > 1 {
            job.meta.batch_job_ids = Arc::default();
        }
        job.submitter = input.submitter.clone();
        job.arrived = input.arrived;
        job
    }
    fn pending(id: String, key: &DocumentKey, meta: BatchMeta) -> Self {
        Self {
            id,
            document_id: key.document_id.clone(),
            branch: key.branch.clone(),
            status: JobStatus::Pending,
            created_at: timestamp(),
            completed_at: None,
            result: None,
            error: None,
            error_name: None,
            consistency_token: ConsistencyToken::default(),
            meta,
            failed_attempts: vec![],
            retry_at: None,
            told: vec![],
            submitter: None,
            arrived: None,
        }
    }
    pub fn missing(id: &str) -> Self {
        let mut job = Self::pending(
            id.into(),
            &DocumentKey::main(""),
            BatchMeta {
                batch_id: id.to_owned(),
                batch_job_ids: Arc::from([id.to_owned()]),
            },
        );
        job.fail(&anyhow::anyhow!("Job not found"));
        job.error_name = Some("JobNotFoundError".into());
        job
    }
    fn fail(&mut self, error: &anyhow::Error) {
        self.status = JobStatus::Failed;
        let message = format!("{error:#}");
        // A text that only starts with the name of a fault is not one.
        let first = message.split([':', ' ']).next();
        let other = first.filter(|s| s.ends_with("Error") && Fault::named(s).is_none());
        let class = Fault::of(error).map(Fault::name).or(other);
        self.error_name = Some(class.unwrap_or("JobExecutionError").into());
        self.error = Some(self.history(message));
        self.completed_at = Some(timestamp());
        self.result = None;
        self.consistency_token = ConsistencyToken::default();
    }
    /// The last error, after those of the earlier attempts, as in TypeScript.
    fn history(&self, last: String) -> String {
        if self.failed_attempts.is_empty() {
            return last;
        }
        let attempts = self.failed_attempts.iter().chain([&last]);
        let lines: Vec<_> = attempts
            .enumerate()
            .map(|(n, error)| format!("[Attempt {}] {error}", n + 1))
            .collect();
        format!(
            "Job failed after {} attempts:\n{}",
            lines.len(),
            lines.join("\n")
        )
    }
    /// How long the next attempt still has to wait. A longer time than any
    /// pause comes from a clock that was changed, and does not count.
    fn pause(&self) -> Option<Duration> {
        let left = self.retry_at?.saturating_sub(now_ms());
        let left = Duration::from_millis(u64::try_from(left).ok()?);
        (!left.is_zero() && left <= MAX_RETRY_DELAY).then_some(left)
    }
    /// Keep the failure and put the job back, if another attempt can succeed.
    fn retry(&mut self, error: &anyhow::Error, config: &crate::Config) -> bool {
        let failed = self.failed_attempts.len();
        let most = error
            .downcast_ref::<ModelError>()
            .map_or(0, |error| error.retries(config.max_retries));
        if failed >= most {
            return false;
        }
        let delay = config
            .retry_delay
            .saturating_mul(4u32.saturating_pow(failed as u32))
            .min(MAX_RETRY_DELAY);
        self.failed_attempts.push(format!("{error:#}"));
        self.retry_at = Some(now_ms().saturating_add(delay.as_millis() as i64));
        self.status = JobStatus::Pending;
        true
    }
    pub(crate) fn notify(&self, reactor: &Reactor) {
        reactor.emit(Event::Job {
            id: self.id.clone(),
            key: self.key(),
            status: self.status,
        })
    }
    pub fn ensure_success(&self) -> Result<()> {
        if let Some(reason) = &self.error {
            let name = self.error_name.as_deref();
            let Some(fault) = name.and_then(Fault::named) else {
                bail!("{reason}")
            };
            let detail = reason
                .strip_prefix(fault.name())
                .and_then(|text| text.strip_prefix(": "));
            return Err(match detail {
                Some(detail) => fault.because(detail).into(),
                None if reason == fault.name() => fault.into(),
                None => anyhow::Error::new(fault).context(reason.clone()),
            });
        }
        ensure!(self.status.written(), "job not written");
        Ok(())
    }
    pub fn ensure_applied(&self) -> Result<()> {
        self.ensure_success()?;
        for outcome in self.result.iter().flat_map(|r| r.outcomes.values()) {
            match outcome {
                Outcome::Denied { reason } => bail!(Fault::ACTION_DENIED.because(reason)),
                Outcome::ReducerError { message, .. } => bail!(Fault::REDUCER.because(message)),
                _ => (),
            }
        }
        Ok(())
    }
    pub fn actions(&self) -> impl Iterator<Item = &Action> {
        self.result
            .iter()
            .flat_map(|r| r.operations.iter())
            .map(|op| &op.action)
    }
}

pub(crate) const MAX_RETRY_DELAY: Duration = Duration::from_secs(5);

pub(crate) fn now_ms() -> i64 {
    ph_rt::time::SystemTime::now()
        .duration_since(ph_rt::time::UNIX_EPOCH)
        .map_or(0, |time| time.as_millis() as i64)
}

/// What one turn of a queue did.
pub(crate) enum Turn {
    /// No job of this queue can run now.
    Idle,
    /// The first job ended.
    Done,
    /// The first job failed and runs again after this time.
    Later(Duration),
    /// The first job needs answers of its model before it can go on.
    Asks,
    /// The engine of the first job's model has no place for it now.
    Crowded,
    /// Somebody runs this job now, and the first job has to wait for its end.
    Held(String),
    /// The first job is large, and has to wait for one of the places for such
    /// jobs.
    Large,
}

/// A job that nothing holds up any more.
pub(crate) struct Begun<'a> {
    pub job: Job,
    /// The stored job. Zero for a job that is in no queue, see `at_once`.
    pub revision: u64,
    pub input: &'a Input,
    pub queues: BTreeMap<String, DocumentKey>,
    /// What gave a job without a queue its place. See [`Followed`].
    pub seen: Vec<Guard>,
    /// Where a job without a queue leaves its end, if readers can see it.
    pub ended: Option<&'a OnceLock<Job>>,
}

/// A job that ended and is still the first of its queues.
pub(crate) struct Finished<'a> {
    pub id: &'a str,
    /// The stored job that this result replaces. Zero for a job that is in no
    /// queue.
    pub revision: u64,
    /// The queue of the worker.
    pub key: &'a DocumentKey,
    pub queues: &'a BTreeMap<String, DocumentKey>,
    pub seen: &'a [Guard],
    /// See [`Made::quiet`].
    pub quiet: &'a [String],
}
/// The namespace and the key of a record, and its revision.
type Guard = (String, String, u64);
/// The place of new actions behind everything that is stored or waits.
pub(crate) struct Followed {
    /// The latest time for each queue.
    pub newest: BTreeMap<String, i64>,
    /// The heads that gave these times. The commit has to guard them if somebody
    /// can change them meanwhile: another process, or another job.
    pub heads: Vec<Guard>,
}
/// The revision of each head and the times that it tells.
type Stored = BTreeMap<String, (u64, [Option<i64>; 2])>;
/// A head can have a whole document, so a large batch reads them in parts.
const HEADS_AT_ONCE: usize = 64;

fn raced(id: &str) -> StoreError {
    StoreError::Conflict(format!("job {id} completed concurrently"))
}

/// A transportable job id can be reattached on a later process. The caller
/// chooses whether to wait for database commit or for the readable snapshot.
#[derive(Clone)]
pub struct WriteHandle {
    pub(crate) reactor: Reactor,
    pub id: String,
    pub key: DocumentKey,
    pub(crate) batch: BatchMeta,
    /// The end of a job that ran here before its caller had this handle. Only
    /// the creation of a document uses it.
    pub(crate) ended: Arc<OnceLock<Job>>,
    pub(crate) attached: Option<Arc<Waiting>>,
}
impl WriteHandle {
    pub(crate) fn new(reactor: Reactor, id: String, key: DocumentKey, batch: BatchMeta) -> Self {
        Self {
            reactor,
            id,
            key,
            batch,
            ended: Arc::default(),
            attached: None,
        }
    }
    /// Read the result from the store when somebody asks for it. The handle can
    /// have all operations of a new document, and the caller can have many.
    pub fn forget_result(&mut self) {
        self.ended = Arc::default();
    }
    pub async fn info(&self) -> Result<Job> {
        self.reactor
            .receipt(&self.id, Some(&self.batch))
            .await?
            .with_context(|| unknown(&self.id))
    }
    pub async fn written(&self) -> Result<Job> {
        self.wait(false).await
    }
    pub async fn readable(&self) -> Result<Job> {
        self.wait(true).await
    }
    pub async fn document(&self) -> Result<Document> {
        self.document_for(self.reactor.subject()).await
    }
    pub async fn document_for(&self, subject: Subject) -> Result<Document> {
        let job = self.readable().await?;
        job.ensure_applied()?;
        self.reactor.view(subject).require(&self.key).await
    }
    /// The answer to the client if the store moved after it took this job. The
    /// archive of the move has the job, so nobody may send it again.
    pub fn moved(&self) -> Option<anyhow::Error> {
        let to = self.reactor.store().moved_to()?;
        let reason = format!(
            "job {} is not finished. The store of this server moved to {to}, and the server there finishes it",
            self.id
        );
        Some(Fault::JOB_TIMEOUT.because(reason).into())
    }
    /// Why the job does not end soon, if the disk of the store is full.
    fn no_room(&self) -> Option<StoreError> {
        let outage = self.reactor.store().outage().filter(StoreError::is_full);
        outage.or_else(|| self.reactor.0.scheduler.is_full())
    }
    pub async fn wait_status(&self, readable: bool) -> Result<Job> {
        if let Some(job) = self.ended.get() {
            return Ok(job.clone());
        }
        let start = Instant::now();
        let mut events = self.reactor.0.events.subscribe();
        let mut patience = crate::Patience::default();
        loop {
            let info = self.info().await?;
            if info.status == JobStatus::Failed
                || info.status == JobStatus::ReadReady
                || (!readable && info.status.written())
            {
                return Ok(info);
            }
            if let Some(moved) = self.moved() {
                return Err(moved);
            }
            // The store has the job, and does it when it has room again.
            if start.elapsed() >= ROOM
                && let Some(error) = self.no_room()
            {
                return Err(Unanswered::of(error.into(), Some(&self.id)));
            }
            ensure!(
                start.elapsed() < self.reactor.config().read_timeout,
                Fault::JOB_TIMEOUT.because(
                    self.reactor
                        .late(format!("job {} is not finished", self.id))
                )
            );
            let here = self.reactor.0.scheduler.follows(&self.key);
            crate::wake_on(&mut events, &mut patience, here, |event| {
                matches!(event, Event::Job { id, status, .. }
                    if id == self.id
                        && (matches!(status, JobStatus::Failed | JobStatus::ReadReady)
                            || (!readable && status.written())))
            })
            .await;
        }
    }
    async fn wait(&self, readable: bool) -> Result<Job> {
        let info = self.wait_status(readable).await?;
        info.ensure_success()?;
        Ok(info)
    }
}

pub(crate) fn unknown(id: &str) -> String {
    format!("JobNotFoundError: job {id} is unknown, or its receipt expired")
}

#[derive(Default, Serialize, Deserialize)]
pub(crate) struct Queue {
    pub jobs: VecDeque<String>,
    /// The latest time of an action in these jobs or before them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub newest: Option<i64>,
}
/// How far a new action of this process follows an operation from the future.
/// An edit by somebody with the right time must not sort before what its author
/// saw, so a clock that is further ahead gets no company.
const FOLLOW_MS: i64 = 5_000;

/// Whether a server gave the action this time when it signed it. The store does
/// not keep that. The time can be up to [`FOLLOW_MS`] ahead, and the signature
/// has whole seconds.
pub(crate) fn is_own_time(signed: i64, time: i64) -> bool {
    (signed - FOLLOW_MS..=signed + FOLLOW_MS + 1_000).contains(&time)
}

/// The times that new actions for one document have to follow.
struct Before<'a> {
    /// Of the newest operation.
    stored: Option<i64>,
    /// Of the last change of rights.
    rights: Option<i64>,
    /// Of the newest job that waits or runs.
    waiting: Option<i64>,
    /// Of other actions in the same commit.
    given: &'a [i64],
}

/// Move the times of new actions for one document behind those of others. The
/// result says whether anything changed.
fn follow(actions: &mut [&mut Action], before: Before<'_>, now: i64) -> Result<bool> {
    let times: Option<Vec<_>> = actions.iter().map(|action| action.own_time()).collect();
    // Somebody chose at least one of the times, and their order counts.
    let Some(first) = times.iter().flatten().min().copied() else {
        return Ok(false);
    };
    let is_far = |time: i64| time >= now.saturating_add(FOLLOW_MS);
    let rights = actions.iter().all(|action| action.scope == ph_wire::AUTH);
    // The document has an even later change of rights, and the admission gave
    // these a time behind it. They must also come behind those that wait. But an
    // edit that is far ahead must not delay them.
    let ahead = rights && first > now;
    let (mut newest, mut hidden) = (None, false);
    let mut see = |time: Option<i64>, always: bool| match time {
        Some(time) if is_far(time) && !always => hidden = true,
        time => newest = newest.max(time),
    };
    see(before.stored, false);
    see(before.rights, rights);
    see(before.waiting, ahead);
    for time in before.given {
        see(Some(*time), ahead);
    }
    let begin = match newest {
        Some(newest) if first <= newest => now.max(newest + 1),
        // One from the future hides the times of the others. Those that are
        // stored came before now, and maybe after the first look at the clock.
        _ if hidden && first < now => now,
        _ => return Ok(false),
    };
    let later = begin - first;
    for (action, time) in actions.iter_mut().zip(times.into_iter().flatten()) {
        action.set_own_time(time + later)?;
    }
    Ok(true)
}

/// How long the caller of a job waits for room on the disk of the store.
const ROOM: Duration = Duration::from_millis(500);
/// The pauses in milliseconds before a commit without an answer is sent again.
const LOST_ANSWER: [u32; 5] = [50, 100, 200, 400, 800];
/// The longest time for all of that. Each look can wait for a connection, and
/// nobody else can use the queues meanwhile.
const LOST_ANSWER_LIMIT: Duration = Duration::from_secs(10);

/// The IDs of new jobs that somebody chose before.
pub(crate) struct Known<'a> {
    pub batch: BatchMeta,
    /// The store did not answer to a commit with these jobs.
    pub lost: Option<anyhow::Error>,
    /// The attempt to run the only job without a queue.
    pub direct: Option<&'a Direct>,
    /// The caller can go away. From the first commit on, the rest of the work
    /// goes on without it.
    pub begun: Option<ph_rt::Begun>,
}
impl Known<'_> {
    pub fn new(batch: BatchMeta) -> Self {
        Self {
            batch,
            lost: None,
            direct: None,
            begun: None,
        }
    }
}

/// What a run of a queue waits for. The other documents of a recovery wait
/// meanwhile, so it leaves such a job to a worker of its own.
#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Waits {
    Nothing,
    /// The other jobs of this process, which all end. Another computer can stay
    /// away.
    Jobs,
    All,
}
/// New jobs for one commit.
struct Offer<'a> {
    jobs: &'a [Job],
    /// Only for several jobs, with the ID of their batch.
    index: Option<(&'a String, &'a BatchIndex)>,
    /// The IDs of the jobs for each queue.
    grouped: &'a BTreeMap<String, Vec<String>>,
    affected: &'a BTreeSet<String>,
    direct: Option<&'a Direct>,
    begun: Option<&'a ph_rt::Begun>,
}
/// What the store said to new jobs. With an error in its place, it certainly
/// does not have them.
enum Offered {
    Accepted,
    /// Another commit was faster.
    Raced,
    /// It did not answer, so it can have them.
    Lost(anyhow::Error),
}

/// The store did not answer the commit of a job, or has no room for its result.
/// It can have the job, so a caller that writes again can write twice.
#[derive(Debug)]
pub struct Unanswered {
    /// The first job of the commit.
    pub job: String,
}
impl Unanswered {
    fn of(error: anyhow::Error, job: Option<&String>) -> anyhow::Error {
        match job {
            Some(job) => error.context(Self { job: job.clone() }),
            None => error,
        }
    }
}
impl std::fmt::Display for Unanswered {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "the store can have the job {}, and nobody knows its end",
            self.job
        )
    }
}
impl std::error::Error for Unanswered {}

/// Wait before one more try if other servers were faster several times. The
/// time is random, so that two of them do not meet again.
pub(crate) async fn give_way(refused: usize) {
    if refused >= 3 {
        let (_, random) = Uuid::now_v7().as_u64_pair();
        wait(1 + (random % 20) as u32).await;
    }
}

async fn pause(time: Duration) {
    wait(u32::try_from(time.as_millis()).unwrap_or(u32::MAX).max(1)).await;
}

impl Reactor {
    /// The store does not say that a job runs. With grouped writes it does, and
    /// nothing is reported before its write.
    pub(crate) fn note_running(&self, job: &mut Job) {
        let hidden = self.0.ahead.is_none() && job.status == JobStatus::Pending;
        if hidden && self.0.scheduler.runs(&job.id) {
            job.status = JobStatus::Running;
        }
    }
    pub async fn job(&self, id: &str) -> Result<Option<Job>> {
        self.receipt(id, None).await
    }
    /// The receipt with the operations of the job. None if it does not exist.
    pub(crate) async fn receipt(&self, id: &str, known: Option<&BatchMeta>) -> Result<Option<Job>> {
        let Some(mut job) = self.record::<Job>(JOB, id).await?.1 else {
            return Ok(None);
        };
        if !self.complete(&mut job).await? {
            return Ok(None);
        }
        job.told.clear();
        self.note_running(&mut job);
        if job.meta.batch_job_ids.is_empty() {
            if let Some(meta) = known.filter(|m| m.batch_id == job.meta.batch_id) {
                job.meta.batch_job_ids = meta.batch_job_ids.clone();
            } else {
                let Some(index) = self
                    .record::<BatchIndex>(BATCH, &job.meta.batch_id)
                    .await?
                    .1
                else {
                    // A purge can remove the job and the final reference
                    // between these two reads. Any other absence is damage.
                    ensure!(
                        self.store().get(JOB, id).await?.value.is_none(),
                        "missing batch index"
                    );
                    return Ok(None);
                };
                ensure!(
                    index.ids.iter().any(|item| item == id),
                    "invalid batch index"
                );
                job.meta.batch_job_ids = index.ids;
            }
        }
        Ok(Some(job))
    }
    pub async fn handle(&self, id: &str) -> Result<WriteHandle> {
        let job = self.job(id).await?.with_context(|| unknown(id))?;
        let key = job.key();
        Ok(WriteHandle::new(self.clone(), id.to_owned(), key, job.meta))
    }
    /// The job of an [`Unanswered`] commit. The store can have it or not.
    pub fn unanswered(&self, key: &DocumentKey, error: &anyhow::Error) -> Option<WriteHandle> {
        let id = error.downcast_ref::<Unanswered>()?.job.clone();
        let batch = BatchMeta::of(vec![id.clone()]);
        Some(WriteHandle::new(self.durable(), id, key.clone(), batch))
    }
    pub(crate) fn enqueue<'a>(
        &'a self,
        inputs: Vec<Input>,
        known: Option<Known<'a>>,
    ) -> Boxed<'a, Vec<WriteHandle>> {
        Box::pin(self.add_jobs(inputs, known))
    }
    async fn add_jobs(
        &self,
        inputs: Vec<Input>,
        known: Option<Known<'_>>,
    ) -> Result<Vec<WriteHandle>> {
        self.settle_held().await?;
        let _admission = self.0.model_gate.read().await;
        let keys = inputs.iter().flat_map(Input::queues);
        let _entering = self.enter(keys.map(|key| key.document_id))?;
        let ahead = self.ahead();
        let handles = ahead.reserve(inputs, known).await?;
        // The queue is free again. Later jobs can be in the same write.
        match ahead.settle().await {
            Err(error) if refusal::is_unknown(&error) => {
                Err(Unanswered::of(error, handles.first().map(|job| &job.id)))
            }
            settled => settled.map(|()| handles),
        }
    }
    /// Give the actions that this process just made a place behind everything
    /// that is stored or waits, so that they only append. The caller holds the
    /// queues.
    pub(crate) async fn follow_queues(
        &self,
        inputs: &mut [Input],
        queues: &BTreeMap<String, (u64, Queue)>,
    ) -> Result<Followed> {
        let mut own = BTreeMap::new();
        for input in inputs.iter() {
            let mut keys = BTreeMap::new();
            for action in &input.actions {
                let key = action.write_key(&input.key);
                *keys.entry(key).or_insert(true) &= action.own_time().is_some();
            }
            let keys = keys.into_iter().filter(|(_, own)| *own);
            own.extend(keys.map(|(key, _)| (key.storage_key(), key)));
        }
        // Read last and together. A write of another server to one of them
        // between here and the commit refuses the commit.
        let stored = self.newest_stored(own).await?;
        let mut newest = BTreeMap::new();
        let mut given = BTreeMap::<String, Vec<i64>>::new();
        for input in inputs {
            let mut targets = BTreeMap::<_, Vec<&mut Action>>::new();
            for action in &mut input.actions {
                let key = action.write_key(&input.key);
                targets.entry(key).or_default().push(action);
            }
            for (key, mut actions) in targets {
                let slot = key.storage_key();
                let known = newest.get(&slot).copied();
                let known = known.or_else(|| queues.get(&slot)?.1.newest);
                let known = known.max(self.0.scheduler.newest(&slot));
                let [last, rights] = stored.get(&slot).map_or([None; 2], |(_, times)| *times);
                let given = given.entry(slot.clone()).or_default();
                let before = Before {
                    stored: last,
                    rights,
                    waiting: known,
                    given,
                };
                if follow(&mut actions, before, now_ms())? {
                    for action in &mut actions {
                        self.identity()
                            .sign_again(&key.document_id, &key.branch, action)?;
                    }
                }
                let own = actions.iter().filter_map(|action| action.own_time());
                given.extend(own.max());
                for action in actions {
                    let time = parse_millis(&action.timestamp_utc_ms)?;
                    let last = newest.entry(slot.clone()).or_insert(time);
                    *last = time.max(*last).max(known.unwrap_or(time));
                }
            }
        }
        let heads = stored.into_iter();
        let heads = heads.map(|(slot, (revision, _))| (HEAD.into(), slot, revision));
        let heads = heads.collect();
        Ok(Followed { newest, heads })
    }
    /// The revisions of these heads and what they tell about the newest times.
    async fn newest_stored(&self, keys: BTreeMap<String, DocumentKey>) -> Result<Stored> {
        let mut stored = Stored::new();
        if keys.len() > 1 {
            let slots: Vec<_> = keys.keys().map(String::as_str).collect();
            for slots in slots.chunks(HEADS_AT_ONCE) {
                for row in self.store().lookup(HEAD, slots).await? {
                    let head: Head = parse(HEAD, &row.key, row.revision, row.value)?;
                    stored.insert(row.key, (row.revision, head.newest()));
                }
            }
        }
        for (slot, key) in keys {
            if let Entry::Vacant(missing) = stored.entry(slot) {
                let (revision, head) = self.head(&key).await?;
                let times = head.as_ref().map_or([None; 2], Head::newest);
                missing.insert((revision, times));
            }
        }
        Ok(stored)
    }
    /// After a lost answer this sends the jobs again under the same IDs. The
    /// store accepts them only once, also if the first commit arrives late.
    async fn reserve(
        &self,
        mut inputs: Vec<Input>,
        known: Option<Known<'_>>,
    ) -> Result<Vec<WriteHandle>> {
        let Known {
            batch: meta,
            mut lost,
            direct,
            begun,
        } = known.unwrap_or_else(|| {
            let ids = inputs.iter().map(|_| Uuid::now_v7().to_string());
            Known::new(BatchMeta::of(ids.collect()))
        });
        let index = (meta.batch_job_ids.len() > 1).then(|| BatchIndex {
            ids: meta.batch_job_ids.clone(),
            remaining: meta.batch_job_ids.len(),
        });
        // The jobs of a batch can run at the same time.
        if index.is_some() {
            for input in &mut inputs {
                input.arrived.get_or_insert_with(|| self.arrival());
            }
        }
        let jobs: Vec<_> = inputs
            .iter()
            .enumerate()
            .map(|(n, input)| Job::of(input, &meta, n))
            .collect();
        let mut grouped = BTreeMap::<String, Vec<String>>::new();
        let mut affected = BTreeSet::new();
        for (job, input) in jobs.iter().zip(&inputs) {
            // One position in every affected FIFO, reserved in the same
            // commit. Overlapping writers therefore agree on lock order.
            for key in input.queues() {
                grouped
                    .entry(key.storage_key())
                    .or_default()
                    .push(job.id.clone());
                affected.insert(key.document_id);
            }
        }
        let _queues = self
            .0
            .scheduler
            .queues(grouped.keys().map(String::as_str))
            .await;
        let offer = Offer {
            jobs: &jobs,
            index: index.as_ref().map(|index| (&meta.batch_id, index)),
            grouped: &grouped,
            affected: &affected,
            direct,
            begun: begun.as_ref(),
        };
        // Whoever goes on without a caller needs a place for its jobs. One that
        // still waits for it, or for the queues, ends with its caller.
        let _place = match begun {
            Some(_) => Some(self.0.scheduler.detached.place(&inputs).await?),
            None => None,
        };
        let sent = lost.is_some();
        let mut accepted = false;
        for refused in 0..MAX_TRIES {
            give_way(refused).await;
            let offered = match lost.take() {
                Some(error) => Offered::Lost(error),
                None => self.offer(&offer, &mut inputs).await?,
            };
            match offered {
                Offered::Accepted => {}
                // An attempt to run it at once stored it.
                Offered::Raced if self.has(&jobs).await? => {}
                Offered::Raced => continue,
                Offered::Lost(error) => {
                    let again =
                        self.offer_again(&offer, &mut inputs, error, sent && direct.is_some());
                    again.await?
                }
            }
            accepted = true;
            break;
        }
        if !accepted {
            return Err(over_limit());
        }
        let handles = jobs.iter().map(|j| {
            j.notify(self);
            WriteHandle::new(self.durable(), j.id.clone(), j.key(), meta.clone())
        });
        Ok(handles.collect())
    }
    /// Whether the store has these jobs. One commit has all of them.
    async fn has(&self, jobs: &[Job]) -> Result<bool> {
        let Some(first) = jobs.first() else {
            return Ok(false);
        };
        Ok(self.store().get(JOB, &first.id).await?.value.is_some())
    }
    /// Send jobs again whose commit got no answer. It succeeds when the store
    /// has them. `direct` is true if the first commit had no queue.
    async fn offer_again(
        &self,
        offer: &Offer<'_>,
        inputs: &mut [Input],
        mut lost: anyhow::Error,
        direct: bool,
    ) -> Result<()> {
        let again = async {
            for pause in LOST_ANSWER {
                wait(pause).await;
                for refused in 0..MAX_TRIES {
                    give_way(refused).await;
                    let offered = match self.has(offer.jobs).await {
                        Ok(true) => return Some(Ok(())),
                        Ok(false) => self.offer(offer, inputs).await,
                        Err(error) => Err(error),
                    };
                    let error = match offered {
                        Ok(Offered::Accepted) => return Some(Ok(())),
                        // It can be the first commit that was faster.
                        Ok(Offered::Raced) => continue,
                        Ok(Offered::Lost(error)) => error,
                        Err(error) if is_outage(&error) => error,
                        // The first commit can have arrived after the look, and
                        // its own jobs then fill the queue. If it did not, it
                        // cannot arrive any more, because the queue or the
                        // document is no longer what it expects. But a commit
                        // without a queue can.
                        Err(error) => match self.has(offer.jobs).await {
                            Ok(true) => return Some(Ok(())),
                            Ok(false) if direct => return None,
                            Ok(false) => return Some(Err(error)),
                            Err(error) => error,
                        },
                    };
                    lost = error;
                    break;
                }
            }
            None
        };
        let again = ph_rt::time::timeout(LOST_ANSWER_LIMIT, again).await;
        if let Ok(Some(ended)) = again {
            return ended;
        }
        // If the store has the jobs, they run when it is back.
        for input in inputs.iter() {
            self.durable().start(input.key.clone());
        }
        Err(Unanswered::of(lost, offer.jobs.first().map(|job| &job.id)))
    }
    /// Every new job of these documents changes their fence. It covers a pending
    /// create on a previously unseen branch. The eraser reads it before it
    /// checks the queues on all branches and looks for receipts.
    async fn stage_admission(
        &self,
        documents: &BTreeSet<String>,
        batch: &mut Commit,
    ) -> Result<()> {
        self.stage_profile(batch).await?;
        for id in documents {
            ensure!(!self.store().is_purged(id).await?, Fault::purged(id));
            batch
                .guard(crate::PURGED, id, 0)
                .put(crate::ADMISSIONS, id, json!(true));
        }
        Ok(())
    }
    /// Send new jobs to the store.
    async fn offer(&self, offer: &Offer<'_>, inputs: &mut [Input]) -> Result<Offered> {
        let &Offer {
            jobs,
            index,
            grouped,
            affected,
            direct,
            begun,
        } = offer;
        let mut batch = Commit::default();
        if let Some((id, index)) = index {
            batch.guard(BATCH, id, 0).put(BATCH, id, json!(index));
        }
        self.stage_admission(affected, &mut batch).await?;
        let mut queues = BTreeMap::new();
        for key in grouped.keys() {
            let (rev, current) = self.record::<Queue>(QUEUE, key).await?;
            queues.insert(key.clone(), (rev, current.unwrap_or_default()));
        }
        // The jobs that wait now came after the attempt to run this one, and
        // follow its time. In front of all of them, it cannot wait for a job
        // that waits for it. A job of another server does not follow its time,
        // so with several servers this one goes to the end.
        let busy = queues.values().any(|(_, queue)| !queue.jobs.is_empty());
        let first = direct.filter(|_| busy && !self.shares());
        let first = first.and_then(Direct::newest);
        let newest = match &first {
            Some(newest) => newest.clone(),
            None => {
                // Another server can store a write that is in no queue. This one
                // then gets a later time, so that it does not sort before it.
                let followed = self.follow_queues(inputs, &queues).await?;
                if self.shares() {
                    batch.guards.extend(followed.heads);
                }
                followed.newest
            }
        };
        for (key, (rev, mut queue)) in queues {
            let additions = &grouped[&key];
            let (waiting, most) = (queue.jobs.len(), self.config().queue_capacity);
            ensure!(
                waiting + additions.len() <= most,
                self.exceeded(
                    format!("QueueFullError: {waiting} jobs wait for this document"),
                    "maxQueuedJobs",
                    most
                )
            );
            match first.is_some() {
                true => additions
                    .iter()
                    .for_each(|id| queue.jobs.push_front(id.clone())),
                false => queue.jobs.extend(additions.iter().cloned()),
            }
            queue.newest = newest.get(&key).copied().max(queue.newest);
            batch.guard(QUEUE, &key, rev).put(QUEUE, &key, json!(queue));
        }
        for (job, input) in jobs.iter().zip(inputs.iter()) {
            batch
                .guard(JOB, &job.id, 0)
                .put(JOB, &job.id, json!(job))
                .put(INPUT, &job.id, json!(input));
        }
        if let Some(begun) = begun {
            begun.note();
        }
        match self.store().commit(batch).await {
            Ok(_) => Ok(Offered::Accepted),
            Err(error) if error.is_conflict() => Ok(Offered::Raced),
            Err(error) => {
                let error = anyhow::Error::from(error);
                match refusal::is_unknown(&error) {
                    true => Ok(Offered::Lost(error)),
                    false => Err(error),
                }
            }
        }
    }

    /// One FIFO per document and branch. The guarded head, queue and job
    /// transition form a single compare-and-swap across processes. A second
    /// executor can safely finish work abandoned while marked RUNNING.
    pub async fn run(&self, key: &DocumentKey) -> Result<usize> {
        let mut count = 0;
        loop {
            let (ended, later) = self.run_ready(key, Waits::All).await?;
            count += ended;
            let Some(delay) = later else {
                return Ok(count);
            };
            // Later jobs of the document wait as well, to keep their order.
            // Other documents go on, because this holds no permit.
            pause(delay).await;
        }
    }

    /// Run the queue until it is empty, blocked or waits for a retry, or for
    /// something that `waits` leaves to a later run.
    pub(crate) async fn run_ready(
        &self,
        key: &DocumentKey,
        waits: Waits,
    ) -> Result<(usize, Option<Duration>)> {
        let ahead = self.ahead();
        // The jobs of others are here too, so they do not depend on the duty of
        // this caller.
        let work = async {
            let ran = ahead.run_turns(key, waits).await;
            ahead.settle().await?;
            ran
        };
        let ran = Holder::default().hold(work).await;
        if let Err(error) = &ran {
            self.0.scheduler.note_failure(key, error);
        }
        ran
    }
    fn run_turns<'a>(
        &'a self,
        key: &'a DocumentKey,
        waits: Waits,
    ) -> Boxed<'a, (usize, Option<Duration>)> {
        Box::pin(self.take_turns(key, waits))
    }
    async fn take_turns(
        &self,
        key: &DocumentKey,
        waits: Waits,
    ) -> Result<(usize, Option<Duration>)> {
        self.verify_profile().await?;
        self.report_unsure(key).await?;
        let answers = self.3.clone().unwrap_or_default();
        let mut place = None;
        let mut count = 0;
        let mut conflicts = 0;
        loop {
            if self.queue_paused() {
                return Ok((count, None));
            }
            self.pace().await?;
            // One permit per turn so a hot document cannot indefinitely
            // delay a different branch, a dependency or a recovery pass.
            let result = {
                let first = place.is_some() || answers.has_places();
                // Another caller can have asked for a job of the document meanwhile.
                let caller = self.0.scheduler.caller(key).unwrap_or_else(Caller::now);
                let turn = self.0.scheduler.executors.turn(&caller, first).await;
                if self.queue_paused() {
                    return Ok((count, None));
                }
                let watched = std::sync::OnceLock::new();
                let again = conflicts > 0;
                let turn = self.advance(key, turn, !again, &watched);
                let turn = self.watch_job(&watched, turn).await;
                if let Some(job) = watched.into_inner() {
                    self.leave_job(job).await?;
                }
                turn
            };
            match result {
                Ok(Turn::Idle) => return Ok((count, None)),
                Ok(Turn::Asks) if waits != Waits::All => {
                    return Ok((count, Some(Duration::ZERO)));
                }
                Ok(Turn::Large | Turn::Crowded | Turn::Held(_)) if waits == Waits::Nothing => {
                    return Ok((count, Some(Duration::ZERO)));
                }
                // Other documents use the executor meanwhile.
                Ok(Turn::Large) => {
                    // A large job can wait for this place.
                    place = None;
                    answers.leave_engine();
                    answers.wait_for_large(&self.0.scheduler).await?;
                }
                Ok(Turn::Crowded) => {
                    // Jobs that have a place of the engine can wait for these.
                    place = None;
                    answers.wait_for_engine(&self.0.scheduler).await?;
                }
                // Other documents use the executor and these places meanwhile.
                Ok(Turn::Held(job)) => {
                    place = None;
                    answers.leave_all();
                    self.0.scheduler.job_ended(&job).await;
                }
                Ok(Turn::Later(delay)) => return Ok((count, Some(delay))),
                Ok(Turn::Done) => {
                    self.0.scheduler.note_end(key);
                    answers.clear();
                    answers.leave_all();
                    place = None;
                    count += 1;
                    conflicts = 0;
                }
                Ok(Turn::Asks) => {
                    answers.leave_engine();
                    if place.is_none() {
                        place = self.0.waiting.now();
                    }
                    if place.is_none() {
                        // The question has the whole state, so it does not wait
                        // here. The job asks it again.
                        answers.clear();
                        place = Some(self.0.waiting.turn().await?);
                        continue;
                    }
                    // Other documents go on meanwhile.
                    if let Some((cause, delay)) = answers.ask().await {
                        let document = &key.document_id;
                        tracing::warn!(document, "a job waits for its model: {cause}");
                        return Ok((count, Some(delay)));
                    }
                }
                Err(e) if conflict(&e) && conflicts < MAX_TRIES => {
                    self.0.scheduler.conflict();
                    conflicts += 1;
                    if conflicts % 4 == 0 {
                        wait(8).await;
                    }
                }
                Err(e) => return Err(e),
            }
        }
    }

    /// `join` is false after a conflict. The publication then gets a commit of
    /// its own, so that another change of a drive cannot refuse the write.
    async fn advance(
        &self,
        key: &DocumentKey,
        turn: Executor,
        join: bool,
        watched: &std::sync::OnceLock<crate::careful::Watched>,
    ) -> Result<Turn> {
        let slot = key.storage_key();
        let (_, queue) = self.record::<Queue>(QUEUE, &slot).await?;
        let Some(mut queue) = queue else {
            return Ok(Turn::Idle);
        };
        let Some(id) = queue.jobs.pop_front() else {
            return Ok(Turn::Idle);
        };
        let raced = || raced(&id);
        let (_, input) = self.record::<Input>(INPUT, &id).await?;
        let input = input.ok_or_else(raced)?;
        // A prerequisite wakes this job at commit and holds its own gate
        // until readers were notified. Pass that gate first, so subscribers
        // see dependent changes in order.
        for parent in &input.parents {
            if self.0.scheduler.job(parent).is_none() {
                return Ok(Turn::Held(parent.clone()));
            }
        }
        // The same job can be first on multiple queues. Recovery and
        // normal workers must avoid reducing it concurrently in one host.
        let Some(_job) = self.0.scheduler.job(&id) else {
            return Ok(Turn::Held(id));
        };
        let (revision, job) = self.record::<Job>(JOB, &id).await?;
        let job = job.ok_or_else(raced)?;
        if job.status.finished() {
            return Err(raced().into());
        }
        let queues = input
            .queues()
            .into_iter()
            .map(|target| (target.storage_key(), target))
            .collect::<BTreeMap<_, _>>();
        for (name, other) in &queues {
            if other == key {
                continue;
            }
            let (_, waiting) = self.record::<Queue>(QUEUE, name).await?;
            let waiting = waiting.ok_or_else(raced)?;
            if waiting.jobs.front() != Some(&id) {
                ensure!(waiting.jobs.contains(&id), raced());
                if let Some(first) = waiting.jobs.front() {
                    self.0.absent.follow(&id, first);
                }
                return Ok(Turn::Idle);
            }
        }
        for parent in &input.parents {
            if !self
                .record::<Job>(JOB, parent)
                .await?
                .1
                .context("unknown prerequisite")?
                .status
                .finished()
            {
                self.0.absent.follow(&id, parent);
                return Ok(Turn::Idle);
            }
        }
        if let Some(delay) = job.pause() {
            return Ok(Turn::Later(delay));
        }
        if input.is_large() && !self.enter_large() {
            return Ok(Turn::Large);
        }
        if let Some(job) = self.enter_job(&id).await? {
            let _ = watched.set(job);
        }
        let begun = Begun {
            job,
            revision,
            input: &input,
            queues,
            seen: vec![],
            ended: None,
        };
        self.carry_out(key, turn, join, begun).await
    }

    /// Run a job and store its end. A job without a queue does not end if it
    /// has to wait for something.
    pub(crate) fn carry_out<'a>(
        &'a self,
        key: &'a DocumentKey,
        turn: Executor,
        join: bool,
        begun: Begun<'a>,
    ) -> Boxed<'a, Turn> {
        Box::pin(self.run_begun(key, turn, join, begun))
    }
    async fn run_begun(
        &self,
        key: &DocumentKey,
        turn: Executor,
        join: bool,
        begun: Begun<'_>,
    ) -> Result<Turn> {
        let Begun {
            mut job,
            revision: mut job_revision,
            input,
            queues,
            seen,
            ended,
        } = begun;
        let id = job.id.clone();
        let queued = job_revision > 0;
        let running = self.0.scheduler.run(&id);
        if job.status == JobStatus::Pending {
            job.status = JobStatus::Running;
            job.retry_at = None;
            // Here every report comes from a write, and the writes are shared.
            if self.2 == State::Ahead {
                let mut begin = Commit::default();
                begin
                    .guard(JOB, &id, job_revision)
                    .put(JOB, &id, json!(job));
                job_revision = self.store().commit(begin).await?.revisions[0];
            }
            // The store has to know a job before anybody hears of it.
            if queued {
                job.notify(self);
            }
        }
        // With several processes, the topic of the permissions does this.
        let receipt = input.creation.as_ref().and_then(|c| c.receipt.as_ref());
        let created = receipt.filter(|_| !self.shares()).map(|_| &job.document_id);
        let created = created.cloned();
        if let Some(document) = &created {
            self.hide_creation(document)?;
        }
        let started = Instant::now();
        let worker = self.0.scheduler.worker();
        let mut batch = Commit::default();
        let mut made = Vec::new();
        let followed = self.0.states.followed();
        if let Some(answers) = &self.3 {
            answers.begin();
            if !queued {
                answers.is_unqueued();
            }
        }
        let decided = self.execute_input(input, &mut job, &mut batch, &mut made);
        let decided = match queued {
            true => decided.await,
            false => match ph_rt::time::timeout(self.at_once_limit(), decided).await {
                Ok(decided) => decided,
                Err(_) => return Ok(Turn::Idle),
            },
        };
        // Whatever the job did without them does not count.
        if self.3.as_ref().is_some_and(|answers| answers.asks()) {
            return Ok(Turn::Asks);
        }
        if self.3.as_ref().is_some_and(|own| own.waits_for_large()) {
            return Ok(Turn::Large);
        }
        if self.3.as_ref().is_some_and(|answers| answers.is_crowded()) {
            return Ok(Turn::Crowded);
        }
        let mut published = None;
        match decided {
            Ok(()) => {
                let began = Instant::now();
                let views = match join {
                    true => self.publication(&made, job.arrived).await,
                    false => Ok(None),
                };
                match views {
                    Ok(Some((change, views))) => {
                        batch.guards.extend(views.guards);
                        batch.changes.extend(views.changes);
                        batch.forgotten.extend(views.forgotten);
                        job.status = JobStatus::ReadReady;
                        if self.shares() {
                            job.told = change.told();
                        }
                        published = Some((change, began.elapsed()));
                    }
                    Err(err) if is_outage(&err) || conflict(&err) => return Err(err),
                    // The second commit reports what it cannot publish.
                    _ => {
                        batch.put(PROJECT, &id, json!(input.key));
                    }
                }
            }
            Err(err) if is_outage(&err) => return Err(err),
            // Another process can have the model. The write waits for it. Without
            // the model there can be another error first.
            Err(err)
                if self.shares()
                    && (is_unavailable(&err) || self.missing_for(input).await?.is_some()) =>
            {
                self.0.absent.note(&id);
                return Ok(Turn::Idle);
            }
            Err(_) if self.has_old_head(input).await? => return Ok(Turn::Idle),
            Err(err) => {
                // No partial operations, aliases or derived state survive an
                // unsuccessful decision. Only the job and FIFO move forward.
                batch = Commit::default();
                made.clear();
                let err = match err.downcast::<SignatureError>() {
                    Ok(refused) => {
                        let mut actions = input.actions.iter();
                        let peer = input.source_peer.is_some();
                        match actions.find(|action| action.id == refused.action_id) {
                            Some(action) => self.refuse_signature(key, action, peer, refused),
                            None => refused.into(),
                        }
                    }
                    Err(err) => err,
                };
                if job.retry(&err, self.config()) {
                    if !queued {
                        return Ok(Turn::Idle);
                    }
                    return self
                        .postpone(&id, job, job_revision, started, worker.0)
                        .await;
                }
                self.fail_job(&mut job, err);
            }
        }
        if let Some(answers) = &self.3 {
            answers.leave_engine();
        }
        let entered = self.add_attached(&id, key, &mut batch);
        let quiet = Made::quiet(&made);
        let finished = Finished {
            id: &id,
            revision: job_revision,
            key,
            queues: &queues,
            seen: &seen,
            quiet: &quiet,
        };
        let (mut wake, ordinals) = match self.store_finished(&finished, &job, batch).await {
            // The result does not fit in the store. The failure always does.
            Err(err) if refusal::is_refused(&err) && job.status != JobStatus::Failed => {
                if self.has_old_head(input).await? {
                    return Ok(Turn::Idle);
                }
                self.fail_job(&mut job, err);
                job.told.clear();
                made.clear();
                published = None;
                self.store_finished(&finished, &job, Commit::default())
                    .await?
            }
            Err(err) => {
                if refusal::is_down(&err) {
                    let others = queues.into_values().chain(input.successors.clone());
                    let unsure = Unsure {
                        id,
                        others: others.filter(|other| other != key).collect(),
                        created,
                    };
                    self.0.scheduler.unsure(key, unsure);
                }
                return Err(err);
            }
            Ok(stored) => stored,
        };
        drop(entered);
        if let Some(document) = &created {
            self.adopt_creation(document).await;
        }
        if let Some(generation) = followed {
            for Made { last, head, .. } in made {
                let kept = Arc::new(Kept::new(head));
                self.0.states.keep(generation, ordinals[last], &kept);
            }
        }
        wake.extend(input.successors.iter().filter(|next| *next != key).cloned());
        for target in wake {
            self.wake(target, turn.caller());
        }
        if !queued {
            for status in [JobStatus::Pending, JobStatus::Running] {
                self.emit(Event::Job {
                    id: id.clone(),
                    key: job.key(),
                    status,
                });
            }
        }
        self.observe(crate::Observation::Executed {
            id: &id,
            worker: worker.0,
            duration: started.elapsed(),
            operations: job.result.as_ref().map_or(0, |r| r.appended),
            failed: job.status == JobStatus::Failed,
        });
        drop((worker, running));
        if let Some((change, duration)) = published {
            self.emit(Event::Job {
                id: id.clone(),
                key: job.key(),
                status: JobStatus::WriteReady,
            });
            self.announce(&job, duration, vec![change]);
            if let Some(ended) = ended {
                job.told.clear();
                let _ = ended.set(job);
            }
            return Ok(Turn::Done);
        }
        job.notify(self);
        if job.status.written()
            && self.projections_enabled()
            && let Err(err) = self.publish_committed(&id, turn).await
        {
            if !queued || refusal::is_short(&err) || refusal::is_down(&err) {
                let unsure = Unsure {
                    id,
                    others: vec![],
                    created: None,
                };
                self.0.scheduler.unsure(key, unsure);
            }
            // The store has the job, so its caller must not send it again. The
            // worker of the document publishes it.
            if queued {
                return Err(err);
            }
        }
        Ok(Turn::Done)
    }

    /// Go on with the jobs of this document that are unsure. They can have left
    /// the queue already, so nobody else looks at them.
    async fn report_unsure(&self, key: &DocumentKey) -> Result<()> {
        while !self.queue_paused()
            && let Some(unsure) = self.0.scheduler.next_unsure(key)
        {
            let id = &unsure.id;
            if let Some(document) = &unsure.created
                && self.never_came(id).await?
            {
                self.adopt_creation(document).await;
            }
            let (_, job) = self.record::<Job>(JOB, id).await?;
            if let Some(job) = job.filter(|job| job.status.finished()) {
                if let Some(document) = &unsure.created {
                    self.adopt_creation(document).await;
                }
                if job.status != JobStatus::WriteReady {
                    // The commit reached the store, and nobody heard of it.
                    job.notify(self);
                    if job.status == JobStatus::ReadReady {
                        self.tell_gap(unsure.created.as_deref());
                        self.refresh_later().await;
                    }
                } else if self.projections_enabled() {
                    self.publish_unfinished(id).await?;
                }
                for other in unsure.others {
                    self.start(other);
                }
            }
            self.0.scheduler.sure(key, id);
        }
        Ok(())
    }

    /// Look what became of the job of a new document when the store answers
    /// again. Until then the document stays hidden.
    pub fn ask_later(&self, job: &WriteHandle) {
        let unsure = Unsure {
            id: job.id.clone(),
            others: vec![],
            created: Some(job.key.document_id.clone()),
        };
        self.0.scheduler.unsure(&job.key, unsure);
        self.start(job.key.clone());
    }
    /// Whether the store lacks this job. From then on its commit cannot arrive
    /// any more. Only right after the last attempt to store it.
    pub async fn never_came(&self, id: &str) -> Result<bool> {
        for _ in 0..MAX_TRIES {
            let (revision, job) = self.record::<Job>(JOB, id).await?;
            if job.is_some() {
                return Ok(false);
            }
            if revision > 0 {
                return Ok(true);
            }
            let mut batch = Commit::default();
            batch.guard(JOB, id, 0).delete(JOB, id);
            match self.store().commit(batch).await {
                Ok(_) => return Ok(true),
                Err(error) if error.is_conflict() => {}
                Err(error) => return Err(error.into()),
            }
        }
        Err(over_limit())
    }

    /// Fail a job that did not end, without running it. It is the first of its
    /// queues, because it began. The answer is whether this ended it.
    pub(crate) async fn abandon(&self, id: &str, why: Fault) -> Result<bool> {
        let (revision, job) = self.record::<Job>(JOB, id).await?;
        let (_, input) = self.record::<Input>(INPUT, id).await?;
        let (Some(mut job), Some(input)) = (job, input) else {
            return Ok(false);
        };
        if job.status.finished() {
            return Ok(false);
        }
        self.fail_job(&mut job, why.into());
        let queues = input.queues().into_iter();
        let queues = queues.map(|key| (key.storage_key(), key)).collect();
        let finished = Finished {
            id,
            revision,
            key: &job.key(),
            queues: &queues,
            seen: &[],
            quiet: &[],
        };
        self.store_finished(&finished, &job, Commit::default())
            .await?;
        job.notify(self);
        Ok(true)
    }

    /// End a job without a result. The caller drops everything else of it.
    fn fail_job(&self, job: &mut Job, error: anyhow::Error) {
        if let Some(damage) = crate::damage(&error) {
            self.leave_out(damage);
        } else if refusal::is_refused(&error) {
            tracing::error!(
                job = job.id,
                document = job.document_id,
                "the store refuses a write, so its job failed: {}",
                ph_wire::reason(&error)
            );
        }
        job.fail(&refusal::failure(error));
    }

    /// Store a job that ended, and take it out of its queues. The result has
    /// the other queues whose next job can run now, and the places of the
    /// operations in the log.
    pub(crate) async fn store_finished(
        &self,
        finished: &Finished<'_>,
        job: &Job,
        mut batch: Commit,
    ) -> Result<(BTreeSet<DocumentKey>, Vec<u64>)> {
        let Finished {
            id,
            revision,
            key,
            queues,
            seen,
            quiet,
        } = finished;
        let receipt = job.receipt(&batch)?;
        batch.guard(JOB, *id, *revision).put(JOB, *id, receipt);
        if *revision == 0 {
            let documents = queues.values().map(|key| key.document_id.clone());
            self.stage_admission(&documents.collect(), &mut batch)
                .await?;
            batch.guards.extend(seen.iter().cloned());
            let receipt = self.commit_heads_with(batch, &[], quiet).await?;
            return Ok((BTreeSet::new(), receipt.ordinals));
        }
        batch.forget(INPUT, *id);
        let raced = || raced(id);
        let mut wake = BTreeSet::new();
        // A new append during reduction changes the queue revision,
        // never the identity of its front item. Re-read that item under
        // the short queue locks, preserving every new tail. If another
        // host consumed it, the durable job and head guards still win.
        let _queues = self
            .0
            .scheduler
            .queues(queues.keys().map(String::as_str))
            .await;
        for (name, target) in *queues {
            let (revision, waiting) = self.record::<Queue>(QUEUE, name).await?;
            let mut waiting = waiting.ok_or_else(raced)?;
            ensure!(waiting.jobs.pop_front().as_deref() == Some(*id), raced());
            batch.guard(QUEUE, name, revision);
            if waiting.jobs.is_empty() {
                batch.delete(QUEUE, name);
            } else {
                batch.put(QUEUE, name, json!(waiting));
                if target != *key {
                    wake.insert(target.clone());
                }
            }
        }
        let receipt = self.commit_heads_with(batch, &[], quiet).await?;
        Ok((wake, receipt.ordinals))
    }

    /// Store the count of the attempts, so that it survives a restart. The job
    /// stays the first of its queues.
    async fn postpone(
        &self,
        id: &str,
        job: Job,
        revision: u64,
        started: Instant,
        worker: usize,
    ) -> Result<Turn> {
        let mut batch = Commit::default();
        batch.guard(JOB, id, revision).put(JOB, id, json!(job));
        self.store().commit(batch).await?;
        tracing::warn!(
            job = id,
            document = job.document_id,
            attempts = job.failed_attempts.len(),
            "a job failed and runs again: {}",
            job.failed_attempts.last().map_or("", String::as_str)
        );
        self.observe(crate::Observation::Executed {
            id,
            worker,
            duration: started.elapsed(),
            operations: 0,
            failed: true,
        });
        Ok(Turn::Later(job.pause().unwrap_or_default()))
    }
}
