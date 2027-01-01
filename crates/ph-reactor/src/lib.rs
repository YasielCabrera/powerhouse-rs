//! An embedded Reactor. All mutable authority lives in a `Store`. The
//! in-process event bus is a wake-up hint, never a durability boundary.
//!
//! Use `Reactor::submit` for application writes, `Reactor::submit_as` for a
//! previously authenticated caller, and `Reactor::ingest` for peer traffic.
//! `View` binds the read policy to a subject everywhere it is used.
mod absent;
mod admission;
mod ahead;
mod at_once;
mod attached;
pub use at_once::handed;
pub use attached::Attached;
mod careful;
pub use careful::{Crashes, Ending, Restarts, SetAside};
mod catalog;
pub use catalog::ModelUpdate;
mod batch;
mod check;
mod checked;
pub use check::{Check, Checking, Problem};
mod client;
mod compaction;
mod contents;
mod copies;
pub use compaction::{Compacting, Compaction, Pruning, Sweep};
pub use copies::{GroupHome, GroupPage, GroupPlace, group_elsewhere};
pub use maintenance::{Rebuilding, Rebuilt};
mod damage;
mod deletion;
pub use client::{
    ActionCandidate, ActionEvaluations, Evaluation, UndoRedoAvailability, WriteTargetDescription,
};
pub use deletion::{DeleteTarget, Propagation};
mod distant;
mod drives;
mod effective;
mod execution;
mod executors;
pub mod files;
mod history_import;
mod index;
pub use drives::{DrivePages, Page, Place};
pub use effective::{Effective, EffectivePage};
pub use index::Summary;
mod inspection;
mod inventory;
pub use inventory::Inventory;
mod jobs;
mod scheduler;
mod slugs;
mod states;
mod structure;
pub use scheduler::{Detached, WorkerStats};
pub use states::StateReader;
pub use structure::Looked;
pub mod keyframes;
mod links;
mod loads;
pub use links::{Arrival, Followed, LinkPosition, VERSION as RECORDS_VERSION, is_child};
mod maintenance;
mod members;
mod pages;
pub use pages::{Listed, Shown, Window};
mod changed;
pub use changed::Changed;
mod last_used;
mod moves;
pub use moves::{Entering, Part, Sent, Taken, moving};
mod news;
mod paging;
mod takeover;
pub use news::{Audience, Guardian, PARENTS, PERMISSIONS};
pub use takeover::TakeOver;
mod parents;
pub use last_used::LastUsed;
pub use parents::ParentIndex;
mod protocol;
pub use paging::{Older, OperationPage, Recent, ScopePage};
pub use protocol::{FeatureFlags, Protocol};
mod purge;
mod readonly;
mod reads;
mod receipts;
mod recovery;
mod refusal;
pub use damage::{damage, explained};
pub use readonly::{ReadOnlyCount, ReadOnlyModel};
pub use refusal::is_outage;
mod taken;
pub use taken::{NewNames, Reserve};
mod telemetry;
mod unnamed;
pub use unnamed::Unnamed;
mod upgrades;
pub use telemetry::{Failure, Observation, Observer, notify};
mod view;
pub use admission::{Admission, Answers, Questions, SignerTrust, UnknownSigner, check_signature};
use anyhow::{Result, ensure};
pub use batch::{Batch, LoadPlan, Plan};
pub use execution::{Dispatch, event_row, is_replay};
pub use history_import::ImportedHistory;
pub use inspection::{QueueEntry, QueueState, Validation, managed_only_by, permissions};
pub use jobs::{BatchMeta, Job, JobStatus, Outcome, ResultSet, Unanswered, WriteHandle};
use ph_history::SubjectBindings;
pub use ph_history::{
    Created, Creation, Document, DriveLayout, Edge, Evidence, Header, History, ModelUnavailable,
    Projection, ReplayOptions, Targets, detach_file,
};
pub use ph_model::Registry;
pub use ph_policy::Subject;
use ph_signing::Identity;
use ph_store::{Entry, StoreError};
pub use ph_store::{MemoryStore, Store};
use ph_wire::Fault;
pub use ph_wire::{Action, ConsistencyToken, DocumentKey, Operation, Row};
pub use purge::{
    Erased, Erasure, Erasures, PURGE_ACTION, PurgeCandidate, PurgeOptions, PurgeRecord,
    validate_marker,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU32, Ordering},
};
use std::time::Duration;
use tokio::sync::broadcast;
pub use view::{Filter, OperationFilter, ReplicationBasis, View, may_send, unless_closed};

const HEAD: &str = "reactor.head";
/// Verified accounts that are not in the log: from the time before it carried
/// them, and those that the host learned later.
const ACCOUNTS: &str = "reactor.accounts";
const VIEW: &str = "reactor.view";
const QUEUE: &str = "reactor.queue";
/// Accepted jobs outside every queue because their model is missing.
const HELD: &str = "reactor.held";
const JOB: &str = "reactor.job";
const BATCH: &str = "reactor.batch";
const INPUT: &str = "reactor.input";
const PROJECT: &str = "reactor.project";
/// The complete member list after each change, as an earlier version kept it.
const GROUP: &str = "reactor.group";
const REFERENCES: &str = "reactor.auth-references";
/// Groups whose documents were not checked after the last change.
const GROUP_DIRTY: &str = "reactor.group-dirty";
const SLUG: &str = "reactor.slug";
/// The marker and erasure commit together. Extension projections consume the
/// keys to remove derived data even after an offline purge.
pub const PURGED: &str = "reactor.purged";
/// Local post-commit receipts for applications creating a new document.
/// Never included in snapshots sent to peers. The consumer deletes a receipt
/// in the same transaction as the host work it records.
pub const CREATED: &str = "reactor.created";
const ADMISSIONS: &str = "reactor.admissions";
const MAX_TRIES: usize = 64;

#[derive(Debug, Clone)]
pub struct Config {
    pub replay: ReplayOptions,
    pub keyframes: keyframes::Settings,
    pub observer: Option<Arc<dyn Observer>>,
    /// The most operations that one late edit may reorder. TypeScript peers
    /// refuse more than 1,000 by default.
    pub max_rewind: usize,
    pub max_actions: usize,
    /// The actions of one job as JSON. Leave room for the envelope around the
    /// largest request body that a server accepts.
    pub max_job_bytes: usize,
    /// The files in a document file together, when it is unpacked. An import has
    /// its whole history in memory several times.
    pub max_import_bytes: usize,
    /// How large an edit can make the `global` and `local` state of a document,
    /// as the bytes of its JSON with 32 more for each value and 320 for each
    /// object. The nodes of a drive that the store has apart do not count. The
    /// state and an edit of it can have half as much again. `None` has no
    /// limit.
    pub max_state_bytes: Option<usize>,
    pub queue_capacity: usize,
    /// How often a job runs again after a failure that can go away.
    pub max_retries: usize,
    /// The pause before the first retry. Each later one is four times longer.
    pub retry_delay: Duration,
    /// How long one request asks again for the trust of its signers. For
    /// [`Reactor::ask`], how long nobody asks again about a signer. For
    /// [`Reactor::ingest`], 15 times as long about anybody.
    pub trust_retry: Duration,
    pub executors: usize,
    /// Publish committed snapshots on a separate serial work queue.
    pub projection_worker: bool,
    pub read_timeout: Duration,
    /// The most bytes of the states that wait in memory for processors. Zero
    /// keeps none, and then each operation costs a keyframe and a replay. With a
    /// store that other processes write to, see [`Reactor::keep_states`].
    pub state_cache: usize,
    pub withhold_uninitialized: bool,
    /// How many documents keep their parents and permissions in memory. The
    /// others come from the store when somebody asks for them. `None` keeps
    /// all, and so does a store that other processes write to or that takes
    /// time to answer. Both parts count each parent and each grant too.
    pub access_cache: Option<usize>,
    /// How much the documents or operations of one page can weigh, in the same
    /// unit as `max_state_bytes`, for a host with little memory. A larger page
    /// ends early and tells where the next one begins. The first item always
    /// fits. `None` has no limit.
    pub page_weight: Option<usize>,
    /// How long `prune_receipts` keeps the receipt of a finished job. `None`
    /// keeps every receipt.
    pub job_retention: Option<Duration>,
    /// Keep each message that a reducer dispatches, until the host reads it with
    /// [`Reactor::dispatches`] and confirms it. Without a reader the store grows
    /// with each message, so by default they are dropped, as in TypeScript.
    pub store_dispatches: bool,
    /// What the messages about a limit put before `limits`: the part of the
    /// settings file of this host that has them.
    pub settings: &'static str,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            replay: ReplayOptions::default(),
            keyframes: Default::default(),
            observer: None,
            max_rewind: 1000,
            max_actions: 4096,
            max_job_bytes: 64 * 1024 * 1024,
            max_import_bytes: 256 * 1024 * 1024,
            max_state_bytes: None,
            queue_capacity: 8192,
            max_retries: 3,
            retry_delay: Duration::from_millis(250),
            trust_retry: Duration::from_secs(2),
            executors: scheduler::default_limit(),
            projection_worker: false,
            read_timeout: Duration::from_secs(30),
            state_cache: if cfg!(target_arch = "wasm32") {
                8 * 1024 * 1024
            } else {
                32 * 1024 * 1024
            },
            withhold_uninitialized: false,
            access_cache: None,
            page_weight: None,
            job_retention: Some(Duration::from_secs(7 * 24 * 60 * 60)),
            store_dispatches: false,
            settings: "node.",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Change {
    Created,
    Updated,
    Deleted,
    ParentAdded,
    ParentRemoved,
    ChildAdded,
    ChildRemoved,
}
#[derive(Debug, Clone)]
pub enum Event {
    SignatureRefused {
        key: DocumentKey,
        scope: String,
        action_id: String,
        path: &'static str,
        code: &'static str,
        /// The form of the signature, as [`ph_signing::scheme`] names it.
        scheme: &'static str,
    },
    Job {
        id: String,
        key: DocumentKey,
        status: JobStatus,
    },
    Document {
        key: DocumentKey,
        change: Change,
        related: Option<String>,
    },
    Purged {
        id: String,
        document_type: String,
        /// True if a remote marker removed a still-live document. A local
        /// purge after a soft delete must not emit a second delete.
        applied_deletion: bool,
        /// Who could read it, because its permissions are gone. `None` if
        /// everybody could.
        audience: Option<Audience>,
    },
    /// Other processes changed more than this one could follow. Whoever keeps
    /// something reads it again, as after a lag of the channel.
    Missed,
}

/// The third part is the state that this handle uses. Only the executor works
/// ahead of the durable state, and no caller gets such a handle. It also has the
/// answers of distant models for its job.
#[derive(Clone)]
pub struct Reactor(
    Arc<Inner>,
    Arc<LocalAuthor>,
    State,
    Option<Arc<distant::Answers>>,
);
#[derive(Clone, Copy, PartialEq)]
enum State {
    Durable,
    Ahead,
    /// Only the conversion of an earlier store has this handle. It must not
    /// wait for itself.
    Converting,
    /// Replays with the group model of an earlier version, to explain a hash
    /// that it stored.
    EarlierGroups,
    /// Replays with the members that such a group had, to explain a decision.
    EarlierMembers,
}
struct LocalAuthor {
    identity: Identity,
    check: Option<Arc<dyn Fn() -> Result<()> + Send + Sync>>,
}
/// A reactor that this does not keep alive.
#[derive(Clone)]
pub struct WeakReactor(std::sync::Weak<Inner>, Arc<LocalAuthor>);
impl WeakReactor {
    pub fn upgrade(&self) -> Option<Reactor> {
        Some(Reactor(
            self.0.upgrade()?,
            self.1.clone(),
            State::Durable,
            None,
        ))
    }
}
impl Reactor {
    pub fn downgrade(&self) -> WeakReactor {
        WeakReactor(Arc::downgrade(&self.0), self.1.clone())
    }
}
struct Inner {
    store: Arc<dyn Store>,
    /// See `Store::ahead`. Everything about its commits waits in `unsettled`.
    ahead: Option<Arc<dyn Store>>,
    unsettled: ahead::Unsettled,
    registry: std::sync::RwLock<Arc<Registry>>,
    model_gate: tokio::sync::RwLock<()>,
    trust: Option<Arc<dyn SignerTrust>>,
    silent: admission::Silent,
    config: Config,
    /// What this process did, at once.
    events: broadcast::Sender<Event>,
    /// What every process of the store did, in the order of the log.
    followed: broadcast::Sender<Event>,
    place: tokio::sync::Mutex<news::Place>,
    growth: ph_rt::duty::Changes,
    projections: AtomicBool,
    queue_paused: AtomicBool,
    scheduler: Arc<scheduler::Scheduler>,
    clock: links::Clock,
    profile_checked: AtomicBool,
    records_checked: AtomicBool,
    upgrading: tokio::sync::Mutex<()>,
    /// One at a time decides again about the documents of changed groups.
    refreshing: tokio::sync::Mutex<()>,
    reported: Arc<damage::Reported>,
    refresh_waits: AtomicBool,
    refresh_retries: AtomicBool,
    /// How long the upgrades of this start waited for the store.
    upgrade_waits: AtomicU32,
    structure: structure::Structure,
    erasures: purge::Listed,
    reads: reads::Reads,
    /// The reads of `VIEW`. Who reads the same document at once parses it once.
    views: reads::Reads<(u64, Option<links::Published>)>,
    loads: loads::Loads,
    waiting: distant::Waiting,
    states: states::States,
    checked: checked::Checked,
    /// See [`Reactor::too_long`].
    too_long: std::sync::Mutex<std::collections::HashSet<String>>,
    parents: std::sync::OnceLock<ParentIndex>,
    recovery: tokio::sync::Mutex<recovery::Waiting>,
    guardians: std::sync::Mutex<Vec<Arc<dyn Guardian>>>,
    /// The events of new documents that wait for their owner.
    ownerless: std::sync::Mutex<news::Ownerless>,
    /// The server that has the groups, if it is not this one.
    group_home: std::sync::OnceLock<Arc<dyn GroupHome>>,
    /// The servers that have the other documents.
    reserve: std::sync::OnceLock<Arc<dyn Reserve>>,
    /// The documents that move to one of them.
    doors: Arc<moves::Doors>,
    /// One at a time applies what other processes did to the parents.
    following: tokio::sync::Mutex<()>,
    read_only: std::sync::RwLock<Vec<ReadOnlyModel>>,
    held: std::sync::RwLock<readonly::Held>,
    /// Whether the start left the search for writes without a model.
    unheld: tokio::sync::Mutex<bool>,
    absent: absent::Absent,
    /// The nodes of the drives that changed last.
    contents: contents::Recent,
    careful: Option<careful::Careful>,
    erasure: std::sync::OnceLock<Arc<dyn Erasure>>,
    /// See [`Reactor::purge_waits`].
    purges: tokio::sync::Notify,
    /// The receipts that erasures look for, by document.
    searches: std::sync::Mutex<std::collections::BTreeMap<String, purge::Search>>,
}

pub struct Builder {
    store: Arc<dyn Store>,
    registry: Registry,
    identity: Option<Identity>,
    trust: Option<Arc<dyn SignerTrust>>,
    config: Config,
    restarts: Option<Arc<dyn Restarts>>,
}

impl Builder {
    /// Find the work that ends the whole program. A native server does not need
    /// this, because there a panic ends only one task.
    pub fn restarts(mut self, host: Arc<dyn Restarts>) -> Self {
        self.restarts = Some(host);
        self
    }
    pub fn store(mut self, store: Arc<dyn Store>) -> Self {
        self.store = store;
        self
    }
    pub fn identity(mut self, identity: Identity) -> Self {
        self.identity = Some(identity);
        self
    }
    pub fn trust(mut self, trust: Arc<dyn SignerTrust>) -> Self {
        self.trust = Some(trust);
        self
    }
    pub fn config(mut self, config: Config) -> Self {
        self.config = config;
        self
    }
    pub fn build(self) -> Result<Reactor> {
        self.config.replay.check()?;
        self.config.keyframes.validate()?;
        ensure!(
            self.config.max_actions > 0
                && self.config.queue_capacity > 0
                && self.config.max_job_bytes > 0,
            "empty job limit"
        );
        ensure!(
            (1..=256).contains(&self.config.executors),
            "expected 1..256 executor workers"
        );
        let store = self.store.clone();
        let shared = store.shared().is_some();
        let reactor = Reactor(
            Arc::new(Inner {
                ahead: self.store.ahead(),
                unsettled: Default::default(),
                structure: Default::default(),
                erasures: Default::default(),
                reads: Default::default(),
                views: Default::default(),
                loads: Default::default(),
                waiting: Default::default(),
                states: states::States::new(self.config.state_cache, shared),
                checked: checked::Checked::default(),
                too_long: Default::default(),
                store: self.store,
                registry: std::sync::RwLock::new(Arc::new(self.registry)),
                model_gate: Default::default(),
                trust: self.trust,
                silent: Default::default(),

                events: broadcast::channel(1024).0,
                followed: broadcast::channel(1024).0,
                place: Default::default(),
                growth: Default::default(),
                projections: AtomicBool::new(true),
                queue_paused: AtomicBool::new(false),
                scheduler: scheduler::Scheduler::new(
                    self.config.executors,
                    self.config.max_job_bytes,
                ),
                config: self.config,
                clock: links::Clock::default(),
                profile_checked: AtomicBool::new(false),
                records_checked: AtomicBool::new(false),
                upgrading: Default::default(),
                refreshing: Default::default(),
                reported: Default::default(),
                refresh_waits: AtomicBool::new(false),
                refresh_retries: AtomicBool::new(false),
                upgrade_waits: AtomicU32::new(0),
                recovery: Default::default(),
                guardians: Default::default(),
                ownerless: Default::default(),
                group_home: Default::default(),
                reserve: Default::default(),
                doors: Default::default(),
                following: Default::default(),
                parents: Default::default(),
                read_only: Default::default(),
                held: Default::default(),
                unheld: Default::default(),
                absent: Default::default(),
                contents: Default::default(),
                careful: self.restarts.map(careful::Careful::new),
                erasure: Default::default(),
                purges: Default::default(),
                searches: Default::default(),
            }),
            Arc::new(LocalAuthor {
                identity: self.identity.unwrap_or_else(Identity::ephemeral),
                check: None,
            }),
            State::Durable,
            None,
        );
        let closed = move || store.moved_to().is_some();
        reactor.growth().closed_when(closed);
        Ok(reactor)
    }
}

impl Reactor {
    pub fn builder(registry: Registry) -> Builder {
        Builder {
            store: Arc::new(MemoryStore::default()),
            registry,
            identity: None,
            trust: None,
            config: Config::default(),
            restarts: None,
        }
    }
    pub fn memory(registry: Registry) -> Result<Self> {
        Self::builder(registry).build()
    }
    /// Raw host access for trusted adapters. Never expose a store over a public endpoint.
    pub fn store(&self) -> &Arc<dyn Store> {
        match (&self.0.ahead, self.2) {
            (Some(ahead), State::Ahead) => ahead,
            _ => &self.0.store,
        }
    }
    pub fn identity(&self) -> &Identity {
        &self.1.identity
    }
    /// Reuse the executor, projections and event stream under a fresh
    /// application session. Handles issued to an earlier session keep
    /// their own guard, including its revocation state.
    pub fn with_author(
        &self,
        identity: Identity,
        check: impl Fn() -> Result<()> + Send + Sync + 'static,
    ) -> Self {
        Self(
            self.0.clone(),
            Arc::new(LocalAuthor {
                identity,
                check: Some(Arc::new(check)),
            }),
            State::Durable,
            None,
        )
    }
    pub fn check_author(&self) -> Result<()> {
        if let Some(check) = &self.1.check {
            check()?;
        }
        Ok(())
    }
    pub fn config(&self) -> &Config {
        &self.0.config
    }
    pub fn subject(&self) -> Subject {
        Subject {
            key: Some(self.identity().did().into()),
            address: Some(self.identity().user().address.clone()),
        }
    }
    pub fn view(&self, subject: Subject) -> View {
        View {
            reactor: self.clone(),
            subject,
            permissions: None,
            unrestricted: false,
            complete: false,
        }
    }
    pub fn local(&self) -> View {
        self.view(self.subject())
    }
    /// Carries identifiers only. Re-read through the current caller's View on each delivery.
    ///
    /// If other processes share the store, it has the events of all of them.
    pub fn subscribe(&self) -> broadcast::Receiver<Event> {
        match self.shares() {
            true => self.0.followed.subscribe(),
            false => self.0.events.subscribe(),
        }
    }
    pub(crate) fn emit(&self, event: Event) {
        // An event also waits for those before it, to keep the order.
        if self.2 == State::Ahead || self.0.unsettled.publishing() {
            self.publish_settled(event);
        } else {
            self.deliver(event);
        }
    }
    /// Tells after each commit that added to the log. Duties wait for it.
    pub fn growth(&self) -> &ph_rt::duty::Changes {
        &self.0.growth
    }
    fn deliver(&self, event: Event) {
        let grew = match &event {
            Event::SignatureRefused { .. } | Event::Missed => false,
            // One that did not run yet, or failed, added nothing.
            Event::Job { status, .. } => status.written(),
            Event::Document { .. } | Event::Purged { .. } => true,
        };
        if grew {
            self.0.growth.tell();
        }
        match &event {
            Event::SignatureRefused {
                path, code, scheme, ..
            } => self.observe(Observation::SignatureRefused { path, code, scheme }),
            Event::Job { id, status, .. } => self.observe(Observation::Job {
                id,
                status: *status,
            }),
            Event::Document { .. } | Event::Purged { .. } | Event::Missed => {}
        }
        // The log has no operation for this one, and no other process needs it.
        if matches!(event, Event::SignatureRefused { .. }) && self.shares() {
            let _ = self.0.followed.send(event.clone());
        }
        let _ = self.0.events.send(event);
    }
    pub fn pause_projections(&self) {
        self.0.projections.store(false, Ordering::Release)
    }
    pub fn projections_enabled(&self) -> bool {
        self.0.projections.load(Ordering::Acquire)
    }
    pub async fn resume_projections(&self) -> Result<()> {
        self.0.projections.store(true, Ordering::Release);
        self.project_pending().await?;
        self.refresh_later().await;
        Ok(())
    }
    /// A limit that a request reached, with the setting that changes it.
    pub fn exceeded(&self, what: impl std::fmt::Display, setting: &str, value: usize) -> String {
        let place = self.config().settings;
        format!("{what}. The limit {place}limits.{setting} is {value}")
    }
    /// Whether one job can have this number of actions.
    pub fn check_action_count(&self, count: usize) -> Result<()> {
        let most = self.config().max_actions;
        let what = || format!("invalid action count: a job has {count} actions");
        ensure!(count <= most, self.exceeded(what(), "maxActions", most));
        Ok(())
    }
    async fn entries(&self, namespace: &str) -> Result<Vec<Entry>> {
        self.verify_profile().await?;
        let (mut result, mut after) = (vec![], Some(String::new()));
        while let Some(page) = self.next_entries(namespace, &mut after).await? {
            result.extend(page);
        }
        Ok(result)
    }
    /// The entries of a namespace in parts, because all of them can be more
    /// than the memory. `after` begins with an empty key.
    async fn next_entries(
        &self,
        namespace: &str,
        after: &mut Option<String>,
    ) -> Result<Option<Vec<Entry>>> {
        const PAGE: usize = 512;
        let Some(from) = after.take() else {
            return Ok(None);
        };
        let page = self.store().scan(namespace, "", Some(&from), PAGE as u32);
        let page = page.await?;
        let last = page.last().filter(|_| page.len() == PAGE);
        *after = last.map(|entry| entry.key.clone());
        Ok(Some(page))
    }
    /// The type of a stored document that is not deleted. This does not ask who
    /// may read the document, so do not pass the answer on to a caller.
    pub async fn stored_type(&self, key: &DocumentKey) -> Result<Option<String>> {
        let (_, head) = self.head(key).await?;
        let document = head.map(|head| head.document);
        let live = document.filter(|doc| doc.ready() && !doc.deleted());
        Ok(live.map(|doc| doc.header.document_type))
    }
    /// A record as it is now, for `HEAD`, `ACCESS` and `SLUG`. Many callers can
    /// ask for the same one at once.
    async fn latest(&self, ns: &'static str, key: &str) -> Result<ph_store::Record> {
        if self.2 == State::Ahead {
            return Ok(self.store().get(ns, key).await?);
        }
        let (store, id) = (self.store().clone(), key.to_owned());
        let read = move || {
            let (store, id) = (store.clone(), id.clone());
            async move { store.get(ns, &id).await }
        };
        Ok(self.0.reads.get(ns, key, read).await?)
    }
    async fn record<T: DeserializeOwned>(&self, ns: &str, key: &str) -> Result<(u64, Option<T>)> {
        let r = self.store().get(ns, key).await?;
        let value = r
            .value
            .map(|value| damage::parse(ns, key, r.revision, value));
        Ok((r.revision, value.transpose()?))
    }
}

/// The future of a function with much code below it. Every part of a program
/// that waits for an `async fn` gets a copy of its code, and of all that it waits
/// for. Behind this, the program has the code once.
pub(crate) type Boxed<'a, T> = futures::future::BoxFuture<'a, Result<T>>;

async fn wait(ms: u32) {
    ph_rt::time::sleep(Duration::from_millis(ms.into())).await;
}

/// How long a reader waits for an event before it looks into the store. Each
/// look without an event doubles the time.
struct Patience(u32);
impl Default for Patience {
    fn default() -> Self {
        Self(8)
    }
}
impl Patience {
    /// A worker of this process tells about its jobs.
    const HERE: u32 = 250;
    const MOST: u32 = 1000;
}

// Subscribe before the first durable read. A lagged receiver or an event
// from another process always falls back to the same authoritative lookup.
async fn wake_on(
    events: &mut broadcast::Receiver<Event>,
    patience: &mut Patience,
    here: bool,
    matches: impl Fn(Event) -> bool,
) {
    if here {
        patience.0 = patience.0.max(Patience::HERE);
    }
    let fallback = wait(patience.0);
    tokio::pin!(fallback);
    loop {
        tokio::select! { biased;
            _=&mut fallback=>{
                patience.0 = (patience.0 * 2).min(Patience::MOST);
                return;
            }
            message=events.recv()=>match message{
                Ok(event)=>if matches(event){return},
                Err(_)=>return,
            }
        }
    }
}

fn conflict(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<StoreError>()
        .is_some_and(StoreError::is_conflict)
}
fn over_limit() -> anyhow::Error {
    Fault::REACTOR_BUSY.because("retry budget exceeded").into()
}
