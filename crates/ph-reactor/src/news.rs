//! Changes that other processes committed to the same store.
//!
//! The log of the store has the operations of every process in one order. So
//! while somebody here follows the events, one reader goes through the log and
//! reports each job from its receipt. The jobs of this process come the same
//! way, because they can be newer than one that nobody here has seen yet.
use crate::{Change, DocumentKey, Event, JOB, Job, JobStatus, Reactor, Subject, is_replay};
use anyhow::Result;
use ph_rt::time::Instant;
use ph_store::{Commit, Receipt, changes};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, MutexGuard, PoisonError},
    time::Duration,
};

/// Changes without an operation, such as a purge.
const EVENTS: &str = "events";
/// The documents whose permissions changed, or that wait for their owner.
pub const PERMISSIONS: &str = "permissions";
/// The parents that pass on a grant.
pub const PARENTS: &str = "parents";
/// The field of a logged operation with the job that wrote it.
const WRITER: &str = "job";
/// A job that is written and not readable for this time does not hold up the
/// later ones any more.
const PATIENCE: Duration = Duration::from_secs(10);
const PAGE: u32 = 256;

/// Keeps in memory who may see the documents, also for writes that no request of
/// this process waits for.
#[async_trait::async_trait]
pub trait Guardian: Send + Sync {
    /// Learn what every process did, up to this revision of [`PERMISSIONS`].
    /// The documents that got their owner stay hidden until
    /// [`Guardian::show`].
    async fn follow(&self, revision: u64) -> Result<()>;
    /// This process knows the parents of every document that has its owner at
    /// this revision.
    fn show(&self, revision: u64) -> Result<()>;
    /// A stored write makes this document now. Nobody may see it before
    /// [`Guardian::adopt`].
    fn hide(&self, document: &str) -> Result<()>;
    /// Store the owner of a document that no request finishes, because the
    /// process that made it ended.
    async fn adopt(&self, document: &str) -> Result<()>;
    /// Who may read this document now. `None` if everybody may.
    fn audience(&self, _document: &str) -> Option<Audience> {
        None
    }
    /// The document goes with this commit. Add what the host stored about it.
    /// After a conflict the reactor calls this again.
    async fn erase(&self, _document: &str, _batch: &mut Commit) -> Result<()> {
        Ok(())
    }
    /// That commit is done.
    async fn erased(&self, _document: &str) -> Result<()> {
        Ok(())
    }
}

/// Who could read a document, for the time after its permissions are gone.
#[derive(Clone)]
pub struct Audience(Arc<dyn Fn(&Subject) -> bool + Send + Sync>);
impl Audience {
    pub fn new(includes: impl Fn(&Subject) -> bool + Send + Sync + 'static) -> Self {
        Self(Arc::new(includes))
    }
    pub fn includes(&self, subject: &Subject) -> bool {
        self.0(subject)
    }
}
impl std::fmt::Debug for Audience {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Audience")
    }
}

/// The changes that wait, for each new document.
pub(crate) type Ownerless = BTreeMap<String, Vec<Event>>;

/// An event in the store.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum Told {
    Document(DocumentKey, Change, Option<String>),
    /// The last one tells whether not everybody could read the document.
    Purged(String, String, bool, bool),
}
impl From<Told> for Event {
    fn from(told: Told) -> Self {
        match told {
            Told::Document(key, change, related) => Self::Document {
                key,
                change,
                related,
            },
            Told::Purged(id, document_type, applied_deletion, hidden) => Self::Purged {
                id,
                document_type,
                applied_deletion,
                // The permissions are gone, so nobody can decide who could read
                // the document. Then nobody hears of it.
                audience: hidden.then(|| Audience::new(|_| false)),
            },
        }
    }
}

/// How far the events of the log were reported.
#[derive(Default)]
pub(crate) struct Place {
    /// The head at the last look, also while nobody follows.
    seen: Option<u64>,
    at: Option<At>,
}
struct At {
    ordinal: u64,
    /// The job of the last operation. One commit can need several pages.
    job: Option<String>,
    /// The revision of [`EVENTS`].
    told: u64,
    /// The job that is not readable yet, and since when.
    waits: Option<(String, Instant)>,
    /// The jobs whose new document had no owner yet. They hold up nothing.
    ownerless: Vec<Job>,
}

impl Reactor {
    /// Whether other processes write to the store too.
    pub(crate) fn shares(&self) -> bool {
        self.store().shared().is_some()
    }
    /// Tell this one about the changes of other processes.
    pub fn guard_with(&self, guardian: Arc<dyn Guardian>) {
        self.guardians().push(guardian);
    }
    pub(crate) fn guardians(&self) -> MutexGuard<'_, Vec<Arc<dyn Guardian>>> {
        let guardians = self.0.guardians.lock();
        guardians.unwrap_or_else(PoisonError::into_inner)
    }
    /// Learn what other processes changed about who may see a document. A host
    /// calls this at the start of each request, so a right that another process
    /// took away ends there. It is one small read, and nothing with a store
    /// that only this process writes. A server that copies its groups also asks
    /// for their changes here.
    pub async fn renew(&self) -> Result<()> {
        self.renew_groups().await;
        if !self.shares() {
            return Ok(());
        }
        let [parents, permissions] = self.news_of_rights().await?;
        // A new document is hidden before this process knows it.
        self.ask_guardians(permissions).await?;
        self.follow_parents(parents).await?;
        // The store has the link of a document before its owner.
        let guardians = self.guardians().clone();
        guardians.iter().try_for_each(|one| one.show(permissions))
    }
    /// The revisions of the topics for parents and permissions.
    pub(crate) async fn news_of_rights(&self) -> Result<[u64; 2]> {
        let topics = [PARENTS, PERMISSIONS];
        let found = self.store().lookup(changes::NAMESPACE, &topics).await?;
        Ok(topics.map(|topic| {
            let row = found.iter().find(|row| row.key == topic);
            row.map_or(0, |row| row.revision)
        }))
    }
    pub(crate) async fn ask_guardians(&self, permissions: u64) -> Result<()> {
        let guardians = self.guardians().clone();
        for guardian in guardians {
            guardian.follow(permissions).await?;
        }
        Ok(())
    }
    /// Before a creation with a receipt is committed.
    pub(crate) fn hide_creation(&self, document: &str) -> Result<()> {
        let guardians = self.guardians().clone();
        guardians.iter().try_for_each(|one| one.hide(document))
    }
    /// After a creation with a receipt ended. An error leaves the document
    /// hidden and its receipt in the store, and fails nothing else.
    pub(crate) async fn adopt_creation(&self, document: &str) {
        let guardians = self.guardians().clone();
        for guardian in guardians {
            if let Err(error) = guardian.adopt(document).await {
                tracing::error!(
                    document,
                    "the document stays hidden, because its owner could not be recorded: {error:#}"
                );
            }
        }
    }
    /// Keep back the changes of a new document until [`Reactor::release`].
    /// A subscriber may not see it before its owner is stored, so it would
    /// drop them.
    pub fn hold(&self, document: &str) {
        self.ownerless().entry(document.into()).or_default();
    }
    /// Everybody with the right can see the document now, or nobody made it.
    pub fn release(&self, document: &str) {
        // Under the lock, so that no later change overtakes these.
        let mut ownerless = self.ownerless();
        for event in ownerless.remove(document).into_iter().flatten() {
            self.emit(event);
        }
    }
    fn ownerless(&self) -> MutexGuard<'_, Ownerless> {
        let ownerless = self.0.ownerless.lock();
        ownerless.unwrap_or_else(PoisonError::into_inner)
    }
    /// Tell about a change, or keep it if it names a document without an owner.
    pub(crate) fn tell(&self, told: Told) {
        let mut ownerless = self.ownerless();
        let held = match &told {
            Told::Document(key, _, None) => ownerless.get_mut(&key.document_id),
            Told::Document(key, _, Some(related)) => match ownerless.contains_key(related) {
                true => ownerless.get_mut(related),
                false => ownerless.get_mut(&key.document_id),
            },
            Told::Purged(..) => None,
        };
        match held {
            Some(events) => events.push(told.into()),
            None => {
                drop(ownerless);
                self.emit(told.into());
            }
        }
    }
    /// Tell that there was a change that nobody can name. The subscribers then
    /// read everything again, so a new document must be visible before that.
    pub(crate) fn tell_gap(&self, created: Option<&str>) {
        let mut ownerless = self.ownerless();
        match created.and_then(|id| ownerless.get_mut(id)) {
            Some(events) => events.push(Event::Missed),
            None => {
                drop(ownerless);
                self.emit(Event::Missed);
            }
        }
    }
    /// The documents of these jobs that are new and have no owner yet.
    async fn without_owner(&self, jobs: impl Iterator<Item = &Job>) -> Result<BTreeSet<String>> {
        let ids: BTreeSet<_> = jobs.flat_map(Job::may_wait_for).collect();
        let ids: Vec<_> = ids.into_iter().collect();
        if ids.is_empty() {
            return Ok(BTreeSet::new());
        }
        let found = self.store().lookup(crate::CREATED, &ids).await?;
        let mut waits: BTreeSet<_> = found.into_iter().map(|row| row.key).collect();
        // This process can have stored the owner a moment ago.
        let held = self.ownerless();
        let held = ids.into_iter().filter(|id| held.contains_key(*id));
        waits.extend(held.map(str::to_owned));
        Ok(waits)
    }
    /// Name the writer of each operation for the readers in other processes.
    pub(crate) fn sign_log(&self, job: &Job, batch: &mut Commit) {
        if self.shares() {
            for row in &mut batch.appends {
                row.payload[WRITER] = json!(job.id);
            }
        }
    }
    /// Commit, and tell the other processes about these events and documents.
    pub(crate) async fn commit_told(
        &self,
        batch: Commit,
        told: &[Told],
        parents: Option<Value>,
    ) -> ph_store::Result<Receipt> {
        let mut topics = vec![];
        if self.shares() {
            let created = batch
                .changes
                .iter()
                .filter(|(ns, _, _)| ns == crate::CREATED);
            // An erasure also removes the permissions.
            let erased = told.iter().filter_map(|told| match told {
                Told::Purged(id, ..) => Some(id),
                Told::Document(..) => None,
            });
            let created: BTreeSet<_> = created.map(|(_, id, _)| id).chain(erased).collect();
            if !created.is_empty() {
                topics.push((PERMISSIONS, json!(created)));
            }
            topics.extend(parents.map(|steps| (PARENTS, steps)));
            if !told.is_empty() {
                topics.push((EVENTS, json!(told)));
            }
        }
        if topics.is_empty() {
            return self.store().commit(batch).await;
        }
        changes::commit(self.store().as_ref(), batch, &topics).await
    }
    /// Report what is new in the log, if other processes share the store and
    /// somebody follows the events. `head` is a head that the caller just read.
    /// The news begin at the first one, so give it before anybody can follow.
    /// The first events for a new follower can be a little older than the call
    /// of [`Reactor::subscribe`].
    pub async fn report_news(&self, head: Option<u64>) -> Result<()> {
        let mut place = self.0.place.lock().await;
        let place = &mut *place;
        let before = place.seen;
        let Some(head) = head.max(before) else {
            // Nobody knows yet where the news begin.
            return Ok(());
        };
        place.seen = Some(head);
        if !self.shares() || self.0.followed.receiver_count() == 0 {
            place.at = None;
            return Ok(());
        }
        let extra = self.store().get(changes::NAMESPACE, EVENTS).await?;
        let at = match &mut place.at {
            Some(at) => at,
            none => none.insert(At {
                ordinal: before.unwrap_or(head),
                job: None,
                told: extra.revision,
                waits: None,
                ownerless: vec![],
            }),
        };
        if !self.report_jobs(at).await? {
            return Ok(());
        }
        if extra.revision != at.told {
            let store = self.store().as_ref();
            let missed = changes::since(store, EVENTS, extra.revision, at.told).await?;
            at.told = extra.revision;
            let missed: Option<Vec<Vec<Told>>> = missed.and_then(|items| {
                let items = items.into_iter().map(serde_json::from_value);
                items.collect::<Result<_, _>>().ok()
            });
            match missed {
                Some(items) => {
                    for told in items.into_iter().flatten() {
                        self.report(told.into());
                    }
                }
                None => self.report(Event::Missed),
            }
        }
        Ok(())
    }
    /// Who hears about the erasure of the document. `None` for everybody.
    pub(crate) fn audience(&self, document: &str) -> Option<Audience> {
        let guardians = self.guardians().clone();
        let mut found = guardians.iter().filter_map(|one| one.audience(document));
        let first = found.next()?;
        let rest: Vec<_> = found.collect();
        Some(match rest.is_empty() {
            true => first,
            false => Audience::new(move |subject| {
                first.includes(subject) && rest.iter().all(|one| one.includes(subject))
            }),
        })
    }
    fn report(&self, event: Event) {
        let _ = self.0.followed.send(event);
    }
    /// False if a job is not readable yet.
    async fn report_jobs(&self, at: &mut At) -> Result<bool> {
        loop {
            let page = self.store().feed(at.ordinal, PAGE).await?;
            let last = page.len() < PAGE as usize;
            let ids: Vec<_> = page
                .iter()
                .filter_map(|row| row.payload[WRITER].as_str())
                .collect();
            let found = self.store().lookup(JOB, &ids).await?;
            let mut jobs = BTreeMap::new();
            for entry in found {
                jobs.insert(entry.key, serde_json::from_value::<Job>(entry.value)?);
            }
            let ownerless = jobs.values().chain(&at.ownerless);
            let ownerless = self.without_owner(ownerless).await?;
            if !page.is_empty() || !at.ownerless.is_empty() {
                // Nobody gets a change that they may no longer see. Each owner
                // that is stored is known after this.
                self.renew().await?;
            }
            // Before the page, which can have the next change of the document.
            for job in std::mem::take(&mut at.ownerless) {
                let waits = job.may_wait_for().any(|id| ownerless.contains(id));
                match waits {
                    true => at.ownerless.push(job),
                    false => self.report_job(job),
                }
            }
            for row in page {
                let id = row.payload[WRITER].as_str().map(str::to_owned);
                // An event of the store itself tells about these copies.
                let told = id.is_none() && is_replay(&row);
                if told || id.is_some() && id == at.job {
                    at.ordinal = row.ordinal;
                    continue;
                }
                match id.as_ref().and_then(|id| jobs.remove(id)) {
                    Some(job) => {
                        if job.status != JobStatus::ReadReady && at.waits_for(&job.id) {
                            return Ok(false);
                        }
                        let waits = job.may_wait_for().any(|id| ownerless.contains(id));
                        match waits {
                            true => at.ownerless.push(job),
                            false => self.report_job(job),
                        }
                    }
                    // The receipt expired, or an earlier version wrote this.
                    None => {
                        let stream = row.stream;
                        let key = DocumentKey::new(stream.document_id, stream.branch);
                        self.report(Told::Document(key, Change::Updated, None).into());
                    }
                }
                at.waits = None;
                at.ordinal = row.ordinal;
                at.job = id;
            }
            if last {
                return Ok(true);
            }
        }
    }
    fn report_job(&self, job: Job) {
        let status = |status| Event::Job {
            id: job.id.clone(),
            key: job.key(),
            status,
        };
        self.report(status(JobStatus::WriteReady));
        if job.status == JobStatus::ReadReady {
            for told in &job.told {
                self.report(told.clone().into());
            }
            self.report(status(JobStatus::ReadReady));
        } else {
            // Nobody waits longer for it, so its change is a gap.
            self.report(Event::Missed);
        }
    }
}
impl Job {
    /// The new documents, and those that a relationship names. A subscriber
    /// drops the change of a drive if it cannot see the document in it.
    fn may_wait_for(&self) -> impl Iterator<Item = &str> {
        self.told.iter().filter_map(|told| match told {
            Told::Document(_, _, Some(related)) => Some(related.as_str()),
            Told::Document(key, Change::Created, None) => Some(key.document_id.as_str()),
            _ => None,
        })
    }
}
impl At {
    fn waits_for(&mut self, job: &str) -> bool {
        if self.waits.as_ref().is_none_or(|(id, _)| id != job) {
            self.waits = Some((job.to_owned(), Instant::now()));
        }
        let since = self.waits.as_ref().map(|(_, since)| since.elapsed());
        since.is_some_and(|time| time < PATIENCE)
    }
}
