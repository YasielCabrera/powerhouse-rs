//! Changes that other processes committed to the same store.
//!
//! The log of the store has the operations of every process in one order. So
//! while somebody here follows the events, one reader goes through the log and
//! reports each job from its receipt. The jobs of this process come the same
//! way, because they can be newer than one that nobody here has seen yet.
use crate::{Change, DocumentKey, Event, JOB, Job, JobStatus, Reactor};
use anyhow::Result;
use ph_rt::time::Instant;
use ph_store::{Commit, Receipt, changes};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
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
    async fn follow(&self, revision: u64) -> Result<()>;
    /// A stored write makes this document now. Nobody may see it before
    /// [`Guardian::adopt`].
    fn hide(&self, document: &str) -> Result<()>;
    /// Store the owner of a document that no request finishes, because the
    /// process that made it ended.
    async fn adopt(&self, document: &str) -> Result<()>;
}

/// An event in the store.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum Told {
    Document(DocumentKey, Change, Option<String>),
    Purged(String, String, bool),
}
impl From<Told> for Event {
    fn from(told: Told) -> Self {
        match told {
            Told::Document(key, change, related) => Self::Document {
                key,
                change,
                related,
            },
            Told::Purged(id, document_type, applied_deletion) => Self::Purged {
                id,
                document_type,
                applied_deletion,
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
    /// that only this process writes.
    pub async fn renew(&self) -> Result<()> {
        if !self.shares() {
            return Ok(());
        }
        let [parents, permissions] = self.news_of_rights().await?;
        // A new document is hidden before this process knows it.
        self.ask_guardians(permissions).await?;
        self.follow_parents(parents).await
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
            let created: Vec<_> = created.map(|(_, id, _)| id.clone()).collect();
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
                    let events = items.into_iter().flatten().map(Event::from);
                    events.for_each(|event| self.report(event));
                }
                None => self.report(Event::Missed),
            }
        }
        Ok(())
    }
    fn report(&self, event: Event) {
        let _ = self.0.followed.send(event);
    }
    /// False if a job is not readable yet.
    async fn report_jobs(&self, at: &mut At) -> Result<bool> {
        loop {
            let page = self.store().feed(at.ordinal, PAGE).await?;
            let last = page.len() < PAGE as usize;
            if !page.is_empty() {
                // Nobody gets a change that they may no longer see.
                self.renew().await?;
            }
            let ids: Vec<_> = page
                .iter()
                .filter_map(|row| row.payload[WRITER].as_str())
                .collect();
            let found = self.store().lookup(JOB, &ids).await?;
            let mut jobs = BTreeMap::new();
            for entry in found {
                jobs.insert(entry.key, serde_json::from_value::<Job>(entry.value)?);
            }
            for row in page {
                let id = row.payload[WRITER].as_str().map(str::to_owned);
                if id.is_some() && id == at.job {
                    at.ordinal = row.ordinal;
                    continue;
                }
                match id.as_ref().and_then(|id| jobs.remove(id)) {
                    Some(job) => {
                        if job.status != JobStatus::ReadReady && at.waits_for(&job.id) {
                            return Ok(false);
                        }
                        self.report_job(job);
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
impl At {
    fn waits_for(&mut self, job: &str) -> bool {
        if self.waits.as_ref().is_none_or(|(id, _)| id != job) {
            self.waits = Some((job.to_owned(), Instant::now()));
        }
        let since = self.waits.as_ref().map(|(_, since)| since.elapsed());
        since.is_some_and(|time| time < PATIENCE)
    }
}
