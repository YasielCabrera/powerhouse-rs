//! The writes of a shared store that wait for a model which this process lacks.
//! Another process can have it, so this one asks again only after a pause.
use crate::{INPUT, QUEUE, Reactor, admission::Input, jobs::Queue};
use anyhow::Result;
use ph_rt::time::Instant;
use ph_store::Commit;
use ph_wire::DocumentKey;
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::{Mutex, MutexGuard, PoisonError},
    time::Duration,
};

struct Wait {
    since: Instant,
    until: Instant,
    pause: Duration,
}

#[derive(Default)]
pub(crate) struct Absent(Mutex<HashMap<String, Wait>>);
impl Absent {
    const FIRST: Duration = Duration::from_secs(5);
    /// The document can change so that the job runs here, so ask once a minute.
    const LAST: Duration = Duration::from_secs(60);

    fn jobs(&self) -> MutexGuard<'_, HashMap<String, Wait>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
    /// This process lacks a model that the job needs.
    pub fn note(&self, job: &str) {
        let now = Instant::now();
        let mut jobs = self.jobs();
        // Nobody asks about a job that another process ran.
        jobs.retain(|_, wait| now < wait.until + Self::LAST);
        let wait = jobs.entry(job.to_owned()).or_insert(Wait {
            since: now,
            until: now,
            pause: Self::FIRST,
        });
        if now >= wait.until {
            wait.until = now + wait.pause;
            wait.pause = (wait.pause * 2).min(Self::LAST);
        }
    }
    /// The job waits for this other one, which can wait for a model.
    pub fn follow(&self, job: &str, other: &str) {
        if self.pauses(other) {
            self.note(job);
        }
    }
    /// Whether it is too early to try the job again.
    pub fn pauses(&self, job: &str) -> bool {
        let jobs = self.jobs();
        jobs.get(job)
            .is_some_and(|wait| Instant::now() < wait.until)
    }
    /// Whether the other processes had the time to run the job, and none did.
    pub fn is_stuck(&self, job: &str) -> bool {
        let jobs = self.jobs();
        jobs.get(job)
            .is_some_and(|wait| wait.since.elapsed() >= Self::LAST)
    }
    /// This process has other models now.
    pub fn clear(&self) {
        self.jobs().clear();
    }
}

/// The writes that an erasure ends. None of them can apply after it, so they
/// must not block it until their model returns.
#[derive(Default)]
pub(crate) struct Doomed {
    pub jobs: BTreeSet<String>,
    /// Those of them that are in no queue.
    pub held: BTreeSet<String>,
    /// The queues without the others, and their revisions.
    pub queues: BTreeMap<String, (u64, Queue)>,
}
impl Doomed {
    pub fn leave_queues(&self, batch: &mut Commit) {
        for (name, (revision, queue)) in &self.queues {
            batch.guard(QUEUE, name, *revision);
            match queue.jobs.is_empty() {
                true => batch.delete(QUEUE, name),
                false => batch.put(QUEUE, name, json!(queue)),
            };
        }
    }
}

impl Reactor {
    /// The held writes to a document, the waiting ones that no process of a
    /// shared store runs, and everything that depends on them.
    pub(crate) async fn doomed(&self, id: &str, branches: &[String]) -> Result<Doomed> {
        let held = self.held_dependents(id).await?;
        let mut doomed = Doomed {
            jobs: held.clone(),
            held,
            ..Default::default()
        };
        if !self.shares() {
            return Ok(doomed);
        }
        let branches = branches.iter().map(String::as_str).chain(["main"]);
        for branch in branches.collect::<BTreeSet<_>>() {
            let name = DocumentKey::new(id, branch).storage_key();
            let queue = self.record::<Queue>(QUEUE, &name).await?.1;
            let jobs = queue.unwrap_or_default().jobs;
            if jobs.front().is_some_and(|job| self.0.absent.is_stuck(job)) {
                doomed.jobs.extend(jobs);
            }
        }
        if doomed.jobs.len() == doomed.held.len() {
            return Ok(doomed);
        }
        let mut inputs = BTreeMap::new();
        let mut after = Some(String::new());
        while let Some(page) = self.next_entries(INPUT, &mut after).await? {
            for entry in page {
                let input: Input = serde_json::from_value(entry.value)?;
                inputs.insert(entry.key, (input.queues(), input.parents));
            }
        }
        loop {
            let before = doomed.jobs.len();
            for (job, (_, parents)) in &inputs {
                if parents.iter().any(|parent| doomed.jobs.contains(parent)) {
                    doomed.jobs.insert(job.clone());
                }
            }
            if doomed.jobs.len() == before {
                break;
            }
        }
        let waiting = inputs
            .into_iter()
            .filter(|(job, _)| doomed.jobs.contains(job) && !doomed.held.contains(job));
        let names: BTreeSet<_> = waiting
            .flat_map(|(_, (keys, _))| keys)
            .map(|key| key.storage_key())
            .collect();
        for name in names {
            let (revision, queue) = self.record::<Queue>(QUEUE, &name).await?;
            let mut queue = queue.unwrap_or_default();
            queue.jobs.retain(|job| !doomed.jobs.contains(job));
            doomed.queues.insert(name, (revision, queue));
        }
        Ok(doomed)
    }
}
