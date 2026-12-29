//! The history of a document from a file. It can be longer than a job, and one
//! commit has all of it. So the store has the whole document or nothing, and
//! nobody ever reads a part.
use crate::{
    Action, Admission, DocumentKey, Event, JobStatus, Observation, Outcome, PROJECT, Reactor,
    WriteHandle,
    admission::{Checks, Input},
    conflict,
    jobs::{BatchMeta, Finished, Job, Unanswered, give_way},
    refusal::{failure, is_down, is_unknown},
    scheduler::Unsure,
    wait,
};
use anyhow::{Context, Result, ensure};
use ph_rt::time::Instant;
use ph_store::{Commit, StoreError};
use ph_wire::Fault;
use serde_json::json;
use std::{collections::BTreeMap, sync::Arc};
use uuid::Uuid;

/// How often another change of the document can make an import start again.
const TRIES: usize = 5;

/// The end of an import.
pub struct ImportedHistory {
    /// The job that has the import. Its result has no operations, because they
    /// can be many. Its outcomes are only those of the refused ones.
    pub handle: WriteHandle,
    /// How many operations a reducer or an access rule refused.
    pub rejected: usize,
}

impl Reactor {
    /// Store the history of a document from a file, with all checks of a peer
    /// load, in one commit.
    ///
    /// Only the host itself may call this, for a file that its user chose:
    /// `maxActions` and `maxJobBytes` do not count here, and the whole history is
    /// in memory. Never call it for a request, a peer or a message. For these,
    /// there are [`Reactor::submit_as`] and [`Reactor::ingest`].
    ///
    /// An error means that nothing was stored, except for [`Unanswered`]: then
    /// nobody knows. The same import can run again in both cases.
    pub async fn import_history(
        &self,
        key: &DocumentKey,
        document_type: String,
        actions: Vec<Action>,
    ) -> Result<ImportedHistory> {
        ensure!(self.0.ahead.is_none(), "this host cannot import a history");
        let reactor = self.durable();
        reactor.settle_held().await?;
        let _entering = reactor.enter([key.document_id.clone()])?;
        let admission = Admission::Peer {
            channel: "archive".into(),
            document_type,
        };
        let checks = Checks::of_an_import();
        let prepared = reactor.prepare_with(key, actions, admission, checks);
        let (input, _) = prepared.await?;
        // The other jobs of the document wait behind this one.
        let started = Instant::now();
        let mut flight = loop {
            let free = !reactor.queue_paused();
            if let Some(flight) = free.then(|| reactor.0.scheduler.only(key)).flatten() {
                break flight;
            }
            ensure!(
                started.elapsed() < reactor.config().read_timeout,
                Fault::JOB_TIMEOUT.because(reactor.late(
                    "the import did not start, because other work on the document did not end"
                ))
            );
            wait(20).await;
        };
        let batch = BatchMeta::of(vec![Uuid::now_v7().to_string()]);
        let id = batch.batch_job_ids[0].clone();
        let handle = WriteHandle {
            reactor: reactor.clone(),
            id: id.clone(),
            key: key.clone(),
            batch: batch.clone(),
        };
        let (tell, told) = tokio::sync::oneshot::channel();
        // A caller that goes away does not stop it in the middle.
        ph_rt::spawn(async move {
            // A host that stops waits for this.
            let direct = reactor.0.scheduler.direct(&batch.batch_job_ids[0]);
            let done = reactor.store_history(&input, &batch).await;
            drop((input, direct));
            let unsure = reactor.0.scheduler.next_unsure(&handle.key).is_some();
            let more = flight.again() || unsure;
            let _ = tell.send(done.map(|rejected| ImportedHistory { handle, rejected }));
            if more {
                reactor.work(flight).await;
            }
        });
        told.await.with_context(|| Unanswered { job: id })?
    }
    async fn store_history(&self, input: &Input, batch: &BatchMeta) -> Result<usize> {
        for tried in 0..TRIES {
            match self.try_history(input, batch, tried == 0).await {
                // Another server or a change of its drives was faster.
                Err(error) if conflict(&error) => {
                    self.0.scheduler.conflict();
                    give_way(tried).await;
                }
                done => return done,
            }
        }
        let busy = "the document changes all the time, so nothing was imported. Try again later";
        Err(Fault::REACTOR_BUSY.because(busy).into())
    }
    /// See `Reactor::run_begun`. This job has no record before its end, and
    /// leaves none if it fails. `join` puts the publication into its commit.
    async fn try_history(&self, input: &Input, batch: &BatchMeta, join: bool) -> Result<usize> {
        let registry = self.registry();
        let started = Instant::now();
        let mut job = Job::of(input, batch, 0);
        let id = job.id.clone();
        let (mut commit, mut made) = (Commit::default(), vec![]);
        self.execute_input(input, &mut job, &mut commit, &mut made)
            .await?;
        let began = Instant::now();
        let mut published = None;
        if join && let Some((change, views)) = self.publication(&made, None).await? {
            commit.guards.extend(views.guards);
            commit.changes.extend(views.changes);
            commit.forgotten.extend(views.forgotten);
            job.status = JobStatus::ReadReady;
            if self.shares() {
                job.told = change.told();
            }
            published = Some((change, began.elapsed()));
        } else {
            commit.put(PROJECT, &id, json!(input.key));
        }
        drop(made);
        // The models can have changed since the beginning. A change waits only
        // for the commit, and not for the replay.
        let gate = self.0.model_gate.read().await;
        if !Arc::ptr_eq(&registry, &self.registry()) {
            return Err(StoreError::Conflict("the models changed".into()).into());
        }
        let key = &input.key;
        let queues = BTreeMap::from([(key.storage_key(), key.clone())]);
        let finished = Finished {
            id: &id,
            revision: 0,
            key,
            queues: &queues,
            seen: &[],
        };
        if let Err(error) = self.store_finished(&finished, &job, commit).await {
            if !is_down(&error) {
                return Err(failure(error));
            }
            let unsure = Unsure {
                id: id.clone(),
                others: vec![],
                created: None,
            };
            self.0.scheduler.unsure(key, unsure);
            return Err(match is_unknown(&error) {
                true => error.context(Unanswered { job: id }),
                false => error,
            });
        }
        drop(gate);
        let result = job.result.as_ref();
        let operations = result.map_or(0, |result| result.appended);
        // A document that is read only gives the outcomes of all.
        let outcomes = result.iter().flat_map(|result| result.outcomes.values());
        let refused = outcomes.filter(|outcome| !matches!(outcome, Outcome::Applied));
        let rejected = refused.count();
        self.observe(Observation::Begun { id: &id });
        self.observe(Observation::Executed {
            id: &id,
            worker: self.0.scheduler.worker().0,
            duration: started.elapsed(),
            operations,
            failed: false,
        });
        self.emit(Event::Job {
            id: id.clone(),
            key: key.clone(),
            status: JobStatus::WriteReady,
        });
        if let Some((change, duration)) = published {
            self.announce(&job, duration, vec![change]);
        } else if self.projections_enabled() {
            let turn = self.0.scheduler.permits.acquire().await?;
            if let Err(error) = self.publish_committed(&id, turn).await {
                // The store has the document. Its worker publishes it.
                tracing::warn!(document = key.document_id, "an import waits: {error:#}");
                let unsure = Unsure {
                    id,
                    others: vec![],
                    created: None,
                };
                self.0.scheduler.unsure(key, unsure);
            }
        }
        Ok(rejected)
    }
}
