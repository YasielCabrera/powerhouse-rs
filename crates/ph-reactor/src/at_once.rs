//! A write of a caller that waits for its end. Nobody else knows the ID of its
//! job before that. If the job can run at once, one commit has both the job and
//! its result, so the store never sees it wait. In every other case it goes
//! through the queue with the same ID. With one server it stays before every
//! later job. With several servers it goes to the end, and gets a later time.
use crate::{
    Action, Admission, DocumentKey, HEAD, Observation, QUEUE, Reactor, WriteHandle,
    admission::{Checks, Input, Seen},
    attached::Attached,
    executors::Caller,
    jobs::{BatchMeta, Begun, Job, Known, Turn, Unanswered},
    refusal::{has_no_room, is_unknown},
    scheduler::Direct,
};
use anyhow::{Context, Result};
use ph_rt::{duty::Holder, time::Instant};
use ph_store::Share;
use ph_wire::Weight;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, OnceLock},
    time::Duration,
};
use uuid::Uuid;

/// A job that needs longer gets into the queue, so that its caller has an ID
/// that others know before the time of the request ends.
const LIMIT: Duration = Duration::from_secs(5);

const NO_HANDLE: &str = "missing write handle";

/// A task that writes for its caller needs the duty of the caller, and a share of
/// the connections. Give it the work like this. The queue of a document runs
/// without the duty, because it can have the jobs of others.
pub fn handed<F: Future>(share: Share, work: F) -> impl Future<Output = F::Output> {
    share.hold(Holder::now().hold(work))
}

/// What became of a job that tried to run at once.
enum Tried {
    Ended,
    /// It has to go into the queue. With an error, the store can have it.
    Left(Box<Input>, Option<anyhow::Error>),
    /// The store has no room for it, and has nothing of it. In the queue it
    /// would only wait, and its caller too.
    NoRoom(anyhow::Error),
}

impl Reactor {
    /// Like [`Reactor::submit_as`], for a caller that waits for the end of the
    /// job and gives its ID to nobody before that. This can already wait for
    /// the end. It needs fewer writes to the store.
    pub async fn submit_awaited(
        &self,
        key: &DocumentKey,
        actions: Vec<Action>,
        admission: Admission,
    ) -> Result<WriteHandle> {
        let prepared = self.prepare_with(key, actions, admission, Checks::default());
        let (input, seen) = prepared.await?;
        self.admit_awaited(key, input, seen, None).await
    }
    /// The same for the job that links new documents, with changes for its
    /// commit.
    pub async fn submit_attached(
        &self,
        key: &DocumentKey,
        actions: Vec<Action>,
        admission: Admission,
        attached: Vec<Attached>,
    ) -> Result<WriteHandle> {
        let prepared = self.prepare_with(key, actions, admission, Checks::default());
        let (input, seen) = prepared.await?;
        self.admit_awaited(key, input, seen, Some(attached)).await
    }
    pub(crate) async fn admit_awaited(
        &self,
        key: &DocumentKey,
        input: Input,
        seen: Seen,
        attached: Option<Vec<Attached>>,
    ) -> Result<WriteHandle> {
        self.check_disk(&input)?;
        let batch = BatchMeta::of(vec![Uuid::now_v7().to_string()]);
        let links = attached.is_some();
        let creates = links || input.creation.is_some();
        let waiting = self.attach(&batch.batch_job_ids[0], attached.unwrap_or_default());
        let mut handle = self.run_awaited(key, input, seen, batch, links).await?;
        handle.attached = waiting;
        if !creates {
            // The answer to an edit says what the store has.
            handle.ended = Arc::default();
        }
        Ok(handle)
    }
    /// The job would wait behind one that does not fit on the disk, and take more
    /// of the disk meanwhile.
    fn check_disk(&self, input: &Input) -> Result<()> {
        for document in input.queues() {
            if let Some(error) = self.0.scheduler.is_full_for(&document) {
                return Err(error.into());
            }
        }
        Ok(())
    }
    async fn run_awaited(
        &self,
        key: &DocumentKey,
        mut input: Input,
        seen: Seen,
        batch: BatchMeta,
        links: bool,
    ) -> Result<WriteHandle> {
        // With grouped writes, a job costs no write of its own. In careful mode
        // the store has to know a job before it runs.
        // One attempt here, and another one in the queue after the limit, would
        // run the model of a large job twice.
        let queued =
            self.0.ahead.is_some() || self.is_careful() || self.queue_paused() || input.is_large();
        let flight = match queued {
            true => None,
            false => self.0.scheduler.only(key, &Caller::now()),
        };
        // Documents that come together all change their drive. A place in the
        // queue would cost each of them one more commit.
        let stands = links && !queued && flight.is_none();
        if flight.is_none() && !stands {
            drop(seen);
            return self.submit_input(input, Some(batch)).await;
        }
        // Those before it change the head.
        input.head = seen.filter(|_| !stands);
        let size = match stands {
            true => Weight::measure(&input)?.total(),
            false => 0,
        };
        let id = batch.batch_job_ids[0].clone();
        let direct = self.0.scheduler.direct(&id);
        self.observe(Observation::Begun { id: &id });
        let (tell, told) = tokio::sync::oneshot::channel();
        let (reactor, key) = (self.clone(), key.clone());
        // A caller that goes away does not stop it in the middle.
        let turn = Holder::now();
        ph_rt::spawn(Share::now().hold(async move {
            // It can wait for others and then for an executor, but not longer
            // than this. After that it gets into the queue, where the store knows
            // it.
            let (start, limit) = (Instant::now(), reactor.at_once_limit() / 2);
            let flight = match flight {
                Some(flight) => Some(flight),
                None => {
                    let (pool, caller) = (&reactor.0.scheduler, Caller::now());
                    pool.after_others(&key, &caller, size, limit).await
                }
            };
            let Some(mut flight) = flight else {
                let queued = async {
                    reactor.check_disk(&input)?;
                    reactor.submit_input(input, Some(batch)).await
                };
                let queued = turn.hold(queued).await;
                // The queue has the job now, so somebody always knows it.
                drop(direct);
                let _ = tell.send(queued);
                return;
            };
            let ended = Arc::<OnceLock<Job>>::default();
            let tried = if stands && reactor.queue_paused() {
                Tried::Left(Box::new(input), None)
            } else {
                let running = reactor.ahead();
                let left = limit.saturating_sub(start.elapsed());
                let running = running.at_once(&key, input, &batch, &direct, &ended, left);
                turn.clone().hold(running).await
            };
            let waits = matches!(tried, Tried::Left(..));
            let handle = match tried {
                Tried::NoRoom(error) => Err(error),
                Tried::Ended => {
                    let id = batch.batch_job_ids[0].clone();
                    let mut handle = WriteHandle::new(reactor.durable(), id, key.clone(), batch);
                    handle.ended = ended;
                    Ok(handle)
                }
                // This process runs nothing else of the document meanwhile.
                Tried::Left(input, lost) => {
                    let queued = reactor.queue_direct(*input, batch, lost, &direct);
                    turn.hold(queued).await
                }
            };
            drop(direct);
            // The queue has the job, or a stored one needs its publication, or
            // somebody has to look what became of one without an answer.
            let unsure = reactor.0.scheduler.next_unsure(&key).is_some();
            // Without that, the next edit of this caller finds the document free.
            let more = waits || unsure || flight.again();
            let _ = tell.send(handle);
            if more {
                reactor.work(flight).await;
            }
        }));
        told.await.with_context(|| Unanswered { job: id })?
    }
    async fn queue_direct(
        &self,
        input: Input,
        batch: BatchMeta,
        lost: Option<anyhow::Error>,
        direct: &Direct,
    ) -> Result<WriteHandle> {
        let job = batch.batch_job_ids[0].clone();
        let sent = lost.is_some();
        let known = Known {
            lost,
            direct: Some(direct),
            ..Known::new(batch)
        };
        let queued = self.enqueue_one(input, Some(known)).await;
        queued.map_err(|error| match sent && !error.is::<Unanswered>() {
            true => error.context(Unanswered { job }),
            false => error,
        })
    }
    pub(crate) async fn enqueue_one(
        &self,
        input: Input,
        known: Option<Known<'_>>,
    ) -> Result<WriteHandle> {
        let handle = self.enqueue(vec![input], known).await?.pop();
        handle.context(NO_HANDLE)
    }
    /// Store new jobs and start their queues. The store can have the jobs
    /// although the caller goes away during the commit, and nobody would run
    /// them before the next write. So then the rest goes on without the caller.
    /// Before the commit, everything ends with the caller.
    pub(crate) async fn submit_inputs(
        &self,
        inputs: Vec<Input>,
        batch: Option<BatchMeta>,
    ) -> Result<Vec<WriteHandle>> {
        let reactor = self.clone();
        let keys: BTreeSet<_> = inputs.iter().map(|input| input.key.clone()).collect();
        let new = || BatchMeta::of(inputs.iter().map(|_| Uuid::now_v7().to_string()).collect());
        let batch = batch.unwrap_or_else(new);
        let work = |begun| async move {
            // No queue shows the jobs before their commit, and a stop of this
            // process waits for them.
            let ids = batch.batch_job_ids.clone();
            let _stored: Vec<_> = ids
                .iter()
                .map(|id| reactor.0.scheduler.direct(id))
                .collect();
            let known = Known {
                begun: Some(begun),
                ..Known::new(batch)
            };
            let handles = reactor.enqueue(inputs, Some(known)).await?;
            for key in keys {
                reactor.start(key);
            }
            Ok(handles)
        };
        ph_rt::finish(|begun| handed(Share::now(), work(begun))).await
    }
    pub(crate) async fn submit_input(
        &self,
        input: Input,
        batch: Option<BatchMeta>,
    ) -> Result<WriteHandle> {
        let handle = self.submit_inputs(vec![input], batch).await?.pop();
        handle.context(NO_HANDLE)
    }
    /// How long a job can run without a place in a queue.
    pub(crate) fn at_once_limit(&self) -> Duration {
        LIMIT.min(self.config().read_timeout / 2)
    }
    async fn at_once(
        &self,
        key: &DocumentKey,
        mut input: Input,
        batch: &BatchMeta,
        direct: &Direct,
        ended: &OnceLock<Job>,
        left: Duration,
    ) -> Tried {
        let done = self.run_unqueued(key, &mut input, batch, direct, ended, left);
        let done = done.await;
        input.head = None;
        match done {
            Ok(Turn::Done) => Tried::Ended,
            Ok(_) => Tried::Left(Box::new(input), None),
            Err(error) => {
                let unsure = self.0.scheduler.next_unsure(key);
                let own = unsure.filter(|job| job.id == batch.batch_job_ids[0]);
                if has_no_room(&error) {
                    // A new document stays hidden until somebody looks.
                    if let Some(job) = own.filter(|job| job.created.is_none()) {
                        self.0.scheduler.sure(key, &job.id);
                    }
                    return Tried::NoRoom(error);
                }
                Tried::Left(
                    Box::new(input),
                    Some(error).filter(|e| own.is_some() && is_unknown(e)),
                )
            }
        }
    }
    /// Whether the job used the head of its admission, and an earlier job has
    /// changed the document since then. An error then says nothing: that job can
    /// have given the permission, for example. The queue reads the head again.
    pub(crate) async fn has_old_head(&self, input: &Input) -> Result<bool> {
        let Some((revision, _)) = &input.head else {
            return Ok(false);
        };
        let now = self.store().get(HEAD, &input.key.storage_key()).await?;
        Ok(now.revision != *revision)
    }
    /// Whether no other job changed these heads while this one waited. Its time
    /// would be before the one of that job, whose caller has its answer already.
    async fn is_still_behind(
        &self,
        heads: &[(String, String, u64)],
        input: &mut Input,
    ) -> Result<bool> {
        for (_, slot, seen) in heads {
            let key = DocumentKey::from_storage_key(slot)?;
            let (revision, head) = self.head(&key).await?;
            if revision != *seen {
                return Ok(false);
            }
            if key == input.key {
                input.head = head.map(|head| (revision, Arc::new(head)));
            }
        }
        Ok(true)
    }
    /// The job gets its time while nobody else of this process can use its
    /// queues. A write that this process accepts after that gets a later time, and
    /// comes behind it also if this job has to go into the queue. Another server
    /// knows nothing of the job before its commit. So the commit fails if the queue
    /// or the head is no longer what gave the job its time, and the job then gets a
    /// later one in the queue. With one server, the job waits a short time for an
    /// executor, because a place in the queue costs one more commit. After that it
    /// looks at the heads in the same way.
    async fn run_unqueued(
        &self,
        key: &DocumentKey,
        input: &mut Input,
        batch: &BatchMeta,
        direct: &Direct,
        ended: &OnceLock<Job>,
        left: Duration,
    ) -> Result<Turn> {
        self.settle_held().await?;
        // Both see no queue with this job, so they have to wait for its end.
        let admission = self.0.model_gate.read().await;
        let documents = input.queues().into_iter().map(|key| key.document_id);
        let _entering = self.enter(documents)?;
        self.verify_profile().await?;
        let queues: BTreeMap<_, _> = input
            .queues()
            .into_iter()
            .map(|key| (key.storage_key(), key))
            .collect();
        let slots: Vec<_> = queues.keys().map(String::as_str).collect();
        let accepting = self.0.scheduler.queues(slots.iter().copied()).await;
        let mut seen = vec![];
        if self.shares() {
            for slot in &slots {
                let queue = self.store().get(QUEUE, slot).await?;
                if queue.value.is_some() {
                    return Ok(Turn::Idle);
                }
                seen.push((QUEUE.into(), slot.to_string(), queue.revision));
            }
        } else if !self.store().lookup(QUEUE, &slots).await?.is_empty() {
            return Ok(Turn::Idle);
        }
        let inputs = std::slice::from_mut(input);
        let followed = self.follow_queues(inputs, &BTreeMap::new()).await?;
        direct.until(followed.newest);
        drop(accepting);
        let (executors, caller) = (&self.0.scheduler.executors, Caller::now());
        let (_admission, turn) = match executors.now(&caller) {
            Some(turn) => {
                if self.shares() {
                    seen.extend(followed.heads);
                }
                (admission, turn)
            }
            // Later edits would go into the queue meanwhile, and this commit
            // would fail because of them.
            None if self.shares() => return Ok(Turn::Idle),
            None => {
                // A change of the models does not wait for this, and nobody waits
                // for it with an executor.
                drop(admission);
                // It can have a whole document, and be old after the wait.
                input.head = None;
                let size = Weight::measure(input)?.total();
                let limit = left.min(self.at_once_limit() / 5);
                let Some(turn) = executors.turn_within(limit, &caller, size).await else {
                    return Ok(Turn::Idle);
                };
                let Ok(admission) = self.0.model_gate.try_read() else {
                    return Ok(Turn::Idle);
                };
                if !self.is_still_behind(&followed.heads, input).await? {
                    return Ok(Turn::Idle);
                }
                seen.extend(followed.heads);
                (admission, turn)
            }
        };
        // A job that is unsure can hold up this one.
        if self.queue_paused() || self.0.scheduler.next_unsure(key).is_some() {
            return Ok(Turn::Idle);
        }
        let begun = Begun {
            job: Job::of(input, batch, 0),
            revision: 0,
            input,
            queues,
            seen,
            ended: Some(ended),
        };
        self.carry_out(key, turn, true, begun).await
    }
}
