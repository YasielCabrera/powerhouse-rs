//! Work with models that another computer runs. Such a model answers later, so
//! the work ends without a result, waits for the answers and starts again. See
//! [`ph_model::run`].
use crate::{
    Reactor,
    loads::Held,
    scheduler::{Scheduler, Step},
};
use anyhow::{Result, ensure};
use ph_model::{Engine, ModelError, run::Run};
use ph_wire::Fault;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};
use tokio::sync::{AcquireError, OwnedSemaphorePermit, Semaphore, SemaphorePermit};

type Places<T> = BTreeMap<Step, T>;

/// How many pieces of work can wait for answers at once. Each keeps the state
/// of its document and the answers.
const WAITING: usize = 4;
/// How long a reader waits for its place.
const TURN: Duration = Duration::from_secs(10);

pub(crate) struct Waiting(Semaphore);
impl Default for Waiting {
    fn default() -> Self {
        Self(Semaphore::new(WAITING))
    }
}
impl Waiting {
    pub fn now(&self) -> Option<SemaphorePermit<'_>> {
        self.0.try_acquire().ok()
    }
    pub async fn turn(&self) -> Result<SemaphorePermit<'_>> {
        Ok(self.0.acquire().await?)
    }
}

/// The answers for the job of an executor. While they are on their way, the job
/// has no place among the executors and keeps no document.
#[derive(Default)]
pub(crate) struct Answers(Mutex<Kept>);
#[derive(Default)]
struct Kept {
    run: Run,
    failed: Option<ModelError>,
    /// The place of a large job. See [`Scheduler::large`].
    large: Option<OwnedSemaphorePermit>,
    /// The job is large, and had no such place.
    waits: bool,
    /// The job has no place in a queue, and so no such place either.
    unqueued: bool,
    /// An engine had no place for the job.
    crowded: bool,
    /// Where the job needed a place and found none, in any attempt.
    needs: Places<Arc<Semaphore>>,
    /// The places that the job then waited for. It has them for a whole
    /// attempt, because an attempt can reduce several times.
    places: Option<Arc<Places<OwnedSemaphorePermit>>>,
}
impl Answers {
    fn kept(&self) -> MutexGuard<'_, Kept> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
    /// The job starts from its beginning.
    pub fn begin(&self) {
        let mut kept = self.kept();
        kept.waits = false;
        kept.run.begin();
    }
    /// The job has a limit for its time, and starts again in a queue after it.
    /// The model goes on meanwhile. So a large job goes into the queue before
    /// its model runs.
    pub fn is_unqueued(&self) {
        self.kept().unqueued = true;
    }
    /// Take a place among the large jobs until the job ends, or note that none
    /// is free. The job does not wait here, because it has an executor.
    pub fn enter_large(&self, scheduler: &Scheduler) -> bool {
        let mut kept = self.kept();
        if kept.large.is_none() && !kept.unqueued {
            kept.large = scheduler.large.clone().try_acquire_owned().ok();
        }
        kept.waits = kept.large.is_none();
        !kept.waits
    }
    /// Whether the job has such a place.
    pub fn is_large(&self) -> bool {
        self.kept().large.is_some()
    }
    /// Whether the job stopped because it is large and has no place for that.
    pub fn waits_for_large(&self) -> bool {
        self.kept().waits
    }
    /// Wait for such a place. The caller has nothing that a large job can need.
    pub async fn wait_for_large(&self, scheduler: &Scheduler) -> Result<(), AcquireError> {
        let place = scheduler.large.clone().acquire_owned().await?;
        self.kept().large = Some(place);
        Ok(())
    }
    /// Take a place of the engine, or note that it has none now. The job does
    /// not wait here, because it has an executor and its document.
    fn enter(
        &self,
        scheduler: &Scheduler,
        engine: &Engine,
    ) -> Option<Arc<Places<OwnedSemaphorePermit>>> {
        let mut kept = self.kept();
        let needs = scheduler.steps(engine, kept.large.is_some());
        let has = |places: &&Arc<Places<_>>| needs.keys().all(|name| places.contains_key(name));
        if let Some(places) = kept.places.as_ref().filter(has) {
            return Some(places.clone());
        }
        let free = needs.iter().map(|(name, places)| {
            let place = places.clone().try_acquire_owned().ok()?;
            Some((*name, place))
        });
        let free: Option<Places<_>> = free.collect();
        if free.is_none() {
            kept.crowded = true;
            kept.needs.extend(needs);
            kept.places = None;
        }
        free.map(Arc::new)
    }
    /// Whether the job stopped because the engine of its model has no place.
    pub fn is_crowded(&self) -> bool {
        self.kept().crowded
    }
    /// Wait for the places, and again for the one among the large jobs of all
    /// models, if the job is large. It gives that back first, so that everybody
    /// waits in the same order.
    pub async fn wait_for_engine(&self, scheduler: &Scheduler) -> Result<(), AcquireError> {
        let (needs, is_large) = {
            let mut kept = self.kept();
            kept.crowded = false;
            kept.places = None;
            (kept.needs.clone(), kept.large.take().is_some())
        };
        let mut places = Places::new();
        for (step, engine) in needs {
            if is_large && !step.is_large() && self.kept().large.is_none() {
                self.wait_for_large(scheduler).await?;
            }
            places.insert(step, engine.acquire_owned().await?);
        }
        self.kept().places = Some(Arc::new(places));
        Ok(())
    }
    /// The job reduces no more for now, and others can need its places.
    pub fn leave_engine(&self) {
        self.kept().places = None;
    }
    /// Whether other jobs can wait for a place that this one has.
    pub fn has_places(&self) -> bool {
        let kept = self.kept();
        kept.places.is_some() || kept.large.is_some()
    }
    /// The job ended, or waits for another one. It needs none of its places.
    pub fn leave_all(&self) {
        let mut kept = self.kept();
        (kept.places, kept.large) = (None, None);
    }
    /// Forget the answers. The job keeps its place among the large ones.
    pub fn clear(&self) {
        let mut kept = self.kept();
        let large = kept.large.take();
        *kept = Kept {
            large,
            ..Kept::default()
        };
    }
    /// Whether the job stopped because an answer is missing.
    pub fn asks(&self) -> bool {
        self.kept().run.asks()
    }
    /// Get the answers. A failure is the one of the next attempt, unless the
    /// other computer is away. The result is how long to wait then.
    pub async fn ask(&self) -> Option<(String, Duration)> {
        let mut run = std::mem::take(&mut self.kept().run);
        let asked = run.ask().await;
        let mut kept = self.kept();
        match asked {
            Ok(()) => kept.run = run,
            Err(ModelError::Away { cause, pause }) => return Some((cause, pause)),
            Err(error) => kept.failed = Some(error),
        }
        None
    }
}

/// Whether the computer of a model does not answer.
pub(crate) fn is_away(error: &anyhow::Error) -> bool {
    matches!(error.downcast_ref(), Some(ModelError::Away { .. }))
}
/// What a client gets. The cause stays inside, so [`crate::is_outage`] finds it.
fn busy(away: ModelError) -> anyhow::Error {
    anyhow::Error::from(away).context(Fault::SERVER_BUSY.because(
        "The companion that runs the model of this document does not answer now. Try it again later",
    ))
}

impl Reactor {
    /// Reducers and package hosts are synchronous. Run them away from network
    /// and storage tasks, even on a single-threaded runtime. The permit follows
    /// a cancelled request until its work actually ends.
    ///
    /// The work can run several times, so it changes nothing outside. In a job,
    /// this can fail before the job has its answers, and the job then runs
    /// again.
    pub async fn compute<T: Send + 'static>(
        &self,
        work: impl Fn() -> Result<T> + Send + Sync + 'static,
    ) -> Result<T> {
        self.compute_for(None, work).await
    }
    /// The same with the reducer of this type of document. If one engine runs
    /// it, the engines do not get all the places.
    pub async fn compute_for<T: Send + 'static>(
        &self,
        document_type: Option<&str>,
        work: impl Fn() -> Result<T> + Send + Sync + 'static,
    ) -> Result<T> {
        let work = Arc::new(work);
        let registry = self.registry();
        let model = document_type.and_then(|name| registry.latest(name));
        let engine = model.and_then(|model| model.engine());
        if let Some(answers) = &self.3 {
            let mut place = None;
            if let Some(engine) = engine {
                place = answers.enter(&self.0.scheduler, engine);
                ensure!(place.is_some(), "the job waits for the engine of its model");
            }
            let mut run = {
                let mut kept = answers.kept();
                if let Some(error) = kept.failed.take() {
                    return Err(error.into());
                }
                std::mem::take(&mut kept.run)
            };
            let result;
            (run, result) = self.reduce(run, place, &work).await?;
            let asks = run.asks();
            answers.kept().run = run;
            ensure!(!asks, "the job waits for its model");
            return result;
        }
        let mut run = Run::default();
        let mut place = None;
        let held = Held::now();
        loop {
            let mut turn = vec![];
            if let Some(engine) = engine {
                for places in self.0.scheduler.steps(engine, false).into_values() {
                    turn.push(places.acquire_owned().await?);
                }
            }
            let result;
            (run, result) = self.reduce(run, Some(turn), &work).await?;
            if !run.asks() {
                return result;
            }
            // The others can load their documents meanwhile.
            if let Some(held) = &held {
                held.leave().await;
            }
            if place.is_none() {
                place = self.0.waiting.now();
            }
            if place.is_none() {
                // The question has the whole state, so it does not wait here. The
                // work asks it again.
                run = Run::default();
                let turn = ph_rt::time::timeout(TURN, self.0.waiting.turn()).await;
                let turn = turn.map_err(|_| {
                    let cause = "too many documents wait for their models".to_owned();
                    busy(ModelError::Away { cause, pause: TURN })
                })?;
                place = Some(turn?);
                if let Some(held) = &held {
                    held.come_back(self).await;
                }
                continue;
            }
            run.ask().await.map_err(|error| match error {
                ModelError::Away { .. } => {
                    tracing::warn!("a read waits for the companion of its model: {error}");
                    busy(error)
                }
                error => anyhow::Error::from(error),
            })?;
            if let Some(held) = &held {
                held.come_back(self).await;
            }
            run.begin();
        }
    }
    async fn reduce<T: Send + 'static>(
        &self,
        mut run: Run,
        place: Option<impl Send + 'static>,
        work: &Arc<impl Fn() -> Result<T> + Send + Sync + 'static>,
    ) -> Result<(Run, Result<T>)> {
        let ticket = match ph_rt::in_runtime() {
            true => Some(self.0.scheduler.reduction().await?),
            false => None,
        };
        let work = work.clone();
        let reduce = move || {
            let _tickets = (ticket, place);
            let result = run.go(|| work());
            (run, result)
        };
        match ph_rt::in_runtime() {
            true => Ok(ph_rt::spawn_blocking(reduce).await?),
            false => Ok(reduce()),
        }
    }
}
