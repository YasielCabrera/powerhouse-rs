//! Work with models that another computer runs. Such a model answers later, so
//! the work ends without a result, waits for the answers and starts again. See
//! [`ph_model::run`].
use crate::{Reactor, loads::Held};
use anyhow::{Result, ensure};
use ph_model::{ModelError, run::Run};
use ph_wire::Fault;
use std::{
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};
use tokio::sync::{Semaphore, SemaphorePermit};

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
}
impl Answers {
    fn kept(&self) -> MutexGuard<'_, Kept> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
    /// The job starts from its beginning.
    pub fn begin(&self) {
        self.kept().run.begin();
    }
    /// Another job begins.
    pub fn clear(&self) {
        *self.kept() = Kept::default();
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
        let work = Arc::new(work);
        if let Some(answers) = &self.3 {
            let mut run = {
                let mut kept = answers.kept();
                if let Some(error) = kept.failed.take() {
                    return Err(error.into());
                }
                std::mem::take(&mut kept.run)
            };
            let result;
            (run, result) = self.reduce(run, &work).await?;
            let asks = run.asks();
            answers.kept().run = run;
            ensure!(!asks, "the job waits for its model");
            return result;
        }
        let mut run = Run::default();
        let mut place = None;
        let held = Held::now();
        loop {
            let result;
            (run, result) = self.reduce(run, &work).await?;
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
        work: &Arc<impl Fn() -> Result<T> + Send + Sync + 'static>,
    ) -> Result<(Run, Result<T>)> {
        let ticket = match ph_rt::in_runtime() {
            true => Some(self.0.scheduler.reduction().await?),
            false => None,
        };
        let work = work.clone();
        let reduce = move || {
            let _ticket = ticket;
            let result = run.go(|| work());
            (run, result)
        };
        match ph_rt::in_runtime() {
            true => Ok(ph_rt::spawn_blocking(reduce).await?),
            false => Ok(reduce()),
        }
    }
}
