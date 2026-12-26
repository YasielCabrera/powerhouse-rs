//! What an operator can measure. The names and labels are those of TypeScript.
use crate::{Engine, Result, Run, Status, WaitKind};
use ph_rt::time::{Duration, Instant};
use ph_sdk::reactor::{Observation, notify};

/// The runs of this store by what they do now.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RunCounts {
    pub in_flight: usize,
    /// Until there is a free place.
    pub waiting: usize,
    /// For an answer, for a time or for the next attempt.
    pub suspended: usize,
}

/// The part of a run that is measured: from its start or from the end of a
/// pause to the next pause or to its end.
pub(crate) struct Leg {
    trigger: String,
    started_at: u64,
}
impl Leg {
    /// None for a test of one step, which is not a run of the workflow.
    pub fn of(run: &Run) -> Option<Self> {
        if run.test_step.is_some() {
            return None;
        }
        let resumed = run
            .waitpoints
            .iter()
            .filter(|wait| wait.kind != WaitKind::Retry)
            .filter_map(|wait| wait.resolved_at)
            .max();
        Some(match resumed {
            Some(at) if run.leg > 0 => Self {
                trigger: "resume".into(),
                started_at: at,
            },
            _ => Self {
                trigger: run.trigger_kind.clone(),
                started_at: run.fired_at,
            },
        })
    }
}
impl Status {
    pub fn name(self) -> &'static str {
        match self {
            Self::Pending => "PENDING",
            Self::Running => "RUNNING",
            Self::Waiting => "WAITING",
            Self::Succeeded => "SUCCEEDED",
            Self::Failed => "FAILED",
            Self::Cancelled => "CANCELLED",
        }
    }
}
impl Engine {
    pub(crate) fn observe(&self, event: Observation<'_>) {
        if let Some(observer) = &self.observer {
            notify(observer.as_ref(), event);
        }
    }
    pub(crate) async fn phase<T>(
        &self,
        phase: &'static str,
        work: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        let started = Instant::now();
        let result = work.await;
        let duration = started.elapsed();
        self.observe(Observation::WorkflowPhase { phase, duration });
        result
    }
    pub(crate) fn leg_ended(&self, leg: Option<Leg>, status: Status, now: u64) {
        if let Some(leg) = leg {
            self.observe(Observation::WorkflowRun {
                status: status.name(),
                trigger: &leg.trigger,
                duration: Duration::from_millis(now.saturating_sub(leg.started_at)),
            });
        }
    }
    /// Count a firing that starts no run because of who asks, or because of
    /// the workflow. An error of the store says nothing about either.
    pub(crate) async fn count_refusal<T>(
        &self,
        trigger: &str,
        check: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        let started = Instant::now();
        let result = check.await;
        if let Err(error) = &result
            && !error.is::<ph_store::StoreError>()
        {
            self.observe(Observation::WorkflowRun {
                status: "REFUSED",
                trigger,
                duration: started.elapsed(),
            });
        }
        result
    }
    pub async fn counts(&self) -> Result<RunCounts> {
        let (_, pool) = self.stored_pool().await?;
        Ok(pool.counts())
    }
}
