//! The time that a stop can take.
use anyhow::{Result, anyhow};
use ph_rt::time::{Instant, timeout};
use std::time::Duration;

/// After the work has ended, the packages clean up, their databases write
/// their files, and the store takes the last writes.
const CLOSING: Duration = Duration::from_secs(8);

/// All parts of a stop share it, so parts that hang do not add up.
#[derive(Clone, Copy)]
pub(crate) struct Deadline {
    work: Instant,
    end: Instant,
}
impl Deadline {
    /// `drain` is for the work that runs now.
    pub fn after(drain: Duration) -> Self {
        let work = Instant::now() + drain;
        let end = work + CLOSING;
        Self { work, end }
    }
    /// The time that is left for the work, but at least a second. A part that
    /// used the time must not break off another one that is idle.
    pub fn work(&self) -> Duration {
        let left = self.work.saturating_duration_since(Instant::now());
        left.max(Duration::from_secs(1))
    }
    /// The time that is left for everything.
    pub fn rest(&self) -> Duration {
        self.end.saturating_duration_since(Instant::now())
    }
    /// End these parts at the same time. One that needs longer is given up,
    /// and its process ends with it.
    pub async fn all<F>(&self, kind: &str, parts: Vec<F>) -> Result<()>
    where
        F: Future<Output = Result<()>>,
    {
        let ends = parts.into_iter().map(|part| async move {
            let ended = timeout(self.rest(), part).await;
            ended.unwrap_or_else(|_| Err(anyhow!("{kind} did not stop in time")))
        });
        let ends = futures::future::join_all(ends).await;
        ends.into_iter().collect()
    }
}
