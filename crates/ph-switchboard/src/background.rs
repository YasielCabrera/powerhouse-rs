use anyhow::Result;
use ph_extensions::{CancellationToken, Task};
use ph_rt::duty::{Budget, Duty, Next};
use ph_runtime::PeerSession;
use std::time::Duration;
use tokio::sync::watch;

/// Finishes what an outage of the store interrupted.
pub(crate) struct Resume {
    pub host: ph_api::Host,
    pub regained: watch::Receiver<u64>,
}
#[ph_rt::async_trait]
impl Task for Resume {
    fn name(&self) -> &str {
        "powerhouse/store-outages"
    }
    async fn run(&self, stop: CancellationToken) -> Result<()> {
        // After a failure the supervisor runs this again, and the clone still
        // has the outage that it did not finish.
        let mut regained = self.regained.clone();
        while let Some(Ok(())) = stop.run_until_cancelled(regained.changed()).await {
            self.host.resume().await?;
        }
        Ok(())
    }
}

pub(crate) struct Follower {
    pub session: PeerSession,
    pub interval: Duration,
}
#[ph_rt::async_trait]
impl Duty for Follower {
    fn name(&self) -> &str {
        &self.session.remote.name
    }
    async fn pass(&self, budget: &Budget) -> Result<Next> {
        let limit = Duration::from_secs(60);
        let report = self.session.sync_within(limit, budget).await?;
        tracing::debug!(channel=%self.session.remote.id,pushed=report.pushed,applied=report.applied,pending=report.pending,attachments_pending=report.attachments.pending,attachments_failed=report.attachments.failed,"replication cycle");
        if report.paused {
            return Ok(Next::Now);
        }
        Ok(Next::after(self.interval))
    }
    async fn close(&self) -> Result<()> {
        self.session.stop().await;
        Ok(())
    }
}
