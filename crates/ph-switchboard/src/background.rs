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

/// Goes on with what the channels of peers left at the end of the last server:
/// a page that arrived, and the documents that wait for a model or an access.
/// A channel that a peer uses first resumes its page by itself.
pub(crate) struct Channels {
    sync: ph_sync::SyncManager,
    /// The last channel, or `None` at the end.
    place: tokio::sync::Mutex<Option<Option<String>>>,
}
impl Channels {
    pub fn new(sync: ph_sync::SyncManager) -> Self {
        let place = tokio::sync::Mutex::new(Some(None));
        Self { sync, place }
    }
}
#[ph_rt::async_trait]
impl Duty for Channels {
    fn name(&self) -> &str {
        "powerhouse/channels"
    }
    async fn pass(&self, budget: &Budget) -> Result<Next> {
        let mut place = self.place.lock().await;
        while let Some(after) = &mut *place {
            let rows = budget.page(512);
            let page = self.sync.recover_channels_page(after, rows).await?;
            if page.is_none() {
                *place = None;
                break;
            }
            budget.item();
            budget.rows(rows as usize);
            if budget.spent() {
                return Ok(Next::Now);
            }
        }
        Ok(Next::Change(None))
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
