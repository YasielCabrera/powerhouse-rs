use anyhow::Result;
use ph_api::Lagging;
use ph_extensions::{CancellationToken, Runner, Task};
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
/// A channel that a peer uses first resumes its page by itself. Where the host
/// has little memory, this also applies each large push, one step at a time.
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
    async fn woken(&self) {
        self.sync.step_waits().await;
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
        while let Some(rows) = self.sync.apply_step().await? {
            budget.item();
            budget.rows(rows);
            if budget.spent() {
                return Ok(Next::Now);
            }
        }
        Ok(Next::Change(None))
    }
}

/// A processor with fewer entries left is not worth a word. It needs less than
/// a second for them, and on a busy server there are always some.
const FEW: u64 = 1000;

/// The processors that have much to catch up, or that fail.
pub(crate) async fn lagging(reactor: ph_sdk::Reactor, runners: Vec<Runner>) -> Vec<Lagging> {
    let Ok(head) = reactor.store().head().await else {
        return vec![];
    };
    let mut found = vec![];
    for runner in runners {
        let processor = runner.name().to_owned();
        let Ok(records) = runner.records().await else {
            // For example, its checkpoint is from another revision of it.
            let entries = head;
            let failing = true;
            found.push(Lagging {
                processor,
                entries,
                failing,
            });
            continue;
        };
        let lowest = records.iter().map(|r| r.ordinal).min();
        let entries = head.saturating_sub(lowest.unwrap_or_default());
        let failing = records.iter().any(|r| r.error.is_some());
        if entries > FEW || entries > 0 && failing {
            found.push(Lagging {
                processor,
                entries,
                failing,
            });
        }
    }
    found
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
