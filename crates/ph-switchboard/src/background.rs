use anyhow::Result;
use futures::FutureExt;
use ph_extensions::{CancellationToken, Task, async_trait};
use ph_runtime::PeerSession;
use std::time::Duration;
use tokio::{sync::watch, time::MissedTickBehavior};

/// Finishes what an outage of the store interrupted.
pub(crate) struct Resume {
    pub host: ph_api::Host,
    pub regained: watch::Receiver<u64>,
}
#[async_trait]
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
#[async_trait]
impl Task for Follower {
    fn name(&self) -> &str {
        &self.session.remote.name
    }
    async fn run(&self, stop: CancellationToken) -> Result<()> {
        while !stop.is_cancelled() {
            let report = tokio::select! {
                result=self.session.sync(Duration::from_secs(60))=>result?,
                _=stop.cancelled()=>break
            };
            tracing::debug!(channel=%self.session.remote.id,pushed=report.pushed,applied=report.applied,pending=report.pending,attachments_pending=report.attachments.pending,attachments_failed=report.attachments.failed,"replication cycle");
            tokio::select! {_=stop.cancelled()=>break,_=tokio::time::sleep(self.interval)=>{}}
        }
        self.session.stop().await;
        Ok(())
    }
}
pub(crate) struct Sweeper(pub ph_attachments::Service);
#[async_trait]
impl Task for Sweeper {
    fn name(&self) -> &str {
        "powerhouse/attachments"
    }
    async fn run(&self, stop: CancellationToken) -> Result<()> {
        let mut unused = tokio::time::interval(Duration::from_secs(60 * 60));
        unused.set_missed_tick_behavior(MissedTickBehavior::Delay);
        while !stop.is_cancelled() {
            self.0.sweep().await?;
            if unused.tick().now_or_never().is_some() {
                let removal = self.0.remove_unused();
                match stop.run_until_cancelled(removal).await {
                    Some(Err(error)) => {
                        let reason = ph_wire::reason(&error);
                        tracing::warn!("unused attachments were not removed: {reason}");
                    }
                    Some(Ok(Some(_))) => {}
                    // Files can be closed until that removal ends.
                    Some(Ok(None)) => unused.reset_immediately(),
                    None => break,
                }
            }
            tokio::select! {_=stop.cancelled()=>break,_=tokio::time::sleep(Duration::from_secs(60))=>{}}
        }
        Ok(())
    }
}
