use anyhow::Result;
use ph_extensions::{CancellationToken, Task, async_trait};
use ph_runtime::PeerSession;
use std::time::Duration;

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
        while !stop.is_cancelled() {
            self.0.sweep().await?;
            tokio::select! {_=stop.cancelled()=>break,_=tokio::time::sleep(Duration::from_secs(60))=>{}}
        }
        Ok(())
    }
}
