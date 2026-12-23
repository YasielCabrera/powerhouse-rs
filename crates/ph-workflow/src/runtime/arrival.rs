//! A document that somebody made on another server, and asks about here before
//! it synchronized.
use super::*;
use tokio::time::Instant;

/// As in TypeScript.
const LIMIT: Duration = Duration::from_secs(10);
const PAUSE: Duration = Duration::from_millis(200);

fn syncing() -> Fault {
    Fault::WORKFLOW_SYNCING.because("Workflow is still syncing; try again in a moment")
}

impl RuntimeGraph {
    fn end(&self) -> Instant {
        Instant::now()
            + self
                .options
                .wait_limit
                .map_or(LIMIT, |limit| limit.min(LIMIT))
    }
    /// Whether no document has this ID yet. A deleted one is not on its way.
    async fn is_absent(&self, id: &str) -> Result<bool> {
        match &self.engine.documents {
            Some(docs) if docs.covers(id) => docs.is_absent(id).await,
            _ => Ok(false),
        }
    }
    /// The next look, or the end of the wait.
    pub(super) async fn pause(
        &self,
        ctx: &RequestContext,
        end: Instant,
        pause: Duration,
    ) -> Result<bool> {
        let next = Instant::now() + pause;
        tokio::select! {
            _ = self.options.shutdown.cancelled() => return Ok(false),
            _ = tokio::time::sleep_until(next.min(end)) => {}
        }
        // The caller can lose the access to the server in the meantime.
        ctx.valid()?;
        Ok(next < end)
    }
    /// Wait for a workflow document that is not here yet, if the caller can
    /// read the drive that it belongs to. Whether the caller can read it then.
    pub(super) async fn arrives(
        &self,
        ctx: &RequestContext,
        id: &str,
        drive: &str,
    ) -> Result<bool> {
        let known = ctx.is_document(drive).await? && ctx.can_open(drive).await?;
        if !known || !self.is_absent(id).await? {
            return Ok(false);
        }
        let end = self.end();
        let mut absent = true;
        while self.pause(ctx, end, PAUSE).await? {
            absent = absent && self.is_absent(id).await?;
            // Its permissions can arrive after the document.
            if !absent && ctx.can_open(id).await? {
                self.engine.follow().await?;
                return Ok(self.engine.is_known(id));
            }
        }
        ensure!(!absent, syncing());
        Ok(false)
    }
    /// An editor stores a secret right after it made the document of it.
    pub(super) async fn owner_arrives(&self, ctx: &RequestContext, id: &str) -> Result<()> {
        let end = self.end();
        while self.is_absent(id).await? {
            ensure!(self.pause(ctx, end, PAUSE).await?, syncing());
        }
        Ok(())
    }
}
