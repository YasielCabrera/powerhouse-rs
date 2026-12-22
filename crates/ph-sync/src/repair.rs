//! Administrative actions on a single durable channel. A repair never marks
//! an unprocessed inbox page as acknowledged or changes the channel owner.
use crate::{ChannelInfo, INBOX, Manifest, Role, SyncManager};
use anyhow::{Result, ensure};
use ph_store::Commit;

#[derive(Debug, Clone)]
pub enum Repair<'a> {
    Retry(&'a str),
    ClearDiagnostic(&'a str),
    Rebuild,
}

impl SyncManager {
    pub async fn set_peer_manifest(
        &self,
        role: Role,
        id: &str,
        manifest: Option<Manifest>,
    ) -> Result<()> {
        let _lock = self.lock(&role.key(id)).await;
        let mut ch = self.load(role, id).await?;
        ch.negotiate(manifest)?;
        self.save(&mut ch, Commit::default()).await
    }
    /// Retry only from the journal. A report received from a remote does not
    /// contain its rejected input, and that remote owns the actual retry.
    pub async fn repair(&self, role: Role, id: &str, action: Repair<'_>) -> Result<ChannelInfo> {
        let key = role.key(id);
        let _lock = self.lock(&key).await;
        let mut ch = self.load(role, id).await?;
        if let Repair::Retry(job) | Repair::ClearDiagnostic(job) = action {
            ensure!(
                ch.dead_letters.iter().any(|d| d.job_id == job),
                "DeadLetterNotFound"
            );
        }
        match action {
            Repair::Retry(job) => {
                ensure!(self.resume_inbox(&mut ch).await?, "RemoteRepairRequired");
                ensure!(
                    !ch.dead_letters.iter().any(|d| d.job_id == job),
                    "RemoteRepairRequired"
                );
            }
            Repair::ClearDiagnostic(job) => {
                let staged = self.reactor.store().get(INBOX, &key).await?;
                ensure!(staged.value.is_none(), "UnprocessedInbox");
                ch.dead_letters.retain(|d| d.job_id != job);
                let mut batch = Commit::default();
                batch.guard(INBOX, &key, staged.revision);
                self.save(&mut ch, batch).await?;
            }
            Repair::Rebuild => {
                self.resume_inbox(&mut ch).await?;
                // Re-enumerate currently authorized rows. Existing unacked
                // pointers stay durable until the replacement scan commits.
                ch.catch_up
                    .extend(ch.visible.keys().map(|id| (id.clone(), 0)));
                // Retain durable refusals, marker acknowledgements and
                // previously visible tombstones across retries.
                self.save(&mut ch, Commit::default()).await?;
            }
        }
        Ok(ch.info())
    }
}
