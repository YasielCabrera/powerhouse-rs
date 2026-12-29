//! Administrative actions on a single durable channel. A repair never changes
//! the channel owner.
use crate::quarantine::Remedy;
use crate::{ChannelInfo, Manifest, Role, SyncManager};
use anyhow::{Context, Result, bail, ensure};
use ph_store::Commit;

#[derive(Debug, Clone)]
pub enum Repair<'a> {
    /// Apply the waiting operations of a dead letter, then the later ones of
    /// its document. Or send a document again that the peer refused.
    Retry(&'a str),
    /// Drop the waiting operations of a dead letter and continue after them.
    ClearDiagnostic(&'a str),
    /// Retry every document and send all documents again.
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
    /// A report received from a remote does not contain its rejected input, and
    /// that remote owns the actual retry.
    pub async fn repair(&self, role: Role, id: &str, action: Repair<'_>) -> Result<ChannelInfo> {
        let key = role.key(id);
        let _lock = self.lock(&key).await;
        let mut ch = self.load(role, id).await?;
        self.settle(&mut ch, false).await?;
        // A repair makes room for a page that waits for it.
        if !self.crowds.has(&key) {
            self.settled(&ch)?;
        }
        match action {
            Repair::Retry(job) | Repair::ClearDiagnostic(job) => {
                let letter = ch.dead_letters.iter().find(|d| d.job_id == job);
                let letter = letter.context("DeadLetterNotFound")?.clone();
                let document = letter.document_id.as_str();
                let retry = matches!(action, Repair::Retry(_));
                match ch.remedy(&letter) {
                    Remedy::Send => {
                        if !ch.wait_again(document) {
                            ch.offer_document(document);
                        }
                    }
                    Remedy::Apply if !retry => self.skip(&mut ch, document).await?,
                    Remedy::Apply => {
                        let asked = self.ask(&ch, &[document.to_owned()]).await?;
                        let asked = ch.unknown_signer(document).map(|_| &asked);
                        if !self.release_now(&mut ch, document, asked).await? {
                            let letter =
                                ch.dead_letters.iter().rfind(|d| d.document_id == document);
                            let reason = letter.map_or("unknown", |d| d.error.as_str());
                            bail!("DeadLetterRetryError: {reason}");
                        }
                    }
                    Remedy::Report => {
                        ensure!(
                            !retry || letter.error_type != crate::quarantine::SIGNATURE,
                            "DeadLetterRetryError: the operation was dropped, and its author must send it again"
                        );
                        ensure!(!retry, "RemoteRepairRequired");
                        ch.dead_letters.retain(|d| d.job_id != job);
                    }
                }
            }
            Repair::Rebuild => {
                ch.settle_older_copy();
                ch.send_taken_again();
                ch.offer_markers_again();
                self.retry_documents(&mut ch).await?;
                // Re-enumerate currently authorized rows. Existing unacked
                // pointers stay durable until the replacement scan commits.
                // Durable refusals, marker acknowledgements and previously
                // visible tombstones stay across retries.
                ch.catch_up
                    .extend(ch.visible.keys().map(|id| (id.clone(), 0)));
            }
        }
        self.save(&mut ch, Commit::default()).await?;
        self.crowds.forget(&key);
        // This ends the pause of a follower.
        self.reactor.growth().tell();
        Ok(ch.info())
    }
}
