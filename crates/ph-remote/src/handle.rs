use super::{Client, Document, DocumentKey, Job};
use anyhow::{Result, ensure};
use std::time::Duration;

async fn sleep(duration: Duration) {
    #[cfg(not(target_arch = "wasm32"))]
    tokio::time::sleep(duration).await;
    #[cfg(target_arch = "wasm32")]
    gloo_timers::future::TimeoutFuture::new(duration.as_millis().min(i32::MAX as u128) as u32)
        .await;
}
impl Client {
    /// Observation is safe to resume by ID after cancellation. Only the job
    /// query is retried. An uncertain write must never be resubmitted here.
    pub(crate) async fn observe(&self, id: &str, timeout: Duration, readable: bool) -> Result<Job> {
        let observer = async {
            let mut delay = Duration::from_millis(10);
            loop {
                let job = self.job(id).await?;
                ensure!(job.id == id, "job identity changed");
                match job.status.as_str() {
                    "FAILED" | "READ_READY" | "COMPLETED" => return Ok(job),
                    "WRITE_READY" if !readable => return Ok(job),
                    "PENDING" | "RUNNING" | "WRITE_READY" => (),
                    _ => anyhow::bail!("unrecognized job status {}", job.status),
                }
                sleep(delay).await;
                delay = (delay * 2).min(Duration::from_millis(500));
            }
        };
        let deadline = sleep(timeout);
        futures::pin_mut!(observer, deadline);
        match futures::future::select(observer, deadline).await {
            futures::future::Either::Left((result, _)) => result,
            _ => anyhow::bail!("job observation timed out: {id}"),
        }
    }
}
impl Job {
    /// An error if the job failed or an action had no effect.
    pub fn ensure_applied(&self) -> Result<()> {
        ensure!(
            matches!(
                self.status.as_str(),
                "WRITE_READY" | "READ_READY" | "COMPLETED"
            ) && self.error.is_none()
                && self
                    .result
                    .as_ref()
                    .is_none_or(|v| v["allApplied"] != false),
            "{}: {} (job {})",
            self.error_name
                .as_deref()
                .unwrap_or("OperationRejectedError"),
            self.error
                .as_deref()
                .unwrap_or("one or more actions could not be applied"),
            self.id
        );
        Ok(())
    }
}

/// The accepted job and its canonical document branch. A caller can keep
/// the serialized job ID to resume after closing the application.
#[derive(Clone)]
pub struct WriteHandle {
    pub(crate) client: Client,
    pub(crate) timeout: Duration,
    /// The ID and the branch of the document.
    pub key: DocumentKey,
    /// The job, as the server accepted it.
    pub accepted: Job,
}

impl WriteHandle {
    /// The ID of the job.
    pub fn id(&self) -> &str {
        &self.accepted.id
    }
    async fn wait(&self, readable: bool) -> Result<Job> {
        let job = self
            .client
            .observe(self.id(), self.timeout, readable)
            .await?;
        ensure!(
            job.document_id == self.key.document_id,
            "unexpected job document"
        );
        Ok(job)
    }
    /// Wait until the job is stored.
    pub async fn written(&self) -> Result<Job> {
        self.wait(false).await
    }
    /// Wait until reads have the result of the job.
    pub async fn readable(&self) -> Result<Job> {
        self.wait(true).await
    }
    /// Wait, and read the document. A refused action is an error.
    pub async fn document(&self) -> Result<Document> {
        let job = self.readable().await?;
        job.ensure_applied()?;
        let doc = self
            .client
            .read(&self.key, None, Some(&job.consistency_token))
            .await?
            .document;
        ensure!(
            doc.id == self.key.document_id,
            "unexpected read-back identity"
        );
        Ok(doc)
    }
}
