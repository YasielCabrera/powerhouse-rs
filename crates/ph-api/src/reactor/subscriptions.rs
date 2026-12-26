use super::*;
use futures::StreamExt;
use ph_reactor::Event;
use ph_sdk::{ChangeFeed, ChangeSearch};
use tokio::sync::broadcast::error::RecvError;

impl RequestContext {
    /// Open an event-only read subscription for this principal. A package
    /// cannot replace the caller by passing a subject in its view filter.
    pub fn changes(&self, search: ChangeSearch) -> Result<ChangeFeed> {
        self.valid()?;
        let ctx = self.clone();
        let mut feed = ph_sdk::document_changes(ctx.view.clone(), search);
        Ok(Box::pin(async_stream::try_stream! {
            while let Some(event) = feed.next().await {
                ctx.valid()?;
                yield event?;
            }
        }))
    }
}

/// Another server can run the job, and it tells nobody about a job that waits
/// or fails. So this looks at the receipt.
fn job_elsewhere(ctx: RequestContext, id: String) -> Events {
    const LOOK: std::time::Duration = std::time::Duration::from_millis(250);
    Box::pin(async_stream::try_stream! {
        let mut last = None;
        loop {
            ctx.valid()?;
            let job = ctx.view.job(&id).await?;
            let news = job.filter(|job| ctx.can_read(&job.document_id) && last != Some(job.status));
            if let Some(job) = news {
                last = Some(job.status);
                yield json!({"jobId":id,"status":job.status,"error":job.error,"result":job.result});
                if job.status.finished() {
                    // The stream stays open, as without other servers.
                    std::future::pending::<()>().await;
                }
            }
            ph_rt::time::sleep(LOOK).await;
        }
    })
}

pub(super) async fn subscribe(ctx: RequestContext, req: FieldRequest) -> Result<Events> {
    if req.field == "jobChanges" {
        let job_id = id(&req.arguments, &["jobId"])?.to_owned();
        if ctx.host.reactor.store().shared().is_some() {
            return Ok(job_elsewhere(ctx, job_id));
        }
        let mut rx = ctx.host.reactor.subscribe();
        return Ok(Box::pin(async_stream::try_stream! {
            loop {
                let next = match rx.recv().await {
                    Ok(event) => event,
                    Err(RecvError::Closed) => break,
                    Err(RecvError::Lagged(_)) => Err(Fault::lagged())?,
                };
                ctx.valid()?;
                let Event::Job { id, key, status } = next else { continue };
                if id != job_id || !ctx.can_read(&key.document_id) { continue }
                if let Some(job) = ctx.view.job(&id).await? {
                    yield json!({"jobId":id,"status":status,"error":job.error,"result":job.result});
                }
            }
        }));
    }
    let filter = search(&req.arguments)?;
    let mut changes = ctx.changes(ChangeSearch {
        branch: filter.branch,
        scopes: filter.scopes,
        ..Default::default()
    })?;
    Ok(Box::pin(async_stream::try_stream! {
        while let Some(event) = changes.next().await {
            let event = event?;
            // The Reactor subgraph filters the already authorized feed. A
            // type filter only matches events that contain a document. A
            // parent filter only matches a relationship context.
            if filter.document_type.as_ref().is_some_and(|ty| !event.documents.iter().any(|doc| &doc.header.document_type == ty)) {
                continue;
            }
            if filter.parent_id.is_some() && event.context.as_ref().and_then(|c| c.parent_id.as_ref()) != filter.parent_id.as_ref() {
                continue;
            }
            let documents = event.documents.iter().map(gql_document).collect::<Vec<_>>();
            yield json!({"type":event.kind,"documents":documents,"context":event.context});
        }
    }))
}
