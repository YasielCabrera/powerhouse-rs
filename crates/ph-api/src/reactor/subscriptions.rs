use super::*;
use futures::{Stream, StreamExt};
use ph_reactor::{Event, Job, JobStatus};
use ph_sdk::{ChangeFeed, ChangeSearch, DocumentChange};
use std::time::Duration;
use tokio::sync::broadcast::{Receiver, error::RecvError};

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
    /// The events of such a subscription before [`Self::change`] reads the store
    /// for them.
    pub fn change_events(&self) -> Result<impl Stream<Item = Result<Event>> + Send + use<>> {
        self.valid()?;
        Ok(ph_sdk::change_events(self.view.reactor()))
    }
    /// What this principal sees of an event now.
    pub async fn change(
        &self,
        search: &ChangeSearch,
        event: Event,
    ) -> Result<Option<DocumentChange>> {
        let change = ph_sdk::project_change(&self.view, search, event).await?;
        self.valid()?;
        Ok(change)
    }
}

/// A client reads what the job made when its status is final. The status
/// `WRITE_READY` is not: queries can still have the state before.
fn is_final(status: JobStatus) -> bool {
    matches!(status, JobStatus::ReadReady | JobStatus::Failed)
}
fn job_change(job: &Job, status: JobStatus) -> Value {
    json!({"jobId":job.id,"status":status,"error":job.error,"result":job.result})
}
/// The status of the job now, and then each later one until the final one.
/// A caller who may not read the document gets nothing.
fn job_changes(ctx: RequestContext, job_id: String) -> Events {
    // Another server can run the job, and it tells nobody about a job that
    // waits or fails. So this looks at the receipt.
    const LOOK: Duration = Duration::from_millis(250);
    // A new document can become readable after the last event of its job. But
    // most jobs that nobody sees for a while do not exist or stay hidden, so
    // each pause is longer than the one before.
    const UNSEEN: Duration = Duration::from_secs(1);
    const LONGEST: Duration = Duration::from_secs(5);
    let shared = ctx.host.reactor.store().shared().is_some();
    let first = if shared { LOOK } else { UNSEEN };
    // Before the job is read, so that no change between both is lost.
    let mut changes = ctx.host.reactor.subscribe();
    Box::pin(async_stream::try_stream! {
        let mut last: Option<JobStatus> = None;
        let mut change = None;
        let mut pause = first;
        loop {
            ctx.valid()?;
            let job = ctx.view.job(&job_id).await?;
            if let Some(job) = job.filter(|job| ctx.can_follow(job)) {
                let status = change.unwrap_or(job.status);
                // The read can be ahead of the changes that wait here, and a
                // job that is tried again waits a second time.
                if last.is_none_or(|last| (last as u8) < status as u8) {
                    last = Some(status);
                    yield job_change(&job, status);
                    if is_final(status) {
                        break;
                    }
                }
            }
            let next = next_status(&mut changes, &job_id);
            change = match last {
                Some(_) if shared => {
                    ph_rt::time::sleep(LOOK).await;
                    None
                }
                Some(_) => next.await?,
                None => {
                    let next = ph_rt::time::timeout(pause, next).await;
                    let next = next.unwrap_or(Ok(None))?;
                    pause = match next {
                        Some(_) => first,
                        None => LONGEST.min(pause * 2),
                    };
                    next
                }
            };
        }
    })
}
async fn next_status(changes: &mut Receiver<Event>, job_id: &str) -> Result<Option<JobStatus>> {
    loop {
        match changes.recv().await {
            Ok(Event::Job { id, status, .. }) if id == job_id => return Ok(Some(status)),
            Ok(_) => {}
            // The caller keeps the sender alive.
            Err(RecvError::Closed) => std::future::pending().await,
            Err(RecvError::Lagged(_)) => return Err(Fault::lagged().into()),
        }
    }
}

pub(super) async fn subscribe(ctx: RequestContext, req: FieldRequest) -> Result<Events> {
    if req.field == "jobChanges" {
        let job_id = id(&req.arguments, &["jobId"])?.to_owned();
        return Ok(job_changes(ctx, job_id));
    }
    let filter = search(&req.arguments)?;
    let mut changes = ctx.changes(ChangeSearch {
        branch: filter.branch,
        scopes: filter.scopes,
        document_type: filter.document_type.clone(),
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
            yield object([
                ("type", json!(event.kind)),
                ("documents", event.documents.into_iter().map(gql_document).collect()),
                ("context", json!(event.context)),
            ]);
        }
    }))
}
