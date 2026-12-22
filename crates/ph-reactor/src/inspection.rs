//! Administrative snapshots. Do not pass action bodies, identity bindings,
//! derived state or raw storage errors through these reports.
use crate::{
    Document, DocumentKey, INPUT, JobStatus, QUEUE, Reactor, VIEW,
    admission::{Input, check_signature},
    jobs::Queue,
};
use anyhow::{Context, Result, bail};
use ph_store::{Commit, StoreError};
use serde::Serialize;
use serde_json::{Value, json};

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct QueueEntry {
    pub id: String,
    pub kind: &'static str,
    pub document_id: String,
    pub branch: String,
    pub scope: String,
    pub status: JobStatus,
    pub action_count: usize,
    pub operation_count: usize,
    pub retry_count: usize,
}

#[derive(Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct QueueState {
    pub is_paused: bool,
    pub total_pending: usize,
    pub total_executing: usize,
    pub pending_jobs: Vec<QueueEntry>,
    pub executing_jobs: Vec<QueueEntry>,
}

#[derive(Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Validation {
    pub document_id: String,
    pub is_consistent: bool,
    pub keyframe_issues: Vec<Value>,
    pub snapshot_issues: Vec<Value>,
    pub stream_order_issues: Vec<Value>,
}

impl Reactor {
    /// Pause before the next FIFO item. An in-flight commit is permitted to
    /// finish. The setting belongs to this executor, not to its durable store.
    pub fn pause_queue(&self) {
        self.0
            .queue_paused
            .store(true, std::sync::atomic::Ordering::Release);
    }
    pub fn queue_paused(&self) -> bool {
        self.0
            .queue_paused
            .load(std::sync::atomic::Ordering::Acquire)
    }
    pub async fn resume_queue(&self) -> Result<usize> {
        self.0
            .queue_paused
            .store(false, std::sync::atomic::Ordering::Release);
        self.recover().await
    }
    pub async fn queue_state(&self) -> Result<QueueState> {
        let mut state = QueueState {
            is_paused: self.queue_paused(),
            ..Default::default()
        };
        let mut seen = std::collections::BTreeSet::new();
        for item in self.entries(QUEUE).await? {
            for id in serde_json::from_value::<Queue>(item.value)?.jobs {
                if !seen.insert(id.clone()) {
                    continue;
                }
                let Some(job) = self.record::<crate::Job>(crate::JOB, &id).await?.1 else {
                    continue;
                };
                if job.status.finished() {
                    continue;
                }
                let Some(input) = self.record::<Input>(INPUT, &id).await?.1 else {
                    continue;
                };
                let actions = &input.actions;
                let source = input.source_peer.is_some();
                let entry = QueueEntry {
                    id,
                    kind: if source { "load" } else { "execute" },
                    document_id: job.document_id,
                    branch: job.branch,
                    scope: actions.first().map(|a| a.scope.clone()).unwrap_or_default(),
                    status: job.status,
                    action_count: if source { 0 } else { actions.len() },
                    operation_count: if source { actions.len() } else { 0 },
                    retry_count: 0,
                };
                if job.status == JobStatus::Running {
                    state.executing_jobs.push(entry)
                } else {
                    state.pending_jobs.push(entry)
                }
            }
        }
        state.total_pending = state.pending_jobs.len();
        state.total_executing = state.executing_jobs.len();
        Ok(state)
    }

    /// Rebuild in isolation against a stable head. A concurrent write or read
    /// projection invalidates the observation and must not be called corruption.
    pub async fn validate_document(&self, key: &DocumentKey) -> Result<Validation> {
        let key = self.resolve(key).await?;
        for _ in 0..4 {
            let (revision, head) = self.head(&key).await?;
            let head = head.context("DocumentNotFoundError")?;
            let (view_revision, view) = self.record::<Document>(VIEW, &key.storage_key()).await?;
            let mut report = Validation {
                document_id: key.document_id.clone(),
                ..Default::default()
            };
            let mut dependencies = Commit::default();
            report.keyframe_issues = self.keyframe_issues(&key).await?;
            match self.history(&key).await {
                Err(e) if e.downcast_ref::<StoreError>().is_some() => return Err(e),
                Err(_) => report
                    .stream_order_issues
                    .push(json!({"reason":"invalid-stream-order-or-row"})),
                Ok(history) => {
                    for (scope, rows) in &history.streams {
                        for row in rows {
                            if check_signature(&key, &row.action, None).is_err() {
                                report.stream_order_issues.push(json!({"reason":"invalid-signature","scope":scope,"index":row.index}));
                            }
                        }
                    }
                    match self
                        .derive(&key, history, head.bindings, &mut dependencies)
                        .await
                    {
                        Ok((projection, rebuilt)) => {
                            if head.targets != rebuilt.targets
                                || head.checkpoint.as_ref().is_some_and(|cp| {
                                    rebuilt.checkpoint.as_ref().is_none_or(|next| {
                                        !cp.agrees_with(next, &rebuilt.document, &rebuilt.targets)
                                    })
                                })
                            {
                                report
                                    .keyframe_issues
                                    .push(json!({"reason":"checkpoint-differs-from-replay"}));
                            }
                            if head.document != projection.document {
                                report
                                    .keyframe_issues
                                    .push(json!({"reason":"write-head-differs-from-replay"}));
                            }
                            if view.as_ref() != Some(&projection.document) {
                                report
                                    .snapshot_issues
                                    .push(json!({"reason":"read-projection-differs-from-replay"}));
                            }
                        }
                        Err(e) if e.downcast_ref::<StoreError>().is_some() => return Err(e),
                        Err(_) => report
                            .stream_order_issues
                            .push(json!({"reason":"replay-failed"})),
                    }
                }
            }
            if self.head(&key).await?.0 != revision
                || self.store().get(VIEW, &key.storage_key()).await?.revision != view_revision
            {
                continue;
            }
            report.is_consistent = report.keyframe_issues.is_empty()
                && report.snapshot_issues.is_empty()
                && report.stream_order_issues.is_empty();
            return Ok(report);
        }
        bail!("document changed during validation")
    }
}
