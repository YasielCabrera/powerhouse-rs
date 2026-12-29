//! Administrative snapshots. Do not pass action bodies, identity bindings,
//! derived state or raw storage errors through these reports.
use crate::{
    Document, DocumentKey, Evidence, HEAD, History, INPUT, JobStatus, Operation, QUEUE, Reactor,
    ReplayOptions, VIEW,
    admission::{Input, check_signature},
    is_outage,
    jobs::Queue,
    pages::STEP,
    readonly::is_unavailable,
};
use anyhow::{Context, Result, bail, ensure};
use ph_history::Replay;
use ph_store::{Commit, Store};
use ph_wire::{Fault, GLOBAL, LOCAL, Weight};
use serde::Serialize;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

/// A page of all documents with their permissions, and the place of each one
/// for the next page. A deleted document has none.
pub async fn permissions(
    store: &dyn Store,
    after: Option<&str>,
    rows: u32,
) -> Result<Vec<(String, DocumentKey, Value)>> {
    let page = store.scan(HEAD, "", after, rows).await?;
    let row = |entry: ph_store::Entry| {
        let document = &entry.value["document"];
        let header = &document["header"];
        let id = header["id"].as_str().context("a document without an ID")?;
        let branch = header["branch"]
            .as_str()
            .context("a document without a branch")?;
        let deleted = document["state"]["document"]["isDeleted"] == true;
        let auth = match deleted {
            true => Value::Null,
            false => document["state"]["auth"].clone(),
        };
        Ok((entry.key, DocumentKey::new(id, branch), auth))
    };
    page.into_iter().map(row).collect()
}

/// The live documents that nobody can manage without this app key
/// and the account that ends with it. It reads the store alone, so a caller
/// does not need the models.
pub async fn managed_only_by(store: &dyn Store, key: &str, address: &str) -> Result<Vec<String>> {
    let mut found = vec![];
    let mut after = None;
    loop {
        let page = permissions(store, after.as_deref(), 64).await?;
        let Some((last, ..)) = page.last() else {
            found.sort();
            found.dedup();
            return Ok(found);
        };
        after = Some(last.clone());
        for (_, document, auth) in page {
            if ph_policy::managed_only_by(&auth, key, address) {
                found.push(document.document_id);
            }
        }
    }
}

#[derive(Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct QueueEntry {
    pub id: String,
    pub kind: &'static str,
    pub document_id: String,
    pub branch: String,
    pub scope: String,
    pub status: JobStatus,
    pub created_at: String,
    pub action_count: usize,
    pub operation_count: usize,
    pub retry_count: usize,
    /// The model that this server lacks for the job. The other jobs of its
    /// documents wait until a server with the model ran it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub missing_model: Option<String>,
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
    /// The scopes that the document has.
    #[serde(skip)]
    pub scopes: BTreeSet<String>,
}
impl Validation {
    /// The same for a caller that sees only these scopes of the document. An
    /// issue about the whole document stays if the caller sees all of them, or
    /// with `whole`.
    pub fn seen_with(mut self, scopes: &BTreeSet<String>, whole: bool) -> Self {
        let whole = whole || self.scopes.is_subset(scopes);
        let lists = [
            &mut self.keyframe_issues,
            &mut self.snapshot_issues,
            &mut self.stream_order_issues,
        ];
        for issues in lists {
            issues.retain(|issue| match issue["scope"].as_str() {
                Some(scope) => scopes.contains(scope),
                None => whole,
            });
        }
        self.is_consistent = self.keyframe_issues.is_empty()
            && self.snapshot_issues.is_empty()
            && self.stream_order_issues.is_empty();
        self
    }
}

impl Reactor {
    /// Pause before the next FIFO item. An in-flight commit is permitted to
    /// finish. The setting belongs to this executor, not to its durable store.
    pub fn pause_queue(&self) {
        self.0
            .queue_paused
            .store(true, std::sync::atomic::Ordering::Release);
    }
    /// It also pauses while the store is closed. Its jobs are then for the
    /// server that the store moved to.
    pub fn queue_paused(&self) -> bool {
        let paused = &self.0.queue_paused;
        paused.load(std::sync::atomic::Ordering::Acquire) || self.0.growth.are_closed()
    }
    /// Let the queue go on, and run the jobs that waited.
    pub async fn resume_queue(&self) -> Result<usize> {
        self.release_queue();
        self.recover().await
    }
    /// Let the queue go on with the next job. Only [`Reactor::recover`] runs
    /// the ones that waited.
    pub fn release_queue(&self) {
        self.0
            .queue_paused
            .store(false, std::sync::atomic::Ordering::Release);
    }
    pub async fn queue_state(&self) -> Result<QueueState> {
        self.queue_page(usize::MAX).await
    }
    /// The totals and at most `limit` jobs, the running ones first. The size
    /// of the answer does not grow with the queue. It reads only the jobs that
    /// it shows and the first one of each queue, because no other one can run.
    pub async fn queue_page(&self, limit: usize) -> Result<QueueState> {
        let mut state = QueueState {
            is_paused: self.queue_paused(),
            ..Default::default()
        };
        let (mut seen, mut first) = (BTreeSet::new(), BTreeSet::new());
        for item in self.entries(QUEUE).await? {
            let jobs = serde_json::from_value::<Queue>(item.value)?.jobs;
            first.extend(jobs.front().cloned());
            for (i, id) in jobs.into_iter().enumerate() {
                if !seen.insert(id.clone()) {
                    continue;
                }
                if i > 0 && state.pending_jobs.len() >= limit {
                    state.total_pending += 1;
                    continue;
                }
                let Some(mut job) = self.record::<crate::Job>(crate::JOB, &id).await?.1 else {
                    continue;
                };
                self.note_running(&mut job);
                let (total, jobs) = match job.status {
                    status if status.finished() => continue,
                    JobStatus::Running => (&mut state.total_executing, &mut state.executing_jobs),
                    _ => (&mut state.total_pending, &mut state.pending_jobs),
                };
                *total += 1;
                if jobs.len() < limit {
                    jobs.push(QueueEntry {
                        id,
                        document_id: job.document_id,
                        branch: job.branch,
                        status: job.status,
                        created_at: job.created_at,
                        retry_count: job.failed_attempts.len(),
                        ..Default::default()
                    });
                }
            }
        }
        state.executing_jobs.truncate(limit);
        state
            .pending_jobs
            .truncate(limit - state.executing_jobs.len());
        let running = (&mut state.total_executing, &mut state.executing_jobs);
        let waiting = (&mut state.total_pending, &mut state.pending_jobs);
        for (total, jobs) in [running, waiting] {
            let mut known = vec![];
            for mut entry in std::mem::take(jobs) {
                // The input of a job can be large. A job that ended since
                // then has none.
                let input = self.record::<Input>(INPUT, &entry.id).await?.1;
                let Some(input) = input else {
                    *total -= 1;
                    continue;
                };
                if first.contains(&entry.id) {
                    let missing = self.missing_for(&input).await?;
                    entry.missing_model = missing.map(|model| model.0);
                }
                let count = input.actions.len();
                if input.source_peer.is_some() {
                    entry.kind = "load";
                    entry.operation_count = count;
                } else {
                    entry.kind = "execute";
                    entry.action_count = count;
                }
                let scope = input.actions.into_iter().next().map(|a| a.scope);
                entry.scope = scope.unwrap_or_default();
                known.push(entry);
            }
            *jobs = known;
        }
        Ok(state)
    }

    /// Refuse a history that is too large for a replay on a host with
    /// [`Config::page_weight`]. This reads it in small parts and keeps none.
    ///
    /// [`Config::page_weight`]: crate::Config::page_weight
    async fn fits(&self, key: &DocumentKey) -> Result<()> {
        let Some(page) = self.config().page_weight else {
            return Ok(());
        };
        let most = page.saturating_mul(2);
        let (mut weight, mut after) = (0, 0);
        loop {
            let store = self.store();
            let rows = store
                .document(&key.document_id, &key.branch, after, STEP as u32)
                .await?;
            let Some(last) = rows.last() else {
                return Ok(());
            };
            after = last.ordinal;
            for row in &rows {
                weight += Weight::measure(row)?.total();
            }
            ensure!(
                weight <= most,
                Fault::HISTORY_TOO_LARGE.because(format!(
                    "The history of this document weighs more than {most} bytes, which is the most that this server checks for a request. An operator can check the document with `ph-rs doctor`"
                ))
            );
        }
    }
    /// Rebuild in isolation against a stable head. A concurrent write or read
    /// projection invalidates the observation and must not be called corruption.
    ///
    /// With [`Config::page_weight`], the history can weigh twice as much as a
    /// page.
    ///
    /// [`Config::page_weight`]: crate::Config::page_weight
    pub async fn validate_document(&self, key: &DocumentKey) -> Result<Validation> {
        let key = self.resolve(key).await?;
        // A document that still waits for a changed group is not damaged.
        if let (_, Some(head)) = self.head(&key).await?
            && self.store().writable()
            && self.waits_for_group(&head).await?
        {
            self.refresh_groups().await?;
        }
        for _ in 0..4 {
            let (revision, head) = self.linked_head(&key).await?;
            let head = head.context(Fault::DOCUMENT_NOT_FOUND)?;
            let (view_revision, view) = self.linked_view(&key.storage_key()).await?;
            let view = view.map(Document::joined).transpose()?;
            let mut report = Validation {
                document_id: key.document_id.clone(),
                scopes: head
                    .document
                    .state
                    .as_object()
                    .map_or_else(BTreeSet::new, |state| state.keys().cloned().collect()),
                ..Default::default()
            };
            let mut dependencies = Commit::default();
            report.keyframe_issues = self.keyframe_issues(&key).await?;
            let log = async {
                self.fits(&key).await?;
                self.log(&key, Some(&head)).await
            };
            match log.await {
                Err(e) if is_outage(&e) || Fault::HISTORY_TOO_LARGE.caused(&e) => return Err(e),
                Err(_) => report
                    .stream_order_issues
                    .push(json!({"reason":"invalid-stream-order-or-row"})),
                Ok(log) => {
                    for (scope, rows) in &log.history.streams {
                        for row in rows {
                            if check_signature(&key, &row.action, None).is_err() {
                                report.stream_order_issues.push(json!({"reason":"invalid-signature","scope":scope,"index":row.index}));
                            }
                        }
                    }
                    match self.derive(&key, log, &mut dependencies).await {
                        Ok((projection, rebuilt)) => {
                            let complete = projection.document.joined()?;
                            // A checkpoint covers the document as it is stored. A
                            // package can have replaced the model since then.
                            let comparable =
                                rebuilt.document.is_apart() || !head.document.is_apart();
                            let stored = match head.document.is_apart() {
                                true => rebuilt.document,
                                false => complete.without_links(),
                            };
                            if head.targets != rebuilt.targets
                                || comparable
                                    && head.checkpoint.as_ref().is_some_and(|cp| {
                                        rebuilt.checkpoint.as_ref().is_none_or(|next| {
                                            !cp.agrees_with(next, &stored, &rebuilt.targets)
                                        })
                                    })
                            {
                                report
                                    .keyframe_issues
                                    .push(json!({"reason":"checkpoint-differs-from-replay"}));
                            }
                            if head.document.joined()? != complete {
                                report
                                    .keyframe_issues
                                    .push(json!({"reason":"write-head-differs-from-replay"}));
                            }
                            if view.as_ref() != Some(&complete) {
                                report
                                    .snapshot_issues
                                    .push(json!({"reason":"read-projection-differs-from-replay"}));
                            }
                        }
                        Err(e) if is_outage(&e) => return Err(e),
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

    /// The document that these operations give, without a change of the store.
    /// It has no evidence for the access rules, so it follows the decisions
    /// that the rows have.
    pub async fn replay_rows(
        &self,
        key: &DocumentKey,
        rows: impl IntoIterator<Item = Operation>,
    ) -> Result<Document> {
        let mut rows: Vec<_> = rows.into_iter().collect();
        rows.sort_by_key(|row| row.index);
        for row in rows.iter_mut().filter(|row| row.denied_reason.is_some()) {
            row.action.kind = "NOOP".into();
        }
        let history = History::from_rows(rows)?;
        let (key, registry) = (key.clone(), self.registry());
        let options = ReplayOptions {
            auth_enforcement: false,
            auth_groups: false,
            auth_conditions: false,
            ..self.config().replay
        };
        let document_type = history.document_type().map(str::to_owned);
        self.compute_for(document_type.as_deref(), move || {
            let replay = Replay {
                registry: &registry,
                options,
            };
            let result = replay.derive(&key, &history, &Evidence::default())?;
            Ok(result.document)
        })
        .await
    }
    /// Refuse a file whose document would have another state here. The last
    /// row of a scope carries the hash of the state after every row. The result
    /// has the same rows, because a copy of a long history needs much memory.
    pub async fn check_hashes(
        &self,
        key: &DocumentKey,
        mut rows: Vec<Operation>,
    ) -> Result<Vec<Operation>> {
        rows.sort_by_key(|row| row.index);
        if let Err(error) = is_complete(&rows) {
            tracing::warn!(document = key.document_id, %error, "file is not compared");
            return Ok(rows);
        }
        let history = Arc::new(History::from_rows(rows)?);
        self.check_history(key, history.clone()).await?;
        let history = Arc::try_unwrap(history).unwrap_or_else(|shared| (*shared).clone());
        Ok(history.streams.into_values().flatten().collect())
    }
    async fn check_history(&self, key: &DocumentKey, history: Arc<History>) -> Result<()> {
        let (key, registry, options) = (key.clone(), self.registry(), self.config().replay);
        let earlier = self.with_earlier_groups().registry();
        let document_type = history.document_type().map(str::to_owned);
        self.compute_for(document_type.as_deref(), move || {
            let replay = Replay {
                registry: &registry,
                options,
            };
            let result = match replay.derive(&key, &history, &Evidence::default()) {
                // Only the import itself has the evidence to allow these rows.
                Ok(result) if result.rows.iter().any(|r| r.denied_reason.is_some()) => {
                    tracing::warn!(document = key.document_id, "protected file is not compared");
                    return Ok(());
                }
                Ok(result) => result,
                // The import would fail for the same reason.
                Err(error) if is_unavailable(&error) => return Err(error),
                Err(error) => {
                    tracing::warn!(document = key.document_id, %error, "file is not compared");
                    return Ok(());
                }
            };
            let differs = |scope: &str, document: &Document| {
                let last = history.stream(scope).last();
                last.filter(|last| !last.hash.is_empty() && last.hash != document.hash(scope))
            };
            for scope in [GLOBAL, LOCAL] {
                if let Some(last) = differs(scope, &result.document) {
                    // An earlier version exported this group.
                    if result.document.header.document_type == ph_policy::GROUP_DOCUMENT_TYPE {
                        let registry = &earlier;
                        let replay = Replay { registry, options };
                        let result = replay.derive(&key, &history, &Evidence::default())?;
                        if differs(scope, &result.document).is_none() {
                            continue;
                        }
                    }
                    bail!(
                        "HashMismatchError: the {scope} state after {} {} has hash {} in the file and {} here",
                        last.action.kind,
                        last.id,
                        last.hash,
                        result.document.hash(scope)
                    );
                }
            }
            Ok(())
        })
        .await
    }
}

/// Whether each scope has all its rows, in the order of their index.
fn is_complete(rows: &[Operation]) -> Result<()> {
    let mut next = BTreeMap::<&str, u32>::new();
    for row in rows {
        let next = next.entry(&row.action.scope).or_default();
        ensure!(
            row.index == *next && row.skip <= row.index,
            "broken physical stream at {}",
            row.index
        );
        *next += 1;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_issue_of_a_hidden_scope_stays_hidden() {
        let scopes = |names: &[&str]| -> BTreeSet<String> {
            names.iter().map(|name| (*name).into()).collect()
        };
        let found = || Validation {
            keyframe_issues: vec![json!({"scope":"local","reason":"a"})],
            stream_order_issues: vec![json!({"scope":"global","reason":"b"})],
            snapshot_issues: vec![json!({"reason":"c"})],
            scopes: scopes(&["global", "local"]),
            ..Default::default()
        };
        let count = |found: &Validation| {
            [
                &found.keyframe_issues,
                &found.snapshot_issues,
                &found.stream_order_issues,
            ]
            .map(Vec::len)
        };
        let all = found().seen_with(&scopes(&["global", "local", "auth"]), false);
        assert_eq!((count(&all), all.is_consistent), ([1, 1, 1], false));
        let part = found().seen_with(&scopes(&["global"]), false);
        assert_eq!(count(&part), [0, 0, 1]);
        let operator = found().seen_with(&scopes(&["global"]), true);
        assert_eq!(count(&operator), [0, 1, 1]);
        let nothing = found().seen_with(&scopes(&["auth"]), false);
        assert_eq!((count(&nothing), nothing.is_consistent), ([0, 0, 0], true));
    }
}
