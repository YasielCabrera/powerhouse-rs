//! A supervised maintenance task, independent of GraphQL request lifetimes.
//! One store operation at a time. Never cancel a commit midway.
use super::*;
use ph_extensions::{CancellationToken, Priority};
use ph_rt::duty::{Budget, Duty, Next, Place};
use ph_sdk::{
    Reactor,
    reactor::keyframes::{Frame, Rule, Target},
};
use ph_store::Reclaim;
use ph_wire::Fault;
use serde::Serialize;
use std::collections::VecDeque;
use tokio::sync::Notify;

fn now() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

#[derive(Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
struct Totals {
    streams: u64,
    rows: u64,
    bytes: u64,
    removable_rows: u64,
    removable_bytes: u64,
    removed_rows: u64,
    removed_bytes: u64,
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ByType {
    document_type: String,
    #[serde(flatten)]
    rule: Rule,
    #[serde(flatten)]
    totals: Totals,
}
#[derive(Serialize)]
struct Reason {
    reason: &'static str,
    rows: u64,
    bytes: u64,
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Stream {
    document_id: String,
    document_type: String,
    scope: String,
    branch: String,
    reason: &'static str,
    rows: u64,
    bytes: u64,
    removable_rows: u64,
    removable_bytes: u64,
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Run {
    id: String,
    dry_run: bool,
    state: &'static str,
    started_at_utc_ms: i64,
    finished_at_utc_ms: Option<i64>,
    documents_total: usize,
    documents_seen: usize,
    parked: bool,
    totals: Totals,
    types: Vec<ByType>,
    reasons: Vec<Reason>,
    top_streams: Vec<Stream>,
    error: Option<&'static str>,
}
impl Run {
    fn new(dry_run: bool) -> Self {
        Self {
            id: uuid::Uuid::new_v4().to_string(),
            dry_run,
            state: "running",
            started_at_utc_ms: now(),
            finished_at_utc_ms: None,
            documents_total: 0,
            documents_seen: 0,
            parked: false,
            totals: Totals::default(),
            types: vec![],
            reasons: vec![],
            top_streams: vec![],
            error: None,
        }
    }
    fn plan(&mut self, doc: &Target, rule: Rule, frames: &[Frame]) -> usize {
        let keep = if doc.deleted {
            0
        } else {
            rule.keep
                .map_or(frames.len(), |n| n as usize)
                .min(frames.len())
        };
        let reason = if doc.deleted {
            "deleted-document"
        } else {
            "beyond-keep"
        };
        let rows = frames.len() as u64;
        let bytes: u64 = frames.iter().map(|f| f.bytes).sum();
        let removable_rows = (frames.len() - keep) as u64;
        let removable_bytes: u64 = frames[keep..].iter().map(|f| f.bytes).sum();
        let index = self
            .types
            .iter()
            .position(|t| t.document_type == doc.document_type)
            .unwrap_or_else(|| {
                self.types.push(ByType {
                    document_type: doc.document_type.clone(),
                    rule,
                    totals: Default::default(),
                });
                self.types.len() - 1
            });
        for totals in [&mut self.totals, &mut self.types[index].totals] {
            totals.streams += 1;
            totals.rows += rows;
            totals.bytes += bytes;
            totals.removable_bytes += removable_bytes;
            totals.removable_rows += removable_rows;
        }
        if removable_rows > 0 {
            if let Some(r) = self.reasons.iter_mut().find(|r| r.reason == reason) {
                r.rows += removable_rows;
                r.bytes += removable_bytes;
            } else {
                self.reasons.push(Reason {
                    reason,
                    rows: removable_rows,
                    bytes: removable_bytes,
                });
            }
            self.top_streams.push(Stream {
                document_id: doc.key.document_id.clone(),
                document_type: doc.document_type.clone(),
                scope: frames[0].scope.clone(),
                branch: doc.key.branch.clone(),
                reason,
                rows,
                bytes,
                removable_rows,
                removable_bytes,
            });
            self.top_streams
                .sort_by_key(|s| std::cmp::Reverse(s.removable_bytes));
            self.top_streams.truncate(20);
        }
        self.types.sort_by_key(|entry| {
            std::cmp::Reverse((entry.totals.removable_bytes, entry.totals.bytes))
        });
        keep
    }
    fn removed(&mut self, doc: &Target, frames: &[Frame]) {
        let Some(entry) = self
            .types
            .iter_mut()
            .find(|t| t.document_type == doc.document_type)
        else {
            return;
        };
        for totals in [&mut self.totals, &mut entry.totals] {
            totals.removed_rows += frames.len() as u64;
            totals.removed_bytes += frames.iter().map(|f| f.bytes).sum::<u64>();
        }
    }
}

enum Work {
    /// With the documents that are left, after the first pass.
    Clean(CancellationToken, Option<VecDeque<Target>>),
    Reclaim,
}
enum Cleaned {
    All,
    Cancelled,
    /// The budget ended, or edits go first.
    Later(Next),
}
#[derive(Default)]
struct State {
    work: Option<Work>,
    cancel: Option<CancellationToken>,
    report: Option<Run>,
    reclaim: Value,
}
impl State {
    fn cleaning(&self) -> bool {
        self.report.as_ref().is_some_and(|r| r.state == "running")
    }
    fn reclaiming(&self) -> bool {
        self.reclaim["state"] == "running"
    }
}
#[derive(Clone)]
pub(crate) struct Service {
    state: Arc<Mutex<State>>,
    wake: Arc<Notify>,
    reactor: Reactor,
    priority: Priority,
}
impl Service {
    pub fn new(reactor: Reactor, priority: Priority) -> Self {
        Self {
            state: Default::default(),
            wake: Default::default(),
            reactor,
            priority,
        }
    }
    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }
    fn update<T>(&self, op: impl FnOnce(&mut Run) -> T) -> T {
        op(self
            .lock()
            .report
            .as_mut()
            .expect("a run is installed until its task finishes"))
    }
    pub fn resolve(&self, field: &str, args: &Value) -> Result<Value> {
        let mut state = self.lock();
        match field {
            "inspectionKeyframeCleanup" => Ok(json!(state.report)),
            "inspectionKeyframeReclaim" => Ok(state.reclaim.clone()),
            "inspectionStartKeyframeCleanup" => {
                ensure!(
                    !state.cleaning() && !state.reclaiming(),
                    "CONFLICT: maintenance is running"
                );
                let cancel = CancellationToken::new();
                state.cancel = Some(cancel.clone());
                state.report = Some(Run::new(
                    args["dryRun"].as_bool().context(Fault::BAD_USER_INPUT)?,
                ));
                state.work = Some(Work::Clean(cancel, None));
                self.wake.notify_one();
                Ok(json!(state.report))
            }
            "inspectionCancelKeyframeCleanup" => {
                if let Some(token) = &state.cancel {
                    token.cancel()
                }
                Ok(json!(true))
            }
            "inspectionReclaimKeyframeSpace" => {
                ensure!(!state.cleaning(), "CONFLICT: cleanup is running");
                if !state.reclaiming() {
                    state.reclaim = json!({"state":"running","startedAtUtcMs":now(),"message":"Waiting for a quiet store."});
                    state.work = Some(Work::Reclaim);
                    self.wake.notify_one();
                }
                Ok(state.reclaim.clone())
            }
            _ => bail!("unknown keyframe operation"),
        }
    }
}

/// How long to wait before the next look whether edits still go first.
const PARKED: Duration = Duration::from_millis(250);

impl Service {
    fn parked(&self) -> bool {
        let parked = self.priority.status()["level"] == 0;
        self.update(|r| r.parked = parked);
        parked
    }
    /// Pause between two deletions, and for as long as edits go first.
    async fn yield_to_writes(
        &self,
        cancel: &CancellationToken,
        shutdown: &CancellationToken,
    ) -> bool {
        loop {
            if cancel.is_cancelled() || shutdown.is_cancelled() {
                return false;
            }
            let parked = self.parked();
            let delay = if parked {
                PARKED
            } else {
                let pause = &self.priority.status()["settings"]["pauseMs"];
                Duration::from_millis(pause.as_u64().unwrap_or(0).max(20))
            };
            tokio::select! {
                _=shutdown.cancelled()=>return false,
                _=cancel.cancelled()=>return false,
                _=ph_rt::time::sleep(delay)=>{}
            }
            if !parked {
                return true;
            }
        }
    }
    async fn clean(
        &self,
        cancel: &CancellationToken,
        targets: &mut Option<VecDeque<Target>>,
        budget: &Budget,
    ) -> Result<Cleaned> {
        let shutdown = budget.stop();
        let targets = match targets {
            Some(targets) => targets,
            None => targets.insert(self.reactor.keyframe_targets().await?.into()),
        };
        let dry = self.update(|r| {
            r.documents_total = r.documents_total.max(targets.len());
            r.dry_run
        });
        while !targets.is_empty() {
            if cancel.is_cancelled() || shutdown.is_cancelled() {
                return Ok(Cleaned::Cancelled);
            }
            if self.parked() {
                return Ok(Cleaned::Later(Next::after(PARKED)));
            }
            let Some(doc) = targets.pop_front() else {
                break;
            };
            let frames = self.reactor.keyframes(&doc.key).await?;
            let rule = self.reactor.config().keyframes.rule(&doc.document_type);
            for stream in frames.chunk_by(|a, b| a.scope == b.scope) {
                let keep = self.update(|r| r.plan(&doc, rule, stream));
                if dry {
                    continue;
                }
                let mut left = &stream[keep..];
                while !left.is_empty() {
                    if !self.yield_to_writes(cancel, shutdown).await {
                        return Ok(Cleaned::Cancelled);
                    }
                    let mut n = 0;
                    let mut bytes = 0;
                    for frame in left.iter().take(100) {
                        if n > 0 && bytes + frame.bytes > 32 * 1024 * 1024 {
                            break;
                        }
                        bytes += frame.bytes;
                        n += 1;
                    }
                    let (batch, remaining) = left.split_at(n);
                    if self.reactor.remove_keyframes(&doc, batch).await? {
                        self.update(|r| r.removed(&doc, batch));
                    }
                    left = remaining;
                }
            }
            self.update(|r| r.documents_seen += 1);
            budget.item();
            budget.rows(frames.len());
            if budget.spent() && !targets.is_empty() && !shutdown.is_cancelled() {
                return Ok(Cleaned::Later(Next::Now));
            }
            ph_rt::yield_now().await;
        }
        Ok(match cancel.is_cancelled() || shutdown.is_cancelled() {
            true => Cleaned::Cancelled,
            false => Cleaned::All,
        })
    }
    async fn compact(&self) -> Result<Reclaim> {
        let store = self.reactor.store();
        let at = store.head().await?;
        ph_rt::time::sleep(Duration::from_millis(300)).await;
        if at != store.head().await? {
            return Ok(Reclaim::Busy);
        }
        store.reclaim(5000).await.map_err(Into::into)
    }
    fn finish_reclaim(&self, result: Result<Reclaim>) {
        let mut state = self.lock();
        let at = now();
        let started = state.reclaim["startedAtUtcMs"].as_i64().unwrap_or(at);
        let (status, message, before, after) = match result {
            Ok(Reclaim::Busy) => (
                "busy",
                "A writer or reader is active. Retry during a quiet period.",
                None,
                None,
            ),
            Ok(Reclaim::Done {
                message,
                before,
                after,
                ..
            }) => ("done", message, Some(before), Some(after)),
            Ok(Reclaim::Unsupported(message)) => ("unsupported", message, None, None),
            Err(error) => {
                tracing::warn!(%error,"keyframe reclaim failed");
                (
                    "failed",
                    "Storage maintenance failed. Check the server log.",
                    None,
                    None,
                )
            }
        };
        state.reclaim = json!({"state":status,"message":message,"startedAtUtcMs":started,
            "finishedAtUtcMs":at,"durationMs":(at-started).max(0),"tableBytesBefore":before,"tableBytesAfter":after});
    }
}

#[ph_rt::async_trait]
impl Duty for Service {
    fn name(&self) -> &str {
        "switchboard.keyframes"
    }
    /// Only an operator starts this work, and its report is in memory. If the
    /// host ends in the middle, the operator starts it again.
    async fn pass(&self, budget: &Budget) -> Result<Next> {
        let work = self.lock().work.take();
        match work {
            None => return Ok(Next::Change(None)),
            Some(Work::Reclaim) => {
                self.finish_reclaim(self.compact().await);
                budget.item();
            }
            Some(Work::Clean(cancel, mut targets)) => {
                let cleaned = self.clean(&cancel, &mut targets, budget).await;
                let mut state = self.lock();
                if let Ok(Cleaned::Later(next)) = cleaned {
                    state.work = Some(Work::Clean(cancel, targets));
                    return Ok(next);
                }
                state.cancel = None;
                if let Some(run) = state.report.as_mut() {
                    run.parked = false;
                    run.finished_at_utc_ms = Some(now());
                    run.state = match cleaned {
                        Ok(Cleaned::All) => "done",
                        Ok(_) => "cancelled",
                        Err(error) => {
                            tracing::warn!(%error,"keyframe cleanup failed");
                            run.error = Some("Cleanup failed. Check the server log.");
                            "failed"
                        }
                    };
                }
            }
        }
        Ok(Next::Change(None))
    }
    fn place(&self) -> Place {
        Place::Process
    }
    async fn woken(&self) {
        self.wake.notified().await
    }
}
