//! The definitions that unfinished runs started with. A run keeps to its own,
//! also after the workflow was edited or removed.
use crate::{
    Engine, Result, Run, Workflow, digest,
    journal::{POOL, Pool},
    json,
};
use ph_store::{Commit, Lease, Store};
use std::collections::BTreeSet;

/// One row for each revision, shared by its runs.
pub(crate) const DEFINITIONS: &str = "workflow.definitions";
/// When a run that cannot continue looks for its workflow again.
const RETRY_MS: u64 = 60_000;

/// Whether a store has runs that somebody still has to finish or cancel.
pub async fn unfinished_runs(store: &dyn Store) -> Result<bool> {
    let row = store.get(POOL, "slots").await?;
    let pool: Option<Pool> = row.value.map(serde_json::from_value).transpose()?;
    Ok(pool.is_some_and(|pool| pool.unfinished().next().is_some()))
}
impl Engine {
    /// The definition that a run started with. None if it came from a version
    /// that stored no definitions, and the installed one is another by now.
    pub(crate) async fn pinned(&self, run: &Run) -> Result<Option<Workflow>> {
        if let Some(flow) = self.definition(&run.workflow_id)
            && digest(flow.as_ref())? == run.revision
        {
            return Ok(Some(flow.as_ref().clone()));
        }
        let row = self.store.get(DEFINITIONS, &run.revision).await?;
        Ok(row.value.map(serde_json::from_value).transpose()?)
    }
    /// The definition to go on with. None while the workflow is not installed.
    pub(crate) async fn runnable(&self, run: &Run) -> Result<Option<Workflow>> {
        if !self.is_installed(&run.workflow_id).await? {
            return Ok(None);
        }
        self.pinned(run).await
    }
    /// False when a run would only sit in the line after it was resumed.
    pub(crate) async fn can_continue(&self, id: &str) -> Result<bool> {
        Ok(!self.contains_run(id).await? || self.runnable(&self.state(id).await?).await?.is_some())
    }
    /// Take a run that cannot continue out of the line. It stays unfinished
    /// until somebody cancels it or installs its workflow again.
    pub(crate) async fn set_aside(&self, run: &Run, lease: &Lease) -> Result<()> {
        let id = &run.id;
        let expiry = run.waiting.as_ref().and_then(|wait| wait.expires_at);
        for _ in 0..32 {
            let (revision, mut pool) = self.pool().await?;
            if !pool.unfinished().any(|other| other == id) {
                return Ok(());
            }
            let retry = self.store.now_ms().await?.saturating_add(RETRY_MS);
            pool.remove(id);
            let due = expiry.map_or(retry, |at| at.min(retry));
            pool.waiting.insert(id.clone(), Some(due));
            let mut batch = Commit::default();
            batch
                .fence(lease)
                .guard(POOL, "slots", revision)
                .put(POOL, "slots", json!(pool));
            match self.store.commit(batch).await {
                Ok(_) => {
                    self.wake.notify_one();
                    return Ok(());
                }
                Err(e) if e.is_conflict() => continue,
                Err(e) => return Err(e.into()),
            }
        }
        anyhow::bail!("workflow slots busy")
    }
    /// Store the definitions that unfinished runs need, and delete the others.
    /// Also forget the parked state of workflows that changed.
    pub(crate) async fn tidy(&self) -> Result<()> {
        self.follow().await?;
        self.sweep_values().await?;
        for _ in 0..8 {
            // Every admission changes the pool, so no run can start to need a
            // definition between this read and the commit.
            let (revision, mut pool) = self.stored_pool().await?;
            let unparked = self.unpark_changed(&mut pool)?;
            let mut runs = vec![];
            for id in pool.unfinished() {
                if self.contains_run(id).await? {
                    runs.push(self.state(id).await?);
                }
            }
            let mut missing: BTreeSet<&str> = runs.iter().map(|r| r.revision.as_str()).collect();
            let mut batch = Commit::default();
            let mut after = None;
            loop {
                let rows = self
                    .store
                    .scan(DEFINITIONS, "", after.as_deref(), 32)
                    .await?;
                let last = rows.len() < 32;
                for row in rows {
                    if !missing.remove(row.key.as_str()) {
                        batch
                            .guard(DEFINITIONS, &row.key, row.revision)
                            .delete(DEFINITIONS, &row.key);
                    }
                    after = Some(row.key);
                }
                if last {
                    break;
                }
            }
            for flow in self.flows() {
                let key = digest(flow.as_ref())?;
                if missing.remove(key.as_str()) {
                    let row = self.store.get(DEFINITIONS, &key).await?;
                    batch.guard(DEFINITIONS, &key, row.revision).put(
                        DEFINITIONS,
                        &key,
                        serde_json::to_value(flow.as_ref())?,
                    );
                }
            }
            if unparked {
                batch.put(POOL, "slots", json!(pool));
            }
            if !batch.changes.is_empty() {
                batch.guard(POOL, "slots", revision);
                match self.store.commit(batch).await {
                    Ok(_) => {}
                    Err(e) if e.is_conflict() => continue,
                    Err(e) => return Err(e.into()),
                }
            }
            for run in &runs {
                let reason = if !self.is_installed(&run.workflow_id).await? {
                    "its workflow is not installed"
                } else if missing.contains(run.revision.as_str()) {
                    "its workflow changed before this server stored definitions"
                } else {
                    continue;
                };
                tracing::warn!(
                    run = run.id,
                    workflow = run.workflow_id,
                    "a workflow run cannot continue, because {reason}. Cancel it, or install the workflow that it started with"
                );
            }
            return Ok(());
        }
        // Try again with the next cleanup.
        Ok(())
    }
}
