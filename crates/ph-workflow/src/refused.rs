//! The payloads of the calls that a workflow refused. The history has a run for
//! each of them, also when somebody sends calls all the time. So only the
//! latest payloads stay, up to a limit for each workflow, and the runs lose the
//! others.
use crate::{
    Engine, Result, Run, Value,
    history::{size, too_large},
    journal::RUNS,
    json,
};
use anyhow::Context;
use ph_store::Commit;

/// `<workflow>/<position>` names the run. The position is the number of bytes
/// that the workflow had refused before, so it also says how much came later.
pub(crate) const REFUSED: &str = "workflow.refused";
/// The bytes that each workflow has refused since its list was last empty.
const COUNTS: &str = "workflow.refused.bytes";
/// Even a short payload counts as much as the rest of its run needs.
const LEAST: usize = 1024;

impl Engine {
    /// Count the payload of a refused run and drop those that are over the limit
    /// now. `batch` has the row of the run as its first change. It also changes
    /// the pool, so no two calls are counted at the same time.
    pub(crate) async fn count_refused(&self, run: &Run, batch: &mut Commit) -> Result<()> {
        let flow = &run.workflow_id;
        let count = self.store.get(COUNTS, flow).await?;
        let position = count.value.as_ref().and_then(Value::as_u64).unwrap_or(0);
        let bytes = size(&run.trigger)?;
        let end = position + bytes.max(LEAST) as u64;
        let first = end.saturating_sub(self.limits.refused_bytes as u64);
        batch
            .guard(COUNTS, flow, count.revision)
            .put(COUNTS, flow, json!(end));
        let row = batch.changes.first_mut().and_then(|row| row.2.as_mut());
        let row = row.context("no row of the run")?;
        if position < first {
            row["run"]["trigger"] = too_large(bytes);
        } else {
            let key = format!("{flow}/{position:020}");
            row["refused"] = json!(key);
            batch.put(REFUSED, key, json!(run.id));
        }
        let (prefix, end) = (format!("{flow}/"), format!("{flow}/{first:020}"));
        let mut after: Option<String> = None;
        loop {
            let rows = self.store.scan(REFUSED, &prefix, after.as_deref(), 64);
            let mut rows = rows.await?;
            let more = rows.len() == 64;
            rows.retain(|row| row.key < end);
            let ids: Vec<_> = rows.iter().filter_map(|row| row.value.as_str()).collect();
            for run in self.store.lookup(RUNS, &ids).await? {
                let mut row = run.value;
                let payload = &mut row["run"]["trigger"];
                *payload = too_large(size(payload)?);
                row.as_object_mut()
                    .context("invalid run")?
                    .remove("refused");
                batch
                    .guard(RUNS, &run.key, run.revision)
                    .put(RUNS, run.key, row);
            }
            let all = more && rows.len() == 64;
            after = rows.last().map(|row| row.key.clone());
            for row in rows {
                batch.delete(REFUSED, row.key);
            }
            if !all {
                return Ok(());
            }
        }
    }
    /// Forget the counts of the workflows whose refused runs are all gone.
    pub(crate) async fn tidy_refused(&self) -> Result<()> {
        let mut after: Option<String> = None;
        loop {
            let counts = self.store.scan(COUNTS, "", after.as_deref(), 64).await?;
            let Some(last) = counts.last() else {
                return Ok(());
            };
            after = Some(last.key.clone());
            for count in counts {
                let prefix = format!("{}/", count.key);
                if !self.store.scan(REFUSED, &prefix, None, 1).await?.is_empty() {
                    continue;
                }
                let mut batch = Commit::default();
                batch
                    .guard(COUNTS, &count.key, count.revision)
                    .delete(COUNTS, count.key);
                match self.store.commit(batch).await {
                    // Another call was refused in the meantime.
                    Err(error) if error.is_conflict() => {}
                    result => drop(result?),
                }
            }
        }
    }
}
