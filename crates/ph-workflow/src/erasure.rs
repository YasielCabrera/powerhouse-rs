//! What a purge takes from the workflows: each run that has data of the
//! document, and the samples of tests that have some.
use crate::{
    Engine, Result, Run, Status, Value, digest,
    history::Listed,
    journal::{CANCEL, RUNS},
    json,
    links::{CALLBACKS, failure_callback},
    pool::POOL,
    services::{DOCUMENTS, UNKNOWN},
};
use anyhow::bail;
use ph_extensions::{Delivery, Processor};
use ph_store::Commit;
use std::collections::{BTreeMap, BTreeSet};

/// What a workflow that called an erased run gets.
pub(crate) const ERASED: &str = "The called run was deleted";

/// Follows the purges for all workflows, also for those of the settings that
/// have no document trigger.
pub(crate) struct Erasure(pub Engine);
#[ph_rt::async_trait]
impl Processor for Erasure {
    fn name(&self) -> &str {
        "workflow-erasure"
    }
    fn accepts(&self, _ty: &str, _scope: &str) -> bool {
        false
    }
    async fn process(&self, delivery: &Delivery, _: &mut Value, _: &mut Commit) -> Result<()> {
        if delivery.event.is_none() {
            let document = &delivery.key.document_id;
            self.0.forget_document(document).await?;
            self.0.discard_samples(document).await?;
        }
        Ok(())
    }
}
/// The payload of a trigger names the document, its drive or its parent.
pub(crate) fn began_with(trigger: &Value, document: &str) -> bool {
    named(trigger).any(|id| id == document)
}
pub(crate) fn named(trigger: &Value) -> impl Iterator<Item = &str> {
    let names = ["documentId", "driveId", "parentId"].into_iter();
    names.filter_map(|name| trigger[name].as_str())
}
/// A text of `value` has this ID, and not only as a part of a longer one.
pub(crate) fn mentions(value: &Value, id: &str) -> bool {
    let part = |c: char| c.is_alphanumeric() || matches!(c, '-' | '_');
    let found = |text: &str| {
        text.match_indices(id)
            .any(|(at, _)| !text[..at].ends_with(part) && !text[at + id.len()..].starts_with(part))
    };
    match value {
        Value::String(text) => found(text),
        Value::Array(items) => items.iter().any(|item| mentions(item, id)),
        Value::Object(fields) => fields
            .iter()
            .any(|(name, value)| found(name) || mentions(value, id)),
        _ => false,
    }
}

impl Engine {
    /// Delete the runs that have data of a document that was erased, their
    /// reruns, and the runs of an erased workflow, also those that still go on.
    pub(crate) async fn forget_document(&self, document: &str) -> Result<()> {
        self.clear_removed().await?;
        // A new run or a new call can come while this looks.
        for _ in 0..64 {
            let runs = self.runs_with(document).await?;
            if runs.is_empty() {
                return Ok(());
            }
            match self.erase(&runs).await {
                Ok(()) => {}
                Err(error)
                    if error
                        .downcast_ref::<ph_store::StoreError>()
                        .is_some_and(ph_store::StoreError::is_conflict) => {}
                Err(error) => return Err(error),
            }
            self.clear_removed().await?;
        }
        bail!("the runs with data of an erased document change all the time")
    }
    /// Delete the runs of those documents that were erased already. For a run
    /// that starts during a purge, which may have looked for runs before.
    pub(crate) async fn forget_erased(&self, documents: &BTreeSet<String>) -> Result<bool> {
        let mut erased = false;
        for document in documents {
            if self.store.is_purged(document).await? {
                self.forget_document(document).await?;
                erased = true;
            }
        }
        Ok(erased)
    }
    async fn runs_with(&self, document: &str) -> Result<BTreeSet<String>> {
        // Not a workflow of the settings that has the same ID.
        let erased = !self.flows.contains_key(document);
        let mark = digest(&document)?;
        let mut found = BTreeSet::new();
        let mut reruns: BTreeMap<String, Vec<String>> = BTreeMap::new();
        let mut after: Option<String> = None;
        loop {
            let listed = self.listed(after.as_deref(), 128).await?;
            let last = listed.len() < 128;
            after = listed.last().map(|job| job.run.id.clone());
            let rows = listed.iter().flat_map(|job| {
                let id = &job.run.id;
                [format!("{id}/{mark}"), format!("{id}/{UNKNOWN}")]
            });
            let rows: Vec<_> = rows.collect();
            let keys: Vec<_> = rows.iter().map(String::as_str).collect();
            let rows = self.store.lookup(DOCUMENTS, &keys).await?;
            let rows: BTreeSet<_> = rows.into_iter().map(|row| row.key).collect();
            for Listed { run, earlier, .. } in listed {
                if let Some(previous) = run.previous.clone() {
                    reruns.entry(previous).or_default().push(run.id.clone());
                }
                let recorded = rows.contains(&format!("{}/{mark}", run.id));
                let unknown = earlier || rows.contains(&format!("{}/{UNKNOWN}", run.id));
                if (erased && run.workflow_id == document)
                    || began_with(&run.trigger, document)
                    || recorded
                    || (unknown && self.shows(&run, document).await?)
                {
                    found.insert(run.id);
                }
            }
            if last {
                break;
            }
        }
        let mut open: Vec<_> = found.iter().cloned().collect();
        while let Some(run) = open.pop() {
            for rerun in reruns.remove(&run).unwrap_or_default() {
                if found.insert(rerun.clone()) {
                    open.push(rerun);
                }
            }
        }
        Ok(found)
    }
    /// Whether the data of a run names a document. Only for a run that does
    /// not say of which documents it has data.
    async fn shows(&self, run: &Run, document: &str) -> Result<bool> {
        let mut entry = serde_json::to_value(self.read(&run.id).await?.entry)?;
        if let Some(run) = entry["run"].as_object_mut() {
            // Where the workflow is says nothing about the data.
            for name in ["workflowId", "workflowName", "driveId", "publisher"] {
                run.remove(name);
            }
        }
        if mentions(&entry, document) {
            return Ok(true);
        }
        let kept = self.kept(&format!("{}/", run.id)).await?;
        Ok(kept.values().any(|value| mentions(value, document)))
    }
    async fn erase(&self, runs: &BTreeSet<String>) -> Result<()> {
        let ids: Vec<_> = runs.iter().collect();
        for ids in ids.chunks(64) {
            let mut batch = Commit::default();
            let _turn = self.pool_turn().await;
            let (revision, mut pool) = self.pool().await?;
            for id in ids {
                let row = self.store.get(RUNS, id).await?;
                let Some(value) = row.value else {
                    continue;
                };
                let job = Listed::decode(value, row.revision)?;
                let mut run = job.run.clone();
                let parent = run.parent.as_ref().map(|parent| &parent.run_id);
                if !run.status.terminal() && !parent.is_some_and(|id| runs.contains(id)) {
                    // The workflow that waits for this one has to go on.
                    run.status = Status::Cancelled;
                    run.error = Some(ERASED.into());
                    if let Some((key, callback)) = failure_callback(&run)? {
                        batch.put(CALLBACKS, key, callback);
                    }
                }
                self.leave(&mut pool, id, &mut batch).await?;
                self.remove_links(id, &mut batch).await?;
                self.release_claim(&job, &mut batch).await?;
                Self::remove_run(&mut batch, &job)?;
                batch.delete(CANCEL, *id);
            }
            if batch.changes.is_empty() {
                continue;
            }
            batch
                .guard(POOL, "slots", revision)
                .put(POOL, "slots", json!(pool));
            self.store.commit(batch).await?;
            // A place can be free now, and a caller waits for its message.
            self.wake.notify_one();
            let mut answers = self.answers.lock().unwrap_or_else(|e| e.into_inner());
            answers.retain(|(run, _), _| !runs.contains(run));
        }
        Ok(())
    }
}

#[test]
fn an_id_is_found_as_a_whole() {
    let value = json!({"text":"see doc-1, please","list":[{"doc-22":1}]});
    assert!(mentions(&value, "doc-1"));
    assert!(mentions(&value, "doc-22"));
    assert!(!mentions(&value, "doc-2"));
    assert!(!mentions(&value, "doc"));
}
