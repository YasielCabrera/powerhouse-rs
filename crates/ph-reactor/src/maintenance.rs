use crate::{
    Change, Document, DocumentKey, Event, GROUP, GROUP_DIRTY, HEAD, JOB, Job, JobStatus, MAX_TRIES,
    PROJECT, Reactor, VIEW, admission::check_signature, conflict, execution::Head, over_limit,
    readonly::is_unavailable,
};
use anyhow::{Context, Result};
use ph_store::{Commit, StoreError};
use serde_json::json;
use std::collections::BTreeSet;

impl Reactor {
    /// Bring the documents up to date with the operations already written.
    pub async fn project_pending(&self) -> Result<()> {
        // Job ids sort by admission, so changes are published in that order.
        for entry in self.entries(PROJECT).await? {
            self.project(&entry.key).await?;
        }
        self.refresh_groups().await
    }
    pub(crate) async fn project(&self, id: &str) -> Result<()> {
        for _ in 0..MAX_TRIES {
            match self.publish(id).await {
                Ok(()) => return Ok(()),
                Err(e) if conflict(&e) => continue,
                Err(e) => return Err(e),
            }
        }
        Err(over_limit())
    }
    async fn publish(&self, id: &str) -> Result<()> {
        let started = web_time::Instant::now();
        let (rev, job) = self.record::<Job>(JOB, id).await?;
        let Some(mut job) = job else { return Ok(()) };
        if job.status != JobStatus::WriteReady {
            return Ok(());
        }
        let mut batch = Commit::default();
        let mut keys: BTreeSet<_> = job
            .consistency_token
            .coordinates
            .iter()
            .map(|c| DocumentKey::new(&c.document_id, &c.branch))
            .collect();
        if keys.is_empty() {
            keys.insert(job.key());
        }
        let mut changes = vec![];
        for key in keys {
            let slot = key.storage_key();
            let (head_rev, head) = self.head(&key).await?;
            let document = head.context("DocumentNotFoundError")?.document;
            let (view_rev, previous) = self.record::<Document>(VIEW, &slot).await?;
            batch
                .guard(HEAD, &slot, head_rev)
                .guard(VIEW, &slot, view_rev)
                .put(VIEW, &slot, json!(document));
            changes.push((previous, document));
        }
        job.status = JobStatus::ReadReady;
        batch
            .guard(JOB, id, rev)
            .put(JOB, id, json!(job))
            .delete(PROJECT, id);
        self.store().commit(batch).await?;
        if changes
            .iter()
            .any(|(_, doc)| doc.header.document_type == ph_policy::GROUP_DOCUMENT_TYPE)
        {
            self.refresh_groups().await?;
        }
        for (previous, document) in changes {
            self.changes(previous.as_ref(), &document);
        }
        self.observe(crate::Observation::Published {
            id,
            duration: started.elapsed(),
            operations: job.result.as_ref().map_or(0, |r| r.appended),
        });
        job.notify(self);
        Ok(())
    }
    fn changes(&self, old: Option<&Document>, new: &Document) {
        if !new.ready() || old == Some(new) {
            return;
        }
        let change = if new.deleted() {
            Change::Deleted
        } else if old.is_none_or(|d| !d.ready()) {
            Change::Created
        } else {
            Change::Updated
        };
        let before: BTreeSet<_> = old
            .into_iter()
            .flat_map(|d| {
                d.relationships
                    .iter()
                    .map(|e| (&e.target_id, &e.relationship_type))
            })
            .collect();
        let after: BTreeSet<_> = new
            .relationships
            .iter()
            .map(|e| (&e.target_id, &e.relationship_type))
            .collect();
        let mut edges = 0;
        for edge in before.symmetric_difference(&after) {
            edges += 1;
            let (id, _) = *edge;
            let added = after.contains(edge);
            self.emit(Event::Document {
                key: new.key(),
                change: if added {
                    Change::ChildAdded
                } else {
                    Change::ChildRemoved
                },
                related: Some(id.clone()),
            });
            self.emit(Event::Document {
                key: DocumentKey::new(id, &new.header.branch),
                change: if added {
                    Change::ParentAdded
                } else {
                    Change::ParentRemoved
                },
                related: Some(new.header.id.clone()),
            });
        }
        // An add/remove already delivered a relationship notification.
        // Distinguish an edge-only commit from a mixed batch, which also
        // changes another revision (or edits metadata on an existing edge).
        let edge_only = edges != 0
            && change == Change::Updated
            && old.is_some_and(|prior| {
                new.revision(ph_wire::DOCUMENT)
                    .checked_sub(prior.revision(ph_wire::DOCUMENT))
                    == Some(edges)
                    && new
                        .revisions
                        .iter()
                        .all(|(scope, n)| scope == ph_wire::DOCUMENT || prior.revision(scope) == *n)
            });
        if !edge_only {
            self.emit(Event::Document {
                key: new.key(),
                change,
                related: None,
            });
        }
    }

    pub(crate) async fn refresh_groups(&self) -> Result<()> {
        let dirty = self.entries(GROUP_DIRTY).await?;
        if dirty.is_empty() {
            return Ok(());
        }
        let ids: BTreeSet<_> = dirty.iter().map(|e| e.key.as_str()).collect();
        let mut waiting = BTreeSet::new();
        for entry in self.entries(HEAD).await? {
            let head: Head = serde_json::from_value(entry.value)?;
            if head.groups.iter().any(|id| ids.contains(id.as_str())) {
                match self.rebuild(&head.document.key()).await {
                    Ok(_) => {}
                    Err(e) if e.is::<StoreError>() => return Err(e),
                    // Read access follows the current members without this
                    // rebuild. Repeat it when the document can be replayed.
                    Err(e) => {
                        let document = &head.document.header.id;
                        tracing::warn!(%document, "a changed group is not applied to the stored result: {e:#}");
                        waiting.extend(head.groups);
                    }
                }
            }
        }
        for group in dirty {
            if waiting.contains(&group.key) {
                continue;
            }
            let mut done = Commit::default();
            done.guard(GROUP_DIRTY, &group.key, group.revision)
                .delete(GROUP_DIRTY, &group.key);
            match self.store().commit(done).await {
                Err(e) if e.is_conflict() => (),
                Err(e) => return Err(e.into()),
                Ok(_) => (),
            }
        }
        Ok(())
    }
    /// Re-evaluate an existing physical log using stored identity evidence
    /// and a transactionally checked set of group changes. No domain effects
    /// are reissued. A dirty group marker survives interrupted rebuilding.
    pub async fn rebuild(&self, key: &DocumentKey) -> Result<Document> {
        for _ in 0..MAX_TRIES {
            let (rev, old) = self.head(key).await?;
            let old = old.context("DocumentNotFoundError")?;
            let log = self.log(key, Some(&old)).await?;
            for op in log.history.streams.values().flatten() {
                check_signature(key, &op.action, None)?;
            }
            let mut batch = Commit::default();
            let (p, head) = self.derive(key, log, &mut batch).await?;
            self.move_accounts(&old, &mut batch).await?;
            self.aliases(&mut batch, key, Some(&old), &head).await?;
            if !self.keyframe_issues(key).await?.is_empty() {
                self.purge_keyframes(key, &mut batch).await?;
            }
            head.index_references(&mut batch, false);
            let slot = key.storage_key();
            let (view_rev, previous) = self.record::<Document>(VIEW, &slot).await?;
            batch
                .guard(HEAD, &slot, rev)
                .guard(VIEW, &slot, view_rev)
                .put(HEAD, &slot, json!(head))
                .put(VIEW, &slot, json!(head.document));
            if head.document.header.document_type == ph_policy::GROUP_DOCUMENT_TYPE
                && key.branch == "main"
            {
                batch.put(GROUP, &key.document_id, json!(p.membership));
            }
            match self.commit_heads(batch).await {
                Err(e) if e.is_conflict() => continue,
                Err(e) => return Err(e.into()),
                Ok(_) => {
                    self.changes(previous.as_ref(), &head.document);
                    return Ok(head.document);
                }
            }
        }
        Err(over_limit())
    }
    /// Offline consistency check for operators. Compare all branches and scopes
    /// including deleted and protected documents, without exposing their data
    /// through a filtered client view or repairing mismatches as a side effect.
    pub async fn verify_projections(&self) -> Result<usize> {
        let heads = self.entries(HEAD).await?;
        let mut remaining: BTreeSet<_> = self
            .entries(VIEW)
            .await?
            .into_iter()
            .map(|e| e.key)
            .collect();
        let mut history_keys = BTreeSet::new();
        let mut after = 0;
        loop {
            let page = self.store().feed(after, 512).await?;
            if page.is_empty() {
                break;
            }
            for event in page {
                let row = crate::event_row(&event)?;
                let key = row.context.key();
                check_signature(&key, &row.operation.action, None)?;
                history_keys.insert(key.storage_key());
                after = event.ordinal;
            }
        }
        let count = heads.len();
        for entry in heads {
            let current: Head = serde_json::from_value(entry.value)?;
            let key = current.document.key();
            anyhow::ensure!(
                key.storage_key() == entry.key
                    && remaining.remove(&entry.key)
                    && history_keys.remove(&entry.key),
                "missing projection or history: {key:?}"
            );
            let (_, published) = self.record::<Document>(VIEW, &entry.key).await?;
            let replay = self.replay(&key).await?.document;
            anyhow::ensure!(
                self.keyframe_issues(&key).await?.is_empty(),
                "invalid keyframes: {key:?}"
            );
            anyhow::ensure!(
                replay == current.document,
                "head differs from replay: {key:?}"
            );
            anyhow::ensure!(
                published.as_ref() == Some(&replay),
                "read view differs from replay: {key:?}"
            );
        }
        anyhow::ensure!(
            remaining.is_empty() && history_keys.is_empty(),
            "orphaned projection or history"
        );
        Ok(count)
    }

    pub async fn rebuild_all(&self) -> Result<usize> {
        let mut keys = Vec::new();
        for entry in self.entries(HEAD).await? {
            let head: Head = serde_json::from_value(entry.value)?;
            keys.push((
                head.document.header.document_type != ph_policy::GROUP_DOCUMENT_TYPE,
                head.document.key(),
            ));
        }
        keys.sort();
        let mut count = 0;
        for (_, key) in &keys {
            match self.rebuild(key).await {
                Err(error) if is_unavailable(&error) => {
                    tracing::warn!(document = %key.document_id, "not rebuilt: {error}");
                }
                result => {
                    result?;
                    count += 1;
                }
            }
        }
        Ok(count)
    }
}
