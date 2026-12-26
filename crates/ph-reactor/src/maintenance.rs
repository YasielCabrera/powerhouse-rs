use crate::{
    Change, Document, DocumentKey, Event, HEAD, JOB, Job, JobStatus, MAX_TRIES, PROJECT, Reactor,
    State, SubjectBindings, VIEW,
    admission::check_signature,
    check::{SavedRows, rebuilt_through},
    conflict,
    execution::Head,
    index::Index,
    links::{ChangedEdges, Published, difference},
    over_limit,
    protocol::SETTINGS,
    readonly::is_unavailable,
    refusal::is_passing,
};
use ph_wire::Fault;

/// The last ordinal whose saved hashes an earlier reducer could have written.
/// Its revision counts the rebuilds.
pub(crate) const REBUILDS: &str = "rebuilds";
use anyhow::{Context, Result};
use ph_store::{Commit, StoreError, Stream};
use serde_json::{Value, json};
use std::collections::BTreeSet;

/// A read view that a commit replaces. Both documents come without links.
pub(crate) struct Publication {
    previous: Option<Document>,
    document: Document,
    edges: ChangedEdges,
}

impl Reactor {
    /// Bring the documents up to date with the operations already written.
    /// `refresh_groups` does the same for a changed group.
    pub async fn project_pending(&self) -> Result<()> {
        // Job ids sort by admission, so changes are published in that order.
        for entry in self.entries(PROJECT).await? {
            self.project(&entry.key).await?;
        }
        Ok(())
    }
    /// The same at a start, which one document must not stop.
    pub(crate) async fn project_unfinished(&self) -> Result<()> {
        for entry in self.entries(PROJECT).await? {
            match self.project(&entry.key).await {
                Err(error) if is_passing(&error) => return Err(error),
                // Its document stays as it was for readers. The others go on.
                Err(error) => {
                    let document = match self.record::<Value>(JOB, &entry.key).await? {
                        (_, Some(job)) => job["documentId"].as_str().map(str::to_owned),
                        _ => None,
                    };
                    tracing::error!(
                        job = entry.key,
                        document,
                        "a stored write cannot be published: {}",
                        ph_wire::reason(&error)
                    );
                }
                Ok(()) => {}
            }
        }
        Ok(())
    }
    /// The highest ordinal up to which every operation is in the documents
    /// that readers get. It is the head of the store if nothing waits.
    pub async fn settled_through(&self, head: u64) -> Result<u64> {
        let mut settled = head;
        // Job ids sort by admission, so the oldest operations are among these.
        for entry in self.store().scan(PROJECT, "", None, 512).await? {
            let Some(job) = self.record::<Job>(JOB, &entry.key).await?.1 else {
                continue;
            };
            let appended = job.result.map_or(0, |result| result.appended) as u64;
            let mut last = 0;
            for at in &job.consistency_token.coordinates {
                let stream = Stream::new(&at.document_id, &at.branch, &at.scope);
                let index = at.operation_index.into();
                let events = self.store().stream(&stream, index, 1).await?;
                last = events.first().map_or(last, |event| last.max(event.ordinal));
            }
            // One commit appends all operations of a job.
            if appended > 0 && last > 0 {
                settled = settled.min(last.saturating_sub(appended));
            }
        }
        Ok(settled)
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
        let started = ph_rt::time::Instant::now();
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
        let mut index = Index::new(self);
        for key in keys {
            let slot = key.storage_key();
            let (head_rev, head) = self.head(&key).await?;
            let Head {
                document, links, ..
            } = head.context(Fault::DOCUMENT_NOT_FOUND)?;
            let (view_rev, previous) = self.published(&slot).await?;
            let before = previous.as_ref().map(|view| view.links);
            let edges = self.changed_edges(&slot, before.unwrap_or_default(), links);
            let edges = edges.await?.ok_or_else(|| {
                StoreError::Conflict("the links changed during their publication".into())
            })?;
            batch
                .guard(HEAD, &slot, head_rev)
                .guard(VIEW, &slot, view_rev)
                .put(VIEW, &slot, Published::value(&document, links)?);
            self.forget_replaced(&slot, before, links, &mut batch);
            let old = previous.as_ref().map(|view| &view.document);
            index
                .publish(old, &document, links, None, &mut batch)
                .await?;
            changes.push(Publication {
                previous: previous.map(|view| view.document),
                document,
                edges,
            });
        }
        index.finish(&mut batch).await?;
        job.status = JobStatus::ReadReady;
        batch
            .guard(JOB, id, rev)
            .put(JOB, id, json!(job))
            .delete(PROJECT, id);
        self.store().commit(batch).await?;
        let group = changes
            .iter()
            .any(|change| change.document.header.document_type == ph_policy::GROUP_DOCUMENT_TYPE);
        self.announce(&job, started.elapsed(), changes);
        // Nobody waits for the documents that name the group.
        if group {
            self.refresh_later().await;
        }
        Ok(())
    }
    /// The publication for the commit of a job, if the job changes one document
    /// and none of its links. Every other job needs a second commit.
    pub(crate) async fn publication(
        &self,
        made: &[(usize, Head)],
    ) -> Result<Option<(Publication, Commit)>> {
        let [(_, head)] = made else {
            return Ok(None);
        };
        let document = &head.document.without_links();
        if !self.projections_enabled()
            || self.config().projection_worker
            || document.header.document_type == ph_policy::GROUP_DOCUMENT_TYPE
        {
            return Ok(None);
        }
        let slot = document.key().storage_key();
        let (revision, previous) = self.published(&slot).await?;
        let before = previous.as_ref().map(|view| view.links);
        if before.unwrap_or_default() != head.links {
            return Ok(None);
        }
        let mut batch = Commit::default();
        batch.guard(VIEW, &slot, revision).put(
            VIEW,
            &slot,
            Published::value(document, head.links)?,
        );
        let previous = previous.map(|view| view.document);
        let mut index = Index::new(self);
        index
            .publish(previous.as_ref(), document, head.links, None, &mut batch)
            .await?;
        index.finish(&mut batch).await?;
        let change = Publication {
            previous,
            document: document.clone(),
            edges: ChangedEdges::new(),
        };
        Ok(Some((change, batch)))
    }
    /// Tell the subscribers what a commit of this job published.
    pub(crate) fn announce(
        &self,
        job: &Job,
        duration: std::time::Duration,
        changes: Vec<Publication>,
    ) {
        let started = ph_rt::time::Instant::now();
        for change in changes {
            self.changes(change.previous.as_ref(), &change.document, change.edges);
        }
        self.observe(crate::Observation::Published {
            id: &job.id,
            duration,
            emit: started.elapsed(),
            operations: job.result.as_ref().map_or(0, |r| r.appended),
        });
        job.notify(self);
    }
    /// Both documents come without their links. `changed` says which ones
    /// started and which ones ended.
    fn changes(&self, old: Option<&Document>, new: &Document, changed: ChangedEdges) {
        if !new.ready() || (old == Some(new) && changed.is_empty()) {
            return;
        }
        let change = if new.deleted() {
            Change::Deleted
        } else if old.is_none_or(|d| !d.ready()) {
            Change::Created
        } else {
            Change::Updated
        };
        let edges = changed.len() as u32;
        for ((id, _), added) in changed {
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

    /// This number moves when a stored document changed without a new operation.
    /// A caller that remembers what it read from documents then reads again.
    pub async fn rebuilds(&self) -> Result<u64> {
        Ok(self.store().get(SETTINGS, REBUILDS).await?.revision)
    }
    /// Re-evaluate an existing physical log using stored identity evidence
    /// and a transactionally checked set of group changes. No domain effects
    /// are reissued. A dirty group marker survives interrupted rebuilding.
    pub async fn rebuild(&self, key: &DocumentKey) -> Result<Document> {
        self.rederive(key, true, &SubjectBindings::new()).await
    }
    /// `found` has the accounts of stored operations that had none.
    pub(crate) async fn rederive(
        &self,
        key: &DocumentKey,
        verify: bool,
        found: &SubjectBindings,
    ) -> Result<Document> {
        for _ in 0..MAX_TRIES {
            let (rev, old) = self.head(key).await?;
            let old = old.context(Fault::DOCUMENT_NOT_FOUND)?;
            let mut log = self.log(key, Some(&old)).await?;
            log.accounts.extend(found.clone());
            if verify {
                for op in log.history.streams.values().flatten() {
                    check_signature(key, &op.action, None)?;
                }
            }
            let mut batch = Commit::default();
            let saved = SavedRows::read(&log);
            let (p, mut head) = self.derive(key, log, &mut batch).await?;
            self.move_accounts(&old, found, &mut batch).await?;
            self.aliases(&mut batch, key, Some(&old), &head).await?;
            // The keyframes have the decisions without these accounts.
            if self.2 == State::Converting
                || !found.is_empty()
                || !self.keyframe_issues(key).await?.is_empty()
            {
                self.purge_keyframes(key, &mut batch).await?;
            }
            head.index_references(&mut batch, false);
            let (marked, through) = self.record::<Value>(SETTINGS, REBUILDS).await?;
            let through = if saved.reducer_changed(&old.document, &p) {
                self.store().head().await?
            } else {
                rebuilt_through(through.as_ref()).min(self.store().head().await?)
            };
            let slot = key.storage_key();
            let (view_rev, previous) = self.published(&slot).await?;
            let mut previous = previous.map(|view| (view.document, view.links));
            let edges = match &mut previous {
                Some((document, links)) => {
                    // Without its links a damaged view says nothing about them.
                    if self.link(document, *links).await? {
                        let edges = difference(&document.relationships, &p.document.relationships);
                        *document = document.without_links();
                        edges
                    } else {
                        ChangedEdges::new()
                    }
                }
                None => difference(&[], &p.document.relationships),
            };
            let links = p.links.clone();
            self.repair_links(old.links, &mut head, p.links, &mut batch)
                .await?;
            batch
                .guard(HEAD, &slot, rev)
                .guard(VIEW, &slot, view_rev)
                .guard(SETTINGS, REBUILDS, marked)
                .put(HEAD, &slot, json!(head))
                .put(VIEW, &slot, Published::value(&head.document, head.links)?)
                .put(SETTINGS, REBUILDS, json!(through));
            Self::index_access(None, &head, &mut batch);
            let old = previous.as_ref().map(|(document, _)| document);
            let mut index = Index::new(self);
            index
                .publish(old, &head.document, head.links, Some(&links), &mut batch)
                .await?;
            index.finish(&mut batch).await?;
            let regrouped = head.document.header.document_type == ph_policy::GROUP_DOCUMENT_TYPE
                && key.branch == "main"
                && self
                    .write_members(&key.document_id, &p.membership, false, &mut batch)
                    .await?;
            match self.commit_heads(batch).await {
                Err(e) if e.is_conflict() => continue,
                Err(e) => return Err(e.into()),
                Ok(_) => {
                    self.0.states.forget(&key.document_id);
                    self.changes(previous.as_ref().map(|(old, _)| old), &head.document, edges);
                    if regrouped {
                        self.refresh_later().await;
                    }
                    return p.document.joined();
                }
            }
        }
        Err(over_limit())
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
