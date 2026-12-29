use crate::{
    Boxed, Change, Document, DocumentKey, HEAD, JOB, Job, JobStatus, MAX_TRIES, PROJECT, Reactor,
    State, SubjectBindings, VIEW,
    admission::check_signature,
    check::{SavedRows, rebuilt_through},
    conflict,
    execution::Head,
    index::{Index, RECENT},
    links::{Arrival, ChangedEdges, Published, difference},
    news::Told,
    over_limit,
    protocol::SETTINGS,
    readonly::is_unavailable,
};
use ph_wire::Fault;

/// The last ordinal whose saved hashes an earlier reducer could have written.
/// Its revision counts the rebuilds.
pub(crate) const REBUILDS: &str = "rebuilds";
use anyhow::{Context, Result};
use ph_store::{Commit, StoreError, Stream};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeSet;

/// A read view that a commit replaces. Both documents come without links.
pub(crate) struct Publication {
    pub previous: Option<Document>,
    pub document: Document,
    pub edges: ChangedEdges,
}
impl Publication {
    /// The events for the subscribers. `edges` says which links started and
    /// which ones ended.
    pub(crate) fn told(&self) -> Vec<Told> {
        let (old, new) = (self.previous.as_ref(), &self.document);
        let changed = &self.edges;
        if !new.ready() || (old == Some(new) && changed.is_empty()) {
            return vec![];
        }
        let mut told = vec![];
        let change = if new.deleted() {
            Change::Deleted
        } else if old.is_none_or(|d| !d.ready()) {
            Change::Created
        } else {
            Change::Updated
        };
        let edges = changed.len() as u32;
        for ((id, _), added) in changed {
            let (child, parent) = match added {
                true => (Change::ChildAdded, Change::ParentAdded),
                false => (Change::ChildRemoved, Change::ParentRemoved),
            };
            told.push(Told::Document(new.key(), child, Some(id.clone())));
            let key = DocumentKey::new(id, &new.header.branch);
            told.push(Told::Document(key, parent, Some(new.header.id.clone())));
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
            told.push(Told::Document(new.key(), change, None));
        }
        told
    }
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
            // Another process can have written a later change in between.
            let arrived = job.arrived;
            let arrived = arrived.filter(|_| job.left(&document, previous.as_ref()));
            let view = Published::after(previous.as_ref(), document, links, &self.0.clock, arrived);
            batch
                .guard(HEAD, &slot, head_rev)
                .guard(VIEW, &slot, view_rev)
                .put(VIEW, &slot, view.value()?);
            self.forget_replaced(&slot, before, links, &mut batch);
            index
                .publish(previous.as_ref(), &view, None, &mut batch)
                .await?;
            changes.push(Publication {
                previous: previous.map(|view| view.document),
                document: view.document,
                edges,
            });
        }
        index.finish(&mut batch).await?;
        job.status = JobStatus::ReadReady;
        if self.shares() {
            job.told = changes.iter().flat_map(Publication::told).collect();
        }
        batch
            .guard(JOB, id, rev)
            .put(JOB, id, json!(job))
            .forget(PROJECT, id);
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
        arrived: Option<Arrival>,
    ) -> Result<Option<(Publication, Commit)>> {
        let [(_, head)] = made else {
            return Ok(None);
        };
        let document = &head.document;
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
        let view = Published::after(
            previous.as_ref(),
            document.without_links(),
            head.links,
            &self.0.clock,
            arrived,
        );
        let mut batch = Commit::default();
        batch
            .guard(VIEW, &slot, revision)
            .put(VIEW, &slot, view.value()?);
        let mut index = Index::new(self);
        index
            .publish(previous.as_ref(), &view, None, &mut batch)
            .await?;
        index.finish(&mut batch).await?;
        let change = Publication {
            previous: previous.map(|view| view.document),
            document: view.document,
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
        for told in changes.iter().flat_map(Publication::told) {
            self.tell(told);
        }
        self.observe(crate::Observation::Published {
            id: &job.id,
            duration,
            emit: started.elapsed(),
            operations: job.result.as_ref().map_or(0, |r| r.appended),
        });
        job.notify(self);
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
        let (_, view) = self.published(&key.storage_key()).await?;
        let listed = match (view, self.head(key).await?.1) {
            (None, Some(head)) => self.listed(&head.document).await?,
            _ => None,
        };
        self.calculate(key, true, &SubjectBindings::new(), listed)
            .await
    }
    /// `found` has the accounts of stored operations that had none.
    pub(crate) async fn rederive(
        &self,
        key: &DocumentKey,
        verify: bool,
        found: &SubjectBindings,
    ) -> Result<Document> {
        self.calculate(key, verify, found, None).await
    }
    /// `listed` is the time of the last change if the view is lost.
    fn calculate<'a>(
        &'a self,
        key: &'a DocumentKey,
        verify: bool,
        found: &'a SubjectBindings,
        listed: Option<Arrival>,
    ) -> Boxed<'a, Document> {
        Box::pin(self.calculate_all(key, verify, found, listed))
    }
    async fn calculate_all(
        &self,
        key: &DocumentKey,
        verify: bool,
        found: &SubjectBindings,
        listed: Option<Arrival>,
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
            self.settle_slug(key, Some(&old), &head, &mut batch).await?;
            // The keyframes have the decisions without these accounts.
            if self.2 == State::Converting
                || !found.is_empty()
                || !self.keyframe_issues(key).await?.is_empty()
            {
                self.purge_keyframes(key, &mut batch).await?;
            }
            head.index_references(&mut batch, false);
            let (marked, through) = self.record::<Value>(SETTINGS, REBUILDS).await?;
            // The upgrade of the groups has a mark of its own.
            let ruled = self.2 == State::Converting
                && head.document.header.document_type == ph_policy::GROUP_DOCUMENT_TYPE;
            let through = if !ruled && saved.reducer_changed(&old.document, &p) {
                self.store().head().await?
            } else {
                rebuilt_through(through.as_ref()).min(self.store().head().await?)
            };
            let slot = key.storage_key();
            let (view_rev, mut previous) = self.published(&slot).await?;
            let arrived = match &previous {
                Some(_) => None,
                None => Some(listed.unwrap_or_else(|| Arrival::written(&head.document))),
            };
            let edges = match &mut previous {
                Some(Published {
                    document, links, ..
                }) => {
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
                .put(SETTINGS, REBUILDS, json!(through));
            Self::index_access(None, &head, &mut batch);
            let view = Published::after(
                previous.as_ref(),
                head.document,
                head.links,
                &self.0.clock,
                arrived,
            );
            batch.put(VIEW, &slot, view.value()?);
            let mut index = Index::new(self);
            index
                .publish(previous.as_ref(), &view, Some(&links), &mut batch)
                .await?;
            index.finish(&mut batch).await?;
            let regrouped = view.document.header.document_type == ph_policy::GROUP_DOCUMENT_TYPE
                && key.branch == "main"
                && self
                    .write_members(&key.document_id, &p.membership, false, &mut batch)
                    .await?;
            let change = Publication {
                previous: previous.map(|view| view.document),
                document: view.document,
                edges,
            };
            let told = change.told();
            match self.commit_heads(batch, &told).await {
                Err(e) if e.is_conflict() => continue,
                Err(e) => return Err(e.into()),
                Ok(_) => {
                    self.0.states.forget(&key.document_id);
                    for event in told {
                        self.emit(event.into());
                    }
                    if regrouped {
                        self.refresh_later().await;
                    }
                    return p.document.joined();
                }
            }
        }
        Err(over_limit())
    }
    /// Rebuild every document whose model is there. Gives their number.
    pub async fn rebuild_all(&self) -> Result<usize> {
        let mut place = Rebuilding::default();
        let mut count = 0;
        while !place.is_done() {
            count += self.rebuild_page(&mut place, 64).await?.rebuilt;
        }
        Ok(count)
    }
    /// As [`Reactor::rebuild_all`], but look at the next documents of this
    /// number. `place` is where the next call goes on. Each document changes in
    /// one commit, so a reader always gets a complete one, and an edit at the
    /// same time wins. A call that ended in the middle can run again.
    pub async fn rebuild_page(&self, place: &mut Rebuilding, documents: u32) -> Result<Rebuilt> {
        let after = place.after.as_deref();
        let space = match place.pass {
            Pass::Entries => RECENT,
            _ => HEAD,
        };
        let page = self.store().scan(space, "", after, documents).await?;
        let mut done = Rebuilt {
            seen: page.len(),
            ..Rebuilt::default()
        };
        let Some(last) = page.last() else {
            place.pass = match place.pass {
                Pass::Entries => Pass::Groups,
                Pass::Groups => Pass::Others,
                Pass::Others | Pass::Done => Pass::Done,
            };
            place.after = None;
            return Ok(done);
        };
        let after = last.key.clone();
        if place.pass == Pass::Entries {
            for entry in page {
                if let Some((key, time)) = self.settle_entry(&entry.key).await? {
                    self.rebuild_known(&key, Some(time)).await?;
                }
            }
            place.after = Some(after);
            return Ok(done);
        }
        for entry in page {
            let head: Head = serde_json::from_value(entry.value)?;
            let group = head.document.header.document_type == ph_policy::GROUP_DOCUMENT_TYPE;
            if group != (place.pass == Pass::Groups) {
                continue;
            }
            if self.rebuild_known(&head.document.key(), None).await? {
                done.rebuilt += 1;
            }
        }
        place.after = Some(after);
        Ok(done)
    }
    /// Rebuild a document of a page. False if its model is not there.
    async fn rebuild_known(&self, key: &DocumentKey, listed: Option<Arrival>) -> Result<bool> {
        let accounts = SubjectBindings::new();
        match self.calculate(key, true, &accounts, listed).await {
            Err(error) if is_unavailable(&error) => {
                tracing::warn!(document = %key.document_id, "not rebuilt: {error}");
                Ok(false)
            }
            // A purge removed it after the read of the page.
            Err(_) if self.head(key).await?.1.is_none() => Ok(false),
            result => {
                result.with_context(|| format!("document {}", key.document_id))?;
                Ok(true)
            }
        }
    }
}

/// Where [`Reactor::rebuild_page`] goes on.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Rebuilding {
    pass: Pass,
    after: Option<String>,
}
impl Rebuilding {
    pub fn is_done(&self) -> bool {
        self.pass == Pass::Done
    }
}
/// The entries of the last changes come first. They have the times of lost
/// views, and one look at all of them is enough. A document can depend on its
/// groups, so they come before the others.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
enum Pass {
    #[default]
    Entries,
    Groups,
    Others,
    Done,
}
/// What one page did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Rebuilt {
    pub seen: usize,
    pub rebuilt: usize,
}
