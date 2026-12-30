use crate::{
    Boxed, Change, Document, DocumentKey, HEAD, JOB, Job, JobStatus, MAX_TRIES, PROJECT, Reactor,
    State, SubjectBindings, VIEW,
    admission::check_signature,
    check::{SavedRows, rebuilt_through},
    conflict,
    damage::{explained, parse, unless_damaged},
    execution::{Added, Head, Log, Made, append_rows},
    index::{CARD, Card, DRIVE, Index, NODE, RECENT, part_of},
    links::{Arrival, ChangedEdges, Linked, Published, difference, edges_of},
    news::Told,
    over_limit,
    protocol::SETTINGS,
    readonly::is_unavailable,
};
use ph_wire::Fault;

/// The last ordinal whose saved hashes an earlier reducer could have written.
/// Its revision counts the rebuilds.
pub(crate) const REBUILDS: &str = "rebuilds";
use anyhow::{Context, Result, ensure};
use ph_store::{Commit, Damage, StoreError, Stream, lookup_around};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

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
    /// `refresh_groups` does the same for a changed group. It ends when somebody
    /// pauses this work, so nothing that was written after that is published.
    pub async fn project_pending(&self) -> Result<()> {
        // Job ids sort by admission, so changes are published in that order.
        for entry in self.entries(PROJECT).await? {
            if !self.projections_enabled() {
                break;
            }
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
        let mut repaired = BTreeSet::new();
        for _ in 0..MAX_TRIES {
            match self.publish(id).await {
                Ok(()) => return Ok(()),
                Err(e) if conflict(&e) => continue,
                Err(e) => {
                    let Some(damage) = crate::damage(&e) else {
                        return Err(e);
                    };
                    if !repaired.insert((damage.namespace.clone(), damage.key.clone()))
                        || !self.repair_pages(damage).await?
                    {
                        return Err(e);
                    }
                }
            }
        }
        Err(over_limit())
    }
    /// The operation is stored, and only the entry for a list is damaged. So
    /// calculate the entry again, because the writer waits for it. False if this
    /// record says more than the operations do.
    async fn repair_pages(&self, damage: &Damage) -> Result<bool> {
        let keys = match damage.namespace.as_str() {
            VIEW | DRIVE => vec![DocumentKey::from_storage_key(&damage.key)?],
            CARD => {
                let key = DocumentKey::from_storage_key(&damage.key)?;
                self.repair_card(&key).await?;
                // A drive can name a document that is not here.
                match self.sound_head(&key).await? {
                    (_, None, false) => vec![],
                    _ => vec![key],
                }
            }
            // Its key has only a hash of the drive.
            NODE => {
                let mut drives = self.all_drives().await?;
                drives.retain(|drive| {
                    let node = damage.key.strip_prefix(&part_of(&drive.storage_key()));
                    node.is_some_and(|node| node.starts_with(':'))
                });
                drives
            }
            _ => return Ok(false),
        };
        tracing::warn!("{damage}, so it is calculated again from the operations");
        for key in keys {
            Box::pin(self.rebuild(&key)).await?;
        }
        Ok(true)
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
    /// and only adds to its links. Every other job needs a second commit.
    pub(crate) async fn publication(
        &self,
        made: &[Made],
        arrived: Option<Arrival>,
    ) -> Result<Option<(Publication, Commit)>> {
        let [Made { head, added, .. }] = made else {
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
        let known = head.links.count.checked_sub(added.len() as u32);
        let known = known.map(|count| Linked {
            count,
            ..head.links
        });
        if known != Some(before.unwrap_or_default()) {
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
        let mut index = Index::with_links(self, &slot, added);
        index
            .publish(previous.as_ref(), &view, None, &mut batch)
            .await?;
        index.finish(&mut batch).await?;
        let change = Publication {
            previous: previous.map(|view| view.document),
            document: view.document,
            edges: edges_of(added),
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
        Ok(self.rebuilt().await?.0)
    }
    /// The same number, and the last ordinal whose saved hashes an earlier
    /// reducer could have written. A damaged record leaves only the number. Then
    /// this can be true for each operation.
    pub(crate) async fn rebuilt(&self) -> Result<(u64, Option<Value>)> {
        let record = self.store().get(SETTINGS, REBUILDS).await;
        let (record, damaged) = unless_damaged(record)?;
        let through = match damaged {
            true => Some(json!(self.store().head().await?)),
            false => record.value,
        };
        Ok((record.revision, through))
    }
    /// Re-evaluate an existing physical log using stored identity evidence
    /// and a transactionally checked set of group changes. No domain effects
    /// are reissued. A dirty group marker survives interrupted rebuilding.
    pub async fn rebuild(&self, key: &DocumentKey) -> Result<Document> {
        let (_, view) = self.sound_view(&key.storage_key()).await?;
        let listed = match (view, self.sound_head(key).await?.1) {
            (None, Some(head)) => self.listed(&head.document).await?,
            _ => None,
        };
        self.repair_card(key).await?;
        let Calculated { document, lost, .. } = self
            .calculate(key, true, &SubjectBindings::new(), listed)
            .await?;
        if let Some(lost) = lost {
            tracing::warn!("{lost}");
        }
        Ok(document)
    }
    /// The entry of a file also says which drives have it, and its own
    /// operations do not. So find them before anything replaces a damaged one.
    async fn repair_card(&self, key: &DocumentKey) -> Result<()> {
        let name = key.storage_key();
        let (card, damaged) = unless_damaged(self.store().get(CARD, &name).await)?;
        if damaged {
            let drives = self.drives_with(key).await?;
            let drives = drives.iter().map(DocumentKey::storage_key).collect();
            let mut batch = Commit::default();
            batch.guard(CARD, &name, card.revision).put(
                CARD,
                &name,
                json!(Card::of_drives(drives)),
            );
            match self.store().commit(batch).await {
                // Somebody else repaired it.
                Err(error) if error.is_conflict() => {}
                result => drop(result?),
            }
        }
        Ok(())
    }
    /// The drives with a node for this document, from the nodes alone.
    async fn drives_with(&self, key: &DocumentKey) -> Result<Vec<DocumentKey>> {
        let mut nodes = BTreeMap::new();
        for drive in self.all_drives().await? {
            if drive.branch == key.branch {
                let part = part_of(&drive.storage_key());
                nodes.insert(format!("{part}:{}", key.document_id), drive);
            }
        }
        let names: Vec<_> = nodes.keys().cloned().collect();
        let mut found = vec![];
        for names in names.chunks(256) {
            let names: Vec<_> = names.iter().map(String::as_str).collect();
            let (rows, damaged) = lookup_around(self.store().as_ref(), NODE, &names).await?;
            let rows = rows.into_iter().map(|row| row.key);
            let rows = rows.chain(damaged.into_iter().map(|damage| damage.key));
            found.extend(rows.filter_map(|node| nodes.remove(&node)));
        }
        Ok(found)
    }
    async fn all_drives(&self) -> Result<Vec<DocumentKey>> {
        let (mut found, mut after) = (vec![], None);
        loop {
            let page = self.scan_sound(DRIVE, "", after.as_deref(), 256).await?;
            let names = page.entries.into_iter().map(|entry| entry.key);
            for name in names.chain(page.damaged.into_iter().map(|damage| damage.key)) {
                found.push(DocumentKey::from_storage_key(&name)?);
            }
            after = page.next;
            if after.is_none() {
                return Ok(found);
            }
        }
    }
    /// The head, and whether it is damaged. The operations then have to tell
    /// what it was, and the commit replaces this revision.
    pub(crate) async fn sound_head(&self, key: &DocumentKey) -> Result<(u64, Option<Head>, bool)> {
        match self.head(key).await {
            Err(ref error) if let Some(damage) = crate::damage(error) => {
                Ok((damage.revision, None, true))
            }
            head => head.map(|(revision, head)| (revision, head, false)),
        }
    }
    /// The read view, if somebody can read it.
    async fn sound_view(&self, slot: &str) -> Result<(u64, Option<Published>)> {
        match self.published(slot).await {
            Err(ref error) if let Some(damage) = crate::damage(error) => {
                Ok((damage.revision, None))
            }
            view => view,
        }
    }
    /// `found` has the accounts of stored operations that had none. A damaged
    /// head stays, because it can have accounts that nothing else has. Only an
    /// operator replaces it, with a rebuild.
    pub(crate) async fn rederive(
        &self,
        key: &DocumentKey,
        verify: bool,
        found: &SubjectBindings,
    ) -> Result<Document> {
        Ok(self.calculate(key, verify, found, None).await?.document)
    }
    /// Decide again about a document of a changed group. The result is how many
    /// operations the log got again.
    pub(crate) async fn decide_again(&self, key: &DocumentKey) -> Result<usize> {
        let none = SubjectBindings::new();
        Ok(self.calculate(key, false, &none, None).await?.again)
    }
    /// `listed` is the time of the last change if the view is lost.
    fn calculate<'a>(
        &'a self,
        key: &'a DocumentKey,
        verify: bool,
        found: &'a SubjectBindings,
        listed: Option<Arrival>,
    ) -> Boxed<'a, Calculated> {
        Box::pin(self.calculate_all(key, verify, found, listed))
    }
    async fn calculate_all(
        &self,
        key: &DocumentKey,
        verify: bool,
        found: &SubjectBindings,
        listed: Option<Arrival>,
    ) -> Result<Calculated> {
        for _ in 0..MAX_TRIES {
            let (rev, old, damaged) = match verify {
                true => self.sound_head(key).await?,
                false => {
                    let (rev, old) = self.head(key).await?;
                    (rev, old, false)
                }
            };
            ensure!(old.is_some() || damaged, Fault::DOCUMENT_NOT_FOUND);
            let mut log = self.log(key, old.as_ref()).await?;
            // A document without its operations must not become a new one.
            ensure!(
                !damaged || log.history.streams.values().any(|rows| !rows.is_empty()),
                "the head is damaged, and the operations are missing"
            );
            log.accounts.extend(found.clone());
            if verify {
                for op in log.history.streams.values().flatten() {
                    check_signature(key, &op.action, None)?;
                }
            }
            let lost = damaged.then(|| lost_accounts(key, &log)).flatten();
            let mut batch = Commit::default();
            let (saved, seen) = (SavedRows::read(&log), log.history.revisions());
            let (mut p, mut head) = self.derive(key, log, &mut batch).await?;
            let changed = old
                .as_ref()
                .is_some_and(|old| saved.reducer_changed(&old.document, &p));
            let mut delta = Added::default();
            // An upgrade changes only what this version calculates.
            let decided = match self.2 == State::Converting {
                true => BTreeMap::new(),
                false => self.to_write_again(key, &saved, &p.rows),
            };
            if !decided.is_empty() {
                drop((p, head));
                let none = ph_history::Delta::default();
                let again = self.write_again(key, old.as_ref(), found, none, &seen, &decided);
                let again = match Box::pin(again).await {
                    Err(e) if conflict(&e) => continue,
                    again => again?,
                };
                (p, head, delta) = (again.projection, again.head, again.delta);
                let rows = p.rows.iter().map(|op| (op.id.as_str(), op)).collect();
                let accounts = [&SubjectBindings::new(), &again.moved];
                append_rows(&mut batch, &head.document, &delta, &rows, accounts, None)?;
            }
            let old_or_new = old.as_ref().unwrap_or(&head);
            self.move_accounts(old_or_new, found, &mut batch).await?;
            self.settle_slug(key, old.as_ref(), &head, verify, &mut batch)
                .await?;
            let mut keyframe = None;
            // The keyframes have the decisions without these accounts.
            if self.2 == State::Converting
                || !found.is_empty()
                || !self.keyframe_issues(key).await?.is_empty()
            {
                self.purge_keyframes(key, &mut batch).await?;
            } else if let Some(anchor) = delta.rows.last() {
                keyframe = Some(anchor);
            }
            head.index_references(&mut batch, false);
            let (marked, through) = self.rebuilt().await?;
            // The upgrade of the groups has a mark of its own.
            let ruled = self.2 == State::Converting
                && head.document.header.document_type == ph_policy::GROUP_DOCUMENT_TYPE;
            let through = if !ruled && changed {
                self.store().head().await?
            } else {
                rebuilt_through(through.as_ref()).min(self.store().head().await?)
            };
            let slot = key.storage_key();
            let (view_rev, mut previous) = self.sound_view(&slot).await?;
            let before = match &old {
                Some(old) => old.links,
                None => {
                    let view = previous.as_ref().map(|view| view.links);
                    self.found_links(&slot, view.unwrap_or_default()).await?
                }
            };
            let arrived = match &previous {
                // No list shows the document as changed, because nobody edited
                // it. The view can also wait for a real edit.
                Some(view) => old
                    .as_ref()
                    .filter(|old| old.document.revisions == view.document.revisions)
                    .map(|_| Arrival(view.changed)),
                None => Some(listed.unwrap_or_else(|| Arrival::written(&head.document))),
            };
            let edges = match &mut previous {
                Some(Published {
                    document, links, ..
                }) => {
                    // Without its links a view says nothing about them.
                    let linked = match self.link(document, *links).await {
                        Err(error) if crate::damage(&error).is_some() => false,
                        linked => linked?,
                    };
                    if linked {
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
            self.repair_links(before, &mut head, p.links, &mut batch)
                .await?;
            if let Some(anchor) = keyframe {
                let touched = delta.touched();
                self.write_keyframes(old.as_ref(), &head, touched.keys(), anchor, &mut batch)
                    .await?;
            }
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
            let mut index = Index::repair(self);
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
                    return Ok(Calculated {
                        document: p.document.joined()?,
                        lost,
                        again: delta.rows.len(),
                    });
                }
            }
        }
        Err(over_limit())
    }
    /// Rebuild every document whose model is there. Gives their number. One that
    /// cannot be rebuilt is an error after all others.
    pub async fn rebuild_all(&self) -> Result<usize> {
        let mut place = Rebuilding::default();
        let (mut count, mut failed) = (0, vec![]);
        while !place.is_done() {
            let page = self.rebuild_page(&mut place, 64).await?;
            count += page.rebuilt;
            failed.extend(page.failed);
            page.lost.iter().for_each(|lost| tracing::warn!("{lost}"));
        }
        ensure!(failed.is_empty(), "{}", failed.join("; "));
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
        let page = self.scan_sound(space, "", after, documents).await?;
        let mut done = Rebuilt {
            seen: page.entries.len() + page.damaged.len(),
            ..Rebuilt::default()
        };
        if done.seen == 0 {
            place.pass = match place.pass {
                Pass::Entries => Pass::Groups,
                Pass::Groups => Pass::Others,
                Pass::Others | Pass::Done => Pass::Done,
            };
            place.after = None;
            return Ok(done);
        }
        let keys = page.entries.iter().map(|entry| &entry.key);
        let keys = keys.chain(page.damaged.iter().map(|damage| &damage.key));
        let after = keys.max().cloned();
        if place.pass == Pass::Entries {
            for entry in page.entries {
                if let Some((key, time)) = self.settle_entry(&entry.key).await? {
                    // The pass over the documents tells of a failure.
                    self.try_to_rebuild(&key, Some(time), &mut Rebuilt::default())
                        .await?;
                }
            }
            place.after = after;
            return Ok(done);
        }
        let mut damaged: Vec<_> = page.damaged.into_iter().map(|damage| damage.key).collect();
        for entry in page.entries {
            let head = parse::<Head>(HEAD, &entry.key, entry.revision, entry.value);
            let head = match head {
                Err(StoreError::Damaged(damage)) => {
                    damaged.push(damage.key);
                    continue;
                }
                head => head?,
            };
            let group = head.document.header.document_type == ph_policy::GROUP_DOCUMENT_TYPE;
            if group == (place.pass == Pass::Groups) {
                self.try_to_rebuild(&head.document.key(), None, &mut done)
                    .await?;
            }
        }
        // Nobody knows whether these are groups, so they come with the groups
        // too. After that they are sound, or the next pass tells why not.
        for name in damaged {
            let key = DocumentKey::from_storage_key(&name)?;
            let mut tried = Rebuilt::default();
            self.try_to_rebuild(&key, None, &mut tried).await?;
            done.rebuilt += tried.rebuilt;
            done.lost.append(&mut tried.lost);
            if place.pass == Pass::Others {
                done.failed.append(&mut tried.failed);
            }
        }
        place.after = after;
        Ok(done)
    }
    /// Rebuild a document of a page. A problem of its records does not stop the
    /// others, but one of the store does.
    async fn try_to_rebuild(
        &self,
        key: &DocumentKey,
        listed: Option<Arrival>,
        done: &mut Rebuilt,
    ) -> Result<()> {
        match self.rebuild_known(key, listed).await {
            Ok(Some(lost)) => {
                done.rebuilt += 1;
                done.lost.extend(lost);
            }
            Ok(None) => {}
            Err(error) => {
                let store = error.chain().find_map(|cause| cause.downcast_ref());
                if !matches!(store, None | Some(StoreError::Damaged(_))) {
                    return Err(error);
                }
                done.failed.push(match crate::damage(&error) {
                    Some(_) => format!("document {}: {}", key.document_id, explained(error)),
                    None => format!("{error:#}"),
                });
            }
        }
        Ok(())
    }
    /// Rebuild a document of a page, and tell what it lacks now. `None` if its
    /// model is not there.
    async fn rebuild_known(
        &self,
        key: &DocumentKey,
        listed: Option<Arrival>,
    ) -> Result<Option<Option<String>>> {
        self.repair_card(key).await?;
        let accounts = SubjectBindings::new();
        match self.calculate(key, true, &accounts, listed).await {
            Err(error) if is_unavailable(&error) => {
                tracing::warn!(document = %key.document_id, "not rebuilt: {error}");
                Ok(None)
            }
            // A purge removed it after the read of the page.
            Err(_) if matches!(self.sound_head(key).await?, (_, None, false)) => Ok(None),
            result => {
                let Calculated { lost, .. } =
                    result.with_context(|| format!("document {}", key.document_id))?;
                Ok(Some(lost))
            }
        }
    }
}

/// A document that came from its log.
struct Calculated {
    document: Document,
    /// What a damaged head can have had, and what the new one lacks.
    lost: Option<String>,
    /// How many operations the log got again.
    again: usize,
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
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Rebuilt {
    pub seen: usize,
    pub rebuilt: usize,
    /// Why others stay as they are.
    pub failed: Vec<String>,
    /// What some of the rebuilt ones can lack now.
    pub lost: Vec<String>,
}
/// A head of an earlier version was the only place of the accounts of its
/// signers.
fn lost_accounts(key: &DocumentKey, log: &Log) -> Option<String> {
    let operations = log.history.streams.values().flatten();
    let signed = operations.filter(|op| op.action.signer_key().is_some());
    let unnamed = signed.filter(|op| !log.accounts.contains_key(&op.id));
    let count = unnamed.count();
    (count > 0).then(|| {
        format!(
            "document {}: its head was damaged, and {count} signed operations have no account now. If the head had their accounts, a grant for one of them no longer counts. Then restore the store from a backup",
            key.document_id
        )
    })
}
