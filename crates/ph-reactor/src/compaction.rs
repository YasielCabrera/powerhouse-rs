//! Remove stored records that nothing needs any more. The operation log and
//! the results of the documents stay the same. Every commit leaves a complete
//! store, so the work can stop at any point and start again later.
use crate::{
    BATCH, DocumentKey, HEAD, INPUT, JOB, Job, JobStatus, MAX_TRIES, PROJECT, Reactor,
    SubjectBindings, conflict, damage::parse, execution::Head, index::RECENT, jobs::BatchIndex,
    over_limit, protocol::SETTINGS,
};
use anyhow::Result;
use ph_store::{Commit, StoreError};
use ph_wire::{parse_millis, timestamp};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};

/// What `Reactor::compact` changed. All zero means that nothing was left to do.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Compaction {
    /// Documents whose record of an earlier version was made smaller.
    pub documents: usize,
    pub keyframes_rewritten: usize,
    /// Keyframes of an earlier version that no read could use.
    pub keyframes_removed: usize,
    pub receipts: usize,
    /// Keys without a value that finished jobs of an earlier version left.
    pub markers: usize,
}

/// The records that this version removes together with their revisions. Nobody
/// writes the ID of a job or a batch again, and no commit guards the revision of
/// a place in the list of recent documents. All other deleted records keep their
/// keys, because a guard can still ask for the revision.
const FORGOTTEN: [&str; 5] = [INPUT, PROJECT, JOB, RECENT, BATCH];
/// In how many of them the keys that an earlier version left are gone.
const SWEPT: &str = "swept";

/// Where [`Reactor::compact_page`] goes on.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Compacting {
    #[default]
    Begin,
    /// After the document with this key.
    Documents(String),
    Receipts(Pruning),
    Markers(Sweep),
    Done,
}
impl Compacting {
    pub fn is_done(&self) -> bool {
        matches!(self, Self::Done)
    }
}

/// Where [`Reactor::sweep_page`] goes on.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Sweep {
    started: bool,
    /// A position in [`FORGOTTEN`].
    namespace: usize,
    after: Option<String>,
}
impl Sweep {
    /// Whether nothing is left to look at. The store remembers this too.
    pub fn is_done(&self) -> bool {
        self.namespace >= FORGOTTEN.len()
    }
}

/// Where [`Reactor::prune_page`] goes on.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Pruning {
    /// The time before which receipts are old, and the batches that had an
    /// unfinished job at the start. A caller that loses this gets a new one.
    #[serde(skip)]
    round: Option<(i64, BTreeSet<String>)>,
    after: Option<String>,
    done: bool,
}
impl Pruning {
    /// Whether all receipts were looked at.
    pub fn is_done(&self) -> bool {
        self.done
    }
}

impl Reactor {
    /// Convert the records of earlier versions, and delete job receipts whose
    /// retention time ended.
    pub async fn compact(&self, stop: impl Fn() -> bool) -> Result<Compaction> {
        self.verify_profile().await?;
        let mut total = Compaction::default();
        let mut place = Compacting::default();
        while !stop() && !place.is_done() {
            self.compact_page(&mut place, 256, &mut total, &stop)
                .await?;
        }
        Ok(total)
    }
    /// As [`Reactor::compact`], but look at the next records of this number.
    /// `place` is where the next call goes on, and `total` counts for all calls.
    /// Gives how many documents it looked at.
    pub async fn compact_page(
        &self,
        place: &mut Compacting,
        rows: u32,
        total: &mut Compaction,
        stop: impl Fn() -> bool,
    ) -> Result<usize> {
        let after = match place {
            Compacting::Begin => None,
            Compacting::Documents(after) => Some(after.clone()),
            Compacting::Receipts(receipts) => {
                total.receipts += self.prune_page(receipts, rows).await?;
                if receipts.is_done() {
                    // An earlier version can have run in between, so look in
                    // any case.
                    *place = Compacting::Markers(Sweep {
                        started: true,
                        ..Sweep::default()
                    });
                }
                return Ok(0);
            }
            Compacting::Markers(markers) => {
                total.markers += self.sweep_page(markers, rows).await?;
                if markers.is_done() {
                    *place = Compacting::Done;
                }
                return Ok(0);
            }
            Compacting::Done => return Ok(0),
        };
        // A document can be large, and a page is in the memory as a whole.
        let rows = rows.min(64);
        let page = self.scan_sound(HEAD, "", after.as_deref(), rows).await?;
        match (page.entries.is_empty(), page.next) {
            (true, None) => *place = Compacting::Receipts(Pruning::default()),
            (true, Some(next)) => *place = Compacting::Documents(next),
            (false, _) => {}
        }
        let mut seen = page.damaged.len();
        for row in page.entries {
            if stop() {
                break;
            }
            let head: Head = parse(HEAD, &row.key, row.revision, row.value)?;
            let key = head.document.key();
            if !head.bindings.is_empty() {
                total.documents += usize::from(self.shrink_head(&key).await?);
            }
            let frames = self.rewrite_keyframes(&key, &stop).await?;
            total.keyframes_rewritten += frames.rewritten;
            total.keyframes_removed += frames.removed;
            *place = Compacting::Documents(row.key);
            seen += 1;
        }
        Ok(seen)
    }

    async fn shrink_head(&self, key: &DocumentKey) -> Result<bool> {
        for _ in 0..MAX_TRIES {
            let (revision, head) = self.head(key).await?;
            let Some(mut head) = head.filter(|head| !head.bindings.is_empty()) else {
                return Ok(false);
            };
            let slot = key.storage_key();
            let mut batch = Commit::default();
            self.move_accounts(&head, &SubjectBindings::new(), &mut batch)
                .await?;
            head.bindings.clear();
            batch
                .guard(HEAD, &slot, revision)
                .put(HEAD, &slot, json!(head));
            match self.commit_heads(batch, &[]).await {
                Err(e) if e.is_conflict() => continue,
                result => result?,
            };
            return Ok(true);
        }
        Err(over_limit())
    }

    /// Delete the receipts of jobs that finished before the retention time.
    /// The operations stay in the log, which also recognizes a repeated
    /// action. A batch keeps its receipts until all its jobs finished, because
    /// a waiting job reads the receipts that it depends on.
    pub async fn prune_receipts(&self, stop: impl Fn() -> bool) -> Result<usize> {
        let mut place = Pruning::default();
        let mut removed = 0;
        while !stop() && !place.done {
            removed += self.prune_page(&mut place, 256).await?;
        }
        Ok(removed)
    }
    /// As [`Reactor::prune_receipts`], but look at one page of this many
    /// receipts. `place` is where the next call goes on. A caller that loses it
    /// begins again, and finds the rest.
    pub async fn prune_page(&self, place: &mut Pruning, rows: u32) -> Result<usize> {
        let (Some(retention), false) = (self.config().job_retention, place.done) else {
            place.done = true;
            return Ok(0);
        };
        let (cutoff, unfinished) = match &place.round {
            Some(round) => round,
            None => {
                let now = parse_millis(&timestamp())?;
                let cutoff = now.saturating_sub(i64::try_from(retention.as_millis())?);
                // Only one admission adds jobs to a batch, so this set cannot
                // grow for the jobs before that time.
                let unfinished = self.unfinished_batches().await?;
                place.round.insert((cutoff, unfinished))
            }
        };
        let mut conflicts = 0;
        loop {
            let after = place.after.as_deref();
            let page = self.store().scan(JOB, "", after, rows).await?;
            let last = page.last().map(|row| row.key.clone());
            let mut done = last.is_none();
            let mut batch = Commit::default();
            let mut releases = BTreeMap::<String, usize>::new();
            let mut count = 0;
            for row in page {
                let job: Job = serde_json::from_value(row.value)?;
                // Job ids sort by admission, and no job finishes before that.
                if parse_millis(&job.created_at)? > *cutoff {
                    done = true;
                    break;
                }
                let Some(completed) = &job.completed_at else {
                    continue;
                };
                if !matches!(job.status, JobStatus::ReadReady | JobStatus::Failed)
                    || parse_millis(completed)? > *cutoff
                    || unfinished.contains(&job.meta.batch_id)
                {
                    continue;
                }
                if job.meta.batch_job_ids.is_empty() {
                    *releases.entry(job.meta.batch_id).or_default() += 1;
                }
                batch
                    .guard(JOB, &row.key, row.revision)
                    .forget(JOB, &row.key);
                count += 1;
            }
            if count > 0 {
                let committed = async {
                    self.release_batches(releases, &mut batch).await?;
                    self.store().commit(batch).await?;
                    Ok::<_, anyhow::Error>(())
                };
                match committed.await {
                    // A purge removed one of them. Read the page again.
                    Err(e) if conflict(&e) && conflicts < MAX_TRIES => {
                        conflicts += 1;
                        continue;
                    }
                    result => result?,
                }
            }
            place.done = done;
            place.after = last;
            return Ok(count);
        }
    }

    /// Remove the keys that finished jobs of an earlier version left in the
    /// store, among the next records of this number. `place` is where the next
    /// call goes on. This is done once for each store.
    pub async fn sweep_page(&self, place: &mut Sweep, rows: u32) -> Result<usize> {
        if !place.started {
            place.namespace = self.swept().await?;
            place.started = true;
        }
        let Some(&namespace) = FORGOTTEN.get(place.namespace) else {
            return Ok(0);
        };
        for _ in 0..MAX_TRIES {
            let after = place.after.as_deref();
            let page = self.store().deleted(namespace, after, rows).await?;
            let count = page.keys.len();
            let mut batch = Commit::default();
            for (key, revision) in page.keys {
                // A document can get its earlier place in the list again.
                batch
                    .guard(namespace, &key, revision)
                    .forget(namespace, key);
            }
            let last = page.next.is_none() && place.namespace + 1 == FORGOTTEN.len();
            let mark = last && self.swept().await? < FORGOTTEN.len();
            if mark {
                batch.put(SETTINGS, SWEPT, json!(FORGOTTEN.len()));
            }
            if count > 0 || mark {
                match self.store().commit(batch).await {
                    Err(e) if e.is_conflict() => continue,
                    result => result?,
                };
            }
            if page.next.is_none() {
                place.namespace += 1;
            }
            place.after = page.next;
            return Ok(count);
        }
        Err(over_limit())
    }

    async fn swept(&self) -> Result<usize> {
        let swept = self.store().get(SETTINGS, SWEPT).await?.value;
        Ok(swept.map_or(0, |count| {
            // An earlier version stored `true`, and did not know the last one.
            let count = count.as_u64().and_then(|count| usize::try_from(count).ok());
            count.unwrap_or(FORGOTTEN.len() - 1)
        }))
    }

    async fn unfinished_batches(&self) -> Result<BTreeSet<String>> {
        let mut batches = BTreeSet::new();
        for namespace in [INPUT, PROJECT] {
            let mut after: Option<String> = None;
            loop {
                let page = self
                    .store()
                    .scan(namespace, "", after.as_deref(), 256)
                    .await?;
                let Some(last) = page.last() else { break };
                after = Some(last.key.clone());
                let ids: Vec<_> = page.iter().map(|row| row.key.as_str()).collect();
                for row in self.store().lookup(JOB, &ids).await? {
                    let job: Job = serde_json::from_value(row.value)?;
                    batches.insert(job.meta.batch_id);
                }
            }
        }
        Ok(batches)
    }

    /// Count deleted receipts down in the shared list of their batch, and
    /// delete the list with the last one.
    pub(crate) async fn release_batches(
        &self,
        releases: BTreeMap<String, usize>,
        batch: &mut Commit,
    ) -> Result<()> {
        for (id, removed) in releases {
            let (revision, index) = self.record::<BatchIndex>(BATCH, &id).await?;
            // A cleanup or a purge that ran in between released the same jobs.
            // The caller reads them again.
            let raced = || StoreError::Conflict(format!("batch {id} was released"));
            let mut index = index.ok_or_else(raced)?;
            index.remaining = index.remaining.checked_sub(removed).ok_or_else(raced)?;
            batch.guard(BATCH, &id, revision);
            if index.remaining == 0 {
                batch.forget(BATCH, &id);
            } else {
                batch.put(BATCH, &id, json!(index));
            }
        }
        Ok(())
    }
}
