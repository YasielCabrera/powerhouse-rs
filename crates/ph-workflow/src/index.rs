//! The order of the runs in the lists: a small row for each run, and another
//! one while it waits. The rows are in groups, one for each workflow, drive
//! and kind of trigger. The filters of a list choose whole groups, so a list
//! reads no row of a run that they leave out.
use crate::{Engine, Result, Run, Value, digest, history::Listed, journal::RUNS, json, pool::POOL};
use anyhow::{Context, bail};
use ph_store::{Commit, Entry, MemoryStore, Store};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::Arc,
};

pub(crate) const INDEX: &str = "workflow.index";
/// After each key of a group.
const END: char = '~';
const PAGE: u32 = 128;

#[derive(Clone, Copy, PartialEq)]
pub(crate) enum List {
    /// All runs. The last one comes first.
    All,
    /// The runs that wait. Whoever waits longest comes first.
    Waiting,
}
impl List {
    fn prefix(self) -> &'static str {
        match self {
            Self::All => "all/",
            Self::Waiting => "waiting/",
        }
    }
}
/// What the row of a run says. None of it ever changes.
#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Place {
    pub id: String,
    fired_at: u64,
    pub workflow_id: String,
    pub drive_id: Option<String>,
    pub trigger_kind: String,
}
impl Place {
    fn of(run: &Run) -> Self {
        Self {
            id: run.id.clone(),
            fired_at: run.fired_at,
            workflow_id: run.workflow_id.clone(),
            drive_id: run.drive_id.clone(),
            trigger_kind: run.trigger_kind.clone(),
        }
    }
    fn key(&self, list: List) -> Result<String> {
        let workflow = in_workflow(list, &self.workflow_id)?;
        let group = digest(&(&self.drive_id, &self.trigger_kind))?;
        let time = time_key(list, self.fired_at);
        let id = match list {
            List::All => opposite(&self.id),
            List::Waiting => self.id.clone(),
        };
        Ok(format!("{workflow}{}/{time}{id}", &group[..32]))
    }
}
fn in_workflow(list: List, id: &str) -> Result<String> {
    Ok(format!("{}{}/", list.prefix(), &digest(&id)?[..32]))
}
/// A store reads its keys only in ascending order.
fn time_key(list: List, time: u64) -> String {
    let time = match list {
        List::All => !time,
        List::Waiting => time,
    };
    format!("{time:016x}")
}
/// The IDs of runs are UUIDs, which this puts in the opposite order.
fn opposite(id: &str) -> String {
    let digit = |c: char| match c.to_digit(16) {
        Some(n) => char::from_digit(15 - n, 16).unwrap_or(c),
        None => c,
    };
    id.chars().map(digit).collect()
}
fn put(batch: &mut Commit, list: List, place: &Place) -> Result<()> {
    batch.put(INDEX, place.key(list)?, serde_json::to_value(place)?);
    Ok(())
}
fn put_all(batch: &mut Commit, run: &Run) -> Result<()> {
    let place = Place::of(run);
    put(batch, List::All, &place)?;
    if run.waiting.is_some() {
        put(batch, List::Waiting, &place)?;
    }
    Ok(())
}
/// Follow a change of the row of a run. `before` is the run in that row, or
/// null for a new run.
pub(crate) fn follow(batch: &mut Commit, before: &Value, run: &Run) -> Result<()> {
    if before.is_null() {
        return put_all(batch, run);
    }
    let waited = !before["waiting"].is_null();
    if waited != run.waiting.is_some() {
        let place = Place::of(run);
        if waited {
            batch.delete(INDEX, place.key(List::Waiting)?);
        } else {
            put(batch, List::Waiting, &place)?;
        }
    }
    Ok(())
}
pub(crate) fn remove(batch: &mut Commit, run: &Run) -> Result<()> {
    let place = Place::of(run);
    batch.delete(INDEX, place.key(List::All)?);
    if run.waiting.is_some() {
        batch.delete(INDEX, place.key(List::Waiting)?);
    }
    Ok(())
}

/// The runs of one workflow, drive and kind of trigger.
pub(crate) struct Group {
    /// Of any of its runs.
    pub place: Place,
    prefix: String,
    rows: VecDeque<Entry>,
    /// The next rows come after this key.
    after: String,
    more: bool,
    page: u32,
}
/// The runs of some groups in the order of the list.
pub(crate) struct Feed {
    store: Arc<dyn Store>,
    /// Only the runs before this one.
    end: Option<(u64, String)>,
    /// The next run of each group.
    next: BTreeMap<String, (Place, Group)>,
}
impl Feed {
    pub async fn next(&mut self) -> Result<Option<Place>> {
        let Some((_, (place, group))) = self.next.pop_first() else {
            return Ok(None);
        };
        self.advance(group).await?;
        Ok(Some(place))
    }
    async fn advance(&mut self, mut group: Group) -> Result<()> {
        loop {
            while let Some(row) = group.rows.pop_front() {
                let place: Place = serde_json::from_value(row.value)?;
                let end = self.end.as_ref();
                if end.is_none_or(|(time, id)| (place.fired_at, &place.id) < (*time, id)) {
                    let order = row.key[group.prefix.len()..].to_owned();
                    self.next.insert(order, (place, group));
                    return Ok(());
                }
            }
            if !group.more {
                return Ok(());
            }
            let after = Some(group.after.as_str());
            let rows = self.store.scan(INDEX, &group.prefix, after, group.page);
            let rows = rows.await?;
            group.more = rows.len() == group.page as usize;
            group.page = (group.page * 2).min(PAGE);
            if let Some(last) = rows.last() {
                group.after.clone_from(&last.key);
            }
            group.rows = rows.into();
        }
    }
}

impl Engine {
    /// The groups of a list, or only those of one workflow. This reads about
    /// two rows for each, and not all of their runs.
    pub(crate) async fn groups(&self, list: List, workflow: Option<&str>) -> Result<Groups> {
        let store = if self.stored_pool().await?.1.indexed {
            self.store.clone()
        } else {
            self.unindexed().await?
        };
        let prefix = match workflow {
            Some(id) => in_workflow(list, id)?,
            None => list.prefix().to_owned(),
        };
        let mut groups: Vec<Group> = vec![];
        let mut after: Option<String> = None;
        let mut limit = 1;
        loop {
            let rows = store.scan(INDEX, &prefix, after.as_deref(), limit).await?;
            let full = rows.len() == limit as usize;
            let known = groups.len();
            for row in rows {
                match groups.last_mut() {
                    Some(group) if row.key.starts_with(&group.prefix) => {
                        group.after.clone_from(&row.key);
                        group.rows.push_back(row);
                    }
                    _ => {
                        let end = row.key.rfind('/').context("invalid row of a list")? + 1;
                        groups.push(Group {
                            place: serde_json::from_value(row.value.clone())?,
                            prefix: row.key[..end].to_owned(),
                            after: row.key.clone(),
                            rows: [row].into(),
                            more: false,
                            page: 4,
                        });
                    }
                }
            }
            let Some(last) = groups.last_mut().filter(|_| full) else {
                return Ok(Groups {
                    store,
                    list,
                    groups,
                });
            };
            last.more = true;
            // Skip the other runs of this group. Small groups come together.
            after = Some(format!("{}{END}", last.prefix));
            limit = (2 * (groups.len() - known) as u32).clamp(1, PAGE);
        }
    }
    /// The same rows in memory, for as long as the store does not have them.
    async fn unindexed(&self) -> Result<Arc<dyn Store>> {
        let store = MemoryStore::default();
        let mut after = None;
        loop {
            let runs = self.listed(after.as_deref(), PAGE).await?;
            let mut batch = Commit::default();
            for Listed { run, .. } in &runs {
                put_all(&mut batch, run)?;
            }
            store.commit(batch).await?;
            let last = runs.last().filter(|_| runs.len() == PAGE as usize);
            let Some(last) = last else {
                return Ok(Arc::new(store));
            };
            after = Some(last.run.id.clone());
        }
    }
    /// Delete the rows of runs that an earlier version deleted. It leaves the
    /// lists as they are, and does not always mark them.
    pub(crate) async fn unlist(&self, gone: &[&Place], batch: &mut Commit) -> Result<()> {
        let mut keys = vec![];
        for place in gone {
            keys.extend([place.key(List::All)?, place.key(List::Waiting)?]);
        }
        let keys: Vec<_> = keys.iter().map(String::as_str).collect();
        for row in self.store.lookup(INDEX, &keys).await? {
            batch.delete(INDEX, row.key);
        }
        Ok(())
    }
    /// Add the rows of some runs that an earlier version stored. Requests go on
    /// in the meantime, and new runs write their own rows. False after the last
    /// ones.
    pub(crate) async fn index_some(&self, place: &mut Indexing, rows: u32) -> Result<bool> {
        if !place.begun {
            if self.stored_pool().await?.1.indexed {
                return Ok(false);
            }
            // An earlier version can have deleted runs without their rows.
            self.clear(INDEX, "").await?;
            place.begun = true;
        }
        let limit = place.limit.unwrap_or(PAGE).min(rows);
        let runs = self.listed(place.after.as_deref(), limit).await?;
        let mut batch = Commit::default();
        for Listed { run, revision, .. } in &runs {
            batch.guard(RUNS, &run.id, *revision);
            put_all(&mut batch, run)?;
        }
        match self.store.commit(batch).await {
            Ok(_) => {}
            Err(error) if error.is_conflict() => {
                // One of them went on. Fewer do that less often.
                place.limit = Some((limit / 2).max(1));
                return Ok(true);
            }
            Err(error) => return Err(error.into()),
        }
        place.limit = None;
        let Some(last) = runs.last().filter(|_| runs.len() == limit as usize) else {
            self.note_indexed().await?;
            return Ok(false);
        };
        place.after = Some(last.run.id.clone());
        Ok(true)
    }
    async fn note_indexed(&self) -> Result<()> {
        for _ in 0..32 {
            let _turn = self.pool_turn().await;
            let (revision, mut pool) = self.stored_pool().await?;
            pool.indexed = true;
            let mut batch = Commit::default();
            batch
                .guard(POOL, "slots", revision)
                .put(POOL, "slots", json!(pool));
            match self.store.commit(batch).await {
                Ok(_) => return Ok(()),
                Err(error) if error.is_conflict() => {}
                Err(error) => return Err(error.into()),
            }
        }
        bail!("workflow scheduler busy")
    }
}
/// How far the runs of an earlier version have their rows.
#[derive(Default)]
pub(crate) struct Indexing {
    begun: bool,
    after: Option<String>,
    limit: Option<u32>,
}
/// The groups of a list, from which the caller takes those it wants.
pub(crate) struct Groups {
    store: Arc<dyn Store>,
    list: List,
    pub groups: Vec<Group>,
}
impl Groups {
    /// The runs before `end`, or all.
    pub async fn feed(self, end: Option<(u64, String)>) -> Result<Feed> {
        let start = end.as_ref().map(|(time, _)| time_key(self.list, *time));
        let mut feed = Feed {
            store: self.store,
            end,
            next: BTreeMap::new(),
        };
        for mut group in self.groups {
            if let Some(start) = &start {
                let start = format!("{}{start}", group.prefix);
                group.after = group.after.max(start);
            }
            feed.advance(group).await?;
        }
        Ok(feed)
    }
}
