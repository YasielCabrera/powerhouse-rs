//! Where each run is that did not end: in the line for a place, at work, or
//! waiting. One small row has the line and the runs at work, because every
//! start and end changes it. A run that waits, maybe for weeks, has rows of its
//! own, so the small row stays small and only the runs that are due are read.
//! Each change of these rows also writes the small one, whose revision
//! therefore guards all of them.
use crate::{
    Engine, Result, Run, WaitKind, Waitpoint,
    history::Listed,
    journal::{RUNS, conflict},
    json,
};
use ph_store::Commit;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

pub(crate) const POOL: &str = "workflow.scheduler";
/// The runs that wait, by their ID.
const WAITING: &str = "workflow.scheduler.waiting";
/// The same runs in the order of the time at which each has to be looked at. A
/// run that waits only for a person has no such row.
const DUE: &str = "workflow.scheduler.due";
const PAGE: usize = 256;
/// How many waiting runs of an earlier version get their rows at once. Each of
/// them can have a large payload.
const STEP: usize = 64;

#[derive(Default, Serialize, Deserialize)]
pub(crate) struct Pool {
    /// The line: each run and the queue it is in.
    pub pending: Vec<(String, String)>,
    pub active: BTreeMap<String, String>,
    /// How many runs wait.
    #[serde(default)]
    suspended: usize,
    /// How many places of each queue belong to runs that wait for their next
    /// attempt.
    #[serde(default)]
    kept: BTreeMap<String, usize>,
    /// The waiting runs of an earlier version that have no rows yet. With this
    /// name, that version refuses the row and does not lose the others.
    #[serde(default, alias = "waiting", skip_serializing_if = "BTreeMap::is_empty")]
    former: BTreeMap<String, Option<u64>>,
    pub parked: BTreeSet<String>,
    /// The revision that failed. Earlier versions did not record it.
    #[serde(default)]
    pub parked_revisions: BTreeMap<String, String>,
    /// The lists of runs have a row for each run. An earlier version drops this
    /// when it starts a run, because it writes no such row.
    #[serde(default)]
    pub indexed: bool,
}
#[derive(Default, Serialize, Deserialize)]
pub(crate) struct Wait {
    /// None if it waits only for a person.
    pub due: Option<u64>,
    /// The queue in which it keeps its place.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub place: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waitpoint: Option<String>,
}
impl Wait {
    /// As in TypeScript, only a run that waits for the next attempt of a step
    /// keeps its place.
    pub fn of(run: &Run, due: Option<u64>) -> Self {
        let wait = run.waiting.as_ref();
        let retries = |wait: &&Waitpoint| wait.kind == WaitKind::Retry;
        Self {
            due,
            place: wait.filter(retries).map(|_| run.queue()),
            waitpoint: wait.map(|wait| wait.waitpoint_id.clone()),
        }
    }
}
fn due_key(due: u64, id: &str) -> String {
    format!("{due:020}/{id}")
}
impl Pool {
    pub fn is_idle(&self) -> bool {
        self.pending.is_empty() && self.active.is_empty() && self.waiting() == 0
    }
    fn waiting(&self) -> usize {
        self.suspended + self.former.len()
    }
    pub fn counts(&self) -> crate::RunCounts {
        crate::RunCounts {
            in_flight: self.active.len(),
            waiting: self.pending.len(),
            suspended: self.waiting(),
        }
    }
    /// The places of a queue that are taken.
    pub fn busy(&self, queue: &str) -> usize {
        let active = self.active.values().filter(|name| *name == queue).count();
        active + self.kept.get(queue).copied().unwrap_or(0)
    }
    pub fn queued(&self, queue: &str) -> usize {
        self.pending
            .iter()
            .filter(|(_, name)| name == queue)
            .count()
    }
    /// The run begins to wait. It is in no other part of the pool by now.
    pub fn suspend(&mut self, id: &str, wait: Wait, batch: &mut Commit) -> Result<()> {
        let due = wait.due.map(|due| due_key(due, id));
        // It can have waited until now, and a batch changes a row only once.
        batch.changes.retain(|(namespace, key, _)| {
            !(namespace == WAITING && key == id || namespace == DUE && Some(key) == due.as_ref())
        });
        if let Some(due) = due {
            batch.put(DUE, due, json!(true));
        }
        self.suspended += 1;
        if let Some(queue) = &wait.place {
            *self.kept.entry(queue.clone()).or_default() += 1;
        }
        batch.put(WAITING, id, serde_json::to_value(wait)?);
        Ok(())
    }
}
impl Engine {
    /// Every start, end and wait of a run changes the same small row. Take this
    /// from the read of the pool to its commit, so that the changes of this
    /// process wait for each other and do not use up their tries. Then only
    /// another server can be faster.
    pub(crate) async fn pool_turn(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.turns.lock().await
    }
    pub(crate) async fn stored_pool(&self) -> Result<(u64, Pool)> {
        let row = self.store.get(POOL, "slots").await?;
        Ok((
            row.revision,
            row.value
                .map(serde_json::from_value)
                .transpose()?
                // No run has started yet.
                .unwrap_or(Pool {
                    indexed: true,
                    ..Pool::default()
                }),
        ))
    }
    /// The pool for a change, with a row for each run that waits.
    pub(crate) async fn whole_pool(&self) -> Result<(u64, Pool)> {
        loop {
            let (revision, pool) = self.stored_pool().await?;
            if pool.former.is_empty() {
                return Ok((revision, pool));
            }
            match Box::pin(self.give_rows(revision, pool)).await {
                // Another server does the same.
                Err(error) if conflict(&error) => {}
                result => result?,
            }
        }
    }
    /// Without the parked state of workflows that changed since.
    pub(crate) async fn pool(&self) -> Result<(u64, Pool)> {
        let (revision, mut pool) = self.whole_pool().await?;
        self.unpark_changed(&mut pool)?;
        Ok((revision, pool))
    }
    /// Give some waiting runs of an earlier version their rows. Each commit
    /// moves its runs as a whole, so a server can stop after any of them.
    async fn give_rows(&self, revision: u64, mut pool: Pool) -> Result<()> {
        let ids: Vec<_> = pool.former.keys().take(STEP).cloned().collect();
        let keys: Vec<_> = ids.iter().map(String::as_str).collect();
        let mut runs = BTreeMap::new();
        for row in self.store.lookup(RUNS, &keys).await? {
            // One that cannot be read must not stop the others.
            let run = Listed::decode(row.value, row.revision).ok();
            runs.insert(row.key, run.map(|listed| listed.run));
        }
        let mut batch = Commit::default();
        for id in ids {
            let due = pool.former.remove(&id).flatten();
            let Some(run) = runs.remove(&id) else {
                continue;
            };
            let unknown = Wait {
                due,
                ..Wait::default()
            };
            let wait = run.map_or(unknown, |run| Wait::of(&run, due));
            pool.suspend(&id, wait, &mut batch)?;
        }
        batch
            .guard(POOL, "slots", revision)
            .put(POOL, "slots", json!(pool));
        self.store.commit(batch).await?;
        Ok(())
    }
    /// Take the run out of the pool, wherever it is. `pool` was read before.
    pub(crate) async fn leave(&self, pool: &mut Pool, id: &str, batch: &mut Commit) -> Result<()> {
        let line = pool.pending.len();
        pool.pending.retain(|(other, _)| other != id);
        if pool.active.remove(id).is_some() || pool.pending.len() < line {
            return Ok(());
        }
        let Some(row) = self.store.get(WAITING, id).await?.value else {
            return Ok(());
        };
        let wait: Wait = serde_json::from_value(row)?;
        batch.delete(WAITING, id);
        if let Some(due) = wait.due {
            batch.delete(DUE, due_key(due, id));
        }
        pool.suspended = pool.suspended.saturating_sub(1);
        if let Some(queue) = wait.place
            && let Some(places) = pool.kept.get_mut(&queue)
        {
            *places = places.saturating_sub(1);
            if *places == 0 {
                pool.kept.remove(&queue);
            }
        }
        Ok(())
    }
    /// Look at each run that waits.
    pub(crate) async fn each_wait(&self, mut look: impl FnMut(String, Wait)) -> Result<()> {
        let mut after: Option<String> = None;
        loop {
            let rows = self.store.scan(WAITING, "", after.as_deref(), PAGE as u32);
            let rows = rows.await?;
            let last = rows.len() < PAGE;
            after = rows.last().map(|row| row.key.clone());
            for row in rows {
                look(row.key, serde_json::from_value(row.value)?);
            }
            if last {
                return Ok(());
            }
        }
    }
    /// When the next run after `now` has to be looked at.
    pub(crate) async fn next_due(&self, now: u64) -> Result<Option<u64>> {
        let after = due_key(now.saturating_add(1), "");
        let rows = self.store.scan(DUE, "", Some(&after), 1).await?;
        let due = rows.first().and_then(|row| row.key.split_once('/'));
        Ok(due.map(|(due, _)| due.parse()).transpose()?)
    }
    /// The runs to look at `now`. A run whose wait is over comes before the line,
    /// because the next attempt of a step goes before other runs.
    pub(crate) async fn due(&self, cancelled: &BTreeSet<String>, now: u64) -> Result<Vec<String>> {
        let pool = self.whole_pool().await?.1;
        let mut due = pool.active.into_keys().collect::<Vec<_>>();
        if pool.suspended > 0 {
            let cancelled: Vec<_> = cancelled.iter().map(String::as_str).collect();
            for keys in cancelled.chunks(PAGE) {
                let rows = self.store.lookup(WAITING, keys).await?;
                due.extend(rows.into_iter().map(|row| row.key));
            }
            let end = due_key(now.saturating_add(1), "");
            let mut after: Option<String> = None;
            let mut limit = 8;
            loop {
                let rows = self.store.scan(DUE, "", after.as_deref(), limit).await?;
                let full = rows.len() == limit as usize;
                let rows = rows.into_iter().map(|row| row.key);
                let keys: Vec<_> = rows.take_while(|key| *key < end).collect();
                let done = !full || keys.len() < limit as usize;
                for key in &keys {
                    let id = key.split_once('/').map_or("", |(_, id)| id);
                    if !cancelled.contains(&id) {
                        due.push(id.to_owned());
                    }
                }
                if done {
                    break;
                }
                after = keys.last().cloned();
                limit = PAGE as u32;
            }
        }
        due.extend(pool.pending.into_iter().map(|(id, _)| id));
        Ok(due)
    }
}
