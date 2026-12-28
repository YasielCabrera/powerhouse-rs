//! Moves old operations out of the database, for a store that has a place for
//! them, see [`ph_store::segments`]. Every read finds them there, so this only
//! decides what almost nobody reads any more.
use anyhow::Result;
use ph_rt::{
    duty::{Budget, Duty, Next},
    time::UNIX_EPOCH,
};
use ph_sdk::{DocumentKey, Reactor};
use ph_store::{Commit, Space, segments::Segments};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::time::Duration;

pub(crate) const NAME: &str = "powerhouse/segments";
const RECORD: (&str, &str) = ("runtime.segments", "round");

const DAY: u64 = 24 * 60 * 60 * 1000;
/// An operation moves after this time, if every reader of the log has it.
const OLD: u64 = 7 * DAY;
/// A reader does not hold operations back for longer than this. It can be a
/// peer that never comes again. It still finds them, only slower.
const ANYWAY: u64 = 30 * DAY;
/// When the database is nearly full, everything moves that every reader has,
/// and what is older than a day in any case.
const TIGHT: u64 = DAY;
/// How often a round can begin then.
const OFTEN: u64 = DAY / 4;
/// A smaller file is not worth its requests.
const LEAST: u32 = 100;
/// Rows that a segment reads, deletes and writes.
const ROWS: usize = 1000;

/// Readers whose rows are in memory at once. The row of a peer can be large.
const PAGE: u32 = 8;

/// The position in a row, if it has one.
type Place = fn(&Value) -> Option<u64>;

/// Everybody with a position in the log. These are all of them, so add a new
/// one here:
///
/// - A peer: what the server scanned for it, the documents that it still has to
///   get from their beginning, and the operations that it did not confirm.
/// - A processor: its checkpoint, and the drives and records that have a place
///   of their own.
/// - The search for unused attachments, and the list of the used models.
///
/// Some have no row here. The workflows, the structure of the drives and the
/// news of the subscriptions keep their place in memory and begin at the end of
/// the log. `processor.drive` and `processor.progress` are from versions before
/// there was a store with segments. `sync.inbox` has operations of others that
/// are not in the log yet. An export, a check and a rebuild read everything and
/// have no place in the log.
///
/// Nothing breaks if a reader comes later than the move: a late edit, a new
/// peer or a processor that begins again reads the files.
const READERS: &[(&str, Place)] = &[
    ("sync.channel", |channel| {
        let scanned = channel["progress"]["scanned"].as_u64();
        let behind = channel["catchUp"].as_object().into_iter().flatten();
        let sent = channel["outbox"].as_array().into_iter().flatten();
        let sent = sent.filter_map(|pointer| pointer["source"].as_u64());
        // The operation itself is not read yet.
        let sent = sent.map(|source| source.saturating_sub(1));
        let behind = behind.filter_map(|(_, after)| after.as_u64());
        scanned.into_iter().chain(behind).chain(sent).min()
    }),
    ("processor.checkpoint", |row| row["ordinal"].as_u64()),
    ("processor.drives", |drive| {
        let records = drive["records"].as_object().into_iter().flatten();
        let records = records.filter_map(|(_, record)| record["cursor"].as_u64());
        records.chain(drive["joined"].as_u64()).min()
    }),
    // The position of one document only saves work, so it is not in this list.
    ("attachments.names.position", |row| row["at"].as_u64()),
    ("runtime.used-models", |used| used["through"].as_u64()),
];

/// What the last pass stored.
#[derive(Default, Serialize, Deserialize)]
#[serde(default)]
struct Round {
    /// The head of the log at some moments, about one for each day. The log has
    /// no times of this server, and the ones of a client can be wrong.
    heads: Vec<(u64, u64)>,
    now: Option<Now>,
}
/// A round that has not ended.
#[derive(Serialize, Deserialize)]
struct Now {
    through: u64,
    /// The last document and branch.
    after: Option<(String, String)>,
}
impl Round {
    /// Note the head after each period. Returns when the next one is due.
    fn note(&mut self, now: u64, head: u64, period: u64) -> (bool, u64) {
        let last = self.heads.last().map(|(at, _)| *at);
        // A clock that went back must not stop this for a long time.
        self.heads.retain(|(at, _)| *at <= now);
        let due = last.is_none_or(|last| last > now || now - last >= period);
        if due {
            self.heads.push((now, head));
            // One that is older than `ANYWAY` is enough.
            let old = self.heads.iter().filter(|(at, _)| now - at >= ANYWAY);
            let old = old.count().saturating_sub(1);
            self.heads.drain(..old);
        }
        let last = self.heads.last().map_or(now, |(at, _)| *at);
        (due, last + period)
    }
    /// The head of this time ago.
    fn before(&self, now: u64, age: u64) -> u64 {
        let heads = self.heads.iter().rev();
        let mut heads = heads.filter(|(at, _)| now.saturating_sub(*at) >= age);
        heads.next().map_or(0, |(_, head)| *head)
    }
}

pub(crate) struct Mover(pub Reactor);
impl Mover {
    /// The place of the reader that is the furthest behind.
    async fn read_through(&self, budget: &Budget) -> Result<u64> {
        let mut first = u64::MAX;
        for (namespace, place) in READERS {
            let mut after: Option<String> = None;
            loop {
                let store = self.0.store();
                let rows = store.scan(namespace, "", after.as_deref(), PAGE).await?;
                budget.rows(rows.len());
                first = rows
                    .iter()
                    .filter_map(|row| place(&row.value))
                    .fold(first, u64::min);
                match rows.last() {
                    Some(row) if rows.len() == PAGE as usize => after = Some(row.key.clone()),
                    _ => break,
                }
            }
        }
        Ok(first)
    }
    async fn save(&self, round: &Round) -> Result<()> {
        let mut batch = Commit::default();
        batch.put(RECORD.0, RECORD.1, json!(round));
        self.0.store().commit(batch).await?;
        Ok(())
    }
    /// Move what is old in one document. False if the budget ended first.
    async fn document(
        &self,
        segments: &dyn Segments,
        (id, branch): (&str, &str),
        through: u64,
        budget: &Budget,
    ) -> Result<bool> {
        // An edit, a read and a late edit begin at a keyframe. The one before
        // the new operations stays, so none of them needs a file.
        let key = DocumentKey::new(id, branch);
        let Some(keyframe) = self.0.last_keyframe(&key, through).await? else {
            return Ok(true);
        };
        let through = keyframe.saturating_sub(1);
        loop {
            if segments.move_out(id, branch, through, LEAST).await? == 0 {
                return Ok(true);
            }
            budget.rows(ROWS);
            if budget.spent() {
                return Ok(false);
            }
        }
    }
}
#[ph_rt::async_trait]
impl Duty for Mover {
    fn name(&self) -> &str {
        NAME
    }
    async fn pass(&self, budget: &Budget) -> Result<Next> {
        let store = self.0.store();
        let Some(segments) = store.segments() else {
            return Ok(Next::Change(None));
        };
        let now = store.now_ms().await?;
        let row = store.get(RECORD.0, RECORD.1).await?.value;
        // A round that this version cannot read begins again.
        let mut round: Round = row
            .and_then(|row| serde_json::from_value(row).ok())
            .unwrap_or_default();
        let space = store.space();
        let over = |percent| space.is_some_and(|space| space.is_over(percent));
        let tight = over(Space::TIGHT);
        let (period, old, anyway) = match tight {
            true => (OFTEN, 0, TIGHT),
            false => (DAY, OLD, ANYWAY),
        };
        let (mut changed, mut next) = round.note(now, store.head().await?, period);
        // It can get tight before the next day.
        if over(Space::HIGH) {
            next = next.min(now + OFTEN);
        }
        if changed && round.now.is_none() {
            let read = self.read_through(budget).await?;
            let through = round.before(now, old);
            let through = through.min(read.max(round.before(now, anyway)));
            // Also if a round went as far before. A restored store has all of its
            // operations in the database again.
            if through > 0 {
                let after = None;
                round.now = Some(Now { through, after });
            }
        }
        while let Some(now) = &mut round.now {
            let after = now.after.as_ref();
            let after = after.map(|(id, branch)| (id.as_str(), branch.as_str()));
            let found = segments.next_document(after, now.through, LEAST).await?;
            budget.item();
            changed = true;
            let Some(found) = found else {
                round.now = None;
                break;
            };
            let name = (found.document_id, found.branch);
            if found.enough {
                let names = (name.0.as_str(), name.1.as_str());
                match self.document(segments, names, now.through, budget).await {
                    Ok(true) => {}
                    Ok(false) => {
                        self.save(&round).await?;
                        return Ok(Next::Now);
                    }
                    Err(error) => {
                        // The other documents go on. The next round tries again.
                        now.after = Some(name);
                        self.save(&round).await?;
                        return Err(error.context("old operations were not moved"));
                    }
                }
            }
            now.after = Some(name);
            if budget.spent() {
                self.save(&round).await?;
                return Ok(Next::Now);
            }
        }
        if changed {
            self.save(&round).await?;
        }
        let left = segments.clean().await?;
        let next = left.map_or(next, |left| next.min(left));
        Ok(Next::At(UNIX_EPOCH + Duration::from_millis(next)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_age_comes_from_the_clock_of_the_server() {
        let mut round = Round::default();
        let start = 1000 * DAY;
        assert_eq!(round.note(start, 5, DAY), (true, start + DAY));
        assert_eq!(round.note(start + DAY - 1, 9, DAY), (false, start + DAY));
        for day in 1..=60 {
            assert!(round.note(start + day * DAY, 5 + day * 10, DAY).0);
        }
        let now = start + 60 * DAY;
        assert_eq!(round.before(now, OLD), 5 + 53 * 10);
        assert_eq!(round.before(now, ANYWAY), 5 + 30 * 10);
        assert_eq!(round.heads.len(), 31);
        // A server that slept for a long time.
        assert_eq!(round.before(now + 100 * DAY, ANYWAY), 5 + 60 * 10);
        // The database got full.
        let next = now + OFTEN;
        assert_eq!(round.note(next, 900, OFTEN), (true, next + OFTEN));
        assert_eq!(round.before(next, 0), 900);
        assert_eq!(round.before(next, TIGHT), 5 + 59 * 10);
        // The clock went back.
        assert_eq!(round.note(start, 1000, DAY), (true, start + DAY));
        assert_eq!(round.heads.last(), Some(&(start, 1000)));
    }
}
