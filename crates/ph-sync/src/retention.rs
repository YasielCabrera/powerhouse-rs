//! The channels of clients that never come again. A client that returns after
//! all registers its channel again, as it does in TypeScript when the server
//! says "Channel not found". Then it gets the history of its drive once more
//! and skips what it has.
use crate::{
    CREATED, Channel, INBOX, Role, STATE, SyncManager, moves::door, quarantine::QUARANTINE,
};
use anyhow::Result;
use ph_store::{Commit, StoreError};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{collections::BTreeSet, time::Duration};

/// What the sweep notes about itself.
pub(crate) const SWEEP: &str = "sync.sweep";
const PASS: &str = "pass";
/// The channels that are gone and whose other records are maybe not.
const REMOVED: &str = "removed:";
const DAY: i64 = 24 * 60 * 60 * 1000;
/// Without a pass for longer, the server was off, the store is an old copy or
/// the clock jumped. So no client had a chance to ask.
const GAP: i64 = 2 * DAY;
/// The time in which clients can ask again after that.
const RETURN: i64 = 7 * DAY;

pub(crate) fn removed_key(channel: &str) -> String {
    format!("{REMOVED}{channel}")
}

/// The last look at all channels, in milliseconds since 1970.
#[derive(Serialize, Deserialize)]
struct Pass {
    at: i64,
    /// No channel goes before.
    from: i64,
    /// The last channel that a round looked at which did not end.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    after: Option<String>,
}

/// Which channels go.
#[derive(Clone, Debug)]
pub struct Silence {
    /// The time without a question of the client.
    pub age: Duration,
    /// How long a peer can take to confirm an erasure.
    pub grace: Duration,
    /// The documents whose erasure somebody requested and that has not ended.
    pub erasing: BTreeSet<String>,
}
/// A deletion that the client did not hear of keeps its channel only for so
/// many times the age. Something is deleted on most drives.
const DELETION: u32 = 4;

/// Where a round over all channels is.
#[derive(Clone, Debug)]
pub struct Round {
    /// The clock can jump during a round, so all pages use the first time.
    now: i64,
    from: i64,
    /// The last channel.
    after: Option<String>,
}
impl Round {
    fn pass(&self, after: Option<String>) -> Pass {
        let (at, from) = (self.now, self.from);
        Pass { at, from, after }
    }
}
/// What one page of a round did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Swept {
    /// The channels that are gone.
    pub removed: usize,
    /// The records and operations that it read.
    pub rows: usize,
}
fn is_conflict(error: &anyhow::Error) -> bool {
    let error = error.downcast_ref::<StoreError>();
    error.is_some_and(StoreError::is_conflict)
}
fn before(now: i64, time: Duration) -> i64 {
    now.saturating_sub(i64::try_from(time.as_millis()).unwrap_or(i64::MAX))
}

impl Channel {
    /// Whether the client did not ask for this time.
    fn is_silent(&self, now: i64, age: Duration) -> bool {
        let last = self.last_exchange_at.max(self.peer_received_at);
        self.role == Role::Serve && last.is_some_and(|last| last <= before(now, age))
    }
}
impl SyncManager {
    /// Look at the next `limit` channels, and remove those whose client did not
    /// ask for this time. A channel stays while received operations wait in it,
    /// or while its client has to hear of the deletion or the erasure of a
    /// document. The page ends early when it read `limit` heads or operations
    /// of the documents of these clients. Returns `None` after the last
    /// channel. It is also `None` while clients can still return after a time
    /// without this server. The next round begins without a place. If a program
    /// ends in the middle of a round, that round goes on after the channel at
    /// which it ended, because this one can be more than the program can do.
    pub async fn forget_silent_page(
        &self,
        silence: &Silence,
        place: &mut Option<Round>,
        limit: u32,
    ) -> Result<Option<Swept>> {
        let round = match place.clone() {
            Some(round) => round,
            None => {
                let now = ph_wire::parse_millis(&ph_wire::timestamp())?;
                self.finish_removals().await?;
                match self.begin_pass(now).await? {
                    Some(round) => round,
                    None => return Ok(None),
                }
            }
        };
        let (now, mut after) = (round.now, round.after.clone());
        let Some(page) = self.states_page(&mut after, limit).await? else {
            self.note_pass(&round.pass(None)).await?;
            *place = None;
            return Ok(None);
        };
        let (mut removed, mut rows) = (0, 0);
        let mut last = None;
        for channel in page.iter().filter(|ch| ch.is_silent(now, silence.age)) {
            if rows >= limit as usize {
                after = last;
                break;
            }
            last = Some(channel.storage_key());
            self.note_pass(&round.pass(last.clone())).await?;
            match self.forget_silent(channel, now, silence, &mut rows).await {
                Ok(gone) => removed += usize::from(gone),
                // The client came back on another server.
                Err(error) if is_conflict(&error) => {}
                Err(error) if ph_reactor::is_outage(&error) => return Err(error),
                Err(error) => tracing::error!(
                    channel = %channel.name,
                    id = %channel.id,
                    "the channel of a client that is gone was not removed: {}",
                    ph_wire::reason(&error)
                ),
            }
        }
        *place = Some(Round { after, ..round });
        let rows = rows + page.len();
        Ok(Some(Swept { removed, rows }))
    }
    /// Note this pass. `None` if no channel may go now.
    async fn begin_pass(&self, now: i64) -> Result<Option<Round>> {
        let store = self.reactor.store();
        let known = store.get(SWEEP, PASS).await?.value;
        let known: Option<Pass> = known.map(serde_json::from_value).transpose()?;
        let known = known.filter(|last| (0..=GAP).contains(&(now - last.at)));
        let (from, after) = known.map_or((now + RETURN, None), |last| (last.from, last.after));
        let round = Round { now, from, after };
        self.note_pass(&round.pass(round.after.clone())).await?;
        Ok((now >= from).then_some(round))
    }
    async fn note_pass(&self, pass: &Pass) -> Result<()> {
        let mut batch = Commit::default();
        batch.put(SWEEP, PASS, json!(pass));
        self.reactor.store().commit(batch).await?;
        Ok(())
    }
    /// Finish the removals that a crash interrupted.
    pub(crate) async fn finish_removals(&self) -> Result<()> {
        let store = self.reactor.store();
        let mut after: Option<String> = None;
        loop {
            let notes = store.scan(SWEEP, REMOVED, after.as_deref(), 64).await?;
            let Some(last) = notes.last() else {
                return Ok(());
            };
            after = Some(last.key.clone());
            for note in &notes {
                let key = &note.key[REMOVED.len()..];
                let _guard = self.lock(key).await;
                self.finish_removal(key).await?;
            }
        }
    }
    /// The caller has the lock of the channel, whose state is gone.
    pub(crate) async fn finish_removal(&self, key: &str) -> Result<()> {
        match self.finish_removal_once(key).await {
            // Another server has a new channel with this name, or finished it.
            Err(error) if is_conflict(&error) => Ok(()),
            result => result,
        }
    }
    async fn finish_removal_once(&self, key: &str) -> Result<()> {
        let store = self.reactor.store();
        let note = store.get(SWEEP, &removed_key(key)).await?;
        if note.value.is_none() {
            return Ok(());
        }
        // A new channel with this name removed them before its first record.
        let state = store.get(STATE, key).await?;
        if state.value.is_none() {
            self.clear_rest(key, state.revision).await?;
        }
        let mut batch = Commit::default();
        batch
            .guard(SWEEP, removed_key(key), note.revision)
            .delete(SWEEP, removed_key(key));
        store.commit(batch).await?;
        Ok(())
    }
    /// Delete the records of a channel that has no state. An earlier version
    /// does not know all of them. It is a conflict if the state is not at this
    /// revision any more, because the records can belong to a new channel then.
    pub(crate) async fn clear_rest(&self, key: &str, revision: u64) -> Result<()> {
        let prefix = format!("{key}\n");
        let gone = Some((key, revision));
        self.clear_while(QUARANTINE, &prefix, 8, gone).await?;
        self.clear_while(INBOX, &prefix, 8, gone).await?;
        self.clear_while(CREATED, &prefix, 512, gone).await
    }
    /// `rows` gets the number of the heads and operations that this read.
    async fn forget_silent(
        &self,
        found: &Channel,
        now: i64,
        silence: &Silence,
        rows: &mut usize,
    ) -> Result<bool> {
        let _guard = self.lock(&found.storage_key()).await;
        let (_, Some(mut channel)) = self.maybe(found.role, &found.id).await? else {
            return Ok(false);
        };
        let waits = channel.staged > 0 || channel.parts > 0 || !channel.quarantined.is_empty();
        let ended = before(now, silence.grace);
        if waits
            || !channel.is_silent(now, silence.age)
            || self.awaits_marker(&mut channel, ended, rows).await?
            || self
                .awaits_erasure(&mut channel, &silence.erasing, rows)
                .await?
            || !channel.is_silent(now, silence.age.saturating_mul(DELETION))
                && self.awaits_deletion(&channel, rows).await?
        {
            return Ok(false);
        }
        // The drive moves to another object, which removes its channels too.
        let Ok(_entering) = self.reactor.enter([door(&channel.drive)]) else {
            return Ok(false);
        };
        self.remove_channel(channel.role, &channel.id, channel.revision, Some(&channel))
            .await?;
        Ok(true)
    }
}
