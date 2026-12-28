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
    /// document. Returns the number of the removed ones, or `None` after the
    /// last channel. It is also `None` while clients can still return after a
    /// time without this server.
    pub async fn forget_silent_page(
        &self,
        silence: &Silence,
        after: &mut Option<String>,
        limit: u32,
    ) -> Result<Option<usize>> {
        let mut next = after.clone();
        let now = ph_wire::parse_millis(&ph_wire::timestamp())?;
        if next.is_none() {
            self.finish_removals().await?;
            if !self.begin_pass(now).await? {
                return Ok(None);
            }
        }
        let Some(page) = self.states_page(&mut next, limit).await? else {
            return Ok(None);
        };
        let mut count = 0;
        for channel in page.iter().filter(|ch| ch.is_silent(now, silence.age)) {
            match self.forget_silent(channel, now, silence).await {
                Ok(removed) => count += usize::from(removed),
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
        *after = next;
        Ok(Some(count))
    }
    /// Note this pass. False if no channel may go now.
    async fn begin_pass(&self, now: i64) -> Result<bool> {
        let store = self.reactor.store();
        let known = store.get(SWEEP, PASS).await?.value;
        let known: Option<Pass> = known.map(serde_json::from_value).transpose()?;
        let known = known.filter(|last| (0..=GAP).contains(&(now - last.at)));
        let from = known.map_or(now + RETURN, |last| last.from);
        let mut batch = Commit::default();
        batch.put(SWEEP, PASS, json!(Pass { at: now, from }));
        store.commit(batch).await?;
        Ok(now >= from)
    }
    /// Finish the removals that a crash interrupted.
    pub(crate) async fn finish_removals(&self) -> Result<()> {
        let store = self.reactor.store();
        loop {
            let notes = store.scan(SWEEP, REMOVED, None, 64).await?;
            if notes.is_empty() {
                return Ok(());
            }
            for note in notes {
                let key = &note.key[REMOVED.len()..];
                let _guard = self.lock(key).await;
                self.finish_removal(key).await?;
            }
        }
    }
    /// The caller has the lock of the channel, whose state is gone.
    pub(crate) async fn finish_removal(&self, key: &str) -> Result<()> {
        // A new channel with this name removed them before its first record.
        if self.reactor.store().get(STATE, key).await?.value.is_none() {
            self.clear_rest(key).await?;
        }
        let mut batch = Commit::default();
        batch.delete(SWEEP, removed_key(key));
        self.reactor.store().commit(batch).await?;
        Ok(())
    }
    /// Delete the records of a channel that has no state. An earlier version
    /// does not know all of them.
    pub(crate) async fn clear_rest(&self, key: &str) -> Result<()> {
        let prefix = format!("{key}\n");
        self.clear(QUARANTINE, &prefix, 8).await?;
        self.clear(INBOX, &prefix, 8).await?;
        self.clear(CREATED, &prefix, 512).await
    }
    async fn forget_silent(&self, found: &Channel, now: i64, silence: &Silence) -> Result<bool> {
        let _guard = self.lock(&found.storage_key()).await;
        let (_, Some(mut channel)) = self.maybe(found.role, &found.id).await? else {
            return Ok(false);
        };
        let waits = channel.staged > 0 || channel.parts > 0 || !channel.quarantined.is_empty();
        let ended = before(now, silence.grace);
        if waits
            || !channel.is_silent(now, silence.age)
            || self.awaits_marker(&mut channel, ended).await?
            || self.awaits_erasure(&mut channel, &silence.erasing).await?
            || self.awaits_deletion(&channel).await?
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
