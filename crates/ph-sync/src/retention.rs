//! The channels of clients that never come again. A client that returns after
//! all registers its channel again, as it does in TypeScript when the server
//! says "Channel not found". Then it gets the history of its drive once more
//! and skips what it has.
use crate::{Channel, Role, SyncManager, moves::door};
use anyhow::Result;
use std::time::Duration;

impl Channel {
    /// Whether the client did not ask for this time.
    fn is_silent(&self, now: i64, age: Duration) -> bool {
        let age = i64::try_from(age.as_millis()).unwrap_or(i64::MAX);
        let last = self.last_exchange_at.max(self.peer_received_at);
        self.role == Role::Serve && last.is_some_and(|last| now.saturating_sub(last) >= age)
    }
}
impl SyncManager {
    /// Look at the next `limit` channels, and remove those whose client did not
    /// ask for this time. A channel stays while received operations wait in it,
    /// or while its client has to hear of an erasure. Returns the number of the
    /// removed ones, or `None` after the last channel.
    pub async fn forget_silent_page(
        &self,
        age: Duration,
        after: &mut Option<String>,
        limit: u32,
    ) -> Result<Option<usize>> {
        let mut next = after.clone();
        let Some(page) = self.states_page(&mut next, limit).await? else {
            return Ok(None);
        };
        let now = ph_wire::parse_millis(&ph_wire::timestamp())?;
        let mut count = 0;
        for channel in page.iter().filter(|ch| ch.is_silent(now, age)) {
            match self.forget_silent(channel, now, age).await {
                Ok(removed) => count += usize::from(removed),
                Err(error) if ph_reactor::is_outage(&error) => return Err(error),
                // The client came back on another server.
                Err(error) if self.lost_race(&error) => {}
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
    async fn forget_silent(&self, found: &Channel, now: i64, age: Duration) -> Result<bool> {
        let _guard = self.lock(&found.storage_key()).await;
        let (_, Some(mut channel)) = self.maybe(found.role, &found.id).await? else {
            return Ok(false);
        };
        let waits = channel.staged > 0 || channel.parts > 0 || !channel.quarantined.is_empty();
        if waits || !channel.is_silent(now, age) || self.awaits_marker(&mut channel).await? {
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
