//! The numbers of all channels. A server keeps the channel of every client that
//! it ever had, and a collector asks every few seconds. So this process reads
//! the channels once and counts its own changes from then on.
use crate::{Channel, Role, STATE, SyncManager};
use anyhow::Result;
use ph_rt::time::Instant;
use ph_store::{StoreError, lookup_around};
use std::{
    cmp::Reverse,
    collections::{BTreeMap, BTreeSet},
    sync::{MutexGuard, PoisonError},
    time::Duration,
};

/// How old the numbers can get when other processes write to the same store.
const SHARED: Duration = Duration::from_secs(60);
/// The same for a store of this process alone. Another `SyncManager` of it can
/// change a channel too, as in a desktop app with a server.
const ALONE: Duration = Duration::from_secs(600);
/// The channels that one read of the store returns.
const PAGE: u32 = 512;

/// What all channels of this store have together.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Totals {
    pub channels: usize,
    /// The channels that this server opened at another one.
    pub remotes: usize,
    /// Operations that wait for their way to a peer.
    pub pending: usize,
    pub holds: usize,
    pub dead_letters: usize,
    /// The channels with a [notice](Channel::notice).
    pub notices: usize,
}

#[derive(Clone, Copy, Debug)]
struct Numbers {
    role: Role,
    pending: usize,
    holds: usize,
    dead_letters: usize,
    has_notice: bool,
}
impl Numbers {
    fn of(channel: &Channel) -> Self {
        let info = channel.info();
        Self {
            role: channel.role,
            pending: info.pending,
            holds: info.held,
            dead_letters: info.failed,
            has_notice: info.notice.is_some(),
        }
    }
}

#[derive(Default)]
struct State {
    channels: BTreeMap<String, Numbers>,
    /// When a read of the store ended. None before the first one, and until the
    /// next one ends.
    read_at: Option<Instant>,
    /// A commit without an answer can have changed a channel, also after the
    /// running read saw it.
    doubtful: bool,
    /// What this process changed since the running read began. The read can
    /// have the state before the change.
    changed: Option<BTreeSet<String>>,
}
impl State {
    fn change(&mut self, key: &str, numbers: Option<Numbers>) {
        if self.read_at.is_none() && self.changed.is_none() {
            // Nobody asked yet.
            return;
        }
        match numbers {
            Some(numbers) => self.channels.insert(key.into(), numbers),
            None => self.channels.remove(key),
        };
        if let Some(changed) = &mut self.changed {
            changed.insert(key.into());
        }
    }
    fn is_fresh(&self, age: Duration) -> bool {
        !self.doubtful && self.read_at.is_some_and(|at| at.elapsed() < age)
    }
    fn begin(&mut self) {
        self.read_at = None;
        self.doubtful = false;
        self.changed = Some(BTreeSet::new());
    }
    fn replace(&mut self, mut found: BTreeMap<String, Numbers>, now: Instant) {
        for key in self.changed.take().unwrap_or_default() {
            match self.channels.get(&key) {
                Some(numbers) => found.insert(key, *numbers),
                None => found.remove(&key),
            };
        }
        self.channels = found;
        self.read_at = Some(now);
    }
    fn totals(&self) -> Totals {
        let mut totals = Totals::default();
        for one in self.channels.values() {
            totals.channels += 1;
            totals.remotes += usize::from(one.role == Role::Request);
            totals.pending += one.pending;
            totals.holds += one.holds;
            totals.dead_letters += one.dead_letters;
            totals.notices += usize::from(one.has_notice);
        }
        totals
    }
    /// The keys of the channels with the largest problems, then the others.
    fn first(&self, limit: usize) -> Vec<String> {
        let mut keys: Vec<_> = self.channels.iter().collect();
        keys.sort_by_key(|(_, one)| {
            Reverse((one.dead_letters, one.holds, one.has_notice, one.pending))
        });
        let keys = keys.into_iter().take(limit);
        keys.map(|(key, _)| key.clone()).collect()
    }
}

#[derive(Default)]
pub(crate) struct Tally {
    /// Only one caller reads the store. The others wait for its result.
    reading: tokio::sync::Mutex<()>,
    state: std::sync::Mutex<State>,
}
impl Tally {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
    /// The store has this state of the channel now, or what it lacks is in the
    /// memory of this process.
    pub fn saved(&self, key: &str, channel: &Channel) {
        self.state().change(key, Some(Numbers::of(channel)));
    }
    pub fn removed(&self, key: &str) {
        self.state().change(key, None);
    }
    /// The numbers can be wrong, so the next question reads the store.
    pub fn doubt(&self) {
        self.state().doubtful = true;
    }
    /// Wait for a commit that changes a channel. Its caller can also give up
    /// before the answer.
    pub async fn watch<T>(
        &self,
        commit: impl Future<Output = ph_store::Result<T>>,
    ) -> ph_store::Result<T> {
        let doubt = Doubt(self);
        let result = commit.await;
        if !matches!(
            result,
            Err(StoreError::Backend(_) | StoreError::LeaseLost(_))
        ) {
            std::mem::forget(doubt);
        }
        result
    }
}
/// Ends without an answer of the store.
struct Doubt<'a>(&'a Tally);
impl Drop for Doubt<'_> {
    fn drop(&mut self) {
        self.0.doubt();
    }
}

impl SyncManager {
    /// The numbers of all channels. The first call reads the channels, and then
    /// one call in ten minutes. If other processes write to this store, it is
    /// one call in each minute.
    pub async fn totals(&self) -> Result<Totals> {
        self.count().await?;
        Ok(self.tally.state().totals())
    }
    /// Read the channels again for the next question, after an outage of the
    /// store. A commit without an answer can reach it later.
    pub fn recount(&self) {
        self.tally.doubt();
    }
    /// The numbers of all channels, and the states of at most `limit` of them.
    /// Those that lost or hold back the most operations come first.
    pub async fn overview(&self, limit: usize) -> Result<(Totals, Vec<Channel>)> {
        self.count().await?;
        let (totals, keys) = {
            let state = self.tally.state();
            (state.totals(), state.first(limit))
        };
        Ok((totals, self.states_of(&keys).await?))
    }
    /// The states with these [storage keys](Channel::storage_key), in the same
    /// order. A channel that is gone is left out.
    pub async fn states_of(&self, keys: &[String]) -> Result<Vec<Channel>> {
        let store = self.reactor.store();
        let mut found = BTreeMap::new();
        for part in keys.chunks(PAGE as usize) {
            let part: Vec<_> = part.iter().map(String::as_str).collect();
            let (states, damaged) = lookup_around(store.as_ref(), STATE, &part).await?;
            let states = self.sound_states(states, damaged).into_iter();
            found.extend(states.map(|channel| (channel.storage_key(), channel)));
        }
        let mut channels: Vec<_> = keys.iter().filter_map(|key| found.remove(key)).collect();
        self.recall_polls(&mut channels);
        Ok(channels)
    }
    async fn count(&self) -> Result<()> {
        let _reading = self.tally.reading.lock().await;
        let shared = self.reactor.store().shared().is_some();
        let age = if shared { SHARED } else { ALONE };
        {
            let mut state = self.tally.state();
            if state.is_fresh(age) {
                return Ok(());
            }
            state.begin();
        }
        let (mut found, mut after) = (BTreeMap::new(), None);
        while let Some(mut page) = self.states_page(&mut after, PAGE).await? {
            self.recall_polls(&mut page);
            found.extend(page.iter().map(|ch| (ch.storage_key(), Numbers::of(ch))));
        }
        self.tally.state().replace(found, Instant::now());
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::FutureExt;

    fn numbers(holds: usize) -> Numbers {
        Numbers {
            role: Role::Serve,
            pending: 0,
            holds,
            dead_letters: 0,
            has_notice: false,
        }
    }

    #[test]
    fn a_change_during_a_read_wins_over_what_the_read_found() {
        let mut state = State::default();
        // Nobody asked yet, so nothing stays in memory.
        state.change("a", Some(numbers(9)));
        assert_eq!(state.totals(), Totals::default());

        state.begin();
        state.change("changed", Some(numbers(2)));
        state.change("removed", None);
        let found = ["changed", "removed", "other"].map(|key| (String::from(key), numbers(1)));
        state.replace(found.into(), Instant::now());
        let totals = state.totals();
        assert_eq!((totals.channels, totals.holds), (2, 3));
        assert_eq!(state.first(1), ["changed"]);

        state.change("other", Some(numbers(5)));
        assert_eq!(state.totals().holds, 7);
        assert_eq!(state.first(9), ["other", "changed"]);

        // Work that waits is normal, and a notice is not.
        let (mut noticed, mut waits) = (numbers(0), numbers(0));
        (noticed.has_notice, waits.pending) = (true, 9);
        state.change("noticed", Some(noticed));
        state.change("waits", Some(waits));
        assert_eq!(state.first(3), ["other", "changed", "noticed"]);
        assert_eq!(state.totals().notices, 1);
    }

    #[tokio::test]
    async fn a_commit_without_an_answer_makes_the_numbers_doubtful() {
        let tally = Tally::default();
        let fresh = || tally.state().is_fresh(ALONE);
        let read = || tally.state().replace(BTreeMap::new(), Instant::now());
        let commit = async |result: ph_store::Result<()>| {
            let _ = tally.watch(std::future::ready(result)).await;
        };
        assert!(!fresh());
        tally.state().begin();
        read();
        commit(Ok(())).await;
        commit(Err(StoreError::Conflict("a".into()))).await;
        assert!(fresh());
        commit(Err(StoreError::Backend("no answer".into()))).await;
        assert!(!fresh());

        // Its caller can also give up. A read that runs does not count then.
        tally.state().begin();
        let silent = std::future::pending::<ph_store::Result<()>>();
        assert!(tally.watch(silent).now_or_never().is_none());
        read();
        assert!(!fresh());
        tally.state().begin();
        read();
        assert!(fresh());
    }
}
