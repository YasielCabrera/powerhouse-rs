//! The documents that a channel exchanges. Finding them reads every document
//! of the collection, so a channel keeps the answer together with all that it
//! depends on. Anything uncertain finds them again.
use crate::{AccessVersion, CREATED, Channel, Role, STATE, SyncManager, VISIBLE, queue::Derived};
use anyhow::{Context, Result};
use ph_reactor::Looked;
use ph_rt::time::Instant;
use ph_store::{Commit, StoreError};
use ph_wire::Manifest;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, MutexGuard, PoisonError},
    time::Duration,
};

/// Records that one commit writes or one request reads.
pub(crate) const LOOKUP: usize = 512;

/// The scopes of each document.
pub(crate) type Visible = BTreeMap<String, BTreeSet<String>>;

#[derive(Serialize, Deserialize)]
struct Stored {
    set: String,
    documents: Visible,
}

/// Everything that decides which documents a channel exchanges, apart from
/// its filter and its owner, whose change clears it. Read it before the
/// documents.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Basis {
    /// The end of the log and the last event that can change any answer, see
    /// `Reactor::structure`.
    structure: Looked,
    /// A group can change what another document accepts without an event.
    rebuilds: u64,
    /// The rules of the host, including the parents that pass on a grant.
    access: AccessVersion,
    peer: Option<Manifest>,
    refused: BTreeSet<String>,
    rejected: BTreeSet<String>,
    unreadable: BTreeSet<String>,
}

/// Where the search for the documents of a channel led.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct Walk {
    /// The documents that it asked for and that the channel does not exchange.
    pub others: BTreeSet<String>,
    /// It met a group, or a document whose group nobody can decide about now.
    /// Any document can change who reads a group, by naming it.
    pub groups: bool,
}

/// What the last exchange found out, for as long as nothing changes it.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct Memo {
    pub documents: Option<(Basis, Arc<Walk>)>,
    /// The erasures that the channel handled.
    pub markers: Option<Handled>,
    pub letters: Option<Shown>,
    /// Those of its documents that the last walk found deleted. A closed group
    /// can be deleted too.
    pub deleted: Arc<BTreeSet<String>>,
}
/// The state of a channel after it handled a list of erasures. The same list
/// changes nothing in the same state.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Handled {
    /// The epoch of the log and the last erasure in it.
    erased: (u64, u64),
    revision: u64,
    access: AccessVersion,
}
/// The places of the dead letters that the client may hear of.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Shown {
    revision: u64,
    basis: Basis,
    pub places: Arc<Vec<usize>>,
}
impl Basis {
    pub fn looked(&self) -> Looked {
        self.structure
    }
    pub fn handled(&self, ch: &Channel) -> Handled {
        Handled {
            erased: (self.structure.epoch, self.structure.erased),
            revision: ch.revision,
            access: self.access,
        }
    }
    pub fn shown(self, ch: &Channel, places: Arc<Vec<usize>>) -> Shown {
        Shown {
            revision: ch.revision,
            basis: self,
            places,
        }
    }
}
impl Shown {
    /// Whether the letters and everything that decides about them are the same.
    pub fn holds(&self, ch: &Channel, now: &Basis) -> bool {
        self.revision == ch.revision
            && now.structure.epoch == self.basis.structure.epoch
            && now.structure.changed <= self.basis.structure.through
            && self.basis.rebuilds == now.rebuilds
            && self.basis.access == now.access
    }
}

/// The operations in the queues of all channels. They need about 10 MB.
const MAX_QUEUED: usize = 65_536;

/// What this process knows about the stored state of a channel.
pub(crate) struct Known {
    revision: u64,
    set: String,
    visible: Arc<Visible>,
    memo: Memo,
    queue: Option<Derived>,
    last_exchange_at: Option<i64>,
    /// What the client confirmed. The store can hear of it later.
    acknowledged: u64,
    used: Instant,
}
impl Known {
    /// Give a channel of this revision what the store does not have yet.
    fn recall(&self, ch: &mut Channel) {
        ch.last_exchange_at = ch.last_exchange_at.max(self.last_exchange_at);
        // A store that lost its last commits can count to this revision again.
        if self.acknowledged <= ch.progress.emitted {
            let stored = ch.outbox.len();
            ch.take_ack(self.acknowledged);
            ch.unstored_acks = stored - ch.outbox.len();
        }
    }
    fn queued(&self) -> usize {
        self.queue.as_ref().map_or(0, Derived::len)
    }
}
/// The channels of closed clients stay in the store, but not in the memory of
/// this process. A client that returns finds its documents again.
pub(crate) struct Memory {
    channels: BTreeMap<String, Known>,
    /// Beyond this length of all queues, a channel finds its own operations in
    /// the log again at each exchange.
    most: usize,
    /// The length of all queues together.
    queued: usize,
    swept: Option<Instant>,
}
impl Default for Memory {
    fn default() -> Self {
        Self {
            channels: BTreeMap::new(),
            most: MAX_QUEUED,
            queued: 0,
            swept: None,
        }
    }
}
impl Memory {
    fn sweep(&mut self, now: Instant, after: Duration) {
        let due = |last: Instant| now.saturating_duration_since(last) >= after;
        if self.swept.is_none_or(due) {
            self.channels.retain(|_, known| !due(known.used));
            self.queued = self.channels.values().map(Known::queued).sum();
            self.swept = Some(now);
        }
    }
    fn insert(&mut self, key: String, mut known: Known) {
        self.remove(&key);
        if self.queued + known.queued() > self.most {
            known.queue = None;
        }
        self.queued += known.queued();
        self.channels.insert(key, known);
    }
    fn remove(&mut self, key: &str) {
        if let Some(known) = self.channels.remove(key) {
            self.queued -= known.queued();
        }
    }
}

impl Channel {
    pub(crate) fn created_key(&self, id: &str) -> String {
        format!("{}\n{id}", self.storage_key())
    }
    pub(crate) fn show(&mut self, visible: Visible) {
        if *self.visible != visible {
            self.visible = Arc::new(visible);
            self.set = Some(uuid::Uuid::new_v4().to_string());
            self.set_changed = true;
        }
    }
}

impl SyncManager {
    pub(crate) async fn basis(&self, ch: &Channel) -> Result<Option<Basis>> {
        let access = match ch.role {
            Role::Serve => self.access.versions(),
            Role::Request => Some(AccessVersion::default()),
        };
        // A member can have lost its rights in a group that nobody confirms.
        let Some(access) = access.filter(|_| self.reactor.groups_are_fresh()) else {
            return Ok(None);
        };
        let rejected = ch.rejected.keys().filter(|id| ch.is_rejected(id));
        Ok(Some(Basis {
            rebuilds: self.reactor.rebuilds().await?,
            structure: self.reactor.structure().await?,
            access,
            peer: ch.peer.clone(),
            refused: ch.refused.clone(),
            rejected: rejected.cloned().collect(),
            unreadable: self.still_unreadable().await?,
        }))
    }
    fn unreadable(&self) -> MutexGuard<'_, BTreeMap<u64, String>> {
        let unreadable = self.unreadable.lock();
        unreadable.unwrap_or_else(PoisonError::into_inner)
    }
    pub(crate) fn is_unreadable(&self, id: &str) -> bool {
        self.unreadable().values().any(|other| other == id)
    }
    /// The log names the damaged record behind an error, once.
    pub(crate) fn tell_damage(&self, error: &anyhow::Error) {
        if let Some(damage) = ph_reactor::damage(error) {
            self.reactor.leave_out(damage);
        }
    }
    /// Whether this is about an operation that no exchange met before. The next
    /// try leaves out its document.
    pub(crate) fn is_new_damage(&self, error: &anyhow::Error) -> bool {
        let Some(damage) = ph_reactor::damage(error) else {
            return false;
        };
        let (Some(position), Some(id)) = (damage.position(), damage.document()) else {
            return false;
        };
        self.reactor.leave_out(damage);
        self.unreadable().insert(position, id).is_none()
    }
    /// The documents that an exchange leaves out. Usually there are none.
    async fn still_unreadable(&self) -> Result<BTreeSet<String>> {
        let known = self.unreadable().clone();
        let mut found = BTreeSet::new();
        for (position, id) in known {
            match self.reactor.store().events_at(&[position]).await {
                Err(StoreError::Damaged(_)) => drop(found.insert(id)),
                event => {
                    event?;
                    self.unreadable().remove(&position);
                }
            }
        }
        Ok(found)
    }
    /// Whether the documents of the channel are still the same at this basis.
    pub(crate) fn holds(&self, ch: &Channel, now: &Basis) -> bool {
        let Some((then, walk)) = &ch.memo.documents else {
            return false;
        };
        // The search saw everything up to there.
        let looked = then.structure;
        let same = then.rebuilds == now.rebuilds
            && then.structure.epoch == now.structure.epoch
            && then.peer == now.peer
            && then.refused == now.refused
            && then.rejected == now.rejected
            && then.unreadable == now.unreadable;
        if walk.groups {
            return same && now.structure.changed <= looked.through && then.access == now.access;
        }
        let has = |id: &str| ch.visible.contains_key(id) || walk.others.contains(id);
        same && !self.reactor.restructured(looked, has)
            && (then.access == now.access || !self.access.changed(then.access, &has))
    }
    /// Add the documents to a channel that was read from the store. False if
    /// another process changed them meanwhile.
    pub(crate) async fn load_visible(&self, ch: &mut Channel) -> Result<bool> {
        let key = ch.storage_key();
        let Some(set) = ch.set.clone() else {
            // An earlier version kept them in the state of the channel.
            let visible = std::mem::take(&mut ch.visible);
            ch.show(Arc::unwrap_or_clone(visible));
            return Ok(true);
        };
        {
            let known = self.known.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(known) = known.channels.get(&key).filter(|known| known.set == set) {
                ch.visible = known.visible.clone();
                if known.revision == ch.revision {
                    known.recall(ch);
                    ch.memo = known.memo.clone();
                    match &known.queue {
                        Some(queue) => ch.resume(queue),
                        // The erasures in it are gone too.
                        None => ch.memo.markers = None,
                    }
                }
                return Ok(true);
            }
        }
        let store = self.reactor.store();
        if let Some(value) = store.get(VISIBLE, &key).await?.value {
            let stored: Stored = serde_json::from_value(value)?;
            if stored.set == set {
                ch.visible = Arc::new(stored.documents);
                return Ok(true);
            }
        }
        let now = store.get(STATE, &key).await?.revision;
        anyhow::ensure!(now != ch.revision, "missing documents of channel {key}");
        Ok(false)
    }
    pub(crate) fn save_visible(&self, ch: &Channel, batch: &mut Commit) -> Result<()> {
        if ch.set_changed {
            let stored = json!({"set":ch.set.as_ref().context("missing set")?,
                "documents":*ch.visible});
            batch.put(VISIBLE, ch.storage_key(), stored);
        }
        Ok(())
    }
    /// Give some of the documents that the peer made records of their own.
    /// Returns them. They are not in the state any more.
    pub(crate) fn save_created(&self, ch: &mut Channel, batch: &mut Commit) -> BTreeSet<String> {
        let mut created = std::mem::take(&mut ch.created);
        // An earlier version kept all of them in the state.
        if let Some(rest) = created.iter().nth(LOOKUP).cloned() {
            ch.created = created.split_off(&rest);
        }
        for id in &created {
            batch.put(CREATED, ch.created_key(id), json!(true));
        }
        created
    }
    /// Add those of these documents that the peers of the channels made.
    pub(crate) async fn recall_created(
        &self,
        channels: &mut [Channel],
        ids: &[&str],
    ) -> Result<()> {
        let mut places = BTreeMap::new();
        for (place, ch) in channels.iter().enumerate() {
            for id in ids {
                places.insert(ch.created_key(id), (place, *id));
            }
        }
        let keys: Vec<_> = places.keys().map(String::as_str).collect();
        for keys in keys.chunks(LOOKUP) {
            for entry in self.reactor.store().lookup(CREATED, keys).await? {
                if let Some((place, id)) = places.get(&entry.key) {
                    channels[*place].created.insert((*id).to_owned());
                }
            }
        }
        Ok(())
    }
    /// Add the times and the confirmations that this process did not store yet.
    pub(crate) fn recall_polls(&self, channels: &mut [Channel]) {
        let known = self.known.lock().unwrap_or_else(|e| e.into_inner());
        for ch in channels {
            if let Some(known) = known.channels.get(&ch.storage_key())
                && known.revision == ch.revision
            {
                known.recall(ch);
            }
        }
    }
    /// The store has this state of the channel, or can get the rest later.
    pub(crate) fn remember(&self, ch: &Channel) {
        let mut known = self.known.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(set) = &ch.set {
            let now = Instant::now();
            known.sweep(now, self.forget_after);
            let entry = Known {
                revision: ch.revision,
                set: set.clone(),
                visible: ch.visible.clone(),
                memo: ch.memo.clone(),
                queue: ch.derived(),
                last_exchange_at: ch.last_exchange_at,
                acknowledged: ch.progress.acknowledged,
                used: now,
            };
            known.insert(ch.storage_key(), entry);
        }
    }
    pub(crate) fn forget(&self, key: &str) {
        let mut known = self.known.lock().unwrap_or_else(|e| e.into_inner());
        known.remove(key);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Remote;
    use ph_reactor::{Reactor, Subject};
    use ph_sdk::{Action, Client};

    #[test]
    fn a_closed_client_leaves_the_memory() {
        let mut memory = Memory::default();
        let start = Instant::now();
        let mut used = |id: u64, at| {
            memory.sweep(at, Duration::from_secs(600));
            let known = Known {
                revision: 1,
                set: "set".into(),
                visible: Arc::default(),
                memo: Memo::default(),
                queue: None,
                last_exchange_at: None,
                acknowledged: 0,
                used: at,
            };
            memory.insert(format!("serve:{id}"), known);
            memory.channels.len()
        };
        // One client stays, and each minute another one comes and goes.
        let sizes: Vec<_> = (1..=500)
            .map(|minute| {
                let at = start + Duration::from_secs(60 * minute);
                used(0, at);
                used(minute, at)
            })
            .collect();
        assert!(sizes.iter().all(|size| *size <= 22), "{sizes:?}");
        assert!(memory.channels.contains_key("serve:0"));
    }

    /// A store that lost its last commits can give the same revision to another
    /// state. The channel stays usable, and so do the lists with it.
    #[tokio::test]
    async fn a_confirmation_of_a_lost_commit_is_forgotten() -> Result<()> {
        let hub = SyncManager::new(Reactor::memory(ph_examples::registry()?)?);
        let host = Client::new(hub.reactor.clone());
        let drive = host.create_named(ph_examples::DRIVE, "Hub").await?.key();
        let remote = Remote::drive("client", &drive.document_id);
        let peer = hub.peer(Subject::default());
        crate::Transport::touch(&peer, remote.touch(&hub)).await?;
        let mut ch = hub.load(Role::Serve, "client").await?;
        ch.progress.emitted += 5;
        ch.progress.acknowledged += 5;
        hub.remember(&ch);
        let ch = hub.load(Role::Serve, "client").await?;
        assert_eq!(ch.progress.acknowledged, 0);
        assert_eq!(hub.states().await?.len(), 1);
        Ok(())
    }

    /// Each channel has a part of the common room for the queues, and loses its
    /// queue when there is none left.
    #[tokio::test]
    async fn a_channel_without_room_for_its_queue_sends_each_operation_once() -> Result<()> {
        const CLIENTS: usize = 3;
        let node = || anyhow::Ok(SyncManager::new(Reactor::memory(ph_examples::registry()?)?));
        let hub = node()?.with_page_size(4);
        hub.known.lock().expect("a memory").most = 40;
        let host = Client::new(hub.reactor.clone());
        let drive = host.create_named(ph_examples::DRIVE, "Hub").await?.key();
        let mut clients = vec![];
        for n in 0..CLIENTS {
            let client = node()?;
            let remote = Remote::drive(&format!("client {n}"), &drive.document_id);
            clients.push((client, remote));
        }
        let mut dropped = 0;
        let files = host.drive(&drive);
        for round in 0..3 {
            let file = files.create(ph_examples::SPRINT, "File", None).await?.key();
            for n in 0..30 {
                let goal = json!({"goal": format!("Goal {round} {n}")});
                host.apply(&file, Action::new("SET_GOAL", goal)).await?;
            }
            // Each of them looks at the log and takes only one page.
            for (_, remote) in &clients {
                if round == 0 {
                    let peer = hub.peer(Subject::default());
                    crate::Transport::touch(&peer, remote.touch(&hub)).await?;
                }
                let mut ch = hub.load(Role::Serve, &remote.id).await?;
                hub.outgoing(&mut ch, 0).await?;
                hub.save(&mut ch, Commit::default()).await?;
                let known = hub.known.lock().expect("a memory");
                assert!(known.queued <= known.most);
                let queues = known.channels.values().map(Known::queued);
                assert_eq!(known.queued, queues.sum::<usize>());
                dropped += known
                    .channels
                    .values()
                    .filter(|k| k.queue.is_none())
                    .count();
            }
            for (client, remote) in &clients {
                let peer = hub.peer(Subject::default());
                let time = Duration::from_secs(20);
                client.sync(remote, &peer, time).await?;
                let head = client.reactor.store().head().await?;
                assert_eq!(head, hub.reactor.store().head().await?);
            }
        }
        assert!(dropped > 0);
        assert_eq!(hub.known.lock().expect("a memory").queued, 0);
        Ok(())
    }
}
