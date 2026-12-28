//! The documents that a channel exchanges. Finding them reads every document
//! of the collection, so a channel keeps the answer together with all that it
//! depends on. Anything uncertain finds them again.
use crate::{AccessVersion, Channel, Role, STATE, SyncManager, VISIBLE};
use anyhow::{Context, Result};
use ph_reactor::Looked;
use ph_rt::time::Instant;
use ph_store::Commit;
use ph_wire::Manifest;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};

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
#[derive(Clone, Debug)]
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
}

/// Where the search for the documents of a channel led.
#[derive(Clone, Debug, Default)]
pub(crate) struct Walk {
    /// The documents that it asked for and that the channel does not exchange.
    pub others: BTreeSet<String>,
    /// It met a group, or a document whose group nobody can decide about now.
    /// Any document can change who reads a group, by naming it.
    pub groups: bool,
}

/// What the last exchange found out, for as long as nothing changes it.
#[derive(Clone, Debug, Default)]
pub(crate) struct Memo {
    pub documents: Option<(Basis, Arc<Walk>)>,
    /// The erasures that the channel handled.
    pub markers: Option<Handled>,
    pub letters: Option<Shown>,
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
#[derive(Clone, Debug)]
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

/// What this process knows about the stored state of a channel.
pub(crate) struct Known {
    revision: u64,
    set: String,
    visible: Arc<Visible>,
    memo: Memo,
    last_exchange_at: Option<i64>,
    used: Instant,
}
/// The channels of closed clients stay in the store, but not in the memory of
/// this process. A client that returns finds its documents again.
#[derive(Default)]
pub(crate) struct Memory {
    channels: BTreeMap<String, Known>,
    swept: Option<Instant>,
}
impl Memory {
    fn sweep(&mut self, now: Instant, after: Duration) {
        let due = |last: Instant| now.saturating_duration_since(last) >= after;
        if self.swept.is_none_or(due) {
            self.channels.retain(|_, known| !due(known.used));
            self.swept = Some(now);
        }
    }
}

impl Channel {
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
        }))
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
            && then.rejected == now.rejected;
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
                    ch.memo = known.memo.clone();
                    ch.last_exchange_at = ch.last_exchange_at.max(known.last_exchange_at);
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
    /// Add the times that this process did not store yet.
    pub(crate) fn recall_exchanges(&self, channels: &mut [Channel]) {
        let known = self.known.lock().unwrap_or_else(|e| e.into_inner());
        for ch in channels {
            if let Some(known) = known.channels.get(&ch.storage_key())
                && known.revision == ch.revision
            {
                ch.last_exchange_at = ch.last_exchange_at.max(known.last_exchange_at);
            }
        }
    }
    /// The store has this state of the channel now.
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
                last_exchange_at: ch.last_exchange_at,
                used: now,
            };
            known.channels.insert(ch.storage_key(), entry);
        }
    }
    pub(crate) fn forget(&self, key: &str) {
        let mut known = self.known.lock().unwrap_or_else(|e| e.into_inner());
        known.channels.remove(key);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
                last_exchange_at: None,
                used: at,
            };
            memory.channels.insert(format!("serve:{id}"), known);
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
}
