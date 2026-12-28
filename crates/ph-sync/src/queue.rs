//! The operations that wait for a peer. The store has only those that the peer
//! got and did not confirm. The others were never sent, so the log can give
//! them again: the stored positions are the ones before the first of them.
use crate::{Channel, erasures::Erasing};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::{
    collections::{BTreeMap, VecDeque},
    ops::{Deref, DerefMut},
    sync::Arc,
};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct Pointer {
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub marker: bool,
    /// The position in the log. A marker that is sent out of its turn has 0,
    /// and so has each marker of an earlier version.
    pub source: u64,
    pub ordinal: u64,
    pub id: String,
    pub scope: String,
    pub sent: bool,
    /// A sent marker that the peer does not confirm now. See `Unconfirmed`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub taken: bool,
    /// It comes from the history of its document and not from the scan of the
    /// log. An earlier version stored operations of both kinds, and the history
    /// has them all.
    #[serde(skip, default = "yes")]
    pub late: bool,
}
fn yes() -> bool {
    true
}

/// The memory of the process and the user of a channel share it until one of
/// them changes it.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct Queue(Arc<VecDeque<Pointer>>);
impl Deref for Queue {
    type Target = VecDeque<Pointer>;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}
impl DerefMut for Queue {
    fn deref_mut(&mut self) -> &mut Self::Target {
        Arc::make_mut(&mut self.0)
    }
}
impl Serialize for Queue {
    fn serialize<S: Serializer>(&self, to: S) -> Result<S::Ok, S::Error> {
        self.0.as_ref().serialize(to)
    }
}
impl<'de> Deserialize<'de> for Queue {
    fn deserialize<D: Deserializer<'de>>(from: D) -> Result<Self, D::Error> {
        VecDeque::deserialize(from).map(|queue| Self(Arc::new(queue)))
    }
}

/// The queue as it is, for the next exchange in this process.
#[derive(Clone)]
pub(crate) struct Derived {
    outbox: Queue,
    catch_up: BTreeMap<String, u64>,
    scanned: u64,
    allocated: u64,
    erasures: Option<Erasing>,
    epoch: Option<u64>,
}
impl Derived {
    pub fn len(&self) -> usize {
        self.outbox.len()
    }
}

impl Channel {
    pub(crate) fn derived(&self) -> Option<Derived> {
        // The rest of it is only in the log.
        (self.unsent == 0).then(|| Derived {
            outbox: self.outbox.clone(),
            catch_up: self.catch_up.clone(),
            scanned: self.progress.scanned,
            allocated: self.progress.allocated,
            erasures: self.erasures,
            epoch: self.epoch,
        })
    }
    pub(crate) fn resume(&mut self, derived: &Derived) {
        self.unsent = 0;
        self.outbox = derived.outbox.clone();
        self.catch_up = derived.catch_up.clone();
        self.progress.scanned = derived.scanned;
        self.progress.allocated = derived.allocated;
        self.erasures = derived.erasures;
        self.epoch = derived.epoch;
    }
    /// Leave out what was never sent, and go back to the positions before it.
    ///
    /// The queue is in the order in which the operations were found. So each
    /// sent one is before the first unsent one that a scan found, and what
    /// comes after that was not sent. A second look from there finds each of
    /// them once.
    pub(crate) fn pack(&mut self) {
        let mut scanned = self.progress.scanned;
        let mut unsent = 0;
        let mut markers = vec![];
        for pointer in self.outbox.iter().filter(|p| !p.sent) {
            unsent += 1;
            let before = pointer.source.saturating_sub(1);
            if pointer.marker {
                markers.push((pointer.source, pointer.id.clone()));
            } else if pointer.late {
                let from = self.catch_up.entry(pointer.id.clone()).or_insert(before);
                *from = before.min(*from);
            } else {
                scanned = scanned.min(before);
            }
        }
        for (source, id) in markers {
            self.tell_again(source, id);
        }
        // The confirmations of an earlier version are below the position now.
        if self.erasures.is_some_and(|now| now.told >= now.seen) {
            self.marker_acks.clear();
        }
        if unsent > 0 {
            self.outbox.retain(|p| p.sent);
            self.unsent += unsent;
            self.progress.scanned = scanned;
            self.progress.allocated = self.progress.emitted;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_positions_go_back_to_the_first_unsent_operation() -> anyhow::Result<()> {
        let touch = serde_json::from_value(serde_json::json!({
            "id": "a", "name": "a", "collectionId": "drive.main.d",
            "filter": {"documentId": [], "scope": [], "branch": "main"},
            "sinceTimestampUtcMs": "0", "manifest": null,
        }))?;
        let mut channel = Channel::new(crate::Role::Serve, &touch, Default::default())?;
        let mut add = |id: &str, source, late, marker| {
            channel.progress.allocated += 1;
            channel.outbox.push_back(Pointer {
                marker,
                source,
                ordinal: channel.progress.allocated,
                id: id.into(),
                scope: "global".into(),
                sent: channel.progress.allocated <= 2,
                taken: false,
                late,
            });
        };
        add("old", 5, true, false);
        add("file", 40, false, false);
        add("file", 41, false, false);
        add("file", 43, false, false);
        // This one became visible after the scan up to 43.
        add("shared", 9, true, false);
        add("shared", 42, true, false);
        add("erased", 0, false, true);
        channel.progress.emitted = 2;
        channel.progress.scanned = 43;
        channel.catch_up.insert("shared".into(), 42);
        channel.pack();
        let sent: Vec<_> = channel.outbox.iter().map(|p| p.source).collect();
        assert_eq!(sent, [5, 40]);
        assert_eq!(channel.unsent, 5);
        assert_eq!(channel.progress.scanned, 40);
        assert_eq!(channel.progress.allocated, 2);
        assert_eq!(channel.catch_up, [("shared".to_owned(), 8)].into());
        assert_eq!(channel.owed, ["erased".to_owned()].into());
        Ok(())
    }
}
