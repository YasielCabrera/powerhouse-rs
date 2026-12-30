//! The states after the last operations, for the processors. A writer already
//! has the state that its operations made, and a processor that is behind needs
//! the state of one operation after the other. Both stay here for a moment, up
//! to a size. Nothing is kept until a processor asks for the first time.
//!
//! Another process that shares the store tells nobody here when it erases a
//! document. So with such a store, states stay only while a processor catches
//! up, and the writers leave none. Until then, content that another process
//! erased can still be here, but nobody can read it. The state after an
//! operation is the same in every process, so the operations of the others need
//! no check. Only `name_signers` changes it later, and no process with a shared
//! store has a signer without a name.
use crate::{Document, DocumentKey, Reactor, Targets, execution::Head, links::Linked};
use ph_history::{Checkpoint, Contents, SubjectBindings};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, MutexGuard},
};

/// A state that a read can continue from. The document has no links, because
/// the operation of a processor does not show them. The nodes of a drive can
/// be missing until a read needs them.
#[derive(Clone, Debug)]
pub(crate) struct Kept {
    pub document: Document,
    /// The entries that have these nodes.
    pub links: Linked,
    pub targets: BTreeMap<String, Targets>,
    pub checkpoint: Option<Checkpoint>,
    /// Without a checkpoint nobody knows whether a group changed since.
    pub names_groups: bool,
    /// The accounts that an earlier version stored apart from the operations.
    /// No operation adds one, so they stay the same after the first read.
    pub earlier_accounts: Option<Arc<SubjectBindings>>,
}
impl Kept {
    /// The head as the store has it, so without its links. It can have the
    /// nodes of a drive.
    pub fn new(head: Head) -> Self {
        Self {
            document: head.document,
            links: head.links,
            targets: head.targets,
            checkpoint: head.checkpoint,
            names_groups: !head.groups.is_empty(),
            earlier_accounts: None,
        }
    }
    fn bytes(&self) -> usize {
        let doc = &self.document;
        let nodes = doc.contents().map_or(0, Contents::bytes);
        let header = [
            &doc.header.meta,
            &doc.header.sig,
            &doc.header.protocol_versions,
        ];
        let values = [&doc.state, &doc.initial_state].into_iter().chain(header);
        // The maps by scope need about half of the fixed part.
        4096 + self.targets.len() * 256 + values.map(size).sum::<usize>() + nodes
    }
}
/// About what a value needs in memory.
fn size(value: &Value) -> usize {
    32 + match value {
        Value::String(text) => text.len(),
        Value::Array(items) => items.iter().map(size).sum(),
        Value::Object(fields) if !fields.is_empty() => {
            let fields = fields.iter().map(|(k, v)| 32 + k.len() + size(v));
            // Also an object with one field has a node with room for eleven.
            600 + fields.sum::<usize>()
        }
        _ => 0,
    }
}

/// The document and the ordinal of the operation.
type Place = (String, u64);

struct Entry {
    kept: Arc<Kept>,
    bytes: usize,
    used: u64,
}
#[derive(Default)]
struct Shelf {
    /// A processor asked, so the writers keep their states too.
    followed: bool,
    /// How many processors catch up now.
    readers: usize,
    /// Goes up when states are dropped. One that was read before must not come
    /// back, because it can show what a purge erased.
    generation: u64,
    clock: u64,
    bytes: usize,
    entries: BTreeMap<Place, Entry>,
    /// By the time of the last use.
    order: BTreeMap<u64, Place>,
}
impl Shelf {
    fn drop_entry(&mut self, place: &Place) {
        if let Some(old) = self.entries.remove(place) {
            self.order.remove(&old.used);
            self.bytes -= old.bytes;
        }
    }
    fn drop_all(&mut self, dropped: impl Fn(&str) -> bool) {
        self.generation += 1;
        let places: Vec<_> = self.entries.keys().filter(|p| dropped(&p.0)).collect();
        for place in places.into_iter().cloned().collect::<Vec<_>>() {
            self.drop_entry(&place);
        }
    }
}

pub(crate) struct States {
    limit: usize,
    /// Whether other processes write to the store too.
    shared: bool,
    shelf: Mutex<Shelf>,
}
impl States {
    pub fn new(limit: usize, shared: bool) -> Self {
        Self {
            limit,
            shared,
            shelf: Mutex::default(),
        }
    }
    fn shelf(&self) -> MutexGuard<'_, Shelf> {
        self.shelf.lock().unwrap_or_else(|e| e.into_inner())
    }
    /// A processor reads. Give the result to `keep`.
    pub fn follow(&self) -> u64 {
        let mut shelf = self.shelf();
        shelf.followed = self.limit > 0 && !self.shared;
        shelf.generation
    }
    /// The same for a writer, or `None` if nobody would read its states.
    pub fn followed(&self) -> Option<u64> {
        let shelf = self.shelf();
        shelf.followed.then_some(shelf.generation)
    }
    /// The state after this operation, or else the newest one before it.
    pub fn nearest(&self, key: &DocumentKey, ordinal: u64) -> Option<(u64, Arc<Kept>)> {
        let mut shelf = self.shelf();
        let shelf = &mut *shelf;
        let name = key.storage_key();
        let range = (name.clone(), 0)..=(name, ordinal);
        let (place, entry) = shelf.entries.range_mut(range).next_back()?;
        shelf.clock += 1;
        shelf.order.remove(&entry.used);
        entry.used = shelf.clock;
        shelf.order.insert(entry.used, place.clone());
        Some((place.1, entry.kept.clone()))
    }
    pub fn keep(&self, generation: u64, ordinal: u64, kept: &Arc<Kept>) {
        let bytes = kept.bytes();
        let mut shelf = self.shelf();
        let unread = self.shared && shelf.readers == 0;
        if unread || bytes > self.limit || shelf.generation != generation {
            return;
        }
        let place = (kept.document.key().storage_key(), ordinal);
        shelf.drop_entry(&place);
        while shelf.bytes + bytes > self.limit
            && let Some((_, oldest)) = shelf.order.pop_first()
        {
            shelf.drop_entry(&oldest);
        }
        shelf.clock += 1;
        shelf.bytes += bytes;
        let used = shelf.clock;
        shelf.order.insert(used, place.clone());
        let kept = kept.clone();
        shelf.entries.insert(place, Entry { kept, bytes, used });
    }
    fn end_reader(&self) {
        let mut shelf = self.shelf();
        shelf.readers -= 1;
        if self.shared && shelf.readers == 0 {
            shelf.drop_all(|_| true);
        }
    }
    /// The content of an erased document must not stay, on any branch.
    pub fn forget(&self, id: &str) {
        self.shelf().drop_all(|name| {
            DocumentKey::from_storage_key(name).map_or(true, |key| key.document_id == id)
        });
    }
    /// Another model or a rebuild can give other states.
    pub fn clear(&self) {
        self.shelf().drop_all(|_| true);
    }
}

/// A processor that catches up. See [`Reactor::keep_states`].
pub struct StateReader(Reactor);
impl Drop for StateReader {
    fn drop(&mut self) {
        self.0.0.states.end_reader();
    }
}
impl Reactor {
    /// Keep the states that processors ask for until this is dropped, so that
    /// the next one costs only the operations in between. A store that only
    /// this process writes to does not need it.
    pub fn keep_states(&self) -> StateReader {
        self.0.states.shelf().readers += 1;
        StateReader(self.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Creation, Reactor};
    use serde_json::json;

    #[tokio::test]
    async fn the_states_stay_below_their_limit() -> anyhow::Result<()> {
        let reactor = Reactor::memory(ph_examples::registry()?)?;
        let key = reactor.create(ph_examples::SPRINT, Creation::default());
        let key = key.await?.document().await?.key();
        let mut kept = Kept::new(reactor.head(&key).await?.1.unwrap());
        kept.document.state["global"]["goal"] = json!("x".repeat(10_000));
        let kept = Arc::new(kept);
        let states = States::new(3 * kept.bytes(), false);
        assert_eq!(states.followed(), None);
        let generation = states.follow();
        for ordinal in 1..=9 {
            states.keep(generation, ordinal, &kept);
            // The one that is in use stays, and the oldest others go.
            assert_eq!(states.nearest(&key, 1).unwrap().0, 1);
            assert!(states.shelf().bytes <= states.limit);
        }
        assert_eq!(states.shelf().entries.len(), 3);
        assert_eq!(states.shelf().order.len(), 3);
        assert_eq!(states.nearest(&key, 7).unwrap().0, 1);
        assert_eq!(states.nearest(&key, 100).unwrap().0, 9);
        states.forget("another");
        // A read that began before the erasure does not bring a state back.
        states.keep(generation, 10, &kept);
        assert_eq!(states.nearest(&key, 100).unwrap().0, 9);
        states.forget(&key.document_id);
        assert!(states.nearest(&key, 100).is_none());
        assert_eq!(states.shelf().bytes, 0);
        Ok(())
    }
}
