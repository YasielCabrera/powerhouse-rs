//! The states after the last operations, for the processors. A writer already
//! has the state that its operations made, and a processor that is behind needs
//! the state of one operation after the other. Both stay here for a moment, up
//! to a size. Nothing is kept until a processor asks for the first time.
use crate::{Document, DocumentKey, Targets, execution::Head, links::Linked};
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
        2048 + self.targets.len() * 256 + size(&doc.state) + size(&doc.initial_state) + nodes
    }
}
/// About what a value needs in memory.
fn size(value: &Value) -> usize {
    32 + match value {
        Value::String(text) => text.len(),
        Value::Array(items) => items.iter().map(size).sum(),
        Value::Object(fields) => fields.iter().map(|(k, v)| 32 + k.len() + size(v)).sum(),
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
    shelf: Mutex<Shelf>,
}
impl States {
    pub fn new(limit: usize) -> Self {
        Self {
            limit,
            shelf: Mutex::default(),
        }
    }
    fn shelf(&self) -> MutexGuard<'_, Shelf> {
        self.shelf.lock().unwrap_or_else(|e| e.into_inner())
    }
    /// A processor reads. Give the result to `keep`.
    pub fn follow(&self) -> u64 {
        let mut shelf = self.shelf();
        shelf.followed = self.limit > 0;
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
        if bytes > self.limit || shelf.generation != generation {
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
        let states = States::new(3 * kept.bytes());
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
