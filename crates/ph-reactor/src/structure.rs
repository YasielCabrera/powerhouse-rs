//! Which events can change who reads a document or what belongs to a drive.
//! Most events change neither. A caller that remembers such an answer asks here
//! whether it still holds, so an ordinary edit costs one read for all callers.
use crate::{Changed, HEAD, Reactor};
use anyhow::Result;
use ph_policy::{GROUP_DOCUMENT_TYPE, reads_on_state};
use ph_store::{Event, Share, StoreError, lookup_around};
use ph_wire::{AUTH, DocumentKey, GLOBAL, LOCAL};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Mutex, MutexGuard, PoisonError},
};

const PAGE: u32 = 256;
/// Further behind, reading the events costs more than finding the answers again.
const MAX_BEHIND: u64 = 2048;

#[derive(Default)]
pub(crate) struct Structure {
    /// One task looks at new events for all callers.
    looking: ph_rt::Joint<Looked, StoreError>,
    seen: Mutex<Seen>,
}
#[derive(Default)]
struct Seen {
    /// Moves when the store can have another history than before, for example
    /// after a database lost its last commits. Nothing from before holds then.
    epoch: u64,
    /// Every event up to here was looked at. None before the first call.
    scanned: Option<u64>,
    /// The last event that is not only the edit of a content.
    changed: u64,
    /// The last position without an event. An erasure leaves one.
    missing: u64,
    /// The documents with such an event. A changed group is a doubt, because it
    /// can change who reads any other document.
    documents: Changed,
    /// The documents with any event.
    edits: Changed,
}
impl Seen {
    fn looked(&self, head: u64) -> Option<Looked> {
        let through = self.scanned.filter(|at| *at >= head)?;
        Some(Looked {
            epoch: self.epoch,
            through,
            changed: self.changed,
            erased: self.missing,
        })
    }
    /// Every document can have changed.
    fn doubt(&mut self, at: u64) {
        self.changed = self.changed.max(at);
        self.documents.doubt_at(at);
    }
    fn restart(&mut self) {
        *self = Self {
            epoch: self.epoch + 1,
            ..Self::default()
        };
    }
    /// The log does not tell what happened up to here.
    fn miss(&mut self, at: u64) {
        self.doubt(at);
        self.edits.doubt_at(at);
        self.missing = at;
    }
}

/// See [`Reactor::structure`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Looked {
    /// Two looks with different ones have nothing in common.
    pub epoch: u64,
    /// The end of the log at the time of the look.
    pub through: u64,
    /// The last event up to there that can change who reads any document or
    /// what belongs to any drive.
    pub changed: u64,
    /// The position up to which an erasure can have happened.
    pub erased: u64,
}

enum Effect {
    Edit,
    Document,
    /// It can change every document.
    Everything,
}

/// The content of a document is in two scopes. Any other one can do more.
fn effect(event: &Event) -> Effect {
    if event.payload["documentType"] == GROUP_DOCUMENT_TYPE {
        return Effect::Everything;
    }
    match event.stream.scope.as_str() {
        GLOBAL | LOCAL => Effect::Edit,
        _ => Effect::Document,
    }
}

impl Reactor {
    /// Look at the events up to the current head. Call it before you read the
    /// documents. Afterwards [`Reactor::restructured`] tells whether what you
    /// read still holds. Doubt counts as a change of all documents. A rebuilt
    /// document has no event, see `rebuilds`.
    pub async fn structure(&self) -> Result<Looked> {
        loop {
            let (mut epoch, known) = self.position();
            let head = self.store().head().await?;
            if known.is_some_and(|known| head < known) {
                let mut seen = self.seen();
                // Another caller can have found it out first.
                if seen.epoch == epoch {
                    seen.restart();
                    epoch = seen.epoch;
                }
            }
            if let Some(place) = self.seen().looked(head) {
                return Ok(place);
            }
            // A look that another caller began can end before this head.
            let covers = |place: &Looked| place.epoch != epoch || place.through >= head;
            let look = || {
                let reactor = self.clone();
                Share::needed().hold(async move { reactor.look(epoch, head).await })
            };
            let place = self.0.structure.looking.ask(covers, look).await??;
            if place.epoch == epoch {
                return Ok(place);
            }
            // The head can belong to a log that is gone.
        }
    }
    /// Whether an event after this look can change who reads one of these
    /// documents or what belongs to it. It knows the events up to the last look.
    pub fn restructured(&self, since: Looked, has: impl Fn(&str) -> bool) -> bool {
        let seen = self.seen();
        let changed = seen.documents.since(since.through);
        seen.epoch != since.epoch || changed.is_none_or(|mut ids| ids.any(has))
    }
    /// Those of these documents that have an event after this position, which is
    /// before the look. It knows the events up to the last look. `None` if it
    /// does not know all of them.
    pub fn edited(
        &self,
        looked: Looked,
        since: u64,
        has: impl Fn(&str) -> bool,
    ) -> Option<Vec<String>> {
        let seen = self.seen();
        if seen.epoch != looked.epoch {
            return None;
        }
        let edited = seen.edits.since(since)?;
        Some(edited.filter(|id| has(id)).map(str::to_owned).collect())
    }
    /// Forget what the log told, because the store can have another one now.
    pub fn look_again(&self) {
        self.seen().restart();
    }
    /// The epoch, and the end of the log that this knows.
    fn position(&self) -> (u64, Option<u64>) {
        let seen = self.seen();
        (seen.epoch, seen.scanned)
    }
    fn seen(&self) -> MutexGuard<'_, Seen> {
        let seen = self.0.structure.seen.lock();
        seen.unwrap_or_else(PoisonError::into_inner)
    }
    /// `epoch` is the one in which the caller asked for the head.
    async fn look(&self, mut epoch: u64, mut head: u64) -> Result<Looked, StoreError> {
        let store = self.store();
        loop {
            let from = {
                let mut seen = self.seen();
                if seen.epoch != epoch {
                    epoch = seen.epoch;
                    None
                } else if let Some(place) = seen.looked(head) {
                    return Ok(place);
                } else if let Some(at) = seen.scanned.filter(|at| head - at <= MAX_BEHIND) {
                    Some(at)
                } else {
                    seen.miss(head);
                    seen.scanned = Some(head);
                    continue;
                }
            };
            let Some(from) = from else {
                // The caller has the end of a log that is gone.
                head = store.head().await?;
                continue;
            };
            let page = match store.feed(from, PAGE).await {
                // An operation that nobody can read can change everything.
                Err(StoreError::Damaged(damage)) => {
                    self.leave_out(&damage);
                    let mut seen = self.seen();
                    if seen.epoch == epoch {
                        seen.miss(head);
                        seen.scanned = Some(head);
                    }
                    continue;
                }
                page => page?,
            };
            let mut scanned = from;
            let (mut doubt, mut missing) = (None, None);
            let mut edited = BTreeMap::new();
            for event in &page {
                // A purge leaves out its own position and the purged events.
                if event.ordinal != scanned + 1 {
                    missing = Some(event.ordinal - 1);
                }
                scanned = event.ordinal;
                match effect(event) {
                    Effect::Edit => {
                        let key = DocumentKey::new(&event.stream.document_id, &event.stream.branch);
                        edited.insert(key.storage_key(), event);
                    }
                    Effect::Document => {}
                    Effect::Everything => doubt = Some(scanned),
                }
            }
            if page.len() < PAGE as usize && scanned < head {
                (scanned, missing) = (head, Some(head));
            }
            let conditional = self.conditional(&edited).await?;
            let mut seen = self.seen();
            if seen.epoch != epoch {
                continue;
            }
            if let Some(at) = missing {
                seen.miss(at);
            }
            if let Some(at) = doubt {
                seen.doubt(at);
            }
            for event in &page {
                let (id, at) = (&event.stream.document_id, event.ordinal);
                seen.edits.note_at(id, at);
                if matches!(effect(event), Effect::Document) || conditional.contains(&at) {
                    seen.documents.note_at(id, at);
                    seen.changed = seen.changed.max(at);
                }
            }
            seen.scanned = Some(scanned);
        }
    }
    /// The edits of documents with a grant that depends on their content.
    async fn conditional(
        &self,
        edited: &BTreeMap<String, &Event>,
    ) -> Result<BTreeSet<u64>, StoreError> {
        let rules = self.config().replay;
        let mut found = BTreeSet::new();
        if !rules.auth_enforcement || !rules.auth_conditions {
            return Ok(found);
        }
        for keys in edited.keys().collect::<Vec<_>>().chunks(64) {
            let keys: Vec<_> = keys.iter().map(|key| key.as_str()).collect();
            let (heads, damaged) = lookup_around(self.store().as_ref(), HEAD, &keys).await?;
            // Nobody knows the grants of a damaged one.
            let unknown = damaged.iter().filter_map(|head| edited.get(&head.key));
            found.extend(unknown.map(|event| event.ordinal));
            for entry in heads {
                if reads_on_state(&entry.value["document"]["state"][AUTH]) {
                    found.extend(edited.get(&entry.key).map(|event| event.ordinal));
                }
            }
        }
        Ok(found)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::MemoryStore;
    use std::sync::Arc;

    #[tokio::test]
    async fn a_look_that_began_before_a_restart_asks_for_the_head_again() -> Result<()> {
        let store = Arc::new(MemoryStore::default());
        let reactor = Reactor::builder(crate::Registry::new()).store(store);
        let reactor = reactor.build()?;
        let first = reactor.structure().await?;
        reactor.look_again();
        // The log was longer when this caller asked.
        let place = reactor.look(first.epoch, first.through + 50).await?;
        assert_eq!(place.through, reactor.store().head().await?);
        assert_ne!(place.epoch, first.epoch);
        Ok(())
    }
}
