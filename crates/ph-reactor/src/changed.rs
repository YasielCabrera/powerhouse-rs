//! The documents that changed last. A reader that remembers something about
//! its own documents finds out here whether that still holds, without a read of
//! the store. The memory is limited, so a reader that is too far behind gets no
//! answer and has to look at its documents.
use std::{collections::BTreeMap, sync::Arc};

/// The documents that this remembers. They need about a megabyte.
const LIMIT: usize = 8192;

#[derive(Default)]
pub struct Changed {
    now: u64,
    /// Every change after this position is known.
    from: u64,
    last: BTreeMap<Arc<str>, u64>,
    order: BTreeMap<u64, Arc<str>>,
}
impl Changed {
    /// Moves with each change.
    pub fn now(&self) -> u64 {
        self.now
    }
    pub fn note(&mut self, id: &str) {
        self.note_at(id, self.now + 1);
    }
    /// Only one document changes at one position.
    pub fn note_at(&mut self, id: &str, at: u64) {
        self.now = self.now.max(at);
        let known = self.last.get_key_value(id);
        if at <= self.from || known.is_some_and(|(_, last)| *last >= at) {
            return;
        }
        let id = match known {
            Some((id, last)) => {
                self.order.remove(last);
                id.clone()
            }
            None => id.into(),
        };
        self.last.insert(id.clone(), at);
        self.order.insert(at, id);
        if self.order.len() > LIMIT
            && let Some((at, id)) = self.order.pop_first()
        {
            self.last.remove(&id);
            self.from = at;
        }
    }
    /// Every document can have changed.
    pub fn doubt(&mut self) {
        self.doubt_at(self.now + 1);
    }
    pub fn doubt_at(&mut self, at: u64) {
        self.now = self.now.max(at);
        self.from = self.from.max(at);
        while let Some(first) = self.order.first_entry()
            && *first.key() <= at
        {
            self.last.remove(&first.remove());
        }
    }
    /// The documents that changed after this position, each one once. `None`
    /// if nobody knows all of them.
    pub fn since(&self, at: u64) -> Option<impl Iterator<Item = &str>> {
        (at >= self.from).then(|| self.order.range(at + 1..).map(|(_, id)| &**id))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn since(changed: &Changed, at: u64) -> Option<Vec<&str>> {
        changed.since(at).map(Iterator::collect)
    }

    #[test]
    fn a_reader_gets_each_later_change_once() {
        let mut changed = Changed::default();
        changed.note_at("a", 2);
        changed.note_at("b", 5);
        changed.note_at("a", 7);
        // The answer about an earlier event can come later.
        changed.note_at("c", 4);
        changed.note_at("b", 3);
        assert_eq!(since(&changed, 0), Some(vec!["c", "b", "a"]));
        assert_eq!(since(&changed, 5), Some(vec!["a"]));
        assert_eq!(since(&changed, 7), Some(vec![]));
        changed.doubt_at(5);
        assert_eq!(since(&changed, 4), None);
        assert_eq!(since(&changed, 5), Some(vec!["a"]));
        changed.doubt();
        assert_eq!((since(&changed, 7), changed.now()), (None, 8));
        assert_eq!(since(&changed, 8), Some(vec![]));
    }
    #[test]
    fn a_reader_far_behind_gets_no_answer() {
        let mut changed = Changed::default();
        for n in 0..LIMIT + 2 {
            changed.note(&n.to_string());
        }
        assert_eq!((changed.last.len(), changed.order.len()), (LIMIT, LIMIT));
        assert_eq!(since(&changed, 1), None);
        assert_eq!(since(&changed, 2).map(|ids| ids.len()), Some(LIMIT));
    }
}
