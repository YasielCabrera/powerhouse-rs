//! The parent links of a host that has no memory for all of them. It keeps the
//! ones that were used last and reads the others from the store when a decision
//! needs them. This is only right while no other process writes to the store and
//! the store answers at once, see [`Reactor::access_cache`]. A decision then
//! never has to say that it does not know a parent.
//!
//! [`Reactor::access_cache`]: crate::Reactor::access_cache
use super::{Links, unavailable};
use crate::{
    Changed, DocumentKey, HEAD, LastUsed,
    damage::{Reported, parse},
    links::{INCOMING, Incoming, LINKS, Slot},
};
use ph_store::{Around, AtOnce, Commit, Damage, Result, Store, StoreError, scan_around};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, MutexGuard},
};

/// How many changed documents `touches` looks at.
const LOOKS: usize = 256;

/// What a head says about the grants that its document passes on.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
struct Parent {
    /// The revision of the head.
    revision: u64,
    generation: u64,
    live: bool,
    /// Whether it can have children, now or in an earlier generation.
    linked: bool,
}
impl Parent {
    fn from_head(revision: u64, value: Option<&Value>) -> Self {
        let Some(head) = value else {
            return Self {
                revision,
                ..Default::default()
            };
        };
        let links = &head["links"];
        let number = |field: &str| links[field].as_u64().unwrap_or_default();
        Self {
            revision,
            generation: number("generation"),
            live: super::is_live(&head["document"]),
            linked: number("count") > 0 || number("generation") > 0,
        }
    }
    /// Whether the relationships that change in this commit are all that it
    /// does to the children.
    fn extends(&self, old: &Self) -> bool {
        !(self.linked || old.linked) || self.live && old.live && self.generation == old.generation
    }
}

struct State {
    /// The documents that name this one as their child, also those that are
    /// deleted or have no version yet.
    named: LastUsed<Vec<String>>,
    parents: LastUsed<Parent>,
    /// The documents whose relationships a commit changes now.
    pending: BTreeMap<String, usize>,
    /// The documents that a commit deletes, brings back or replays now.
    changing: BTreeMap<String, usize>,
    /// The documents whose parents changed.
    changed: Changed,
}
impl State {
    fn moved(&mut self, children: &BTreeSet<String>, changing: &BTreeSet<String>) {
        children.iter().for_each(|id| self.changed.note(id));
        if !changing.is_empty() {
            // Each of their children, which this does not know.
            self.changed.doubt();
        }
    }
}
pub(super) struct Limited {
    store: Arc<dyn Store>,
    state: Mutex<State>,
    reported: Arc<Reported>,
}

/// What a commit can change for others, from before it until after it.
pub(super) struct Marked {
    children: BTreeSet<String>,
    parents: BTreeMap<String, Parent>,
    changing: BTreeSet<String>,
}

fn count(counts: &mut BTreeMap<String, usize>, ids: &BTreeSet<String>) {
    for id in ids {
        *counts.entry(id.clone()).or_default() += 1;
    }
}
fn uncount(counts: &mut BTreeMap<String, usize>, ids: &BTreeSet<String>) {
    for id in ids {
        if let Some(count) = counts.get_mut(id) {
            *count -= 1;
            if *count == 0 {
                counts.remove(id);
            }
        }
    }
}
/// The ID of a document on the main branch.
fn main(key: &str) -> Option<String> {
    let key = DocumentKey::from_storage_key(key).ok()?;
    (key.branch == "main").then_some(key.document_id)
}

impl Limited {
    pub fn new(store: Arc<dyn Store>, limit: usize, reported: Arc<Reported>) -> Self {
        Self {
            store,
            reported,
            state: Mutex::new(State {
                named: LastUsed::new(limit),
                parents: LastUsed::new(limit),
                pending: BTreeMap::new(),
                changing: BTreeMap::new(),
                changed: Changed::default(),
            }),
        }
    }
    fn state(&self) -> Result<MutexGuard<'_, State>> {
        self.state.lock().map_err(|_| unavailable())
    }
    fn now(&self) -> Result<&dyn AtOnce> {
        let store = self.store.at_once();
        store.ok_or_else(|| StoreError::Backend("the store does not answer at once".into()))
    }
    pub fn version(&self) -> Result<u64> {
        Ok(self.state()?.changed.now())
    }
    /// See `ParentIndex::touches`. This does not know the children of a document,
    /// so one that can have some counts as a change of all documents. So does a
    /// long list, because each document can cost a read.
    pub fn touches(
        &self,
        since: u64,
        rights: &[String],
        has: &dyn Fn(&str) -> bool,
    ) -> Result<bool> {
        let mut state = self.state()?;
        let Some(changed) = state.changed.since(since) else {
            return Ok(true);
        };
        let changed: Vec<_> = changed.take(LOOKS + 1).map(str::to_owned).collect();
        if changed.len() + rights.len() > LOOKS {
            return Ok(true);
        }
        for id in changed.iter().chain(rights) {
            if has(id) || self.parent(&mut state, id)?.linked {
                return Ok(true);
            }
        }
        Ok(false)
    }
    /// Forget everything, for example after an outage of the store.
    pub fn clear(&self) -> Result<()> {
        let mut state = self.state()?;
        state.named.clear();
        state.parents.clear();
        state.changed.doubt();
        Ok(())
    }
    /// The parents of a document and of each of its ancestors. `None` while a
    /// commit changes one of them.
    pub fn ancestors(&self, id: &str) -> Result<Option<Links>> {
        let mut state = self.state()?;
        let mut links = Links::new();
        let mut done = BTreeSet::new();
        let mut todo = vec![id.to_owned()];
        while let Some(id) = todo.pop() {
            if !done.insert(id.clone()) {
                continue;
            }
            let Some(parents) = self.parents_of(&mut state, &id)? else {
                return Ok(None);
            };
            if !parents.is_empty() {
                todo.extend(parents.iter().cloned());
                links.insert(id, parents);
            }
        }
        Ok(Some(links))
    }
    /// The live parents of one document.
    pub fn parents(&self, id: &str) -> Result<Option<BTreeSet<String>>> {
        self.parents_of(&mut *self.state()?, id)
    }
    /// The live documents of the main branch, by a look at every head.
    pub async fn documents(&self) -> Result<Vec<String>> {
        /// A head has the whole state of its document.
        const PAGE: u32 = 64;
        let mut ids = vec![];
        let mut after = None;
        loop {
            let store = self.store.as_ref();
            let page = scan_around(store, HEAD, "", after.as_deref(), PAGE).await?;
            after = page.next;
            let live = page
                .entries
                .iter()
                .filter(|row| super::is_live(&row.value["document"]));
            ids.extend(live.filter_map(|row| main(&row.key)));
            if after.is_none() {
                return Ok(ids);
            }
        }
    }
    /// Like [`scan_around`], for a store that answers at once. After a damaged
    /// record the next page is as long as before.
    fn page(&self, namespace: &str, prefix: &str, after: Option<&str>) -> Result<Around> {
        let mut limit = 256;
        loop {
            match self.now()?.scan_now(namespace, prefix, after, limit) {
                Ok(entries) => {
                    let last = entries.last().filter(|_| entries.len() == limit as usize);
                    return Ok(Around {
                        next: last.map(|row| row.key.clone()),
                        entries,
                        damaged: vec![],
                    });
                }
                Err(StoreError::Damaged(damage)) if limit == 1 => {
                    self.reported.report(&damage);
                    return Ok(Around {
                        next: Some(damage.key.clone()),
                        entries: vec![],
                        damaged: vec![*damage],
                    });
                }
                Err(StoreError::Damaged(_)) => limit /= 2,
                Err(error) => return Err(error),
            }
        }
    }
    /// All parents, by a look at every relationship.
    pub fn snapshot(&self) -> Result<Links> {
        let mut links = Links::new();
        let mut last = None;
        let mut after = None;
        loop {
            let page = self.page(INCOMING, "", after.as_deref())?;
            after = page.next;
            let damaged = page.damaged.into_iter().map(|row| row.key);
            for key in damaged.chain(page.entries.into_iter().map(|row| row.key)) {
                let id = key.rsplit_once(':').and_then(|(key, _)| main(key));
                let Some(id) = id.filter(|id| last.as_ref() != Some(id)) else {
                    continue;
                };
                let parents = match self.parents(&id) {
                    // The links are there, but nobody can decide with them.
                    Err(StoreError::Damaged(_)) => {
                        let named = self.named(&mut *self.state()?, &id)?;
                        Some(named.into_iter().collect())
                    }
                    parents => parents?,
                };
                if let Some(parents) = parents.filter(|parents| !parents.is_empty()) {
                    links.insert(id.clone(), parents);
                }
                last = Some(id);
            }
            if after.is_none() {
                return Ok(links);
            }
        }
    }
    fn parents_of(&self, state: &mut State, id: &str) -> Result<Option<BTreeSet<String>>> {
        if state.pending.contains_key(id) {
            return Ok(None);
        }
        let named = self.named(state, id)?;
        if named.iter().any(|id| state.changing.contains_key(id)) {
            return Ok(None);
        }
        let mut live = BTreeSet::new();
        for id in named {
            // An error about a damaged parent, because its grants and its
            // protection can both count. This does not remember it.
            if self.parent(state, &id)?.live {
                live.insert(id);
            }
        }
        Ok(Some(live))
    }
    fn parent(&self, state: &mut State, id: &str) -> Result<Parent> {
        if let Some(known) = state.parents.get(id) {
            return Ok(*known);
        }
        let parent = self.read(id)?;
        state.parents.insert(id, parent, 1);
        Ok(parent)
    }
    fn read(&self, id: &str) -> Result<Parent> {
        let key = DocumentKey::main(id).storage_key();
        let rows = self.told(self.now()?.lookup_now(HEAD, &[&key]))?;
        let Some(row) = rows.into_iter().next() else {
            return Ok(Parent::default());
        };
        let parent = Parent::from_head(row.revision, Some(&row.value));
        self.told(super::parent_head(&key, row.revision, row.value))?;
        Ok(parent)
    }
    /// The log has each damaged record once.
    fn told<T>(&self, read: Result<T>) -> Result<T> {
        if let Err(StoreError::Damaged(damage)) = &read {
            self.reported.report(damage);
        }
        read
    }
    fn named(&self, state: &mut State, id: &str) -> Result<Vec<String>> {
        if let Some(named) = state.named.get(id) {
            return Ok(named.clone());
        }
        // Somebody can ask about any text, and the store refuses some.
        if ph_wire::validate_name(id).is_err() {
            return Ok(vec![]);
        }
        let named = match self.named_by_target(id) {
            Err(StoreError::Damaged(damage)) => {
                self.reported.report(&damage);
                self.named_by_source(id, *damage)?
            }
            named => named?,
        };
        state.named.insert(id, named.clone(), 1 + named.len());
        Ok(named)
    }
    fn named_by_target(&self, id: &str) -> Result<Vec<String>> {
        let prefix = format!("{}:", DocumentKey::main(id).storage_key());
        let (mut named, mut after) = (vec![], None);
        loop {
            let page = self.page(INCOMING, &prefix, after.as_deref())?;
            if let Some(damage) = page.damaged.into_iter().next() {
                return Err(damage.into());
            }
            for row in page.entries {
                let row = parse::<Incoming>(INCOMING, &row.key, row.revision, row.value)?;
                if row.kind == "child" && row.edge.is_some() {
                    named.push(row.source.document_id);
                }
            }
            after = page.next;
            if after.is_none() {
                return Ok(named);
            }
        }
    }
    /// The same out of the other record of each relationship, which belongs to
    /// the parent. This reads the relationships of all documents, so it is only
    /// for a document with a damaged record. If one of these is damaged too,
    /// nobody knows the parents.
    fn named_by_source(&self, id: &str, damage: Damage) -> Result<Vec<String>> {
        let (mut named, mut after) = (BTreeSet::new(), None);
        loop {
            let page = self.page(LINKS, "", after.as_deref())?;
            if !page.damaged.is_empty() {
                return Err(damage.into());
            }
            for row in page.entries {
                let source = row.key.rsplit_once(':').and_then(|(key, _)| main(key));
                let Ok(slot) = parse::<Slot>(LINKS, &row.key, row.revision, row.value) else {
                    return Err(damage.into());
                };
                let (Some(source), Some(change)) = (source, slot.link.edge) else {
                    continue;
                };
                let edge = change.edge();
                if edge.target_id != id || edge.relationship_type != "child" {
                    continue;
                }
                // The records of a document are in their order.
                match change.present() {
                    Some(_) => named.insert(source),
                    None => named.remove(&source),
                };
            }
            after = page.next;
            if after.is_none() {
                return Ok(named.into_iter().collect());
            }
        }
    }
    /// Call this before a commit. Until `end`, nobody gets an answer about the
    /// documents whose parents the commit changes.
    pub fn begin(&self, batch: &Commit) -> Result<Marked> {
        let children = batch.changes.iter().filter(|change| change.0 == INCOMING);
        let children = children.filter_map(|(_, key, _)| main(key.rsplit_once(':')?.0));
        let children: BTreeSet<_> = children.collect();
        let mut state = self.state()?;
        let mut parents = BTreeMap::new();
        let mut changing = BTreeSet::new();
        for (namespace, key, value) in &batch.changes {
            let Some(id) = (namespace == HEAD).then(|| main(key)).flatten() else {
                continue;
            };
            let guard = |(ns, name, _): &&(_, _, _)| ns == HEAD && name == key;
            let from = batch.guards.iter().find(guard).map(|guard| guard.2);
            let next = Parent::from_head(from.unwrap_or_default() + 1, value.as_ref());
            // Without links now and in the past it was never a parent.
            if from != Some(0) && (value.is_none() || next.linked) {
                let known = state.parents.get(&id).copied();
                let old = match known.filter(|known| Some(known.revision) == from) {
                    Some(known) => Some(known),
                    None => match self.read(&id) {
                        // This commit repairs it.
                        Err(StoreError::Damaged(_)) => None,
                        old => Some(old?),
                    },
                };
                if old.is_none_or(|old| !next.extends(&old)) {
                    changing.insert(id.clone());
                }
            }
            parents.insert(id, next);
        }
        count(&mut state.pending, &children);
        count(&mut state.changing, &changing);
        state.moved(&children, &changing);
        Ok(Marked {
            children,
            parents,
            changing,
        })
    }
    /// The commit is durable, or it failed. A failed one can have reached the
    /// store too, so the next decision reads what it named.
    pub fn end(&self, marked: Marked, done: bool) -> Result<()> {
        let mut state = self.state()?;
        for (id, next) in &marked.parents {
            match state.parents.get(id) {
                Some(known) if done && known.revision + 1 == next.revision => *known = *next,
                _ => state.parents.remove(id),
            }
        }
        for id in &marked.children {
            state.named.remove(id);
        }
        uncount(&mut state.pending, &marked.children);
        uncount(&mut state.changing, &marked.changing);
        state.moved(&marked.children, &marked.changing);
        Ok(())
    }
}
