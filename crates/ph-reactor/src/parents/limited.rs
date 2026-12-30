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
    links::{INCOMING, Incoming, LINKS, Slot, pair_hash},
};
use ph_rt::time::{Duration, Instant};
use ph_store::{Around, AtOnce, Commit, Damage, Result, Store, StoreError, scan_around};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, MutexGuard},
};

/// How many changed documents `touches` looks at.
const LOOKS: usize = 256;
/// How long nobody looks again for the parents of a document that has too many
/// damaged records. A commit that writes one of them ends it earlier.
const PAUSE: Duration = Duration::from_secs(60);
const CHILD: &str = "child";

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
    /// The documents whose parents nobody can find, and why.
    lost: LastUsed<(Damage, Instant)>,
    /// The source and the type of a relationship by the hash in the key of its
    /// record. It has the damaged ones only, and none of them ever changes.
    sources: BTreeMap<String, (String, String)>,
    /// The documents whose relationships a commit changes now.
    pending: BTreeMap<String, usize>,
    /// The documents that a commit deletes, brings back or replays now.
    changing: BTreeMap<String, usize>,
    /// The documents whose parents changed.
    changed: Changed,
}
impl State {
    fn lose(&mut self, id: &str, damage: &Damage) {
        self.lost.insert(id, (damage.clone(), Instant::now()), 1);
    }
    fn moved(&mut self, children: &BTreeSet<String>, changing: &BTreeSet<String>) {
        children.iter().for_each(|id| self.changed.note(id));
        if !changing.is_empty() {
            // Each of their children, which this does not know.
            self.changed.doubt();
        }
    }
}
/// Why there is no answer yet.
enum Missing {
    Store(StoreError),
    /// Nobody knows the sources of these damaged records about a document.
    Sources {
        id: String,
        damaged: Vec<Damage>,
    },
}
impl From<StoreError> for Missing {
    fn from(error: StoreError) -> Self {
        Self::Store(error)
    }
}
type Asked<T> = std::result::Result<T, Missing>;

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
/// The end of the key of a record in [`INCOMING`], see [`pair_hash`].
fn hash_of(key: &str) -> Option<&str> {
    Some(key.rsplit_once(':')?.1)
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
                lost: LastUsed::new(limit),
                sources: BTreeMap::new(),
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
        state.lost.clear();
        state.changed.doubt();
        Ok(())
    }
    /// The parents of a document and of each of its ancestors. `None` while a
    /// commit changes one of them.
    pub fn ancestors(&self, id: &str) -> Result<Option<Links>> {
        self.ask(|state| {
            let mut links = Links::new();
            let mut done = BTreeSet::new();
            let mut todo = vec![id.to_owned()];
            while let Some(id) = todo.pop() {
                if !done.insert(id.clone()) {
                    continue;
                }
                let Some(parents) = self.parents_of(state, &id)? else {
                    return Ok(None);
                };
                if !parents.is_empty() {
                    todo.extend(parents.iter().cloned());
                    links.insert(id, parents);
                }
            }
            Ok(Some(links))
        })
    }
    /// The live parents of one document.
    pub fn parents(&self, id: &str) -> Result<Option<BTreeSet<String>>> {
        self.ask(|state| self.parents_of(state, id))
    }
    /// Repeat a question until it has all it needs. The search for a source is
    /// long, so other decisions go on meanwhile.
    fn ask<T>(&self, question: impl Fn(&mut State) -> Asked<T>) -> Result<T> {
        loop {
            let (id, damaged, since) = {
                let mut state = self.state()?;
                match question(&mut state) {
                    Ok(answer) => return Ok(answer),
                    Err(Missing::Store(error)) => return Err(error),
                    Err(Missing::Sources { id, damaged }) => (id, damaged, state.changed.now()),
                }
            };
            let hashes = damaged.iter().filter_map(|one| hash_of(&one.key));
            let found = self.search(hashes.collect())?;
            let known = |one: &&Damage| hash_of(&one.key).is_some_and(|h| found.contains_key(h));
            let unknown = damaged.iter().find(|one| !known(one)).cloned();
            let mut state = self.state()?;
            state.sources.extend(found);
            if let Some(damage) = unknown {
                // A commit can have repaired it during the search.
                if state.changed.now() == since {
                    state.lose(&id, &damage);
                }
                return Err(damage.into());
            }
        }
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
                        let named = self.ask(|state| self.named(state, &id))?;
                        named.map(|named| named.into_iter().collect())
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
    fn parents_of(&self, state: &mut State, id: &str) -> Asked<Option<BTreeSet<String>>> {
        let Some(named) = self.named(state, id)? else {
            return Ok(None);
        };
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
    /// `None` while a commit changes them.
    fn named(&self, state: &mut State, id: &str) -> Asked<Option<Vec<String>>> {
        if state.pending.contains_key(id) {
            return Ok(None);
        }
        if let Some(named) = state.named.get(id) {
            return Ok(Some(named.clone()));
        }
        if let Some((damage, at)) = state.lost.get(id)
            && at.elapsed() < PAUSE
        {
            return Err(StoreError::from(damage.clone()).into());
        }
        // Somebody can ask about any text, and the store refuses some.
        if ph_wire::validate_name(id).is_err() {
            return Ok(Some(vec![]));
        }
        let (mut named, damaged) = self.named_by_target(id)?;
        let source = |one: &Damage| state.sources.get(hash_of(&one.key)?).cloned();
        let sources: Option<Vec<_>> = damaged.iter().map(source).collect();
        let Some(sources) = sources else {
            return Err(Missing::Sources {
                id: id.into(),
                damaged,
            });
        };
        for ((source, kind), damage) in sources.into_iter().zip(damaged) {
            if kind != CHILD {
                continue;
            }
            // Its relationships can move from one page to another.
            if state.changing.contains_key(&source) {
                return Ok(None);
            }
            match self.has_child(&source, id)? {
                Some(true) => named.push(source),
                Some(false) => {}
                None => {
                    state.lose(id, &damage);
                    return Err(StoreError::from(damage).into());
                }
            }
        }
        state.named.insert(id, named.clone(), 1 + named.len());
        Ok(Some(named))
    }
    /// The parents, and the records that nobody can read.
    fn named_by_target(&self, id: &str) -> Result<(Vec<String>, Vec<Damage>)> {
        let prefix = format!("{}:", DocumentKey::main(id).storage_key());
        let (mut named, mut damaged, mut after) = (vec![], vec![], None);
        loop {
            let page = self.page(INCOMING, &prefix, after.as_deref())?;
            damaged.extend(page.damaged);
            for row in page.entries {
                match parse::<Incoming>(INCOMING, &row.key, row.revision, row.value) {
                    Ok(row) if row.kind == CHILD && row.edge.is_some() => {
                        named.push(row.source.document_id);
                    }
                    Err(StoreError::Damaged(damage)) => {
                        self.reported.report(&damage);
                        damaged.push(*damage);
                    }
                    row => drop(row?),
                }
            }
            after = page.next;
            if after.is_none() {
                return Ok((named, damaged));
            }
        }
    }
    /// The same out of the other record of the relationship, which belongs to
    /// the parent. `None` if one of its records is damaged too.
    fn has_child(&self, source: &str, id: &str) -> Result<Option<bool>> {
        let prefix = format!("{}:", DocumentKey::main(source).storage_key());
        let (mut present, mut after) = (false, None);
        loop {
            let page = self.page(LINKS, &prefix, after.as_deref())?;
            if !page.damaged.is_empty() {
                return Ok(None);
            }
            for row in page.entries {
                let Ok(slot) = serde_json::from_value::<Slot>(row.value) else {
                    return Ok(None);
                };
                // The records of a document are in their order.
                if let Some(change) = slot.link.edge
                    && change.edge().target_id == id
                    && change.edge().relationship_type == CHILD
                {
                    present = change.present().is_some();
                }
            }
            after = page.next;
            if after.is_none() {
                return Ok(Some(present));
            }
        }
    }
    /// The sources and types with these hashes. This looks at the relationships
    /// of all documents, but a damaged record of another document does not
    /// matter, because its key has the document.
    fn search(&self, mut hashes: BTreeSet<&str>) -> Result<BTreeMap<String, (String, String)>> {
        let (mut found, mut after) = (BTreeMap::new(), None);
        // The last document with the types of its relationships.
        let (mut last, mut kinds) = (String::new(), BTreeSet::new());
        while !hashes.is_empty() {
            let page = self.page(LINKS, "", after.as_deref())?;
            let damaged = page.damaged.into_iter().map(|row| (row.key, None));
            let rows = page.entries.into_iter();
            for (key, value) in rows.map(|row| (row.key, Some(row.value))).chain(damaged) {
                let Some(source) = key.rsplit_once(':').and_then(|(key, _)| main(key)) else {
                    continue;
                };
                if source != last {
                    (last, kinds) = (source, BTreeSet::new());
                }
                let slot = value.and_then(|value| serde_json::from_value::<Slot>(value).ok());
                let kind = slot.and_then(|slot| slot.link.edge);
                let kind = kind.map(|change| change.edge().relationship_type.clone());
                for kind in [Some(CHILD.to_owned()), kind].into_iter().flatten() {
                    if !kinds.insert(kind.clone()) {
                        continue;
                    }
                    let hash = pair_hash(&last, &kind);
                    if hashes.remove(hash.as_str()) {
                        found.insert(hash, (last.clone(), kind));
                    }
                }
            }
            after = page.next;
            if after.is_none() {
                break;
            }
        }
        Ok(found)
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
            state.lost.remove(id);
        }
        uncount(&mut state.pending, &marked.children);
        uncount(&mut state.changing, &marked.changing);
        state.moved(&marked.children, &marked.changing);
        Ok(())
    }
}
