//! One page of a search or of the relationships of a document. The entries of
//! the indexes say which documents belong to the page, and only these are read.
use crate::{
    Document, DocumentKey, Edge, Filter, Reactor, SLUG, VIEW, View,
    index::{CARD, Card, RECENT, Summary, recent_id, recent_prefix},
    links::{Linked, Published, is_child},
    view::pause,
};
use anyhow::{Context, Result};
use ph_history::EdgeChange;
use ph_wire::Weight;
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};

/// How many rows a host with little memory reads at once. Only their text tells
/// how large they are.
pub(crate) const STEP: usize = 4;

/// How full one page is on a host with [`Config::page_weight`].
///
/// [`Config::page_weight`]: crate::Config::page_weight
pub struct Filling {
    most: Option<usize>,
    weight: usize,
}
impl Filling {
    /// How many rows to read at once, if the page could take this many.
    pub fn step(&self, wanted: usize) -> usize {
        self.most.map_or(wanted, |_| wanted.min(STEP))
    }
    /// Whether the page still takes this item. It always takes the first one,
    /// and it is complete after an item that it did not take.
    pub fn takes(&mut self, item: &impl Serialize) -> Result<bool> {
        let Some(most) = self.most else {
            return Ok(true);
        };
        let weight = Weight::measure(item)?.total();
        let fits = self.weight == 0 || self.weight + weight <= most;
        self.weight += weight;
        Ok(fits)
    }
}
impl Reactor {
    /// An empty page.
    pub fn filling(&self) -> Filling {
        Filling {
            most: self.config().page_weight,
            weight: 0,
        }
    }
}

/// A part of a list, and what else the caller hides from its reader. A hidden
/// document leaves no gap in a page.
pub struct Window<'a> {
    pub offset: usize,
    pub limit: usize,
    pub visible: &'a (dyn Fn(&str) -> bool + Send + Sync),
}
impl Window<'_> {
    /// The items that a walk needs to know whether more follow the page.
    fn end(&self) -> usize {
        self.offset.saturating_add(self.limit).saturating_add(1)
    }
    fn cut<T>(&self, mut items: Vec<T>) -> (Vec<T>, bool) {
        let more = items.len() >= self.end();
        items.truncate(self.offset.saturating_add(self.limit));
        items.drain(..self.offset.min(items.len()));
        (items, more)
    }
    /// How many entries to read next.
    fn next(&self, found: usize) -> usize {
        self.end().saturating_sub(found).clamp(16, 1024)
    }
}

#[derive(Clone, Copy)]
enum Wanted<'a> {
    Edges {
        incoming: bool,
        kind: Option<&'a str>,
        live: bool,
    },
    /// The members of a collection, each one once, of this type.
    Children(Option<&'a str>),
}

/// The relationships of a document that a page can have.
enum Walk {
    /// The next position in its links.
    Links {
        name: String,
        at: Linked,
        next: usize,
    },
    All(Vec<Edge>),
}

impl View {
    /// The documents of a type, the last changed one first, or the children of
    /// a parent, in the order of their relationships. Without both, all
    /// documents in the order of their creation. They come without their own
    /// relationships. If more follow, the result has the offset of the next
    /// page.
    pub async fn find_page(
        &self,
        filter: &Filter,
        window: &Window<'_>,
    ) -> Result<(Vec<Document>, Option<usize>)> {
        let branch = filter.branch.as_deref().unwrap_or("main");
        let (ids, more) = self.find_ids(filter, window).await?;
        let scopes = filter.scopes.as_deref();
        let (documents, read) = self.documents(&ids, branch, scopes).await?;
        let more = more || read < ids.len();
        Ok((documents, more.then_some(window.offset + read)))
    }
    /// The IDs of the documents of `find_page`. It reads no document except the
    /// parent.
    pub async fn find_ids(
        &self,
        filter: &Filter,
        window: &Window<'_>,
    ) -> Result<(Vec<String>, bool)> {
        let branch = filter.branch.as_deref().unwrap_or("main");
        let kind = filter.document_type.as_deref();
        Ok(if let Some(parent) = &filter.parent_id {
            let key = DocumentKey::new(parent, branch);
            let edges = self.walk(&key, Wanted::Children(kind), window).await?;
            let (edges, more) = window.cut(edges);
            let ids = edges.into_iter().map(|edge| edge.target_id);
            (ids.collect(), more)
        } else if let Some(kind) = kind {
            let (rows, more) = window.cut(self.latest(branch, kind, None, window).await?);
            let ids = rows.iter().filter_map(|row| recent_id(row));
            (ids.map(str::to_owned).collect(), more)
        } else {
            window.cut(self.oldest(branch, window).await?)
        })
    }

    /// The documents of a type like `find_page`, but after a place that an
    /// earlier page gave. So a new document moves nothing from one page to the
    /// next. One that changes meanwhile moves in front of all pages.
    pub async fn find_after(
        &self,
        filter: &Filter,
        after: Option<&str>,
        limit: usize,
        visible: &(dyn Fn(&str) -> bool + Send + Sync),
    ) -> Result<(Vec<Document>, Option<String>)> {
        let branch = filter.branch.as_deref().unwrap_or("main");
        let kind = filter.document_type.as_deref();
        let kind = kind.context("a search after a place needs a type")?;
        let prefix = recent_prefix(branch, Some(kind));
        let window = Window {
            offset: 0,
            limit,
            visible,
        };
        let after = after.map(|place| format!("{prefix}{place}"));
        let (rows, more) = window.cut(self.latest(branch, kind, after, &window).await?);
        let ids = rows.iter().filter_map(|row| recent_id(row));
        let ids: Vec<_> = ids.map(str::to_owned).collect();
        let scopes = filter.scopes.as_deref();
        let (documents, read) = self.documents(&ids, branch, scopes).await?;
        let last = (more || read < ids.len()).then(|| rows.get(read.checked_sub(1)?));
        let place = last.flatten().and_then(|row| row.strip_prefix(&prefix));
        Ok((documents, place.map(str::to_owned)))
    }

    /// The next documents of a branch without their content, at most 512, in
    /// no special order. `after` is `None` at the start and again at the end.
    /// A document that changes meanwhile can be missing.
    pub async fn summaries(
        &self,
        branch: &str,
        after: &mut Option<String>,
    ) -> Result<Vec<Summary>> {
        Ok(self.summed_up(branch, after).await?.0)
    }
    /// The same, with the IDs of all documents that it saw. The reader may not
    /// know of all of them.
    async fn summed_up(
        &self,
        branch: &str,
        after: &mut Option<String>,
    ) -> Result<(Vec<Summary>, Vec<String>)> {
        self.reactor.verify_profile().await?;
        let prefix = recent_prefix(branch, None);
        let store = self.reactor.store();
        let rows = store.scan(RECENT, &prefix, after.as_deref(), 512).await?;
        *after = (rows.len() == 512)
            .then(|| rows.last().map(|row| row.key.clone()))
            .flatten();
        let ids = rows.iter().filter_map(|row| recent_id(&row.key));
        let ids = ids.map(str::to_owned).collect();
        let (mut found, mut unknown) = (vec![], vec![]);
        for row in rows {
            // An earlier version can still write a row without a summary.
            match serde_json::from_value(row.value) {
                Ok(summary) => found.push(summary),
                Err(_) => unknown.extend(recent_id(&row.key).map(str::to_owned)),
            }
        }
        let mut found = self.permit(branch, found).await?;
        if !unknown.is_empty() {
            found.extend(self.summaries_of(branch, &unknown).await?);
        }
        Ok((found, ids))
    }
    /// The summaries of the documents with these IDs.
    pub async fn summaries_of(&self, branch: &str, ids: &[String]) -> Result<Vec<Summary>> {
        let keys = ids.iter().map(|id| DocumentKey::new(id, branch));
        let keys: BTreeSet<_> = keys.map(|key| key.storage_key()).collect();
        let keys: Vec<_> = keys.iter().map(String::as_str).collect();
        self.reactor.verify_profile().await?;
        let mut found = vec![];
        for (n, keys) in keys.chunks(64).enumerate() {
            if n > 0 {
                pause().await;
            }
            for row in self.reactor.store().lookup(VIEW, keys).await? {
                let document = Published::parse(row.value)?.document;
                if document.ready() && !document.deleted() {
                    found.push(Summary::of(&document));
                }
            }
        }
        self.permit(branch, found).await
    }
    /// Leave out what the reader may not see.
    async fn permit(&self, branch: &str, summaries: Vec<Summary>) -> Result<Vec<Summary>> {
        let keys = summaries.iter().map(|s| DocumentKey::new(&s.id, branch));
        let readable = self.scopes_of(&keys.collect::<Vec<_>>()).await?;
        let readable = readable
            .into_iter()
            .map(|(key, scopes)| (key.document_id, scopes));
        let readable: BTreeMap<_, _> = readable.collect();
        let summaries = summaries.into_iter().filter_map(|mut summary| {
            let scopes = readable.get(&summary.id)?;
            summary.revision.retain(|scope, _| scopes.contains(scope));
            Some(summary)
        });
        Ok(summaries.collect())
    }

    /// The IDs of the documents with these slugs, in the same order. Slugs that
    /// no document has are left out.
    pub async fn ids_of_slugs(&self, branch: &str, slugs: &[String]) -> Result<Vec<String>> {
        let keys: Vec<_> = slugs
            .iter()
            .map(|slug| DocumentKey::new(slug, branch).storage_key())
            .collect();
        let names: Vec<_> = keys.iter().map(String::as_str).collect();
        self.reactor.verify_profile().await?;
        let mut found = self.reactor.found::<String>(SLUG, &names).await?;
        let ids = keys.iter().filter_map(|key| Some(found.remove(key)?.1));
        Ok(ids.collect())
    }

    /// The documents that `names` finds, without the ones that a search leaves
    /// out: the names with the IDs, each document once and in the same order.
    /// It reads no document.
    pub async fn named(
        &self,
        names: &[String],
        by_slug: bool,
        filter: &Filter,
        visible: &(dyn Fn(&str) -> bool + Send + Sync),
    ) -> Result<Vec<(String, String)>> {
        let branch = filter.branch.as_deref().unwrap_or("main");
        let mut slugs = match by_slug {
            true => {
                let keys = names.iter().map(|name| DocumentKey::new(name, branch));
                let keys: Vec<_> = keys.map(|key| key.storage_key()).collect();
                let keys: Vec<_> = keys.iter().map(String::as_str).collect();
                self.reactor.verify_profile().await?;
                self.reactor.found::<String>(SLUG, &keys).await?
            }
            false => BTreeMap::new(),
        };
        let (mut found, mut seen) = (vec![], BTreeSet::new());
        for name in names {
            let id = match by_slug {
                true => slugs.remove(&DocumentKey::new(name, branch).storage_key()),
                false => Some((0, name.clone())),
            };
            let id = id.map(|(_, id)| id).filter(|id| visible(id));
            if let Some(id) = id.filter(|id| seen.insert(id.clone())) {
                let key = DocumentKey::new(&id, branch);
                if key.validate().is_ok() {
                    found.push((name.clone(), key));
                }
            }
        }
        let keys: Vec<_> = found.iter().map(|(_, key)| key.clone()).collect();
        let readable = self.may_read(&keys).await?;
        let readable: BTreeSet<_> = readable.iter().map(DocumentKey::storage_key).collect();
        let keys: Vec<_> = readable.iter().map(String::as_str).collect();
        let cards = self.reactor.found::<Card>(CARD, &keys).await?;
        let kind = filter.document_type.as_ref();
        found.retain(|(_, key)| {
            let card = cards.get(&key.storage_key());
            let child = card.and_then(|(_, card)| card.child.as_ref());
            child.is_some_and(|child| {
                child.deleted.is_none() && kind.is_none_or(|kind| *kind == child.document_type)
            })
        });
        let found = found.into_iter().map(|(name, key)| (name, key.document_id));
        Ok(found.collect())
    }

    /// The relationships of a document whose other documents the reader may
    /// see. An incoming one stays after the deletion of its source, unless
    /// `live` asks only for sources that a reader can open.
    pub async fn edge_page(
        &self,
        key: &DocumentKey,
        incoming: bool,
        kind: Option<&str>,
        live: bool,
        window: &Window<'_>,
    ) -> Result<(Vec<Edge>, bool)> {
        let wanted = Wanted::Edges {
            incoming,
            kind,
            live,
        };
        let edges = self.walk(key, wanted, window).await?;
        Ok(window.cut(edges))
    }

    /// The documents with these IDs in this order, without their
    /// relationships. One that is gone meanwhile is left out. The second
    /// value tells how many of the IDs fit into the page.
    pub async fn documents(
        &self,
        ids: &[String],
        branch: &str,
        scopes: Option<&[String]>,
    ) -> Result<(Vec<Document>, usize)> {
        let keys: Vec<_> = ids.iter().map(|id| DocumentKey::new(id, branch)).collect();
        let mut result = Vec::with_capacity(ids.len());
        let mut filling = self.reactor.filling();
        let step = filling.step(128);
        for (n, keys) in keys.chunks(step).enumerate() {
            let names: Vec<_> = keys.iter().map(DocumentKey::storage_key).collect();
            let names: Vec<_> = names.iter().map(String::as_str).collect();
            self.reactor.verify_profile().await?;
            let views = self.reactor.store().lookup(VIEW, &names).await?;
            // After the content, so that it never shows what its reader lost.
            let scoped = self.scopes_of(keys).await?;
            let mut scoped: BTreeMap<_, _> = scoped
                .into_iter()
                .map(|(key, scopes)| (key.storage_key(), scopes))
                .collect();
            let mut found = BTreeMap::new();
            for row in views {
                let Some(allowed) = scoped.remove(&row.key) else {
                    continue;
                };
                let view = Published::parse(row.value)?;
                if view.document.ready()
                    && !view.document.deleted()
                    && let Some((document, links)) = Self::filtered(view, &allowed, scopes)
                {
                    let document = self.complete(document, links, scopes).await?;
                    found.extend(document.map(|document| (row.key, document)));
                }
            }
            // Two relationships can name the same document.
            let mut places = BTreeMap::new();
            for (place, name) in names.into_iter().enumerate() {
                let document = match places.get(name) {
                    Some(&place) => {
                        let again: &Document = &result[place];
                        Some(again.clone())
                    }
                    None => found.remove(name),
                };
                let Some(document) = document else { continue };
                if !filling.takes(&document.state)? {
                    return Ok((result, n * step + place));
                }
                places.insert(name, result.len());
                result.push(document);
            }
        }
        Ok((result, ids.len()))
    }

    async fn oldest(&self, branch: &str, window: &Window<'_>) -> Result<Vec<String>> {
        let (mut all, mut seen, mut after) = (vec![], BTreeSet::new(), None);
        loop {
            let (summaries, ids) = self.summed_up(branch, &mut after).await?;
            // A change during the read can also show a document twice.
            all.extend(summaries.into_iter().filter(|s| !seen.contains(&s.id)));
            seen.extend(ids);
            if after.is_none() {
                break;
            }
            pause().await;
        }
        // One that changed during the read moved in front of it. The entries of
        // the types never move.
        let mut missing = vec![];
        loop {
            let keys = self.reactor.documents(branch, None, &mut after).await?;
            for key in keys {
                let id = DocumentKey::from_storage_key(&key)?.document_id;
                missing.extend((!seen.contains(&id)).then_some(id));
            }
            if after.is_none() {
                break;
            }
        }
        all.extend(self.summaries_of(branch, &missing).await?);
        let shown = all.into_iter().filter(|s| (window.visible)(&s.id));
        let mut shown: Vec<_> = shown.map(|s| (s.created_at_utc_iso, s.id)).collect();
        shown.sort();
        Ok(shown
            .into_iter()
            .take(window.end())
            .map(|(_, id)| id)
            .collect())
    }

    /// The rows of the documents, whose keys have the order.
    async fn latest(
        &self,
        branch: &str,
        document_type: &str,
        mut after: Option<String>,
        window: &Window<'_>,
    ) -> Result<Vec<String>> {
        self.reactor.verify_profile().await?;
        let prefix = recent_prefix(branch, Some(document_type));
        let mut found = vec![];
        while found.len() < window.end() {
            let count = window.next(found.len());
            let store = self.reactor.store();
            let rows = store.scan(RECENT, &prefix, after.as_deref(), count as u32);
            let rows = rows.await?;
            let done = rows.len() < count;
            after = rows.last().map(|row| row.key.clone()).or(after);
            let mut shown = vec![];
            for row in rows {
                let id = recent_id(&row.key).context("invalid order of a type")?;
                if (window.visible)(id) {
                    shown.push((DocumentKey::new(id, branch), row.key));
                }
            }
            let keys: Vec<_> = shown.iter().map(|(key, _)| key.clone()).collect();
            let readable: BTreeSet<_> = self.may_read(&keys).await?.into_iter().collect();
            let shown = shown.into_iter().filter(|(key, _)| readable.contains(key));
            found.extend(shown.map(|(_, row)| row));
            if done {
                break;
            }
        }
        Ok(found)
    }

    /// The visible relationships up to the end of the window.
    async fn walk(
        &self,
        key: &DocumentKey,
        wanted: Wanted<'_>,
        window: &Window<'_>,
    ) -> Result<Vec<Edge>> {
        let (incoming, kind, live, document_type) = match wanted {
            Wanted::Edges {
                incoming,
                kind,
                live,
            } => (incoming, kind, live, None),
            Wanted::Children(document_type) => (false, None, true, document_type),
        };
        let once = matches!(wanted, Wanted::Children(_));
        key.validate()?;
        let mut key = key.clone();
        let mut read = self.read_now(&key, None, false).await?;
        if read.is_none() {
            // Most callers name the ID.
            let named = self.reactor.resolve(&key).await?;
            if named != key {
                key = named;
                read = self.read_now(&key, None, false).await?;
            }
        }
        let Some(((document, links), current)) = read else {
            return Ok(vec![]);
        };
        // Its state can be large.
        drop(document);
        let mut walk = if incoming {
            // Their number is the number of the parents.
            Walk::All(self.incoming_edges(&key).await?)
        } else {
            if current {
                let name = key.storage_key();
                Walk::Links {
                    name,
                    at: links,
                    next: 0,
                }
            } else {
                // The index of the relationships is newer than the view.
                let document = self.get(&key).await?;
                Walk::All(document.map(|d| d.relationships).unwrap_or_default())
            }
        };
        let (mut found, mut seen) = (vec![], BTreeSet::new());
        while found.len() < window.end() {
            let (edges, done) = match &mut walk {
                Walk::All(edges) => (std::mem::take(edges), true),
                Walk::Links { name, at, next } => {
                    let count = at.count as usize;
                    let end = count.min(*next + window.next(found.len()));
                    let through = Linked {
                        count: end as u32,
                        ..*at
                    };
                    let slots = self.reactor.slots_from(name, through, *next).await?;
                    let Some(slots) = slots else {
                        // A replay replaced them, so read the document again.
                        let document = self.get(&key).await?;
                        walk = Walk::All(document.map(|d| d.relationships).unwrap_or_default());
                        found.clear();
                        seen.clear();
                        continue;
                    };
                    *next = end;
                    let added = slots.into_iter().filter_map(|slot| match slot.link.edge {
                        Some(EdgeChange::Added(edge)) => Some(edge),
                        _ => None,
                    });
                    let current = self.reactor.current_edges(&key, added.collect()).await?;
                    (current, end == count)
                }
            };
            let edges = edges.into_iter();
            let edges = edges.filter(|e| kind.is_none_or(|kind| kind == e.relationship_type));
            let edges = edges.filter(|e| !once || is_child(&e.relationship_type));
            let other = |edge: &Edge| match incoming {
                true => edge.source_id.clone(),
                false => edge.target_id.clone(),
            };
            let edges: Vec<_> = edges
                .filter(|edge| (window.visible)(&other(edge)))
                .collect();
            let others: BTreeSet<_> = edges.iter().map(other).collect();
            let keys = others
                .into_iter()
                .map(|id| DocumentKey::new(id, &key.branch));
            let keys = self.may_read(&keys.collect::<Vec<_>>()).await?;
            let names: BTreeMap<_, _> = keys.iter().map(|key| (key.storage_key(), key)).collect();
            let mut shown = BTreeSet::new();
            if live || !incoming {
                let names_ref: Vec<_> = names.keys().map(String::as_str).collect();
                let cards = self.reactor.found::<Card>(CARD, &names_ref).await?;
                for (name, (_, card)) in cards {
                    let child = card.child.filter(|child| child.deleted.is_none());
                    let wanted = |child: &ph_drive::Child| {
                        document_type.is_none_or(|kind| kind == child.document_type)
                    };
                    if child.as_ref().is_some_and(wanted) {
                        shown.insert(names[&name].document_id.clone());
                    }
                }
            } else {
                shown.extend(names.values().map(|key| key.document_id.clone()));
            }
            for edge in edges {
                let id = other(&edge);
                let kind = (!once).then(|| edge.relationship_type.clone());
                if shown.contains(&id) && seen.insert((id, kind)) {
                    found.push(edge);
                }
            }
            if done {
                break;
            }
        }
        Ok(found)
    }

    /// Every relationship to a document, the oldest first.
    pub(crate) async fn incoming_edges(&self, key: &DocumentKey) -> Result<Vec<Edge>> {
        let links = self.reactor.incoming(key).await?;
        let mut edges: Vec<_> = links.into_iter().filter_map(|link| link.edge).collect();
        edges.sort_by(|a, b| (&a.created_at, &a.source_id).cmp(&(&b.created_at, &b.source_id)));
        Ok(edges)
    }
}
