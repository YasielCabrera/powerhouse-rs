//! One page of a search or of the relationships of a document. The entries of
//! the indexes say which documents belong to the page, and only these are read.
use crate::{
    Document, DocumentKey, Edge, Filter, Reactor, SLUG, VIEW, View,
    damage::parse,
    index::{CARD, Card, RECENT, Summary, recent_id, recent_prefix},
    links::{Linked, Published, TYPES, is_child, is_type_place, type_prefix, typed_owners},
    view::pause,
};
use anyhow::{Context, Result, ensure};
use ph_drive::Child;
use ph_history::EdgeChange;
use ph_policy::referenced_group_ids;
use ph_wire::{AUTH, Fault, Weight};
use serde::Serialize;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

/// How many rows a host with little memory reads at once. Only their text tells
/// how large they are.
pub(crate) const STEP: usize = 4;

/// How many small records one step of a list reads.
const LISTED: u32 = 512;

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

/// What a list shows of a document, and what places it in a drive.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Listed {
    pub id: String,
    /// Its names, its type and its deletion.
    pub child: Child,
    /// None after the deletion.
    pub shown: Option<Shown>,
    /// The groups that its policy names. None if the reader may not see them.
    pub groups: Option<Vec<String>>,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Shown {
    pub created_at_utc_iso: String,
    pub last_modified_at_utc_iso: String,
    /// The revision of the policy, if the reader may see it.
    pub policy: Option<u32>,
}
impl From<Summary> for Shown {
    fn from(summary: Summary) -> Self {
        Self {
            policy: summary.revision.get(AUTH).copied(),
            created_at_utc_iso: summary.created_at_utc_iso,
            last_modified_at_utc_iso: summary.last_modified_at_utc_iso,
        }
    }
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
    /// a parent, in the order of their relationships. They come without their
    /// own relationships. If more follow, the result has the offset of the next
    /// page. Without a type and a parent, use `find_after`.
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
        } else {
            let kind = kind.context("No search criteria provided")?;
            let (rows, more) = window.cut(self.latest(branch, kind, None, window).await?);
            let ids = rows.iter().filter_map(|row| recent_id(row));
            (ids.map(str::to_owned).collect(), more)
        })
    }

    /// The documents of a type like `find_page`, but after a place that an
    /// earlier page gave. So a new document moves nothing from one page to the
    /// next. One that changes meanwhile moves in front of all pages. Without a
    /// type these are all documents, and then a change moves none of them.
    pub async fn find_after(
        &self,
        filter: &Filter,
        after: Option<&str>,
        limit: usize,
        visible: &(dyn Fn(&str) -> bool + Send + Sync),
    ) -> Result<(Vec<Document>, Option<String>)> {
        let branch = filter.branch.as_deref().unwrap_or("main");
        let Some(kind) = filter.document_type.as_deref() else {
            return self.find_all_after(filter, after, limit, visible).await;
        };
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

    /// The documents of every type, in the order of the index of types: first
    /// the type and then the ID. That index also has the deleted ones.
    async fn find_all_after(
        &self,
        filter: &Filter,
        after: Option<&str>,
        limit: usize,
        visible: &(dyn Fn(&str) -> bool + Send + Sync),
    ) -> Result<(Vec<Document>, Option<String>)> {
        let branch = filter.branch.as_deref().unwrap_or("main");
        let prefix = type_prefix(branch, None);
        ensure!(
            after.is_none_or(is_type_place),
            Fault::BAD_USER_INPUT.because("The cursor does not belong to this search.")
        );
        let mut after = after.map(|place| format!("{prefix}{place}"));
        let mut result = vec![];
        loop {
            let left = limit - result.len();
            let (mut rows, more) = self.typed(&prefix, after.take(), left, visible).await?;
            let ids: Vec<_> = rows.iter().map(|(_, id)| id.clone()).collect();
            let scopes = filter.scopes.as_deref();
            let (documents, read) = self.documents(&ids, branch, scopes).await?;
            result.extend(documents);
            let full = read < rows.len();
            rows.truncate(read);
            let Some((last, _)) = rows.pop().filter(|_| more || full) else {
                return Ok((result, None));
            };
            // On a small host, one page is all that the caller has room for.
            let small = self.reactor.config().page_weight.is_some() && !result.is_empty();
            if full || small || result.len() >= limit {
                let place = last.strip_prefix(&prefix);
                return Ok((result, place.map(str::to_owned)));
            }
            after = Some(last);
            pause().await;
        }
    }
    /// The next rows of the index of types that the reader may see, each with
    /// the ID of its document, and whether more follow.
    async fn typed(
        &self,
        prefix: &str,
        mut after: Option<String>,
        limit: usize,
        visible: &(dyn Fn(&str) -> bool + Send + Sync),
    ) -> Result<(Vec<(String, String)>, bool)> {
        self.reactor.verify_profile().await?;
        let mut found = vec![];
        while found.len() <= limit {
            let count = (limit + 1 - found.len()).clamp(16, 1024);
            let mut page = self
                .reactor
                .scan_sound(TYPES, prefix, after.as_deref(), count as u32)
                .await?;
            after = page.next.take();
            let mut shown = vec![];
            for (place, name) in typed_owners(page)? {
                let key = DocumentKey::from_storage_key(&name)?;
                if visible(&key.document_id) {
                    shown.push((key, place));
                }
            }
            let keys: Vec<_> = shown.iter().map(|(key, _)| key.clone()).collect();
            let readable: BTreeSet<_> = self.may_read(&keys).await?.into_iter().collect();
            let shown = shown.into_iter().filter(|(key, _)| readable.contains(key));
            found.extend(shown.map(|(key, row)| (row, key.document_id)));
            if after.is_none() {
                break;
            }
        }
        let more = found.len() > limit;
        found.truncate(limit);
        Ok((found, more))
    }

    /// The next documents of a branch without their content, at most 512, in
    /// no special order. `after` is `None` at the start and again at the end.
    /// A document that changes meanwhile can be missing.
    pub async fn summaries(
        &self,
        branch: &str,
        after: &mut Option<String>,
    ) -> Result<Vec<Summary>> {
        self.reactor.verify_profile().await?;
        let prefix = recent_prefix(branch, None);
        let page = self
            .reactor
            .scan_sound(RECENT, &prefix, after.as_deref(), 512)
            .await?;
        *after = page.next;
        let own = page.damaged.iter().filter_map(|row| recent_id(&row.key));
        let (mut found, mut unknown) = (vec![], own.map(str::to_owned).collect::<Vec<_>>());
        for row in page.entries {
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
        Ok(found)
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
            let views = self.found_as(VIEW, keys, Published::read).await?;
            for (_, view) in views.into_values() {
                let document = view.document;
                if document.ready() && !document.deleted() {
                    found.push(Summary::of(&document));
                }
            }
        }
        self.permit(branch, found).await
    }
    /// Every document of a branch that the reader may see, also the deleted
    /// ones, one after the other in no special order. It reads three small
    /// records of each one and not the document. One that changes meanwhile can
    /// be missing or older.
    pub async fn list_all(&self, branch: &str, mut each: impl FnMut(Listed)) -> Result<()> {
        self.reactor.verify_profile().await?;
        let mut shown = self.all_shown(branch).await?;
        let mut missing = BTreeMap::new();
        let take = |mut one: Listed| {
            if one.child.deleted.is_some() {
                return each(one);
            }
            one.shown = shown.remove(&one.id).map(|shown| Shown {
                policy: shown.policy.filter(|_| one.groups.is_some()),
                ..shown
            });
            if one.shown.is_some() {
                each(one);
            } else {
                missing.insert(one.id.clone(), one);
            }
        };
        self.all_children(branch, take).await?;
        if !missing.is_empty() {
            let ids: Vec<_> = missing.keys().cloned().collect();
            for summary in self.summaries_of(branch, &ids).await? {
                if let Some(mut one) = missing.remove(&summary.id) {
                    one.shown = Some(summary.into());
                    each(one);
                }
            }
        }
        // One that is still without its times was deleted a moment ago.
        Ok(())
    }
    /// The times of the documents that are not deleted, by their IDs. The
    /// caller decides who may see them.
    async fn all_shown(&self, branch: &str) -> Result<BTreeMap<String, Shown>> {
        let (mut shown, mut after) = (BTreeMap::new(), None::<String>);
        let prefix = recent_prefix(branch, None);
        loop {
            let page = self
                .reactor
                .scan_sound(RECENT, &prefix, after.as_deref(), LISTED)
                .await?;
            after = page.next;
            // An earlier version can still write a row without a summary.
            let rows = page.entries.into_iter();
            let rows = rows.filter_map(|row| serde_json::from_value::<Summary>(row.value).ok());
            for summary in rows {
                // The latest change comes first. An earlier version can leave
                // an older row too.
                let id = summary.id.clone();
                shown.entry(id).or_insert_with(|| summary.into());
            }
            if after.is_none() {
                return Ok(shown);
            }
            pause().await;
        }
    }
    /// The documents that the reader may see, without their times.
    async fn all_children(&self, branch: &str, mut each: impl FnMut(Listed)) -> Result<()> {
        let mut after = None::<String>;
        let prefix = DocumentKey::new("", branch).storage_key();
        loop {
            let page = self
                .reactor
                .scan_sound(CARD, &prefix, after.as_deref(), LISTED)
                .await?;
            after = page.next;
            for damage in page.damaged {
                self.leave_out(damage)?;
            }
            let mut children = BTreeMap::new();
            for row in page.entries {
                let card = parse::<Card>(CARD, &row.key, row.revision, row.value);
                // A card can wait for its document.
                if let Some(child) = self.sound(card)?.and_then(|card| card.child) {
                    children.insert(row.key, child);
                }
            }
            let keys = children
                .keys()
                .map(|name| DocumentKey::from_storage_key(name));
            let keys = keys.collect::<Result<Vec<_>>>()?;
            for (key, access, scopes) in self.accesses(&keys).await? {
                let Some(child) = children.remove(&key.storage_key()) else {
                    continue;
                };
                let auth =
                    Some(&access.auth).filter(|auth| scopes.contains(AUTH) && !auth.is_null());
                each(Listed {
                    id: key.document_id,
                    child,
                    shown: None,
                    groups: auth.map(referenced_group_ids),
                });
            }
            if after.is_none() {
                return Ok(());
            }
            pause().await;
        }
    }
    /// The documents with these IDs as `outline` gives them, one after the
    /// other in no special order. One that is deleted is left out.
    pub async fn outlines(
        &self,
        ids: &[String],
        branch: &str,
        mut each: impl FnMut(Document),
    ) -> Result<()> {
        let keys: Vec<_> = ids.iter().map(|id| DocumentKey::new(id, branch)).collect();
        for keys in keys.chunks(64) {
            self.reactor.verify_profile().await?;
            let names: Vec<_> = keys.iter().map(DocumentKey::storage_key).collect();
            let names: Vec<_> = names.iter().map(String::as_str).collect();
            let mut views = self.found::<Value>(VIEW, &names).await?;
            // After the content, so that it never shows what its reader lost.
            for (key, scopes) in self.scopes_of(keys).await? {
                let name = key.storage_key();
                let Some((revision, view)) = views.remove(&name) else {
                    continue;
                };
                let view = self.sound(Published::read(&name, revision, view))?;
                let Some(view) = view else { continue };
                if view.document.ready() && !view.document.deleted() {
                    let read = Self::filtered(view, &scopes, None);
                    read.into_iter().for_each(|(document, _)| each(document));
                }
            }
        }
        Ok(())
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
        let mut found = self.found::<String>(SLUG, &names).await?;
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
                self.found::<String>(SLUG, &keys).await?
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
        let cards = self.found::<Card>(CARD, &keys).await?;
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
    /// `live` asks only for sources that a reader can open. A damaged source is
    /// an error, because its callers must not take the document for one without
    /// this parent.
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
        let mut view = self.clone();
        view.complete |= incoming;
        let edges = view.walk(key, wanted, window).await?;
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
            let views = self.found::<Value>(VIEW, &names).await?;
            // After the content, so that it never shows what its reader lost.
            let scoped = self.scopes_of(keys).await?;
            let mut scoped: BTreeMap<_, _> = scoped
                .into_iter()
                .map(|(key, scopes)| (key.storage_key(), scopes))
                .collect();
            let mut found = BTreeMap::new();
            for (name, (revision, view)) in views {
                let Some(allowed) = scoped.remove(&name) else {
                    continue;
                };
                let view = self.sound(Published::read(&name, revision, view))?;
                let Some(view) = view else { continue };
                if view.document.ready()
                    && !view.document.deleted()
                    && let Some((document, links)) = Self::filtered(view, &allowed, scopes)
                {
                    let document = self.with_nodes(document, links, scopes).await;
                    let document = self.unless_unread(document)?.flatten();
                    found.extend(document.map(|document| (name, document)));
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
            let page = self
                .reactor
                .scan_sound(RECENT, &prefix, after.as_deref(), count as u32)
                .await?;
            after = page.next;
            // The key alone gives the document and its place.
            let keys = page.damaged.into_iter().map(|row| row.key);
            let keys = keys.chain(page.entries.into_iter().map(|row| row.key));
            let mut shown = vec![];
            for row in keys.collect::<BTreeSet<_>>() {
                let id = recent_id(&row).context("invalid order of a type")?;
                if (window.visible)(id) {
                    shown.push((DocumentKey::new(id, branch), row));
                }
            }
            let keys: Vec<_> = shown.iter().map(|(key, _)| key.clone()).collect();
            let readable: BTreeSet<_> = self.may_read(&keys).await?.into_iter().collect();
            let shown = shown.into_iter().filter(|(key, _)| readable.contains(key));
            found.extend(shown.map(|(_, row)| row));
            if after.is_none() {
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
        let mut read = self.read_now(&key).await?;
        if read.is_none() {
            // Most callers name the ID.
            let named = self.reactor.resolve(&key).await?;
            if named != key {
                key = named;
                read = self.read_now(&key).await?;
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
                    let current = self.current_edges(&key, added.collect()).await?;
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
                let cards = self.found::<Card>(CARD, &names_ref).await?;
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
