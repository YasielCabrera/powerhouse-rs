//! The relationships and folder rows of a document, stored apart from it. The
//! head, the read view and each keyframe say how many entries belong to them,
//! so that one more child adds one entry and rewrites none. Every record here
//! changes in the commit that also changes the head, whose revision guards it.
use crate::{
    Action, Document, DocumentKey, Edge, HEAD, MAX_TRIES, Reactor, VIEW,
    check::{RELATIONSHIPS, TYPES_LABEL},
    conflict,
    contents::visible,
    damage::parse,
    execution::Head,
    jobs::now_ms,
    over_limit,
    protocol::SETTINGS,
};
use anyhow::{Context, Result, ensure};
use ph_history::{EdgeChange, Link};
use ph_store::{Around, Commit, Damage, Entry, StoreError, lookup_around, scan_around};
use ph_wire::{DOCUMENT, Fault, Relationship, millis_iso, parse_millis};
use serde::{Deserialize, Serialize, Serializer};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::atomic::{AtomicI64, Ordering},
};

/// `<source>:<position>`, the entries of one document in their order.
pub(crate) const LINKS: &str = "reactor.link";
/// `<source>`, the entries that a replay replaced after the read view used
/// them. The next publication of the document deletes them.
const REPLACED: &str = "reactor.link-replaced";
/// `<target>:<hash>`, each relationship by its target.
pub(crate) const INCOMING: &str = "reactor.link-incoming";
/// `<branch>:<hash of the type>:<document>`, every document by its type.
pub(crate) const TYPES: &str = "reactor.type";
/// The version of the stored records, beside the replay profile. An earlier
/// release refuses a version that it does not know.
pub(crate) const RECORDS: &str = "records";
pub const VERSION: u32 = 8;
/// The version before the group model had the rules of TypeScript.
const WITHOUT_GROUP_RULES: u32 = 7;
/// The version before a relationship that is added again kept its metadata.
const WITH_REPLACED: u32 = 6;
/// The version before the nodes of a document-drive were apart from its state,
/// and before an equal name kept the reason for its number. The one before it
/// had no summaries of the documents in the index of the last changes.
const WITH_SUMMARIES: u32 = 5;
/// The version before the entries for the pages of a drive. In the ones before
/// it, an upgrade also changed the order of the permissions.
const WITH_DECISIONS: u32 = 3;
/// The version whose documents have their links apart, but whose groups repeat
/// the member list for each operation.
const WITH_LINKS: u32 = 1;

/// Which entries belong to a stored document.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Linked {
    pub count: u32,
    /// A replay that changes an entry starts a new generation.
    pub generation: u32,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Slot {
    pub generation: u32,
    pub link: Link,
}

/// How far a caller has read the links of a document.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LinkPosition(Linked);

/// A document without its links, and the links that a caller has not read.
#[derive(Clone, Debug)]
pub struct Followed {
    pub document: Document,
    pub links: Vec<Link>,
    /// The links follow the ones that the caller has. Otherwise a replay
    /// changed those, and these are all links.
    pub continued: bool,
    pub position: LinkPosition,
}

/// An entry that a replay replaced, and the first generation without it.
#[derive(Clone, Debug, Serialize, Deserialize)]
struct Replaced {
    slot: Slot,
    until: u32,
}

/// One relationship by its target. Without an edge it ended, and only shows
/// that the target once belonged to the collection.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Incoming {
    pub source: DocumentKey,
    pub target: String,
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub edge: Option<Edge>,
}

/// Whether this relationship makes its target a member of a collection.
pub fn is_child(kind: &str) -> bool {
    matches!(kind, "child" | ph_drive::CHILD)
}

/// Leave the links out of a stored document. An older version then fails to
/// read it, instead of showing a drive without its files.
pub(crate) fn serialize<S: Serializer>(document: &Document, to: S) -> Result<S::Ok, S::Error> {
    document.bare().serialize(to)
}

/// When a change arrived here, in milliseconds. This process gives no time twice,
/// so the changes keep their order also if they arrive together.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Arrival(pub(crate) i64);
impl Arrival {
    /// Without anything else, the time of the author is the best one.
    pub(crate) fn written(document: &Document) -> Self {
        Self(modified(document))
    }
}
#[derive(Debug, Default)]
pub(crate) struct Clock(AtomicI64);
impl Clock {
    fn next(&self) -> Arrival {
        let now = now_ms();
        let next = |last: i64| Some(now.max(last.saturating_add(1)));
        let set = self
            .0
            .try_update(Ordering::Relaxed, Ordering::Relaxed, next);
        let (Ok(last) | Err(last)) = set;
        Arrival(now.max(last.saturating_add(1)))
    }
}

/// The read view of a document. Its links can be older than those of the head.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Published {
    pub document: Document,
    pub links: Linked,
    /// When this store got the last operation of the document, in milliseconds.
    /// The author of an operation can have written an earlier or a later time.
    pub changed: i64,
}
impl Published {
    /// The view after `previous`. A change can have a time of its arrival.
    pub fn after(
        previous: Option<&Self>,
        document: Document,
        links: Linked,
        clock: &Clock,
        arrived: Option<Arrival>,
    ) -> Self {
        // A new calculation without an operation, for example after the change
        // of a group, moves the document in no list.
        let same = previous.filter(|old| old.document.revisions == document.revisions);
        // A large change can come in several jobs, which have one time.
        let later = |arrived: &Arrival| previous.is_none_or(|old| arrived.0 >= old.changed);
        let arrived = || arrived.filter(later).unwrap_or_else(|| clock.next()).0;
        Self {
            changed: same.map_or_else(arrived, |old| old.changed),
            document,
            links,
        }
    }
    /// The view of a version that only knew the time of the author.
    pub fn earlier(document: Document, links: Linked) -> Self {
        Self {
            changed: modified(&document),
            document,
            links,
        }
    }
    /// Read the view of this document. One of another form is damaged.
    pub fn read(key: &str, revision: u64, value: Value) -> Result<Self, StoreError> {
        Self::parse(value).map_err(|_| Damage::new(VIEW, key, revision).into())
    }
    pub fn parse(mut value: Value) -> Result<Self> {
        let mut take = |name| value.get_mut(name).map(Value::take).unwrap_or_default();
        let links = serde_json::from_value(take("links"))?;
        let written: Option<String> = serde_json::from_value(take(WRITTEN))?;
        let mut view = Self::earlier(serde_json::from_value(value)?, links);
        if let Some(written) = written {
            view.document.header.last_modified_at_utc_iso = written;
        }
        Ok(view)
    }
    /// An earlier version finds the entry of the document in the index of the
    /// last changes by the time in the header. So this is the time of this
    /// store, and the one of the author is beside the document. Servers of
    /// both versions can then use one store, and a store can go back.
    pub fn value(&self) -> Result<Value> {
        let mut value = serde_json::to_value(self.document.bare())?;
        value["links"] = json!(self.links);
        if modified(&self.document) != self.changed {
            value[WRITTEN] = json!(self.document.header.last_modified_at_utc_iso);
            value["header"]["lastModifiedAtUtcIso"] = json!(millis_iso(self.changed)?);
        }
        Ok(value)
    }
}
/// The time of the author in a stored view, if it is not in the header.
const WRITTEN: &str = "writtenAtUtcIso";
fn modified(document: &Document) -> i64 {
    parse_millis(&document.header.last_modified_at_utc_iso).unwrap_or_default()
}

fn hash(value: &Value) -> String {
    format!("{:x}", Sha256::digest(value.to_string()))
}
pub(crate) fn slot(document: &str, position: usize) -> String {
    format!("{document}:{position:010}")
}
pub(crate) fn incoming_key(source: &DocumentKey, target: &str, kind: &str) -> String {
    let target = DocumentKey::new(target, &source.branch).storage_key();
    format!("{target}:{}", pair_hash(&source.document_id, kind))
}
/// What the key of an incoming relationship tells of its source and its type.
pub(crate) fn pair_hash(source: &str, kind: &str) -> String {
    hash(&json!([source, kind]))
}
pub(crate) fn type_hash(document_type: &str) -> String {
    hash(&json!(document_type))
}
pub(crate) fn type_prefix(branch: &str, document_type: Option<&str>) -> String {
    // A storage key starts with its branch.
    let mut prefix = DocumentKey::new("", branch).storage_key();
    if let Some(document_type) = document_type {
        prefix.push_str(&type_hash(document_type));
        prefix.push(':');
    }
    prefix
}
/// The names of the documents in a page of the index of types, by their places
/// in it. They are from the keys, because an entry can be damaged and still have
/// some text.
pub(crate) fn typed_owners(page: Around) -> Result<BTreeMap<String, String>> {
    let sound = page.entries.into_iter().map(|row| row.key);
    let keys = sound.chain(page.damaged.into_iter().map(|row| row.key));
    let names = keys.map(|key| {
        let (branch, place) = key.split_once(':').context("invalid type index")?;
        let (_, id) = place.split_once(':').context("invalid type index")?;
        let name = format!("{branch}:{id}");
        Ok((key, name))
    });
    names.collect()
}
/// Whether a text can be the part of a key after the branch.
pub(crate) fn is_type_place(place: &str) -> bool {
    let parts = place.split_once(':');
    parts.is_some_and(|(hash, id)| {
        hash.len() == 64 && hash.bytes().all(|b| b.is_ascii_hexdigit()) && !id.is_empty()
    })
}
fn type_key(document: &Document) -> String {
    let key = document.key();
    let prefix = type_prefix(&key.branch, Some(&document.header.document_type));
    let id = key.storage_key();
    format!("{prefix}{}", id.split_once(':').map_or("", |(_, id)| id))
}

fn insert(batch: &mut Commit, source: &DocumentKey, change: &EdgeChange) {
    let edge = change.edge();
    let key = incoming_key(source, &edge.target_id, &edge.relationship_type);
    if change.present().is_none() && !is_child(&edge.relationship_type) {
        batch.delete(INCOMING, key);
        return;
    }
    let entry = Incoming {
        source: source.clone(),
        target: edge.target_id.clone(),
        kind: edge.relationship_type.clone(),
        edge: change.present().cloned(),
    };
    batch.put(INCOMING, key, json!(entry));
}
/// The last change of each relationship.
fn last<'a>(
    links: impl IntoIterator<Item = &'a Link>,
) -> BTreeMap<(&'a str, &'a str), &'a EdgeChange> {
    let changes = links.into_iter().filter_map(|link| link.edge.as_ref());
    changes
        .map(|change| {
            let edge = change.edge();
            let pair = (edge.target_id.as_str(), edge.relationship_type.as_str());
            (pair, change)
        })
        .collect()
}

/// The parents that an append adds or ends for hosts that follow `child`, by
/// the storage key of the parent.
pub(crate) fn inherited(batch: &Commit) -> BTreeMap<String, BTreeMap<String, bool>> {
    let mut changes = BTreeMap::<String, BTreeMap<String, bool>>::new();
    for (namespace, _, value) in &batch.changes {
        if namespace == INCOMING
            && let Some(value) = value
            && value["kind"] == "child"
            && let Ok(entry) = serde_json::from_value::<Incoming>(value.clone())
        {
            let source = changes.entry(entry.source.storage_key()).or_default();
            source.insert(entry.target, entry.edge.is_some());
        }
    }
    changes
}

/// The relationships that start at a document, with the keys of their entries.
fn incoming_rows(source: &DocumentKey, links: &[Link]) -> BTreeMap<String, Value> {
    let mut batch = Commit::default();
    for change in last(links).into_values() {
        insert(&mut batch, source, change);
    }
    let rows = batch.changes.into_iter();
    rows.filter_map(|(_, key, value)| Some((key, value.filter(|v| v.get("edge").is_some())?)))
        .collect()
}
/// A document that has relationships to others.
pub(crate) struct Source {
    key: DocumentKey,
    /// `None` if the document cannot be read.
    rows: Option<BTreeMap<String, Value>>,
}

impl Reactor {
    /// The entries of a stored document, or `None` if they changed since. The
    /// caller then reads the document again.
    async fn slots(&self, key: &str, at: Linked) -> Result<Option<Vec<Slot>>> {
        self.slots_from(key, at, 0).await
    }
    /// Like `slots`, without the entries before this position.
    pub(crate) async fn slots_from(
        &self,
        key: &str,
        at: Linked,
        first: usize,
    ) -> Result<Option<Vec<Slot>>> {
        let count = (at.count as usize).saturating_sub(first);
        if count == 0 {
            return Ok(Some(vec![]));
        }
        let prefix = format!("{key}:");
        let mut slots: Vec<Slot> = Vec::with_capacity(count);
        let mut old = None;
        let mut after = first.checked_sub(1).map(|before| slot(key, before));
        while slots.len() < count {
            let limit = (count - slots.len()).min(1024) as u32;
            let page = self.store().scan(LINKS, &prefix, after.as_deref(), limit);
            let page = page.await?;
            after = page.last().map(|row| row.key.clone());
            if page.is_empty() {
                break;
            }
            for row in page {
                if row.key != slot(key, first + slots.len()) {
                    return Ok(None);
                }
                slots.push(parse(LINKS, &row.key, row.revision, row.value)?);
            }
        }
        for position in 0..count {
            if slots
                .get(position)
                .is_some_and(|s| s.generation <= at.generation)
            {
                continue;
            }
            let old = match &mut old {
                Some(old) => old,
                None => {
                    let (_, rows) = self
                        .record::<BTreeMap<usize, Replaced>>(REPLACED, key)
                        .await?;
                    old.insert(rows.unwrap_or_default())
                }
            };
            let row = old
                .remove(&(first + position))
                .filter(|old| old.slot.generation <= at.generation && at.generation < old.until);
            let Some(Replaced { slot: row, .. }) = row else {
                return Ok(None);
            };
            if position == slots.len() {
                slots.push(row);
            } else {
                slots[position] = row;
            }
        }
        Ok(Some(slots))
    }
    /// Give a stored document its links, and the nodes of a document-drive
    /// apart from its state. False asks to read it again.
    pub(crate) async fn link(&self, document: &mut Document, at: Linked) -> Result<bool> {
        if at.count == 0 && !document.lacks_nodes() {
            return Ok(true);
        }
        let key = document.key().storage_key();
        // Boxed, because most of the documents that a caller reads have none.
        let slots = Box::pin(self.slots(&key, at)).await?;
        let Some(slots) = slots else { return Ok(false) };
        let links = slots.into_iter().map(|slot| slot.link);
        let links: Vec<_> = links.map(|link| visible(link, document)).collect();
        document.set_links(links);
        Ok(true)
    }
    /// The links after a position, or `None` to read the document again.
    pub(crate) async fn follow(
        &self,
        document: Document,
        at: Linked,
        seen: Option<LinkPosition>,
    ) -> Result<Option<Followed>> {
        let seen = seen.map(|seen| seen.0);
        let seen = seen.filter(|s| s.generation == at.generation && s.count <= at.count);
        let first = seen.map_or(0, |seen| seen.count as usize);
        let key = document.key().storage_key();
        let Some(slots) = self.slots_from(&key, at, first).await? else {
            return Ok(None);
        };
        let links = slots.into_iter().map(|slot| visible(slot.link, &document));
        Ok(Some(Followed {
            links: links.collect(),
            document,
            continued: seen.is_some(),
            position: LinkPosition(at),
        }))
    }
    /// Like `head`, with the links of the document.
    pub(crate) async fn linked_head(&self, key: &DocumentKey) -> Result<(u64, Option<Head>)> {
        for _ in 0..MAX_TRIES {
            let (revision, mut head) = self.head(key).await?;
            let complete = match &mut head {
                Some(head) => self.link(&mut head.document, head.links).await?,
                None => true,
            };
            if complete {
                return Ok((revision, head));
            }
        }
        Err(over_limit())
    }
    /// The time of a change that arrives now. Changes that arrive together get
    /// it in their order, and can run in another one.
    pub fn arrival(&self) -> Arrival {
        self.0.clock.next()
    }
    pub(crate) async fn published(&self, key: &str) -> Result<(u64, Option<Published>)> {
        self.verify_profile().await?;
        let (store, key) = (self.store().clone(), key.to_owned());
        let name = key.clone();
        let read = move || {
            let (store, key) = (store.clone(), name.clone());
            async move {
                let record = store.get(VIEW, &key).await?;
                let read = |value| Published::read(&key, record.revision, value);
                Ok((record.revision, record.value.map(read).transpose()?))
            }
        };
        if self.2 == crate::State::Ahead {
            return Ok(read().await?);
        }
        Ok(self.0.views.get(VIEW, &key, read).await?)
    }
    /// The read view with the links of the document.
    pub(crate) async fn linked_view(&self, key: &str) -> Result<(u64, Option<Document>)> {
        for _ in 0..MAX_TRIES {
            let (revision, view) = self.published(key).await?;
            let Some(mut view) = view else {
                return Ok((revision, None));
            };
            if self.link(&mut view.document, view.links).await? {
                return Ok((revision, Some(view.document)));
            }
        }
        Err(over_limit())
    }

    /// The relationships that these actions of a source name, as they are now.
    pub(crate) async fn named_edges(
        &self,
        source: &DocumentKey,
        actions: &[Action],
    ) -> Result<Vec<Edge>> {
        let named = actions.iter().filter(|a| a.scope == DOCUMENT);
        let keys: BTreeSet<_> = named
            .filter_map(|a| {
                let name = |field: &str| {
                    let name = a.input[field].as_str()?;
                    ph_wire::validate_name(name).is_ok().then_some(name)
                };
                Some(incoming_key(
                    source,
                    name("targetId")?,
                    name("relationshipType")?,
                ))
            })
            .collect();
        let keys: Vec<_> = keys.iter().map(String::as_str).collect();
        if keys.is_empty() {
            return Ok(vec![]);
        }
        let rows = self.store().lookup(INCOMING, &keys).await?;
        let edges = rows
            .into_iter()
            .map(|row| Ok(parse::<Incoming>(INCOMING, &row.key, row.revision, row.value)?.edge));
        edges.filter_map(Result::transpose).collect()
    }
    /// Refuse the update of a relationship that is not there. Its operation
    /// would change nothing, and TypeScript refuses it before it writes.
    pub async fn require_relationship(&self, edge: &Relationship) -> Result<()> {
        let key = incoming_key(&edge.source, &edge.target, &edge.kind);
        let (_, found) = self.record::<Incoming>(INCOMING, &key).await?;
        ensure!(
            found.is_some_and(|link| link.edge.is_some()),
            Fault::RELATIONSHIP_NOT_FOUND.because(format!(
                "No {} relationship from {} to {}. Add it first",
                edge.kind, edge.source.document_id, edge.target
            ))
        );
        Ok(())
    }
    /// Every relationship to a document, also from a deleted source.
    pub(crate) async fn incoming(&self, target: &DocumentKey) -> Result<Vec<Incoming>> {
        self.verify_profile().await?;
        let prefix = format!("{}:", target.storage_key());
        let rows = self.prefixed(INCOMING, &prefix).await?;
        let rows = rows
            .into_iter()
            .map(|row| Ok(parse(INCOMING, &row.key, row.revision, row.value)?));
        rows.collect()
    }
    /// Whether the source has a relationship of any kind to the target.
    pub async fn is_linked(&self, source: &DocumentKey, target: &DocumentKey) -> Result<bool> {
        let mut links = self.incoming(target).await?.into_iter();
        Ok(links.any(|link| link.edge.is_some() && link.source == *source))
    }
    /// The relationships of every document, for an inventory.
    pub(crate) async fn all_incoming(&self) -> Result<Vec<(String, Incoming)>> {
        let rows = self.entries(INCOMING).await?;
        let rows = rows
            .into_iter()
            .map(|row| Ok((row.key, serde_json::from_value(row.value)?)));
        rows.collect()
    }
    pub(crate) async fn prefixed(&self, namespace: &str, prefix: &str) -> Result<Vec<Entry>> {
        let mut rows: Vec<Entry> = vec![];
        loop {
            let after = rows.last().map(|row| row.key.as_str());
            let page = self.store().scan(namespace, prefix, after, 512).await?;
            let done = page.len() < 512;
            rows.extend(page);
            if done {
                return Ok(rows);
            }
        }
    }

    /// These records, and the places of the damaged ones.
    pub(crate) async fn prefixed_around(
        &self,
        namespace: &str,
        prefix: &str,
    ) -> Result<(Vec<Entry>, Vec<Damage>)> {
        let (mut rows, mut damaged, mut after) = (vec![], vec![], None);
        loop {
            let store = self.store().as_ref();
            let page = scan_around(store, namespace, prefix, after.as_deref(), 512).await?;
            rows.extend(page.entries);
            damaged.extend(page.damaged);
            after = page.next;
            if after.is_none() {
                return Ok((rows, damaged));
            }
        }
    }
    /// Delete these records, also the damaged ones.
    pub(crate) async fn delete_prefixed(
        &self,
        namespace: &str,
        prefix: &str,
        batch: &mut Commit,
    ) -> Result<()> {
        let (rows, damaged) = self.prefixed_around(namespace, prefix).await?;
        let keys = rows.into_iter().map(|row| row.key);
        for key in keys.chain(damaged.into_iter().map(|row| row.key)) {
            batch.delete(namespace, key);
        }
        Ok(())
    }
    /// Add what an append changed to the entries of the previous head.
    pub(crate) fn append_links(
        &self,
        head: &mut Head,
        links: &[Link],
        batch: &mut Commit,
    ) -> Result<()> {
        let key = head.document.key();
        let name = key.storage_key();
        let generation = head.links.generation;
        for link in links {
            let row = Slot {
                generation,
                link: link.clone(),
            };
            batch.put(LINKS, slot(&name, head.links.count as usize), json!(row));
            head.links.count = head.links.count.checked_add(1).context("too many links")?;
        }
        for change in last(links).into_values() {
            insert(batch, &key, change);
        }
        Ok(())
    }
    /// Replace the entries of the previous head with those of a replay, and
    /// write only the ones that differ.
    pub(crate) async fn replace_links(
        &self,
        previous: Option<&Head>,
        head: &mut Head,
        links: Vec<Link>,
        batch: &mut Commit,
    ) -> Result<()> {
        let name = head.document.key().storage_key();
        let old_type = previous.map(|old| type_key(&old.document));
        let new_type = type_key(&head.document);
        if old_type.as_ref() != Some(&new_type) {
            if let Some(old) = old_type {
                batch.delete(TYPES, old);
            }
            batch.put(TYPES, new_type, json!(name));
        }
        let before = previous.map(|old| old.links).unwrap_or_default();
        let changed = || StoreError::Conflict("the links changed".into());
        let slots = self.slots(&name, before).await?.ok_or_else(changed)?;
        self.rewrite_links(before, slots, head, links, batch).await
    }
    async fn rewrite_links(
        &self,
        before: Linked,
        slots: Vec<Slot>,
        head: &mut Head,
        links: Vec<Link>,
        batch: &mut Commit,
    ) -> Result<()> {
        let key = head.document.key();
        let name = key.storage_key();
        let kept = slots
            .iter()
            .zip(&links)
            .take_while(|(old, new)| old.link == **new);
        let kept = kept.count();
        let rewritten = kept < slots.len();
        let generation = before.generation + u32::from(rewritten);
        head.links = Linked {
            count: u32::try_from(links.len())?,
            generation,
        };
        let old = last(slots.iter().map(|slot| &slot.link));
        let new = last(&links);
        for (pair, change) in &new {
            if old.get(pair).map(|old| old.present()) != Some(change.present()) {
                insert(batch, &key, change);
            }
        }
        for (target, kind) in old.keys().filter(|pair| !new.contains_key(*pair)) {
            batch.delete(INCOMING, incoming_key(&key, target, kind));
        }
        if rewritten {
            let (revision, saved) = self
                .record::<BTreeMap<usize, Replaced>>(REPLACED, &name)
                .await?;
            let mut saved = saved.unwrap_or_default();
            for (position, old) in slots.iter().enumerate().skip(kept) {
                // The view can still need the first version that it saw.
                saved.entry(position).or_insert_with(|| Replaced {
                    slot: old.clone(),
                    until: generation,
                });
                if position >= links.len() {
                    batch.delete(LINKS, slot(&name, position));
                }
            }
            batch
                .guard(REPLACED, &name, revision)
                .put(REPLACED, &name, json!(saved));
        }
        for (position, link) in links.into_iter().enumerate().skip(kept) {
            batch.put(
                LINKS,
                slot(&name, position),
                json!(Slot { generation, link }),
            );
        }
        Ok(())
    }
    /// The view caught up with the head, so nothing needs the old entries.
    pub(crate) fn forget_replaced(
        &self,
        key: &str,
        from: Option<Linked>,
        to: Linked,
        batch: &mut Commit,
    ) {
        if from.is_none_or(|from| from.generation != to.generation) && to.generation > 0 {
            batch.delete(REPLACED, key);
        }
    }
    /// The relationships of a document whose head nobody can read. `None` if one
    /// of their own records is damaged too.
    async fn links_beside(&self, key: &DocumentKey) -> Result<Option<Vec<Edge>>> {
        let own = format!("{}:", key.storage_key());
        let (rows, damaged) = self.prefixed_around(LINKS, &own).await?;
        let slots = rows
            .into_iter()
            .map(|row| serde_json::from_value(row.value));
        let slots: Result<Vec<Slot>, _> = slots.collect();
        let slots = slots.ok().filter(|_| damaged.is_empty());
        Ok(slots.map(|slots| {
            let changes = last(slots.iter().map(|slot| &slot.link));
            let edges = changes.into_values().filter_map(EdgeChange::present);
            edges.cloned().collect()
        }))
    }
    /// Whether this damaged document has children. A relationship that nobody
    /// can read counts as one.
    pub(crate) async fn leads(&self, key: &DocumentKey) -> Result<bool> {
        let links = self.links_beside(key).await?;
        Ok(links.is_none_or(|links| links.iter().any(|edge| is_child(&edge.relationship_type))))
    }
    /// The children of documents whose head or links nobody can read.
    pub(crate) async fn children_beside(
        &self,
        keys: &[DocumentKey],
    ) -> Result<BTreeMap<DocumentKey, BTreeSet<String>>> {
        const CHILD: &str = "child";
        // The other record of a relationship has the target and a hash of the
        // source in its key, so also a damaged one tells of a child.
        let (mut found, mut hashes) = (BTreeMap::new(), BTreeMap::new());
        for key in keys {
            let links = self.links_beside(key).await?;
            if links.is_none() {
                let hash = pair_hash(&key.document_id, CHILD);
                hashes.insert((hash, &key.branch), key);
            }
            let links = links.into_iter().flatten();
            let children = links.filter(|edge| edge.relationship_type == CHILD);
            let children = children.map(|edge| edge.target_id).collect();
            found.insert(key.clone(), children);
        }
        if hashes.is_empty() {
            return Ok(found);
        }
        let mut after = None;
        loop {
            let page = self.scan_sound(INCOMING, "", after.as_deref(), 512).await?;
            let rows = page.entries.into_iter();
            let rows = rows.filter(|row| !row.value["edge"].is_null());
            let keys = rows.map(|row| row.key);
            for name in keys.chain(page.damaged.into_iter().map(|damage| damage.key)) {
                if let Some((target, hash)) = name.rsplit_once(':')
                    && let Ok(target) = DocumentKey::from_storage_key(target)
                    && let Some(source) = hashes.get(&(hash.to_owned(), &target.branch))
                    && let Some(children) = found.get_mut(*source)
                {
                    children.insert(target.document_id);
                }
            }
            after = page.next;
            if after.is_none() {
                return Ok(found);
            }
        }
    }
    /// Which entries belong to a document whose head nobody can read. `view` is
    /// what its read view says.
    pub(crate) async fn found_links(&self, name: &str, view: Linked) -> Result<Linked> {
        let mut found = Linked { count: 0, ..view };
        let (rows, damaged) = self.prefixed_around(LINKS, &format!("{name}:")).await?;
        for row in &rows {
            let generation = row.value["generation"].as_u64().unwrap_or_default();
            found.generation = found.generation.max(u32::try_from(generation)?);
        }
        found.count = u32::try_from(rows.len() + damaged.len())?;
        Ok(found)
    }
    /// Write the entries of a replay together with both of their indexes, even
    /// if the stored ones are damaged. The same commit renews the read view.
    pub(crate) async fn repair_links(
        &self,
        before: Linked,
        head: &mut Head,
        links: Vec<Link>,
        batch: &mut Commit,
    ) -> Result<()> {
        let name = head.document.key().storage_key();
        let index = links.clone();
        let slots = match self.slots(&name, before).await {
            Err(error) if crate::damage(&error).is_some() => None,
            slots => slots?,
        };
        match slots {
            Some(slots) => {
                self.rewrite_links(before, slots, head, links, batch)
                    .await?
            }
            None => {
                self.delete_prefixed(LINKS, &format!("{name}:"), batch)
                    .await?;
                head.links = Linked {
                    count: 0,
                    generation: before.generation + 1,
                };
                self.append_links(head, &links, batch)?;
            }
        }
        self.index_links(head, &index, batch);
        if head.links.generation > 0 {
            batch.delete(REPLACED, &name);
        }
        Ok(())
    }
    fn index_links(&self, head: &Head, links: &[Link], batch: &mut Commit) {
        let key = head.document.key();
        batch.put(TYPES, type_key(&head.document), json!(key.storage_key()));
        for change in last(links).into_values() {
            insert(batch, &key, change);
        }
    }
    /// The relationships that changed between two versions of a document.
    pub(crate) async fn changed_edges(
        &self,
        key: &str,
        before: Linked,
        after: Linked,
    ) -> Result<Option<ChangedEdges>> {
        let Some(slots) = self.slots_between(key, before, after).await? else {
            return Ok(None);
        };
        Ok(Some(differing(slots)))
    }
    /// Whether each relationship that can differ was there before and after.
    async fn slots_between(
        &self,
        key: &str,
        before: Linked,
        after: Linked,
    ) -> Result<Option<(ChangedEdges, ChangedEdges)>> {
        let mut old = ChangedEdges::new();
        let mut new = ChangedEdges::new();
        if before.generation == after.generation {
            // Only entries were added. The first change of a relationship says
            // whether it was there before.
            let mut position = before.count as usize;
            while position < after.count as usize {
                let previous = position.checked_sub(1).map(|n| slot(key, n));
                let page = self
                    .store()
                    .scan(LINKS, &format!("{key}:"), previous.as_deref(), 1024)
                    .await?;
                if page.is_empty() {
                    return Ok(None);
                }
                for row in page.into_iter().take(after.count as usize - position) {
                    let row: Slot = parse(LINKS, &row.key, row.revision, row.value)?;
                    if row.generation > after.generation {
                        return Ok(None);
                    }
                    note_edge(&row.link, &mut old, &mut new);
                    position += 1;
                }
            }
            return Ok(Some((old, new)));
        }
        for (at, pairs) in [(before, &mut old), (after, &mut new)] {
            let Some(slots) = self.slots(key, at).await? else {
                return Ok(None);
            };
            for change in last(slots.iter().map(|slot| &slot.link)).into_values() {
                pairs.insert(pair(change), change.present().is_some());
            }
        }
        for pair in old.keys() {
            new.entry(pair.clone()).or_insert(false);
        }
        Ok(Some((old, new)))
    }

    pub(crate) async fn purge_links(&self, document: &Document, batch: &mut Commit) -> Result<()> {
        let key = document.key().storage_key();
        for row in self.prefixed(LINKS, &format!("{key}:")).await? {
            batch.delete(LINKS, row.key);
        }
        batch
            .delete(REPLACED, &key)
            .delete(TYPES, type_key(document));
        Ok(())
    }
    /// The links of a document in their order.
    pub(crate) async fn links_of(&self, key: &DocumentKey, at: Linked) -> Result<Vec<Link>> {
        let slots = self.slots(&key.storage_key(), at).await?;
        let slots = slots.context("the links of a document changed")?;
        Ok(slots.into_iter().map(|slot| slot.link).collect())
    }
    /// The relationships that start at a document, also the ended ones to its
    /// former children, by the keys of their entries in the index by target.
    pub(crate) async fn outgoing(
        &self,
        key: &DocumentKey,
        at: Linked,
    ) -> Result<Vec<(String, Incoming)>> {
        let mut found = vec![];
        if let Some(slots) = self.slots(&key.storage_key(), at).await? {
            let mut rows = Commit::default();
            for change in last(slots.iter().map(|slot| &slot.link)).into_values() {
                insert(&mut rows, key, change);
            }
            for (_, name, value) in rows.changes {
                if let Some(value) = value {
                    found.push((name, serde_json::from_value(value)?));
                }
            }
            return Ok(found);
        }
        // Its own entries changed since, or they are damaged.
        let mut after = Some(String::new());
        while let Some(page) = self.next_entries(INCOMING, &mut after).await? {
            for row in page {
                let link: Incoming = serde_json::from_value(row.value)?;
                if link.source == *key {
                    found.push((row.key, link));
                }
            }
        }
        Ok(found)
    }
    pub(crate) fn purge_incoming(&self, key: &str, batch: &mut Commit) {
        batch.delete(INCOMING, key);
    }

    /// Compare the entries of both indexes with the replay of a document. The
    /// result names the indexes that differ.
    pub(crate) async fn differing_links(
        &self,
        document: &Document,
        links: &[Link],
    ) -> Result<Vec<&'static str>> {
        let expected = incoming_rows(&document.key(), links);
        let mut found = vec![];
        let names: Vec<_> = expected.keys().map(String::as_str).collect();
        for names in names.chunks(256) {
            let (rows, _) = lookup_around(self.store().as_ref(), INCOMING, names).await?;
            let right = rows.iter().filter(|row| expected[&row.key] == row.value);
            if right.count() < names.len() {
                found.push(RELATIONSHIPS);
                break;
            }
        }
        let entry = self.value_or_null(TYPES, &type_key(document)).await?;
        if entry != Some(json!(document.key().storage_key())) {
            found.push(TYPES_LABEL);
        }
        Ok(found)
    }
    /// The document of an entry in one of both indexes, if the stored document
    /// has no such entry. `source` is the document of the last entry.
    pub(crate) async fn stray_link(
        &self,
        namespace: &str,
        key: &str,
        value: &Value,
        source: &mut Option<Source>,
    ) -> Result<Option<(DocumentKey, &'static str)>> {
        if namespace == TYPES {
            // The branch comes first, and the ID last.
            let id = key.rsplit(':').next().unwrap_or_default();
            let branch = key.split(':').next().unwrap_or_default();
            let owner = DocumentKey::from_storage_key(&format!("{branch}:{id}"))
                .unwrap_or_else(|_| DocumentKey::new(key, "unknown"));
            let name = owner.storage_key();
            let head = self.value_or_null(HEAD, &name).await?;
            let head = head.map(serde_json::from_value::<Head>);
            let right = match head {
                Some(Ok(head)) => type_key(&head.document) == key && *value == json!(name),
                // The check of the document says what is wrong.
                Some(Err(_)) => true,
                None => false,
            };
            return Ok((!right).then_some((owner, TYPES_LABEL)));
        }
        if value.get("edge").is_none() {
            return Ok(None);
        }
        let Ok(owner) = serde_json::from_value::<DocumentKey>(value["source"].clone()) else {
            return Ok(Some((DocumentKey::new(key, "unknown"), RELATIONSHIPS)));
        };
        if source.as_ref().is_none_or(|known| known.key != owner) {
            let name = owner.storage_key();
            let head = self.value_or_null(HEAD, &name).await?;
            let rows = match head.map(serde_json::from_value::<Head>) {
                Some(Ok(head)) => {
                    let slots = self.readable(self.slots(&name, head.links).await).await?;
                    let slots = slots.ok().flatten();
                    slots.map(|slots| {
                        let links: Vec<_> = slots.into_iter().map(|slot| slot.link).collect();
                        incoming_rows(&owner, &links)
                    })
                }
                Some(Err(_)) => None,
                None => Some(BTreeMap::new()),
            };
            *source = Some(Source { key: owner, rows });
        }
        let known = source.as_ref().and_then(|known| {
            let rows = known.rows.as_ref()?;
            (rows.get(key) != Some(value)).then(|| (known.key.clone(), RELATIONSHIPS))
        });
        Ok(known)
    }

    /// Whether this store moved away before its groups got their rules. It takes
    /// no change, so they never get them here.
    pub(crate) async fn keeps_earlier_groups(&self) -> Result<bool> {
        let (_, version) = self.record::<u32>(SETTINGS, RECORDS).await?;
        Ok(version <= Some(WITHOUT_GROUP_RULES) && self.store().moved_to().is_some())
    }
    /// Convert the records of a version that kept every link inside its
    /// document, then those of its groups and the nodes of its drives, and then
    /// add the entries for pages. Each commit converts complete documents or
    /// one part of a drive, so another process can do the same work, and the
    /// next start continues after a stop.
    pub(crate) async fn upgrade_records(&self) -> Result<()> {
        if self.0.records_checked.load(Ordering::Acquire) {
            return Ok(());
        }
        let _only = self.0.upgrading.lock().await;
        loop {
            let (revision, version) = self.record::<u32>(SETTINGS, RECORDS).await?;
            // A store that moved away takes no change. The replays after this
            // version change no format, so it answers as before.
            let known = version.is_some_and(|v| (WITH_REPLACED..=VERSION).contains(&v));
            if known && self.store().moved_to().is_some() {
                return Ok(());
            }
            if let Some(old @ (WITH_LINKS..=WITHOUT_GROUP_RULES)) = version {
                // First the version, so that an earlier release never reads a
                // group whose record is gone, and never decides again.
                let mut batch = Commit::default();
                batch
                    .guard(SETTINGS, RECORDS, revision)
                    .put(SETTINGS, RECORDS, json!(VERSION));
                if old == WITH_LINKS {
                    self.begin_groups(&mut batch);
                }
                if old < WITH_DECISIONS {
                    self.begin_upgrades(&mut batch).await?;
                }
                if old < WITH_SUMMARIES {
                    self.begin_pages(&mut batch);
                }
                if old < WITH_REPLACED {
                    self.begin_nodes(&mut batch);
                }
                if old <= WITH_REPLACED {
                    self.begin_repeated(&mut batch);
                }
                self.begin_group_rules(&mut batch);
                match self.store().commit(batch).await {
                    Err(e) if e.is_conflict() => continue,
                    result => result?,
                };
                continue;
            }
            if let Some(version) = version {
                ensure!(
                    version == VERSION,
                    "this version cannot read the stored records, version {version}"
                );
                self.upgrade_groups().await?;
                self.decide_upgrades().await?;
                Box::pin(self.separate_nodes()).await?;
                Box::pin(self.prepare_pages()).await?;
                // Last, because a replay changes the nodes and the pages.
                self.repeat_links().await?;
                self.apply_group_rules().await?;
                self.0.records_checked.store(true, Ordering::Release);
                return Ok(());
            }
            let mut converted = 0;
            let mut after: Option<String> = None;
            loop {
                let page = self.scan_sound(HEAD, "", after.as_deref(), 64).await?;
                let (next, page) = (page.next, page.entries);
                if page.is_empty() && next.is_none() {
                    break;
                }
                if converted == 0 {
                    tracing::info!("preparing the stored documents for this version");
                }
                converted += page.len();
                match self.convert(page).await {
                    Err(e) if conflict(&e) => continue,
                    result => result?,
                }
                after = next;
                if after.is_none() {
                    break;
                }
            }
            if converted == 0 {
                // The first write creates the record together with its own.
                return Ok(());
            }
            let mut batch = Commit::default();
            batch
                .guard(SETTINGS, RECORDS, revision)
                .put(SETTINGS, RECORDS, json!(WITH_LINKS));
            match self.store().commit(batch).await {
                Err(e) if e.is_conflict() => continue,
                result => result?,
            };
        }
    }
    async fn convert(&self, page: Vec<Entry>) -> Result<()> {
        let mut batch = Commit::default();
        for row in page {
            if batch.changes.len() > 4096 {
                self.store().commit(std::mem::take(&mut batch)).await?;
            }
            if row.value.get("links").is_some() {
                continue;
            }
            let (mut head, past) = match earlier(&row.key, row.value) {
                Ok(earlier) => earlier,
                Err(error) => {
                    // Its readers get an error, as before. Others still work.
                    tracing::error!("cannot prepare document {}: {error:#}", row.key);
                    continue;
                }
            };
            let key = head.document.key();
            let links = head.document.take_links();
            let edges = links.iter().filter_map(|link| link.edge.as_ref());
            let children: BTreeSet<_> = edges
                .map(EdgeChange::edge)
                .filter(|edge| is_child(&edge.relationship_type))
                .map(|edge| edge.target_id.as_str())
                .collect();
            for target in past.iter().filter(|id| !children.contains(id.as_str())) {
                // The earlier version did not keep which of both types it was.
                let entry = Incoming {
                    source: key.clone(),
                    target: target.clone(),
                    kind: ph_drive::CHILD.into(),
                    edge: None,
                };
                let name = incoming_key(&key, target, ph_drive::CHILD);
                batch.put(INCOMING, name, json!(entry));
            }
            self.index_links(&head, &[], &mut batch);
            self.append_links(&mut head, &links, &mut batch)?;
            let view = self.store().get(VIEW, &row.key).await?;
            if view.value.is_some() {
                // A pending job can still be ahead of it. Its publication then
                // finds nothing left to change.
                let document = Published::earlier(head.document.clone(), head.links);
                batch
                    .guard(VIEW, &row.key, view.revision)
                    .put(VIEW, &row.key, document.value()?);
            }
            batch
                .guard(HEAD, &row.key, row.revision)
                .put(HEAD, &row.key, json!(head));
        }
        if !batch.changes.is_empty() {
            self.store().commit(batch).await?;
        }
        Ok(())
    }
}
/// The head of an earlier version, and the children that it ever had.
fn earlier(key: &str, mut value: Value) -> Result<(Head, BTreeSet<String>)> {
    let past = match value.get_mut("historicalChildren") {
        Some(past) => serde_json::from_value(past.take())?,
        None => BTreeSet::new(),
    };
    value["links"] = json!(Linked::default());
    let mut head: Head = serde_json::from_value(value)?;
    ensure!(head.document.key().storage_key() == key, "the key differs");
    if let Some(checkpoint) = &mut head.checkpoint {
        checkpoint.keep_links_apart(&head.document, &head.document, &head.targets)?;
    }
    Ok((head, past))
}
/// The target and type of a relationship, and whether it is there now.
pub(crate) type ChangedEdges = BTreeMap<(String, String), bool>;
pub(crate) fn difference(old: &[Edge], new: &[Edge]) -> ChangedEdges {
    let pairs = |edges: &[Edge]| -> BTreeSet<_> {
        let pairs = edges.iter();
        pairs
            .map(|e| (e.target_id.clone(), e.relationship_type.clone()))
            .collect()
    };
    let (old, new) = (pairs(old), pairs(new));
    let changed = old.symmetric_difference(&new);
    changed
        .map(|pair| (pair.clone(), new.contains(pair)))
        .collect()
}
/// The relationships that start or end with these entries, which nobody has
/// published.
pub(crate) fn edges_of(added: &[Link]) -> ChangedEdges {
    let (mut old, mut new) = (ChangedEdges::new(), ChangedEdges::new());
    for link in added {
        note_edge(link, &mut old, &mut new);
    }
    differing((old, new))
}
/// The first change of a relationship says whether it was there before.
fn note_edge(link: &Link, old: &mut ChangedEdges, new: &mut ChangedEdges) {
    if let Some(change) = &link.edge {
        let present = !matches!(change, EdgeChange::Added(_));
        old.entry(pair(change)).or_insert(present);
        new.insert(pair(change), change.present().is_some());
    }
}
fn differing((old, mut new): (ChangedEdges, ChangedEdges)) -> ChangedEdges {
    new.retain(|pair, is_new| old.get(pair).copied().unwrap_or_default() != *is_new);
    new
}
fn pair(change: &EdgeChange) -> (String, String) {
    let edge = change.edge();
    (edge.target_id.clone(), edge.relationship_type.clone())
}
