//! What a page needs about the documents that it shows, stored apart from
//! them. A drive keeps the rows about each of its nodes together, so that one
//! node or one page is read without the other files, and without any document.
//! The commit that publishes a document also changes its entries here.
use crate::{
    Boxed, Document, DocumentKey, HEAD, MAX_TRIES, Reactor, VIEW,
    check::{ACCESS_LABEL, PAGES},
    conflict,
    damage::{parse, unless_damaged},
    execution::Head,
    links::{Arrival, Linked, Published},
    over_limit,
    protocol::SETTINGS,
};
use anyhow::{Context, Result};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use ph_drive::{About, Child, Kind, Node, Step, Turn, document_drive::NodeChange};
use ph_history::{DriveLayout, Edge, EdgeChange, Link, declared_node, record};
use ph_store::{Commit, StoreError, lookup_around, scan_around};
use ph_wire::{AUTH, GLOBAL, validate_name};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

/// `<document>`, what decides who may read it, from the head.
pub(crate) const ACCESS: &str = "reactor.access";
/// `<document>`, what a listing shows of it, from the read view.
pub(crate) const CARD: &str = "reactor.card";
/// `<branch>:<hash of the type>:<time>:<id>`, the newest change first. The time
/// is the one of this store, see [`Published::changed`]. The value is the
/// summary of the document.
pub(crate) const RECENT: &str = "reactor.recent";
/// `<drive>`, how far the entries of its nodes are.
pub(crate) const DRIVE: &str = "reactor.drive";
/// `<hash of the drive>:<id>`, the rows about one node and their result.
pub(crate) const NODE: &str = "reactor.drive-node";
/// `<hash of the drive>:<folder>:<kind>:<time>:<id>`, the order of a page. It
/// has each node twice, also for a page with all folders.
pub(crate) const ORDER: &str = "reactor.drive-order";
/// `<hash of the drive>:<hash of a folder and a name>:<id>`, the nodes that
/// ever asked for this name there.
pub(crate) const NAME: &str = "reactor.drive-name";
/// How far the documents of an earlier version have their entries.
const PREPARED: &str = "pages";
/// How many links one commit prepares.
const CHUNK: u32 = 256;
/// The rows about one node that its entry can hold. A drive with more reads
/// all its rows for each page.
const MAX_STEPS: usize = 1024;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Access {
    pub document_type: String,
    pub ready: bool,
    /// The scopes that the document has beside the standard ones.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub scopes: Vec<String>,
    pub auth: Value,
}
impl Access {
    pub fn of(document: &Document) -> Self {
        let scopes = document.state.as_object();
        let scopes = scopes.into_iter().flat_map(|state| state.keys());
        Self {
            document_type: document.header.document_type.clone(),
            ready: document.ready(),
            scopes: scopes.filter(|scope| *scope != AUTH).cloned().collect(),
            auth: document.state[AUTH].clone(),
        }
    }
    /// Whether its readers can be others than those of a document without
    /// rules.
    fn guarded(&self) -> bool {
        self.auth != ph_policy::default_auth()
            || self.document_type == ph_policy::GROUP_DOCUMENT_TYPE
            || !self.scopes.iter().any(|scope| scope == GLOBAL)
    }
    /// A state for the decision about reads, without content.
    pub fn state(&self) -> Value {
        let mut state = json!({});
        for scope in &self.scopes {
            state[scope] = json!({});
        }
        if !self.auth.is_null() {
            state[AUTH] = self.auth.clone();
        }
        state
    }
}

/// A document without its content.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Summary {
    pub id: String,
    pub slug: String,
    pub document_type: String,
    pub branch: String,
    /// The length of each stream.
    pub revision: BTreeMap<String, u32>,
    pub created_at_utc_iso: String,
    pub last_modified_at_utc_iso: String,
}
impl Summary {
    pub(crate) fn of(document: &Document) -> Self {
        let header = &document.header;
        Self {
            id: header.id.clone(),
            slug: header.slug.clone(),
            document_type: header.document_type.clone(),
            branch: header.branch.clone(),
            revision: document.revisions.clone(),
            created_at_utc_iso: header.created_at_utc_iso.clone(),
            last_modified_at_utc_iso: header.last_modified_at_utc_iso.clone(),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub(crate) struct Card {
    /// `None` until the document arrives.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub child: Option<Child>,
    /// See [`Access::guarded`].
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    guarded: bool,
    /// The drives that have rows about it. Each publication changes them too.
    #[serde(skip_serializing_if = "BTreeSet::is_empty")]
    drives: BTreeSet<String>,
}
impl Card {
    /// Without the document, which its next publication adds.
    pub fn of_drives(drives: BTreeSet<String>) -> Self {
        Self {
            drives,
            ..Self::default()
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub(crate) struct Drive {
    pub model: String,
    /// The links that the entries include.
    pub links: Linked,
    seen: i64,
    /// The files whose relationship an earlier version stored without a row.
    #[serde(skip_serializing_if = "is_zero")]
    loose: u32,
    /// A row changes several nodes, so only all rows together give a node.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    whole: bool,
    /// The links gave the nodes of a document-drive, and not its state.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    apart: bool,
}
fn is_zero(count: &u32) -> bool {
    *count == 0
}
impl Drive {
    /// Whether the entries of its nodes give the same result as all rows.
    pub fn is_split(&self) -> bool {
        !self.whole && self.loose == 0
    }
    /// These entries after the nodes left the state for the last links. `None`
    /// if they do not have what the drive had before.
    pub fn with_apart(mut self, before: Linked, links: Linked) -> Option<Self> {
        if !self.whole {
            self.links = (self.links == before).then_some(links)?;
        }
        self.apart = true;
        Some(self)
    }
    /// Also whether they include exactly these links.
    pub fn in_parts(&self, links: Linked) -> bool {
        self.is_split() && self.links == links
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub(crate) struct Rows {
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub steps: Vec<Step>,
    /// Its relationships and their positions, only for a document-drive.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    edges: Vec<(u32, Edge)>,
    /// What the state of a document-drive declares.
    #[serde(skip_serializing_if = "Option::is_none")]
    record: Option<Node>,
    #[serde(skip_serializing_if = "Option::is_none")]
    added: Option<i64>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    loose: bool,
}
impl Rows {
    /// Whether the drive has or had a relationship to this document.
    pub fn is_file(&self) -> bool {
        !self.edges.is_empty() || self.steps.iter().any(|step| step.row.is_link())
    }
    /// What the state of a document-drive declares about this node.
    pub fn declared(&self, drive: &str, id: &str) -> Option<Node> {
        Some(full(self.record.as_ref()?, drive, id, 0))
    }
    fn is_loose(&self) -> bool {
        self.loose && !self.is_file()
    }
    fn link(&mut self, position: u32, change: &EdgeChange) {
        let edge = change.edge();
        let known = |(_, old): &&mut (u32, Edge)| old.relationship_type == edge.relationship_type;
        match change {
            EdgeChange::Removed(_) => self
                .edges
                .retain(|(_, old)| old.relationship_type != edge.relationship_type),
            _ => match self.edges.iter_mut().find(known) {
                Some((_, old)) => *old = edge.clone(),
                None => self.edges.push((position, edge.clone())),
            },
        }
    }
}

/// An entry keeps its node without what its key says.
fn full(node: &Node, drive: &str, id: &str, created: i64) -> Node {
    Node {
        id: id.into(),
        drive_id: drive.into(),
        created,
        ..node.clone()
    }
}

/// What one node did in a group of names. An entry has it, so the numbers of a
/// group need neither the rows nor the documents of its nodes.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub(crate) struct Turns {
    /// For a reader who may see the document of this file.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub file: Vec<Turn>,
    /// The document has rules, so the entry does not say who may see it. A
    /// document without rules had none in the published view either.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub guarded: bool,
    /// For all others. Only a folder has them.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub always: Vec<Turn>,
}

/// One node with the rows about it.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub(crate) struct Part {
    pub rows: Rows,
    /// Without its IDs. The name has no number yet.
    #[serde(skip_serializing_if = "Option::is_none")]
    node: Option<Node>,
    #[serde(skip_serializing_if = "Option::is_none")]
    created: Option<i64>,
    #[serde(skip_serializing_if = "BTreeSet::is_empty")]
    names: BTreeSet<String>,
}
impl Part {
    pub fn node(&self, drive: &str, id: &str) -> Option<Node> {
        let created = self.created.unwrap_or_default();
        Some(full(self.node.as_ref()?, drive, id, created))
    }
    /// The result has the turns of the node for each group of names.
    fn place(
        &mut self,
        drive: &str,
        model: &str,
        id: &str,
        card: Option<&Card>,
    ) -> Result<BTreeMap<String, Turns>> {
        let (node, turns) = self.derived(drive, model, id, card)?;
        self.created = node.as_ref().map(|node| node.created);
        self.node = node.map(|node| full(&node, "", "", 0));
        self.names = turns.keys().cloned().collect();
        Ok(turns)
    }
    /// What the stored entries of its names have, if this card tells it. A
    /// card that does not list the drive never changed them.
    fn stored_turns(
        &self,
        name: &str,
        drive: &str,
        model: &str,
        id: &str,
        card: Option<&Card>,
    ) -> Result<BTreeMap<String, Turns>> {
        let is_file = self.rows.is_file();
        let card = card.filter(|card| is_file && card.drives.contains(name));
        if self.names.is_empty() || (is_file && card.is_none()) {
            return Ok(BTreeMap::new());
        }
        Ok(self.derived(drive, model, id, card)?.1)
    }
    /// The node and its turns. Only a file has a card.
    fn derived(
        &self,
        drive: &str,
        model: &str,
        id: &str,
        card: Option<&Card>,
    ) -> Result<(Option<Node>, BTreeMap<String, Turns>)> {
        let child = card.and_then(|card| card.child.clone());
        Ok(if model == ph_drive::document_drive::ID {
            let first = self.rows.edges.iter().min_by_key(|(position, _)| *position);
            let edge = first.map(|(_, edge)| edge);
            let record = self.rows.record.as_ref();
            let record = record.map(|record| full(record, drive, id, 0));
            let (record, added) = (record.as_ref(), self.rows.added);
            let node = declared_node(drive, id, record, edge, child.as_ref(), added)?;
            (node, BTreeMap::new())
        } else {
            let edges = ph_history::edges(model);
            let mut turns = BTreeMap::<_, Turns>::new();
            let mut placed = |child: Option<Child>| {
                let file = child.is_some();
                let placed = ph_drive::placed(drive, edges, id, &self.rows.steps, child);
                for ((folder, name), found) in placed.names {
                    let turns = turns.entry(group(folder.as_deref(), &name)).or_default();
                    match file {
                        true => turns.file = found,
                        false => turns.always = found,
                    }
                }
                placed.node
            };
            let hidden = placed(None);
            let node = child.map_or(hidden, |child| placed(Some(child)));
            let guarded = card.is_some_and(|card| card.guarded);
            for turns in turns.values_mut() {
                turns.guarded = guarded && !turns.file.is_empty();
            }
            (node, turns)
        })
    }
    /// The entries of the two indexes for this node.
    fn entries(&self, part: &str, id: &str) -> BTreeSet<(&'static str, String)> {
        let names = self.names.iter();
        let mut entries: BTreeSet<_> = names
            .map(|name| (NAME, name_entry(part, name, id)))
            .collect();
        if let (Some(node), Some(created)) = (&self.node, self.created) {
            for folder in [None, Some(node.parent_folder.as_deref())] {
                let prefix = order_prefix(part, folder, node.kind);
                entries.insert((ORDER, format!("{prefix}{}", place(created, id))));
            }
        }
        entries
    }
}

/// A short name for a value of any length.
fn short(value: &Value) -> String {
    URL_SAFE_NO_PAD.encode(&Sha256::digest(value.to_string())[..16])
}
/// The prefix of a drive in the entries of its nodes.
pub(crate) fn part_of(drive: &str) -> String {
    short(&json!(drive))
}
/// A name in a folder. Names that differ only in their numbers are one group.
pub(crate) fn group(folder: Option<&str>, name: &str) -> String {
    short(&json!([folder, ph_drive::base(name)]))
}
fn name_entry(part: &str, group: &str, id: &str) -> String {
    format!("{part}:{group}:{id}")
}
/// `None` is every folder, and `Some(None)` is the drive itself.
pub(crate) fn order_prefix(part: &str, folder: Option<Option<&str>>, kind: Kind) -> String {
    let folder = match folder {
        None => "*".to_owned(),
        Some(folder) => short(&json!(folder)),
    };
    let kind = match kind {
        Kind::File => "file",
        Kind::Folder => "folder",
    };
    format!("{part}:{folder}:{kind}:")
}
/// A place in the order: first the time, and then the ID.
pub(crate) fn place(created: i64, id: &str) -> String {
    format!("{:016x}:{id}", created as u64 ^ (1 << 63))
}
pub(crate) fn placed(place: &str) -> Option<(i64, &str)> {
    let (created, id) = place.split_once(':')?;
    let created = u64::from_str_radix(created, 16).ok()?;
    Some(((created ^ (1 << 63)) as i64, id))
}
/// All documents of a branch, or only those of one type.
pub(crate) fn recent_prefix(branch: &str, document_type: Option<&str>) -> String {
    let branch = URL_SAFE_NO_PAD.encode(branch);
    match document_type {
        Some(kind) => format!("{branch}:{}:", short(&json!(kind))),
        None => format!("{branch}:"),
    }
}
/// The ID of the document in a key.
pub(crate) fn recent_id(key: &str) -> Option<&str> {
    let place = key.splitn(3, ':').nth(2)?;
    placed(place).map(|(_, id)| id)
}
/// The time in a key.
fn entered(key: &str) -> Option<Arrival> {
    let (time, _) = placed(key.splitn(3, ':').nth(2)?)?;
    Some(Arrival(!time))
}
/// The document in a key.
fn recent_owner(key: &str) -> DocumentKey {
    let id = recent_id(key).unwrap_or(key);
    let branch = key.split(':').next().unwrap_or_default();
    let branch = URL_SAFE_NO_PAD.decode(branch).unwrap_or_default();
    DocumentKey::new(id, String::from_utf8_lossy(&branch))
}
/// `None` for a document that a search never finds.
fn recent(view: &Published) -> Option<(String, Value)> {
    let document = &view.document;
    if !document.ready() || document.deleted() {
        return None;
    }
    let header = &document.header;
    let prefix = recent_prefix(&header.branch, Some(&header.document_type));
    let key = format!("{prefix}{}", place(!view.changed, &header.id));
    Some((key, json!(Summary::of(document))))
}
/// Whether nodes of this model have entries.
pub(crate) fn is_drive(model: &str) -> bool {
    [ph_drive::DRIVE, ph_drive::document_drive::ID].contains(&model)
}
fn records(document: &Document) -> Result<BTreeMap<String, Node>> {
    let (key, header) = (document.key(), &document.header);
    let global = document.state.get(GLOBAL);
    Ok(DriveLayout::from_parts(key, &header.document_type, global)?.into_records())
}

/// The change of one entry in this commit.
struct Staged<T> {
    /// The commit depends on this revision.
    guard: Option<u64>,
    old: Option<T>,
    new: Option<T>,
    /// Write it, also without a change, so that another commit notices.
    write: bool,
}
impl<T: Clone> Staged<T> {
    fn new(guard: Option<u64>, old: Option<T>) -> Self {
        Self {
            guard,
            new: old.clone(),
            old,
            write: false,
        }
    }
}
type Parts = BTreeMap<String, Staged<Part>>;
fn rows<'a>(parts: &'a mut Parts, id: &str) -> &'a mut Rows {
    let staged = parts
        .entry(id.to_owned())
        .or_insert_with(|| Staged::new(None, None));
    &mut staged.new.get_or_insert_default().rows
}

/// Collects the entries that a commit changes. Several documents of one job
/// can change the same entry.
pub(crate) struct Index<'a> {
    reactor: &'a Reactor,
    cards: BTreeMap<String, Staged<Card>>,
    drives: BTreeMap<String, Staged<Drive>>,
    /// The nodes of each drive.
    parts: BTreeMap<String, Parts>,
    touched: BTreeSet<(String, String)>,
    /// What the entries of the names get, for each drive.
    turns: BTreeMap<String, BTreeMap<String, Turns>>,
    /// The entries of the names in these drives do not follow from the stored
    /// nodes and cards, so each touched node writes all of its entries.
    stale: BTreeSet<String>,
    repaired: BTreeSet<String>,
    /// Start again where an entry is damaged.
    repair: bool,
    /// The last links of this document. The store gets them with the entries.
    added: Option<(&'a str, &'a [Link])>,
}

impl<'a> Index<'a> {
    pub fn new(reactor: &'a Reactor) -> Self {
        Self {
            reactor,
            cards: BTreeMap::new(),
            drives: BTreeMap::new(),
            parts: BTreeMap::new(),
            touched: BTreeSet::new(),
            turns: BTreeMap::new(),
            stale: BTreeSet::new(),
            repaired: BTreeSet::new(),
            repair: false,
            added: None,
        }
    }
    /// For the commit that adds these links to the document with this name.
    pub fn with_links(reactor: &'a Reactor, name: &'a str, added: &'a [Link]) -> Self {
        Self {
            added: Some((name, added)),
            ..Self::new(reactor)
        }
    }
    /// The links of a drive from this position on.
    async fn links(&self, name: &str, at: Linked, first: usize) -> Result<Vec<Link>> {
        let added = self.added.filter(|(own, _)| *own == name);
        let added = added.map_or(&[][..], |(_, added)| added);
        let count = at.count as usize;
        let stored = count.saturating_sub(added.len());
        let known = Linked {
            count: u32::try_from(stored)?,
            ..at
        };
        let slots = self.reactor.slots_from(name, known, first).await?;
        let slots = slots.ok_or_else(|| StoreError::Conflict("the links changed".into()))?;
        let skipped = first.saturating_sub(stored).min(added.len());
        let added = added[skipped..].iter().cloned();
        Ok(slots
            .into_iter()
            .map(|slot| slot.link)
            .chain(added)
            .collect())
    }
    /// For a rebuild, which writes all entries of a document. Another change
    /// would lose what a damaged entry had, so it gets an error.
    pub fn repair(reactor: &'a Reactor) -> Self {
        Self {
            repair: true,
            ..Self::new(reactor)
        }
    }
    /// The entries with these names. A damaged one has no value.
    async fn stored<T: DeserializeOwned>(
        &self,
        namespace: &str,
        names: &[&str],
    ) -> Result<BTreeMap<String, (u64, Option<T>)>> {
        let mut found = BTreeMap::new();
        for names in names.chunks(512) {
            let store = self.reactor.store().as_ref();
            let (rows, mut damaged) = match self.repair {
                true => lookup_around(store, namespace, names).await?,
                false => (store.lookup(namespace, names).await?, vec![]),
            };
            for row in rows {
                match parse(namespace, &row.key, row.revision, row.value) {
                    Err(StoreError::Damaged(damage)) if self.repair => damaged.push(*damage),
                    value => drop(found.insert(row.key, (row.revision, Some(value?)))),
                }
            }
            found.extend(
                damaged
                    .into_iter()
                    .map(|row| (row.key, (row.revision, None))),
            );
        }
        Ok(found)
    }

    /// The read view of a document changes. With all of its links as `repair`,
    /// also replace entries that do not follow from them.
    pub fn publish<'b>(
        &'b mut self,
        previous: Option<&'b Published>,
        view: &'b Published,
        repair: Option<&'b [Link]>,
        batch: &'b mut Commit,
    ) -> Boxed<'b, ()> {
        Box::pin(self.publish_view(previous, view, repair, batch))
    }
    async fn publish_view(
        &mut self,
        previous: Option<&Published>,
        view: &Published,
        repair: Option<&[Link]>,
        batch: &mut Commit,
    ) -> Result<()> {
        let (old, new) = (previous.and_then(recent), recent(view));
        if let Some((old, _)) = &old
            && new.as_ref().is_none_or(|(new, _)| new != old)
        {
            batch.forget(RECENT, old);
        }
        if let Some((key, summary)) = new {
            let mut known = old.is_some_and(|old| old.0 == key && old.1 == summary);
            if known && repair.is_some() {
                let stored = self.reactor.value_or_null(RECENT, &key).await?;
                known = stored.as_ref() == Some(&summary);
            }
            if !known {
                batch.put(RECENT, key, summary);
            }
        }
        let previous = previous.map(|view| &view.document);
        self.card(&view.document).await?;
        self.place(previous, &view.document, view.links, repair, u32::MAX)
            .await
            .map(drop)
    }

    async fn card(&mut self, document: &Document) -> Result<()> {
        let key = document.key();
        let name = key.storage_key();
        let child = match document.ready() {
            true => Some(document.child()?),
            false => None,
        };
        let guarded = child.is_some() && Access::of(document).guarded();
        self.load_cards([name.as_str()].into()).await?;
        self.change_child(&name, &key.document_id, child, guarded);
        Ok(())
    }
    fn change_child(&mut self, name: &str, id: &str, child: Option<Child>, guarded: bool) {
        let Some(staged) = self.cards.get_mut(name) else {
            return;
        };
        let known = staged.new.as_ref();
        let known = known.map(|card| (card.child.as_ref(), card.guarded));
        if known.unwrap_or_default() != (child.as_ref(), guarded) {
            let card = staged.new.get_or_insert_default();
            card.child = child;
            card.guarded = guarded;
            let drives = card.drives.iter().cloned();
            self.touched
                .extend(drives.map(|drive| (drive, id.to_owned())));
        }
    }
    async fn load_cards(&mut self, names: BTreeSet<&str>) -> Result<()> {
        let missing: Vec<_> = names
            .into_iter()
            .filter(|name| !self.cards.contains_key(*name))
            .collect();
        let found = self.stored::<Card>(CARD, &missing).await?;
        for (name, (revision, card)) in found {
            self.cards.insert(name, Staged::new(Some(revision), card));
        }
        for name in missing {
            if !self.cards.contains_key(name) {
                let (revision, card) = self.reactor.record(CARD, name).await?;
                self.cards
                    .insert(name.into(), Staged::new(Some(revision), card));
            }
        }
        Ok(())
    }
    async fn load_drive(&mut self, name: &str) -> Result<()> {
        if !self.drives.contains_key(name) {
            let drive = self.stored::<Drive>(DRIVE, &[name]).await?.remove(name);
            let (revision, drive) = drive.unwrap_or_default();
            // The entries of a whole drive do not follow this commit. If the
            // drive gets its entries back meanwhile, they need this change.
            let whole = drive.as_ref().is_some_and(|drive| drive.whole);
            let guard = whole.then_some(revision);
            self.drives.insert(name.into(), Staged::new(guard, drive));
        }
        Ok(())
    }
    /// A missing node needs no guard. A drive that adds it also writes the
    /// card of the document.
    async fn load_parts(&mut self, drive: &str, ids: BTreeSet<String>) -> Result<()> {
        let prefix = format!("{}:", part_of(drive));
        let parts = self.parts.entry(drive.into()).or_default();
        let missing = ids.into_iter().filter(|id| !parts.contains_key(id));
        let missing: Vec<_> = missing.collect();
        let keys: Vec<_> = missing.iter().map(|id| format!("{prefix}{id}")).collect();
        let keys: Vec<_> = keys.iter().map(String::as_str).collect();
        let mut found = self.stored::<Part>(NODE, &keys).await?;
        let parts = self.parts.entry(drive.into()).or_default();
        for (id, key) in missing.iter().zip(keys) {
            let staged = match found.remove(key) {
                Some((revision, part)) => Staged::new(Some(revision), part),
                None => Staged::new(None, None),
            };
            parts.insert(id.clone(), staged);
        }
        Ok(())
    }

    /// Follow the next links of a drive, at most `limit`. False if more wait.
    async fn place(
        &mut self,
        previous: Option<&Document>,
        document: &Document,
        links: Linked,
        all: Option<&[Link]>,
        limit: u32,
    ) -> Result<bool> {
        let repair = all.is_some();
        let model = &document.header.document_type;
        if !is_drive(model) {
            return Ok(true);
        }
        // An inline list of nodes can change without a link.
        let apart = document.is_apart();
        let declares = model == ph_drive::document_drive::ID;
        let inline = declares && !apart;
        let name = document.key().storage_key();
        let (revision, old) = match self.reactor.record::<Drive>(DRIVE, &name).await {
            Err(ref error) if repair && let Some(damage) = crate::damage(error) => {
                (damage.revision, None)
            }
            old => old?,
        };
        let known = old.as_ref().filter(|old| old.model == *model && !repair);
        let whole = known.filter(|known| known.whole);
        if let Some(whole) = whole
            && whole.links.generation == links.generation
            && (!inline || self::records(document).is_err())
        {
            return Ok(true);
        }
        // A replay can remove the row that changed several nodes. Until now no
        // entry followed the names of the files, so each node starts again.
        let known = known.filter(|_| whole.is_none());
        let again = repair || whole.is_some();
        let empty = Drive {
            model: model.clone(),
            links: Linked {
                count: 0,
                generation: links.generation,
            },
            seen: i64::MIN,
            apart,
            ..Drive::default()
        };
        let before = match (&old, known) {
            (None, _) if !repair => Some(&empty),
            _ => known,
        };
        let before = before.filter(|before| {
            before.links.generation == links.generation
                && before.links.count <= links.count
                && before.apart == apart
        });
        let mut drive = before.unwrap_or(&empty).clone();
        let mut first = drive.links.count;
        drive.links.count = match before.is_some() && !inline {
            true => links.count.min(first.saturating_add(limit)),
            false => links.count,
        };
        if known.is_some() && known == before && first == links.count {
            // Only the state of a document-drive can say something new.
            let global = |document: &Document| document.state[GLOBAL]["nodes"].clone();
            if !inline || previous.is_some_and(|old| global(old) == global(document)) {
                return Ok(true);
            }
        }
        let mut slots: Vec<Link> = match all {
            Some(all) => all.to_vec(),
            None => self.links(&name, drive.links, first as usize).await?,
        };

        // An entry with many nodes is more work than one relationship.
        let mut work = 0;
        let few = slots.iter().take_while(|link| {
            let nodes = link.nodes.as_ref().map_or(0, NodeChange::len);
            let next = work < limit as usize;
            work += 1 + nodes;
            next
        });
        let few = few.count();
        let mut before = before.is_some();
        if before && few < slots.len() {
            slots.truncate(few);
            drive.links.count = first + few as u32;
        }
        let starts = |link: &Link| matches!(link.nodes, Some(NodeChange::List { fresh: true, .. }));
        if before && first > 0 && slots.iter().any(starts) {
            // This list replaces all nodes, also those of earlier links.
            before = false;
            drive = Drive {
                links,
                ..empty.clone()
            };
            first = 0;
            slots = self.links(&name, links, 0).await?;
        }

        let mut ids = BTreeSet::new();
        if !before {
            // Another replay, or a repair: every node starts again.
            let prefix = format!("{}:", part_of(&name));
            let parts = self.parts.entry(name.clone()).or_default();
            let (rows, damaged) = self.reactor.prefixed_around(NODE, &prefix).await?;
            for row in rows {
                let id = row.key[prefix.len()..].to_owned();
                // A damaged entry is replaced below.
                let part = serde_json::from_value(row.value).unwrap_or_default();
                parts.insert(id, Staged::new(Some(row.revision), Some(part)));
            }
            for row in damaged {
                let id = row.key[prefix.len()..].to_owned();
                parts.insert(id, Staged::new(Some(row.revision), Some(Part::default())));
            }
            for staged in parts.values_mut() {
                staged.new.get_or_insert_default().rows = Rows::default();
            }
        }
        let mut records = match inline.then(|| self::records(document)) {
            None => BTreeMap::new(),
            Some(Ok(records)) => records,
            Some(Err(_)) => {
                drive.whole = true;
                BTreeMap::new()
            }
        };
        let mut removed = BTreeSet::new();
        if inline
            && known.is_some()
            && before
            && let Some(old) = previous.and_then(|old| self::records(old).ok())
        {
            for (id, record) in old {
                match records.get(&id) {
                    Some(new) if *new == record => drop(records.remove(&id)),
                    Some(_) => {}
                    None => drop(removed.insert(id)),
                }
            }
        }
        ids.extend(records.keys().chain(&removed).cloned());
        for link in &slots {
            let (put, cut) = match &link.nodes {
                Some(NodeChange::List { nodes, .. }) => (nodes.as_slice(), [].as_slice()),
                Some(NodeChange::Edit { put, cut }) => (put.as_slice(), cut.as_slice()),
                None => Default::default(),
            };
            for node in put {
                match node.id().filter(|_| record("", node).is_ok()) {
                    Some(id) => drop(ids.insert(id.into_owned())),
                    None => drive.whole = true,
                }
            }
            ids.extend(cut.iter().cloned());
            match link.row.as_ref().map(|row| (row.added(), row.about())) {
                Some((Some(id), _)) if declares => drop(ids.insert(id.into())),
                Some((_, About::Node(id))) => drop(ids.insert(id.into())),
                Some((_, About::Several)) => drive.whole = true,
                _ => {}
            }
            ids.extend(link.edge.iter().map(|c| c.edge().target_id.clone()));
        }
        drive.whole |= ids.iter().any(|id| validate_name(id).is_err());
        if !drive.whole {
            self.load_parts(&name, ids).await?;
            let parts = self.parts.entry(name.clone()).or_default();
            let loose = |parts: &Parts| {
                let parts = parts.values().filter_map(|staged| staged.new.as_ref());
                parts.filter(|part| part.rows.is_loose()).count() as u32
            };
            let was_loose = loose(parts);
            for id in &removed {
                rows(parts, id).record = None;
            }
            for (id, record) in records {
                rows(parts, &id).record = Some(full(&record, "", "", 0));
            }
            for (position, link) in (first..).zip(slots) {
                match &link.nodes {
                    Some(NodeChange::List { nodes, fresh, .. }) => {
                        if *fresh {
                            for staged in parts.values_mut() {
                                staged.new.get_or_insert_default().rows.record = None;
                            }
                        }
                        for node in nodes {
                            let node = record("", node)?;
                            let known = &mut rows(parts, &node.id).record;
                            // Two nodes with one ID have no entry of their own.
                            drive.whole |= known.is_some();
                            *known = Some(full(&node, "", "", 0));
                        }
                    }
                    Some(NodeChange::Edit { put, cut }) => {
                        for id in cut {
                            rows(parts, id).record = None;
                        }
                        for node in put {
                            let node = record("", node)?;
                            rows(parts, &node.id).record = Some(full(&node, "", "", 0));
                        }
                    }
                    None => {}
                }
                let kinds = ph_history::edges(model);
                if let Some(change) = &link.edge
                    && kinds.contains(&change.edge().relationship_type.as_str())
                {
                    let rows = rows(parts, &change.edge().target_id);
                    if declares {
                        rows.link(position, change);
                    } else if link.row.is_none() && change.present().is_some() {
                        rows.loose = true;
                    }
                }
                let Some(row) = link.row else { continue };
                drive.seen = drive.seen.max(row.at());
                if declares {
                    if let Some(id) = row.added() {
                        rows(parts, id).added = Some(row.at());
                    }
                } else if let About::Node(id) = row.about() {
                    let steps = &mut rows(parts, id).steps;
                    drive.whole |= steps.len() >= MAX_STEPS;
                    steps.push(Step {
                        position,
                        seen: drive.seen,
                        row: row.clone(),
                    });
                }
            }
            drive.loose = drive.loose + loose(parts) - was_loose;
        }
        if drive.whole {
            // Its pages use the links, so these entries have no more readers.
            self.parts.remove(&name);
            drive = Drive {
                model: model.clone(),
                links: empty.links,
                whole: true,
                apart,
                ..Drive::default()
            };
        } else {
            for (id, staged) in self.parts.get(&name).into_iter().flatten() {
                let rows = |part: &Option<Part>| part.as_ref().map(|part| part.rows.clone());
                if again || rows(&staged.old) != rows(&staged.new) {
                    self.touched.insert((name.clone(), id.clone()));
                }
            }
            if again {
                self.stale.insert(name.clone());
            }
            if repair {
                self.repaired.insert(name.clone());
            }
        }
        let complete = drive.whole || drive.links == links;
        let staged = Staged {
            guard: Some(revision),
            old,
            new: Some(drive),
            write: false,
        };
        self.drives.insert(name, staged);
        Ok(complete)
    }

    /// A document goes away, together with its entries.
    pub async fn purge(&mut self, document: &Document, batch: &mut Commit) -> Result<()> {
        let key = document.key();
        let name = key.storage_key();
        batch.delete(ACCESS, &name);
        if let (_, Some(view)) = self.reactor.published(&name).await?
            && let Some((recent, _)) = recent(&view)
        {
            batch.forget(RECENT, recent);
        }
        self.load_cards([name.as_str()].into()).await?;
        self.change_child(&name, &key.document_id, None, false);
        if is_drive(&document.header.document_type) {
            batch.delete(DRIVE, &name);
            let prefix = format!("{}:", part_of(&name));
            for namespace in [NODE, NAME, ORDER] {
                let rows = self.reactor.delete_prefixed(namespace, &prefix, batch);
                rows.await?;
            }
        }
        // Its drives keep the rows, and its nodes there lose their document. The
        // card still names these drives, as before the document arrived.
        self.derive().await?;
        if let Some(card) = self.cards.get_mut(&name) {
            card.new = card.new.take().filter(|card| !card.drives.is_empty());
        }
        Ok(())
    }

    /// After [`Self::purge`], when the drives in `gone` leave the store too. The
    /// other ones still need the card if the document comes back.
    pub fn leave(&mut self, name: &str, gone: &[DocumentKey]) {
        if let Some(staged) = self.cards.get_mut(name) {
            staged.new = staged.new.take().and_then(|mut card| {
                let gone = |drive: &String| gone.iter().any(|key| key.storage_key() == *drive);
                card.drives.retain(|drive| !gone(drive));
                (!card.drives.is_empty()).then_some(card)
            });
        }
    }

    /// Find the new result of each node whose rows or document changed.
    async fn derive(&mut self) -> Result<()> {
        let mut nodes = BTreeMap::<String, BTreeSet<String>>::new();
        for (drive, id) in std::mem::take(&mut self.touched) {
            nodes.entry(drive).or_default().insert(id);
        }
        for (name, ids) in nodes {
            self.load_drive(&name).await?;
            let drive = self.drives.get(&name).and_then(|drive| drive.new.as_ref());
            let Some(drive) = drive.filter(|drive| !drive.whole) else {
                continue;
            };
            let (key, model) = (DocumentKey::from_storage_key(&name)?, drive.model.clone());
            self.load_parts(&name, ids.clone()).await?;
            let card = |id: &str| DocumentKey::new(id, &key.branch).storage_key();
            let stale = self.repair || self.stale.contains(&name);
            let prefix = part_of(&name);
            let parts = &self.parts[&name];
            let is_file = |id: &&String| {
                let part = parts.get(*id).and_then(|staged| staged.new.as_ref());
                part.is_some_and(|part| part.rows.is_file())
            };
            let files: BTreeSet<_> = ids.iter().filter(is_file).map(|id| card(id)).collect();
            let files_ref = files.iter().map(String::as_str).collect();
            self.load_cards(files_ref).await?;
            let turned = self.turns.entry(name.clone()).or_default();
            for id in ids {
                let Some(parts) = self.parts.get_mut(&name) else {
                    break;
                };
                let Some(staged) = parts.get_mut(&id) else {
                    continue;
                };
                let Some(part) = &mut staged.new else {
                    continue;
                };
                if part.rows == Rows::default() {
                    staged.new = None;
                    continue;
                }
                let mut entry = self.cards.get_mut(&card(&id));
                let mut before = BTreeMap::new();
                if let Some(old) = staged.old.as_ref().filter(|_| !stale) {
                    let card = entry.as_ref().and_then(|entry| entry.old.as_ref());
                    before = old.stored_turns(&name, &key.document_id, &model, &id, card)?;
                }
                let mut own = None;
                if let Some(entry) = entry.as_mut().filter(|_| part.rows.is_file()) {
                    let known = entry.new.get_or_insert_default();
                    entry.write |= known.drives.insert(name.clone()) || staged.old.is_none();
                    own = Some(&*known);
                }
                // Most names of a node stay as they are.
                for (group, turns) in part.place(&key.document_id, &model, &id, own)? {
                    let entry = name_entry(&prefix, &group, &id);
                    match before.get(&group) == Some(&turns) {
                        true => turned.remove(&entry),
                        false => turned.insert(entry, turns),
                    };
                }
            }
        }
        Ok(())
    }

    /// Add the changes to the commit.
    pub async fn finish(mut self, batch: &mut Commit) -> Result<()> {
        self.derive().await?;
        for (name, parts) in &self.parts {
            let prefix = part_of(name);
            let mut before = BTreeSet::new();
            let mut after = BTreeSet::new();
            for (id, staged) in parts {
                if let Some(part) = &staged.old {
                    before.extend(part.entries(&prefix, id));
                }
                if let Some(part) = &staged.new {
                    after.extend(part.entries(&prefix, id));
                }
            }
            let mut stored = BTreeMap::new();
            if self.repaired.contains(name) {
                before.clear();
                let start = format!("{prefix}:");
                for namespace in [NAME, ORDER] {
                    let (rows, damaged) = self.reactor.prefixed_around(namespace, &start).await?;
                    before.extend(rows.iter().map(|row| (namespace, row.key.clone())));
                    // One that stays is written again.
                    let damaged = damaged.into_iter().map(|row| (namespace, row.key));
                    before.extend(damaged.filter(|row| !after.contains(row)));
                    if namespace == NAME {
                        stored.extend(rows.into_iter().map(|row| (row.key, row.value)));
                    }
                }
            }
            for (namespace, key) in before.difference(&after) {
                batch.delete(*namespace, key);
            }
            for (namespace, key) in after.difference(&before) {
                if *namespace != NAME {
                    batch.put(*namespace, key, json!(true));
                }
            }
            for (key, turns) in self.turns.get(name).into_iter().flatten() {
                let turns = json!(turns);
                if after.contains(&(NAME, key.clone())) && stored.get(key) != Some(&turns) {
                    batch.put(NAME, key, turns);
                }
            }
            for (id, staged) in parts {
                write(batch, NODE, &format!("{prefix}:{id}"), staged);
            }
        }
        for (name, staged) in &self.drives {
            write(batch, DRIVE, name, staged);
        }
        for (name, staged) in &self.cards {
            write(batch, CARD, name, staged);
        }
        Ok(())
    }
}

/// An entry that stays the same is guarded too, because another process can
/// change it from what it read about this document before.
fn write<T: Serialize + PartialEq>(
    batch: &mut Commit,
    namespace: &str,
    key: &str,
    staged: &Staged<T>,
) {
    let changed = staged.new != staged.old || (staged.write && staged.new.is_some());
    if let Some(revision) = staged.guard {
        batch.guard(namespace, key, revision);
    }
    match &staged.new {
        _ if !changed => {}
        Some(value) => drop(batch.put(namespace, key, json!(value))),
        None => drop(batch.delete(namespace, key)),
    }
}

impl Reactor {
    /// The entries with these keys and their revisions, without the missing.
    pub(crate) async fn found<T: DeserializeOwned>(
        &self,
        namespace: &str,
        keys: &[&str],
    ) -> Result<BTreeMap<String, (u64, T)>> {
        let mut found = BTreeMap::new();
        for keys in keys.chunks(512) {
            for row in self.store().lookup(namespace, keys).await? {
                let value = parse(namespace, &row.key, row.revision, row.value)?;
                found.insert(row.key, (row.revision, value));
            }
        }
        Ok(found)
    }

    /// Keep what decides about reads beside the head that this commit writes.
    pub(crate) fn index_access(previous: Option<&Head>, head: &Head, batch: &mut Commit) {
        let access = Access::of(&head.document);
        if previous.is_none_or(|old| Access::of(&old.document) != access) {
            batch.put(ACCESS, head.document.key().storage_key(), json!(access));
        }
    }

    /// The entries of the names had no turns in an earlier version. False if
    /// more nodes than `limit` follow after this one.
    pub(crate) async fn add_turns(&self, name: &str, after: &mut Option<String>) -> Result<bool> {
        let prefix = format!("{}:", part_of(name));
        let store = self.store();
        let rows = store.scan(NODE, &prefix, after.as_deref(), CHUNK).await?;
        let Some(last) = rows.last().map(|row| row.key.clone()) else {
            return Ok(true);
        };
        let mut index = Index::new(self);
        index.stale.insert(name.to_owned());
        let ids = rows.iter().map(|row| row.key[prefix.len()..].to_owned());
        index.touched = ids.map(|id| (name.to_owned(), id)).collect();
        // The cards did not say who has rules.
        let branch = DocumentKey::from_storage_key(name)?.branch;
        let ids = index.touched.iter();
        let files = ids.map(|(_, id)| DocumentKey::new(id, &branch).storage_key());
        let files: Vec<_> = files.collect();
        let files = files.iter().map(String::as_str);
        index.load_cards(files.clone().collect()).await?;
        let files: Vec<_> = files.collect();
        let access = self.found::<Access>(ACCESS, &files).await?;
        for (name, staged) in &mut index.cards {
            if let Some(card) = staged.new.as_mut().filter(|card| card.child.is_some()) {
                card.guarded = access.get(name).is_none_or(|(_, access)| access.guarded());
            }
        }
        let mut batch = Commit::default();
        index.finish(&mut batch).await?;
        store.commit(batch).await?;
        *after = Some(last);
        Ok(false)
    }

    /// The documents of an earlier version have no entries yet.
    pub(crate) fn begin_pages(&self, batch: &mut Commit) {
        batch.put(SETTINGS, PREPARED, json!(""));
    }
    /// Prepare the documents of an earlier version. Each commit is small and
    /// guards what it read, so a start after a stop continues, and other
    /// processes can do the same work or write.
    pub(crate) async fn prepare_pages(&self) -> Result<()> {
        let (_, after) = self.record::<String>(SETTINGS, PREPARED).await?;
        let Some(mut after) = after else {
            return Ok(());
        };
        tracing::info!("preparing the pages of the stored drives");
        loop {
            let start = (!after.is_empty()).then_some(after.as_str());
            let page = self.scan_sound(HEAD, "", start, 64).await?;
            for row in page.entries {
                let Ok(head) = serde_json::from_value::<Head>(row.value) else {
                    // Its readers get an error, as before. Others still work.
                    tracing::error!("cannot prepare the pages of document {}", row.key);
                    continue;
                };
                while !self.prepare(&head.document).await? {}
            }
            let Some(next) = page.next else { break };
            after = next;
            let mut batch = Commit::default();
            batch.put(SETTINGS, PREPARED, json!(after));
            self.store().commit(batch).await?;
        }
        let mut batch = Commit::default();
        batch.delete(SETTINGS, PREPARED);
        self.store().commit(batch).await?;
        Ok(())
    }
    /// The next part of one document. False if more is left. A document with a
    /// damaged record gets no entries, and does not stop the others.
    async fn prepare(&self, document: &Document) -> Result<bool> {
        let name = document.key().storage_key();
        let head = self.store().get(HEAD, &name).await?;
        let Some(value) = head.value else {
            return Ok(true);
        };
        let mut access = Commit::default();
        if self.store().get(ACCESS, &name).await?.value.is_none()
            && let Ok(now) = serde_json::from_value::<Head>(value)
        {
            access.guard(HEAD, &name, head.revision);
            Self::index_access(None, &now, &mut access);
        }
        let view = self.store().get(VIEW, &name).await?;
        let mut batch = access.clone();
        let entries = async {
            let Some(value) = view.value else {
                return Ok(true);
            };
            let published = Published::read(&name, view.revision, value)?;
            batch.guard(VIEW, &name, view.revision);
            if let Some((key, summary)) = recent(&published) {
                batch.put(RECENT, key, summary);
            }
            let Published {
                document, links, ..
            } = published;
            let mut index = Index::new(self);
            index.card(&document).await?;
            let complete = index.place(None, &document, links, None, CHUNK).await?;
            index.finish(&mut batch).await?;
            Ok(complete)
        };
        let complete = match self.readable(entries.await).await? {
            Ok(complete) => complete,
            // Another process published the document between two reads.
            Err(_) if self.store().get(VIEW, &name).await?.revision != view.revision => {
                return Ok(false);
            }
            Err(error) => {
                tracing::error!("cannot prepare the pages of document {name}: {error:#}");
                batch = access;
                true
            }
        };
        match self.store().commit(batch).await.map_err(Into::into) {
            Err(e) if conflict(&e) => Ok(false),
            done => done.map(|_| complete),
        }
    }

    /// Compare the entries of a document with it. The result names the indexes
    /// that differ.
    pub(crate) async fn differing_pages(&self, name: &str) -> Result<Vec<&'static str>> {
        let mut found = vec![];
        let head = self.value_or_null(HEAD, name).await?;
        if let Some(Ok(head)) = head.map(serde_json::from_value::<Head>)
            && self.value_or_null(ACCESS, name).await? != Some(json!(Access::of(&head.document)))
        {
            found.push(ACCESS_LABEL);
        }
        let view = self.value_or_null(VIEW, name).await?;
        let Some(Ok(view)) = view.map(Published::parse) else {
            return Ok(found);
        };
        let document = &view.document;
        let missing = match recent(&view) {
            Some((key, summary)) => self.value_or_null(RECENT, &key).await? != Some(summary),
            None => false,
        };
        let mut index = Index::repair(self);
        let mut batch = Commit::default();
        let result = async {
            let links = self.slots_from(name, view.links, 0).await?;
            let links = links.context("the links are damaged")?.into_iter();
            let links: Vec<_> = links.map(|slot| slot.link).collect();
            index.card(document).await?;
            index
                .place(Some(document), document, view.links, Some(&links), u32::MAX)
                .await?;
            index.finish(&mut batch).await
        };
        if self.readable(result.await).await?.is_err() || !batch.changes.is_empty() || missing {
            found.push(PAGES);
        }
        Ok(found)
    }
    /// The document of an entry, if no such document exists.
    pub(crate) async fn stray_page(
        &self,
        namespace: &str,
        key: &str,
        value: &Value,
    ) -> Result<Option<(DocumentKey, &'static str)>> {
        // A card without a document only names the drives that wait for it.
        if namespace == CARD && value.get("child").is_none() {
            return Ok(None);
        }
        let owner = match namespace {
            RECENT => recent_owner(key),
            _ => DocumentKey::from_storage_key(key)
                .unwrap_or_else(|_| DocumentKey::new(key, "unknown")),
        };
        let name = match namespace {
            RECENT => owner.storage_key(),
            _ => key.to_owned(),
        };
        let from = if namespace == ACCESS { HEAD } else { VIEW };
        let document = self.value_or_null(from, &name).await?;
        let right = match document {
            None => false,
            Some(view) if namespace == RECENT => match Published::parse(view) {
                Ok(view) => recent(&view).is_some_and(|(own, _)| own == key),
                // The check of the document says what is wrong.
                Err(_) => true,
            },
            Some(_) => true,
        };
        Ok((!right).then_some((owner, PAGES)))
    }
    /// The time in the entry of a document whose view is lost. This looks at all
    /// documents of the type, because a key begins with the time.
    pub(crate) async fn listed(&self, document: &Document) -> Result<Option<Arrival>> {
        let header = &document.header;
        let prefix = recent_prefix(&header.branch, Some(&header.document_type));
        let mut after = None;
        loop {
            let store = self.store().as_ref();
            let page = scan_around(store, RECENT, &prefix, after.as_deref(), 512).await?;
            // Only the key has the time.
            let keys = page.entries.iter().map(|row| &row.key);
            let mut keys = keys.chain(page.damaged.iter().map(|row| &row.key));
            if let Some(key) = keys.find(|key| recent_id(key) == Some(&header.id)) {
                return Ok(entered(key));
            }
            after = page.next;
            if after.is_none() {
                return Ok(None);
            }
        }
    }
    /// Remove an entry of the last changes that its document does not have. If
    /// the document only has no view, give the document and the time of the
    /// entry, which the view had too.
    pub(crate) async fn settle_entry(&self, key: &str) -> Result<Option<(DocumentKey, Arrival)>> {
        let owner = recent_owner(key);
        let name = owner.storage_key();
        for _ in 0..MAX_TRIES {
            let view = self.store().get(VIEW, &name).await;
            let (view, damaged) = unless_damaged(view)?;
            if view.value.is_none()
                && matches!(
                    self.sound_head(&owner).await?,
                    (_, Some(_), _) | (_, _, true)
                )
                && let Some(time) = entered(key)
            {
                return Ok(Some((owner, time)));
            }
            let stray = self.stray_page(RECENT, key, &Value::Null).await?;
            if damaged || stray.is_none() {
                return Ok(None);
            }
            let mut batch = Commit::default();
            batch.guard(VIEW, &name, view.revision).forget(RECENT, key);
            match self.store().commit(batch).await {
                Err(e) if e.is_conflict() => {}
                done => return Ok(done.map(|_| None)?),
            }
        }
        Err(over_limit())
    }
}
