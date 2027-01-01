//! What the window lists. It keeps the name, the type and the times of each
//! document and the tree of the open drive. It reads a document again only
//! after a change and changes only its entries in the lists. A drive with very
//! many documents then costs little memory, and an edit in it stays quick.
use crate::packet::Packet;
use crate::uploads::Question;
use crate::workspace::{Folder, Item, is_drive};
use anyhow::{Context, Result};
use futures::{StreamExt, TryStreamExt, stream};
use ph_drive::{Child, Kind, Listing, Live, Node, Row};
use ph_policy::referenced_group_ids;
use ph_sdk::{
    AUTH, Document, DocumentKey, DriveLayout, Event, GLOBAL, View,
    reactor::{Followed, LinkPosition, Listed, Shown},
    system_models::GROUP,
};
use std::{
    cmp::{Ordering, Reverse},
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};
use tokio::sync::broadcast::{Receiver, error::TryRecvError};
pub(crate) mod names;

/// A picture in a `data:` address can be large. Connect has no limit.
const LARGEST_ICON: usize = 1 << 20;

/// The parts of a document that a list shows and that place it in a drive.
struct Entry {
    /// None after the deletion.
    item: Option<Arc<Item>>,
    child: Child,
    /// The revision of the policy, before the deletion.
    policy: Option<u32>,
    /// The revisions of a drive, which tell the place of its last write.
    revisions: BTreeMap<String, u32>,
    /// As in `Catalog::version`.
    version: u64,
}
impl Entry {
    fn new(doc: &Document) -> Result<Self> {
        let live = !doc.deleted();
        let item = live.then(|| {
            let icon = icon(doc);
            Arc::new(Item {
                icon,
                ..Item::from(doc)
            })
        });
        Ok(Self {
            item,
            child: doc.child()?,
            policy: doc.revisions.get(AUTH).copied().filter(|_| live),
            revisions: revisions(doc),
            version: 0,
        })
    }
    /// The same from the records of a list. A drive can have a picture too.
    fn listed(id: String, child: Child, shown: Option<Shown>) -> Self {
        Self {
            policy: shown.as_ref().and_then(|shown| shown.policy),
            item: shown.map(|shown| {
                Arc::new(Item {
                    key: DocumentKey::main(id),
                    title: child.latest().into(),
                    model: child.document_type.clone(),
                    modified: shown.last_modified_at_utc_iso,
                    created: shown.created_at_utc_iso,
                    icon: None,
                })
            }),
            child,
            revisions: BTreeMap::new(),
            version: 0,
        }
    }
    fn group(&self) -> bool {
        self.child.document_type == GROUP
    }
}
fn icon(doc: &Document) -> Option<Arc<str>> {
    if !is_drive(&doc.header.document_type) {
        return None;
    }
    let icon = doc.state[GLOBAL]["icon"].as_str();
    let icon = icon.filter(|icon| !icon.is_empty() && icon.len() <= LARGEST_ICON);
    icon.map(Into::into)
}
/// Only the ones of a drive are needed.
fn revisions(doc: &Document) -> BTreeMap<String, u32> {
    if is_drive(&doc.header.document_type) {
        doc.revisions.clone()
    } else {
        BTreeMap::new()
    }
}

#[derive(Default)]
pub(crate) struct Catalog {
    /// By document ID, on the main branch. It has deleted documents too,
    /// because the names in a drive depend on them.
    entries: BTreeMap<String, Entry>,
    /// The groups in the policy of each document that has some. A person can
    /// read a group while a live document that they can read names it. None if
    /// the person cannot read the policy.
    groups: BTreeMap<String, Option<Vec<String>>>,
    changed: BTreeSet<String>,
    /// More changed than `changed` tells.
    stale: bool,
    /// All documents that are not deleted, by name.
    pub documents: Arc<Vec<Arc<Item>>>,
    /// The drives as Connect lists them.
    pub drives: Arc<Vec<Arc<Item>>>,
    /// A drive came or went since the last sort.
    unsorted: bool,
    place: Option<Place>,
    /// The place of the last question, if it is not the open one.
    asked: Option<Place>,
    /// The last version that an entry got.
    last: u64,
    /// The version of all entries that did not change since they were read
    /// together.
    first: u64,
    /// What the open editor of a package shows.
    pub packet: Option<Arc<Packet>>,
}

fn named_groups(doc: &Document) -> Option<Vec<String>> {
    if doc.deleted() {
        return Some(vec![]);
    }
    doc.state.get(AUTH).map(referenced_group_ids)
}
fn by_title(a: &Item, b: &Item) -> Ordering {
    let place = |item: &Item| (item.title.to_lowercase(), item.created.clone());
    let id = |item: &Item| item.key.document_id.clone();
    place(a).cmp(&place(b)).then_with(|| id(a).cmp(&id(b)))
}
fn by_name(a: &Item, b: &Item) -> Ordering {
    let id = |item: &Item| item.key.document_id.clone();
    names::compare(&a.title, &b.title).then_with(|| id(a).cmp(&id(b)))
}
fn by_folder_name(a: &Folder, b: &Folder) -> Ordering {
    names::compare(&a.name, &b.name).then_with(|| a.id.cmp(&b.id))
}
fn by_creation(a: &Folder, b: &Folder) -> Ordering {
    (a.created, &a.id).cmp(&(b.created, &b.id))
}
/// Take an entry out of a sorted list, and put another one in. Only the list
/// of pointers is copied while the window still has the previous one.
fn patch<T>(
    list: &mut Arc<Vec<Arc<T>>>,
    old: Option<&Arc<T>>,
    new: Option<Arc<T>>,
    order: fn(&T, &T) -> Ordering,
) {
    if old.is_none() && new.is_none() {
        return;
    }
    let list = Arc::make_mut(list);
    if let Some(old) = old
        && let Ok(at) = list.binary_search_by(|item| order(item, old))
    {
        list.remove(at);
    }
    if let Some(new) = new {
        let at = list.binary_search_by(|item| order(item, &new));
        list.insert(at.unwrap_or_else(|at| at), new);
    }
}

impl Catalog {
    pub async fn read(view: &View) -> Result<Self> {
        let mut all = Self::default();
        let (mut entries, mut drives) = (vec![], vec![]);
        view.list_all("main", |one| {
            let Listed {
                id,
                child,
                shown,
                groups,
            } = one;
            if shown.is_some() && is_drive(&child.document_type) {
                drives.push(id.clone());
            }
            let groups = if shown.is_some() {
                groups
            } else {
                Some(vec![])
            };
            all.name_groups(&id, groups);
            let entry = Entry::listed(id.clone(), child, shown);
            entries.push((id, entry));
        })
        .await?;
        // A map that grows in the order of its keys leaves its nodes half empty.
        all.entries = entries.into_iter().collect();
        // Only the picture and the revisions of a drive are in its content.
        view.outlines(&drives, "main", |doc| {
            let Some(entry) = all.entries.get_mut(&doc.header.id) else {
                return;
            };
            entry.revisions = revisions(&doc);
            if let (Some(item), Some(icon)) = (&mut entry.item, icon(&doc)) {
                Arc::make_mut(item).icon = Some(icon);
            }
        })
        .await?;
        let live = all.entries.values().filter_map(|entry| entry.item.clone());
        let mut documents: Vec<_> = live.collect();
        let drives = documents.iter().filter(|item| is_drive(&item.model));
        let drives: Vec<_> = drives.cloned().collect();
        documents.sort_by_cached_key(|item| {
            let id = item.key.document_id.clone();
            (item.title.to_lowercase(), item.created.clone(), id)
        });
        all.documents = Arc::new(documents);
        all.drives = Arc::new(drives);
        all.sort_drives(view).await?;
        Ok(all)
    }
    /// Each type for itself, and the drive with the last write first. As in
    /// `document-view.ts` of Connect, the time of the write here decides, so a
    /// drive that arrives from a server is the first one.
    async fn sort_drives(&mut self, view: &View) -> Result<()> {
        let place = async |item: Arc<Item>| {
            let id = &item.key.document_id;
            let kind = match item.model.as_str() {
                ph_sdk::system_models::document_drive::ID => 0,
                ph_drive::DRIVE => 1,
                _ => 2,
            };
            let entry = self.entries.get(id).context("a drive without an entry")?;
            let last = view.last_write(&item.key, &entry.revisions).await?;
            anyhow::Ok(((kind, Reverse(last), id.clone()), item))
        };
        // A store on the disk answers four questions at the same time.
        let drives = stream::iter(self.drives.iter().cloned()).map(place);
        let mut drives: Vec<_> = drives.buffer_unordered(4).try_collect().await?;
        drives.sort_by(|a, b| a.0.cmp(&b.0));
        self.drives = Arc::new(drives.into_iter().map(|(_, item)| item).collect());
        self.unsorted = false;
        Ok(())
    }
    /// Change a drive at its place. Connect lists the drives again only when
    /// one comes or goes, so nothing else moves them.
    fn patch_drives(&mut self, old: Option<&Arc<Item>>, new: Option<&Arc<Item>>) {
        if old.is_none() && new.is_none() {
            return;
        }
        let drives = Arc::make_mut(&mut self.drives);
        let at = old.and_then(|old| drives.iter().position(|item| item.key == old.key));
        match (at, new) {
            (Some(at), Some(new)) => drives[at] = new.clone(),
            (Some(at), None) => drop(drives.remove(at)),
            (None, Some(new)) => drives.push(new.clone()),
            (None, None) => return,
        }
        self.unsorted |= at.is_none() || new.is_none();
    }
    fn name_groups(&mut self, id: &str, groups: Option<Vec<String>>) {
        if groups.as_ref().is_none_or(|groups| !groups.is_empty()) {
            self.groups.insert(id.into(), groups);
        }
    }
    /// It returns the ID and the entry before.
    fn insert(&mut self, doc: Document) -> Result<(String, Option<Entry>)> {
        let id = doc.header.id.clone();
        self.name_groups(&id, named_groups(&doc));
        let old = self.entries.insert(id.clone(), Entry::new(&doc)?);
        Ok((id, old))
    }
    fn replace(&mut self, id: &str, doc: Option<Document>) -> Result<()> {
        self.groups.remove(id);
        let before = match doc {
            Some(doc) => self.insert(doc)?.1,
            None => self.entries.remove(id),
        };
        fn item(entry: Option<&Entry>) -> Option<&Arc<Item>> {
            entry.and_then(|entry| entry.item.as_ref())
        }
        self.last += 1;
        if let Some(entry) = self.entries.get_mut(id) {
            entry.version = self.last;
        }
        let (old, new) = (item(before.as_ref()), item(self.entries.get(id)).cloned());
        patch(&mut self.documents, old, new.clone(), by_title);
        let drive = |item: &&Arc<Item>| is_drive(&item.model);
        self.patch_drives(old.filter(drive), new.as_ref().filter(drive));
        let new = self.entries.get(id).map(|entry| &entry.child);
        let other = before.as_ref().map(|entry| &entry.child) != new;
        for place in self.place.iter_mut().chain(&mut self.asked) {
            *place.moved.entry(id.into()).or_default() |= other;
        }
        Ok(())
    }
    /// The next `refresh` sorts the drives if anything changed. A window that
    /// starts shows the last write first, also one from its own preparation.
    pub fn sort_again(&mut self) {
        self.unsorted |= self.stale || !self.changed.is_empty();
    }
    /// The next `refresh` reads everything.
    pub fn forget(&mut self) {
        self.stale = true;
    }
    /// Remember all events that wait.
    pub fn receive(&mut self, events: &mut Receiver<Event>) {
        loop {
            match events.try_recv() {
                Ok(event) => self.note(Some(event)),
                Err(TryRecvError::Lagged(_)) => self.note(None),
                Err(_) => break,
            }
        }
    }
    /// Remember which document an event is about. None stands for events that
    /// came too fast to receive them all, and `Missed` for ones that never came.
    pub fn note(&mut self, event: Option<Event>) {
        match event {
            Some(Event::Document { key, .. }) if key.branch == "main" => {
                self.changed.insert(key.document_id);
            }
            Some(Event::Purged { id, .. }) => {
                self.changed.insert(id);
            }
            None | Some(Event::Missed) => self.stale = true,
            Some(_) => {}
        }
    }
    pub async fn refresh(&mut self, view: &View) -> Result<()> {
        while !self.stale
            && let Some(id) = self.changed.first().cloned()
        {
            // An error leaves the ID for the next attempt.
            let new = document(view, &id).await?;
            // A policy and the members of a group also decide who can read
            // other documents.
            let old = self.entries.get(&id);
            let is_group = |doc: &Document| doc.header.document_type == GROUP;
            let group = old.is_some_and(Entry::group) || new.as_ref().is_some_and(is_group);
            // The entry of a deleted document does not tell its policy.
            let old = old.filter(|old| old.item.is_some()).map(|old| old.policy);
            let policy = |doc: &Document| doc.revisions.get(AUTH).copied();
            let same = old.is_none() || old == new.as_ref().map(policy);
            let named = [
                self.groups.get(&id).cloned().unwrap_or(Some(vec![])),
                new.as_ref().map_or(Some(vec![]), named_groups),
            ];
            let [Some(before), Some(after)] = named else {
                self.stale = true;
                break;
            };
            if group || !same {
                self.stale = true;
                break;
            }
            for group in before.into_iter().chain(after).collect::<BTreeSet<_>>() {
                let roster = document(view, &group).await?;
                self.replace(&group, roster)?;
            }
            self.replace(&id, new)?;
            self.changed.remove(&id);
        }
        if self.stale {
            let mut all = Self::read(view).await?;
            // Nothing came or went, for example after a change of a policy.
            let drives = &self.drives;
            let place = |item: &Arc<Item>| drives.iter().position(|old| old.key == item.key);
            let same = drives.len() == all.drives.len();
            if !self.unsorted && same && all.drives.iter().all(|item| place(item).is_some()) {
                Arc::make_mut(&mut all.drives).sort_by_cached_key(place);
            }
            // Who can read a document can be different now.
            all.last = self.last + 1;
            all.first = all.last;
            all.packet = self.packet.take();
            *self = all;
        } else if self.unsorted {
            self.sort_drives(view).await?;
        }
        Ok(())
    }

    /// Open this folder of a drive, or the drive itself. `None` if the drive
    /// is gone. It answers with the drive without its links.
    pub async fn enter(
        &mut self,
        view: &View,
        key: &DocumentKey,
        folder: Option<&str>,
    ) -> Result<Option<(Document, &Place)>> {
        let place = self.place.take();
        let entered = self.visit(view, key, folder, place).await?;
        Ok(entered.map(|(document, place)| (document, &*self.place.insert(place))))
    }
    /// Read what changed in a place, or read another one.
    async fn visit(
        &self,
        view: &View,
        key: &DocumentKey,
        folder: Option<&str>,
        place: Option<Place>,
    ) -> Result<Option<(Document, Place)>> {
        let place = place.filter(|place| place.key == *key);
        let seen = place.as_ref().map(|place| place.position);
        let Some(followed) = view.follow(key, seen).await? else {
            return Ok(None);
        };
        // An alias of the ID finds the document too.
        if followed.document.key() != *key {
            return Ok(None);
        }
        let mut document = followed.document.clone();
        let place = match place {
            Some(place) if followed.continued => place.follow(&followed, self),
            _ => None,
        };
        let mut place = match place {
            Some(place) => place,
            None => {
                let mut all = followed;
                if all.continued {
                    all = view.follow(key, None).await?.context("missing drive")?;
                    document = all.document.clone();
                }
                Place::read(all, self)?
            }
        };
        let folder = folder.filter(|id| place.tree.folder(id).is_some());
        place.open(folder, self);
        Ok(Some((document, place)))
    }
    /// Whether a folder shows this document, or another one with this name and
    /// this model.
    pub async fn has(&mut self, view: &View, question: &Question) -> Result<bool> {
        let folder = question.folder.as_deref();
        let open = |place: &Place| place.key == question.drive && place.folder == question.folder;
        // The window needs the open place again after this answer.
        let open = self.place.as_ref().is_some_and(open);
        let place = (if open {
            &mut self.place
        } else {
            &mut self.asked
        })
        .take();
        let entered = self.visit(view, &question.drive, folder, place).await?;
        let (_, place) = entered.context("The drive was deleted, so the import stopped")?;
        let found = place.visible.iter().any(|item| {
            let same = item.title == question.name && item.model == question.model;
            same || item.key.document_id == question.id
        });
        *(if open {
            &mut self.place
        } else {
            &mut self.asked
        }) = Some(place);
        Ok(found)
    }
    pub fn end_questions(&mut self) {
        self.asked = None;
    }
    /// Whether the open drive has a folder with this ID.
    pub fn has_folder(&self, id: &str) -> bool {
        let mut folders = self.place.iter().flat_map(|place| place.folders.iter());
        folders.any(|folder| folder.id == id)
    }
    /// All nodes of the open drive in their order.
    pub fn nodes(&self) -> Vec<Node> {
        let nodes: Listing = match self.place.as_ref().map(|place| &place.tree) {
            None => return vec![],
            Some(Tree::Listed { listing, .. }) => return cloned(listing),
            Some(Tree::Live(live)) => live.ids().filter_map(|id| live.node(id)).collect(),
        };
        cloned(&nodes)
    }
    /// It changes with the content of a document and with its readers. None for
    /// a document that this catalog does not follow.
    pub fn version(&self, key: &DocumentKey) -> Option<u64> {
        let entry = self.entries.get(&key.document_id)?;
        (key.branch == "main").then_some(entry.version.max(self.first))
    }
    fn child(&self, id: &str) -> Option<Child> {
        self.entries.get(id).map(|entry| entry.child.clone())
    }
    /// The tile of a file has the name that the drive gives it.
    fn tile(&self, node: &Node) -> Option<Arc<Item>> {
        let item = self.entries.get(&node.id)?.item.as_ref()?;
        if item.title == node.name {
            return Some(item.clone());
        }
        let mut item = Item::clone(item);
        item.title.clone_from(&node.name);
        Some(Arc::new(item))
    }
}
fn cloned(listing: &Listing) -> Vec<Node> {
    listing.list(None, None).into_iter().cloned().collect()
}
async fn document(view: &View, id: &str) -> Result<Option<Document>> {
    // One that names a closed group is left out, as in every list.
    let doc = view.outline(&DocumentKey::main(id), true).await;
    let doc = ph_sdk::reactor::unless_closed(doc)?.flatten();
    // A slug finds a document too.
    Ok(doc.filter(|doc| doc.header.id == id))
}

enum Tree {
    Live(Live),
    /// A drive whose rows are not complete, for example of the model
    /// `powerhouse/document-drive`. Each change needs a new listing.
    Listed {
        listing: Listing,
        /// Every document that the drive names.
        linked: BTreeSet<String>,
        /// The number of files in each folder.
        files: BTreeMap<String, usize>,
        revisions: BTreeMap<String, u32>,
    },
}
impl Tree {
    fn folder(&self, id: &str) -> Option<Folder> {
        let (node, files) = match self {
            Self::Live(live) => (live.node(id)?, live.files(id)),
            Self::Listed { listing, files, .. } => (
                listing.get(id)?.clone(),
                files.get(id).copied().unwrap_or_default(),
            ),
        };
        (node.kind == Kind::Folder).then_some(Folder { node, files })
    }
    fn node(&self, id: &str) -> Option<Node> {
        match self {
            Self::Live(live) => live.node(id),
            Self::Listed { listing, .. } => listing.get(id).cloned(),
        }
    }
    fn inside(&self, folder: Option<&str>) -> Vec<Node> {
        match self {
            Self::Live(live) => {
                let nodes = live.inside(folder).filter_map(|id| live.node(id));
                nodes.collect()
            }
            Self::Listed { listing, .. } => {
                let nodes = listing.list(Some(folder), None);
                nodes.into_iter().cloned().collect()
            }
        }
    }
}

/// The open drive, and what its page shows of the open folder.
pub(crate) struct Place {
    key: DocumentKey,
    position: LinkPosition,
    tree: Tree,
    /// All folders of the drive, oldest first.
    pub folders: Arc<Vec<Arc<Folder>>>,
    pub folder: Option<String>,
    /// The folder with the folders above it, from the top.
    pub path: Vec<Arc<Folder>>,
    pub inside: Arc<Vec<Arc<Folder>>>,
    pub visible: Arc<Vec<Arc<Item>>>,
    /// `inside` and `visible` belong to `folder`.
    ready: bool,
    /// The entries that changed since this was read. True if a name, the
    /// deletion or the type changed.
    moved: BTreeMap<String, bool>,
}
impl Place {
    fn read(all: Followed, catalog: &Catalog) -> Result<Self> {
        let mut doc = all.document;
        doc.set_links(all.links);
        let layout = DriveLayout::take(&mut doc)?;
        let children = || -> BTreeMap<_, _> {
            let ids = layout.files().into_iter();
            let children = ids.filter_map(|id| Some((id.to_owned(), catalog.child(id)?)));
            children.collect()
        };
        let tree = match layout.live(children()) {
            Some(live) => Tree::Live(live),
            None => {
                let listing = layout.nodes(children())?;
                let mut files = BTreeMap::new();
                for node in listing.list(None, Some(Kind::File)) {
                    if let Some(folder) = &node.parent_folder {
                        *files.entry(folder.clone()).or_default() += 1;
                    }
                }
                Tree::Listed {
                    listing,
                    linked: layout.files().into_iter().map(str::to_owned).collect(),
                    files,
                    revisions: std::mem::take(&mut doc.revisions),
                }
            }
        };
        let mut folders: Vec<Arc<Folder>> = match &tree {
            Tree::Live(live) => {
                let folders = live.ids().filter_map(|id| tree.folder(id));
                folders.map(Arc::new).collect()
            }
            Tree::Listed { listing, .. } => {
                let folders = listing.list(None, Some(Kind::Folder)).into_iter();
                let folders = folders.filter_map(|node| tree.folder(&node.id));
                folders.map(Arc::new).collect()
            }
        };
        folders.sort_by(|a, b| by_creation(a, b));
        Ok(Self {
            key: doc.key(),
            position: all.position,
            tree,
            folders: Arc::new(folders),
            folder: None,
            path: vec![],
            inside: Arc::default(),
            visible: Arc::default(),
            ready: false,
            moved: BTreeMap::new(),
        })
    }
    /// Take the changes. `None` asks to read the drive again.
    fn follow(mut self, followed: &Followed, catalog: &Catalog) -> Option<Self> {
        self.position = followed.position;
        let moved = std::mem::take(&mut self.moved);
        let touched = match &mut self.tree {
            Tree::Live(live) => {
                let rows = followed.links.iter().filter_map(|link| link.row.clone());
                let rows: Vec<Row> = rows.collect();
                let changed = moved.keys().map(String::as_str);
                live.follow(changed, &rows, |id| catalog.child(id))?
            }
            Tree::Listed {
                linked, revisions, ..
            } => {
                let moved = moved.iter().filter(|(id, _)| linked.contains(*id));
                let same = followed.links.is_empty()
                    && *revisions == followed.document.revisions
                    && moved.clone().all(|(_, other)| !other);
                if !same {
                    return None;
                }
                moved.map(|(id, _)| id.as_str().into()).collect()
            }
        };
        if touched.is_empty() {
            return Some(self);
        }
        let here = |node: &Node| node.parent_folder == self.folder;
        let was = |id: &String| touched.contains(id.as_str());
        let new = touched.iter().filter_map(|id| self.tree.node(id));
        let (folders, files): (Vec<_>, Vec<_>) = new.partition(|node| node.kind == Kind::Folder);
        if !folders.is_empty() || self.folders.iter().any(|folder| was(&folder.id)) {
            let mut all = Vec::clone(&self.folders);
            let mut inside = Vec::clone(&self.inside);
            all.retain(|folder| !was(&folder.id));
            inside.retain(|folder| !was(&folder.id));
            for folder in folders.iter().filter_map(|node| self.tree.folder(&node.id)) {
                let folder = Arc::new(folder);
                if here(&folder) {
                    let at = inside.binary_search_by(|other| by_folder_name(other, &folder));
                    inside.insert(at.unwrap_or_else(|at| at), folder.clone());
                }
                let at = all.binary_search_by(|other| by_creation(other, &folder));
                all.insert(at.unwrap_or_else(|at| at), folder);
            }
            self.folders = Arc::new(all);
            self.inside = Arc::new(inside);
        }
        let files: Vec<_> = files.iter().filter(|node| here(node)).collect();
        let shown = |item: &Arc<Item>| was(&item.key.document_id);
        if !files.is_empty() || self.visible.iter().any(shown) {
            let mut visible = Vec::clone(&self.visible);
            visible.retain(|item| !shown(item));
            for item in files.into_iter().filter_map(|node| catalog.tile(node)) {
                let at = visible.binary_search_by(|other| by_name(other, &item));
                visible.insert(at.unwrap_or_else(|at| at), item);
            }
            self.visible = Arc::new(visible);
        }
        Some(self)
    }
    fn open(&mut self, folder: Option<&str>, catalog: &Catalog) {
        if !self.ready || self.folder.as_deref() != folder {
            self.folder = folder.map(Into::into);
            self.ready = true;
            let nodes = self.tree.inside(folder);
            let mut inside: Vec<_> = nodes
                .iter()
                .filter_map(|node| self.tree.folder(&node.id).map(Arc::new))
                .collect();
            let mut visible: Vec<_> = nodes
                .iter()
                .filter(|node| node.kind == Kind::File)
                .filter_map(|node| catalog.tile(node))
                .collect();
            inside.sort_by_cached_key(|folder| (names::key(&folder.name), folder.id.clone()));
            let id = |item: &Item| item.key.document_id.clone();
            visible.sort_by_cached_key(|item| (names::key(&item.title), id(item)));
            self.inside = Arc::new(inside);
            self.visible = Arc::new(visible);
        }
        self.path.clear();
        let mut next = self.folder.clone();
        // Folders of a peer can contain each other.
        while let Some(id) = next.take()
            && !self.path.iter().any(|folder| folder.id == id)
            && let Some(folder) = self.tree.folder(&id)
        {
            next.clone_from(&folder.parent_folder);
            self.path.push(Arc::new(folder));
        }
        self.path.reverse();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::watched::Watched;
    use crate::{
        sharing::Change,
        workspace::{Command, Snapshot, Workspace},
    };
    use ph_runtime::{Config, Runtime};
    use ph_sdk::{Action, Client, Creation, DOCUMENT, Grant, Principal, Propagation, Subject};
    use serde_json::json;

    fn contents(catalog: &Catalog) -> String {
        let entries = catalog.entries.iter();
        let entries = entries.map(|(id, entry)| (id, &entry.item, &entry.child, entry.policy));
        let entries: Vec<_> = entries.collect();
        format!("{entries:#?}{:#?}{:#?}", catalog.documents, catalog.drives)
    }
    fn lists(data: &Snapshot) -> String {
        let folders = (&data.folders, &data.inside, &data.path);
        format!(
            "{:#?}{:#?}{:#?}{folders:#?}",
            data.documents, data.drives, data.visible
        )
    }

    #[tokio::test]
    async fn a_refresh_after_each_change_agrees_with_a_full_read() -> Result<()> {
        let mut ws = Workspace::open(Runtime::open(Config::in_memory()).await?).await?;
        ws.demo().await?;
        let mut events = ws.runtime.reactor().subscribe();
        let mut catalog = ws.catalog().await?;
        // Otherwise each edit would read everything again.
        assert!(catalog.groups.is_empty());
        let snapshot = ws.snapshot().await?;
        let sprint = snapshot.selected.unwrap().key();
        let folder = snapshot.folders[0].id.clone();
        let new = |model: &str| Command::New {
            model: model.into(),
            name: "Another".into(),
        };
        let member = "0x621037EF96f424D93698209A8f1103212d4821BD".to_owned();
        let changes = [
            Command::Rename(sprint.clone(), "Renamed".into()),
            Command::Execute(
                sprint.clone(),
                vec![Action::new("SET_GOAL", json!({"goal":"new"}))],
            ),
            Command::Folder("Folder".into()),
            Command::Move {
                id: sprint.document_id.clone(),
                folder: Some(folder),
            },
            Command::Duplicate(sprint.clone(), "Copy".into()),
            Command::Share(sprint.clone(), Change::Protect),
            new(ph_sdk::system_models::DRIVE),
            new(GROUP),
            Command::Delete(sprint),
        ];
        for change in changes {
            let name = format!("{change:?}");
            // The group is the selected document after `New`.
            let group = matches!(&change, Command::New { model, .. } if model == GROUP);
            ws.apply(change).await?;
            if group {
                let key = ws.prefs.selected.clone().unwrap();
                let change = Change::AddMember(member.clone());
                ws.apply(Command::Share(key, change)).await?;
            }
            catalog.receive(&mut events);
            let view = ws.runtime.client.read();
            catalog.refresh(&view).await?;
            let full = Catalog::read(&view).await?;
            // The drives have no new order while nothing comes or goes.
            catalog.sort_drives(&view).await?;
            assert_eq!(contents(&catalog), contents(&full), "{name}");
            let shown = ws.show(&mut catalog).await?;
            let full = ws.snapshot().await?;
            assert_eq!(lists(&shown), lists(&full), "{name}");
        }
        ws.close().await
    }

    #[tokio::test]
    async fn the_drives_have_the_order_of_connect() -> Result<()> {
        let mut ws = Workspace::open(Runtime::open(Config::in_memory()).await?).await?;
        let mut events = ws.runtime.reactor().subscribe();
        let mut catalog = ws.catalog().await?;
        let client = ws.runtime.client.clone();
        let mut names = async |ws: &Workspace| {
            catalog.receive(&mut events);
            catalog.refresh(&ws.runtime.client.read()).await?;
            let drives = catalog.drives.iter().map(|item| item.title.clone());
            anyhow::Ok(drives.collect::<Vec<_>>())
        };
        let mut models = ph_sdk::Registry::new();
        models.register(ph_sdk::system_models::drive()?)?;
        let server = ph_sdk::Client::new(ph_sdk::Reactor::memory(models)?);
        let old = server.create_named(ph_drive::DRIVE, "Of a server").await?;
        let mut keys = vec![];
        for name in ["First", "Second", "Third"] {
            keys.push(client.create_named(ph_drive::DRIVE, name).await?.key());
            assert_eq!(names(&ws).await?[0], name);
        }
        // While a window is open, a change leaves each drive at its place.
        ws.apply(Command::Rename(keys[0].clone(), "Oldest".into()))
            .await?;
        assert_eq!(names(&ws).await?, ["Third", "Second", "Oldest"]);
        // A new policy makes the catalog read everything, and it moves none.
        let plan = client.create_named(ph_examples::SPRINT, "Plan").await?;
        ws.apply(Command::Share(plan.key(), Change::Protect))
            .await?;
        assert_eq!(names(&ws).await?, ["Third", "Second", "Oldest"]);
        // The next start, or a drive that comes or goes, sorts them again.
        client.delete(&keys[2], ph_sdk::Propagation::Orphan).await?;
        assert_eq!(names(&ws).await?, ["Oldest", "Second"]);
        // The time of the arrival decides, and not the one of the operations.
        let (peer, id) = ("server", old.header.id.clone());
        let remote = ph_sync::Remote::drive(peer, "hub").only(vec![id.clone()]);
        ws.sync.register(&remote, None).await?;
        let (view, all) = (server.read(), Default::default());
        let rows = view.operations(&old.key(), &all).await?;
        let page = [ph_sync::Envelope::operations(peer, id, vec![], rows)];
        ws.sync.receive(ph_sync::Role::Request, peer, &page).await?;
        assert_eq!(names(&ws).await?, ["Of a server", "Oldest", "Second"]);
        ws.close().await
    }

    /// What the snapshot after each step reads in a drive of this size. The
    /// steps change files, folders, the place and the content.
    async fn costs(files: usize) -> Result<BTreeMap<&'static str, usize>> {
        let store = Watched::new(Arc::new(ph_store::MemoryStore::default()));
        let runtime = ph_runtime::Builder::new(Config::in_memory()).store(store.clone());
        let mut ws = Workspace::open(runtime.open().await?).await?;
        crate::measure::fill(&mut ws, files).await?;
        let mut events = ws.runtime.reactor().subscribe();
        let mut catalog = ws.catalog().await?;
        let mut last = ws.show(&mut catalog).await?;
        let (drive, first) = (last.prefs.drive.clone(), last.visible[4].key.clone());
        let id = first.document_id.clone();
        let mut costs = BTreeMap::new();
        for step in 0..12 {
            let folder = last.folders.first().map(|folder| folder.id.clone());
            let place = |folder| Command::Location {
                drive: drive.clone(),
                folder,
            };
            let (name, command) = match step {
                0 => ("folder", Command::Folder("Plans".into())),
                1 => ("root", place(None)),
                2 => (
                    "move",
                    Command::Move {
                        id: id.clone(),
                        folder,
                    },
                ),
                3 => ("open", place(folder)),
                4 => {
                    let (id, folder) = (id.clone(), None);
                    ("move back", Command::Move { id, folder })
                }
                5 => ("root again", place(None)),
                6 => {
                    let (id, name) = (id.clone(), "Document 00001".into());
                    ("rename", Command::RenameNode { id, name })
                }
                7 => {
                    let (id, name) = (id.clone(), "A copy".into());
                    ("copy", Command::Copy { id, name })
                }
                8 => {
                    let goal = Action::new("SET_GOAL", json!({"goal":"new"}));
                    ("edit", Command::Execute(first.clone(), vec![goal]))
                }
                9 => ("select", Command::Select(first.clone())),
                10 => ("back", place(None)),
                _ => {
                    let (id, delete) = (id.clone(), true);
                    ("remove", Command::RemoveNode { id, delete })
                }
            };
            ws.apply(command).await?;
            // A background task of the write can end a moment later.
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            catalog.receive(&mut events);
            store.take();
            catalog.refresh(&ws.runtime.client.read()).await?;
            let data = ws.show(&mut catalog).await?;
            costs.insert(name, store.take().read);
            assert_eq!(lists(&data), lists(&ws.snapshot().await?), "{name}");
            // Only the document and the drive are not the same ones in memory.
            let old: BTreeSet<_> = last.documents.iter().map(Arc::as_ptr).collect();
            let new = data
                .documents
                .iter()
                .filter(|item| !old.contains(&Arc::as_ptr(item)));
            assert!(new.count() <= 2, "{name}");
            if step < 4 {
                assert_eq!(data.documents.len(), files + 1, "{name}");
            }
            last = data;
        }
        assert_eq!(last.visible.len(), files);
        ws.close().await?;
        Ok(costs)
    }

    #[tokio::test]
    async fn no_snapshot_reads_more_in_a_large_drive() -> Result<()> {
        let small = costs(20).await?;
        let large = costs(120).await?;
        for (name, small) in &small {
            assert!(
                small.abs_diff(large[name]) <= 3,
                "{name}: {small} {large:?}"
            );
            assert!(*small < 60, "{name}: {small}");
        }
        Ok(())
    }

    /// The window waits for this work, so a start must not read the documents
    /// of a drive, but only a few small records of each one.
    #[tokio::test]
    async fn a_start_reads_no_document_of_a_large_drive() -> Result<()> {
        let mut costs = vec![];
        for (drives, closed, files) in [(0, 0, 20), (0, 0, 620), (1, 600, 20), (30, 1, 20)] {
            let store = Watched::new(Arc::new(ph_store::MemoryStore::default()));
            let runtime = ph_runtime::Builder::new(Config::in_memory()).store(store.clone());
            let mut ws = Workspace::open(runtime.open().await?).await?;
            for _ in 0..drives {
                crate::measure::fill(&mut ws, closed).await?;
            }
            crate::measure::fill(&mut ws, files).await?;
            ws.close().await?;
            // The cache of the runtime is empty after a start.
            let runtime = ph_runtime::Builder::new(Config::in_memory()).store(store.clone());
            let ws = Workspace::open(runtime.open().await?).await?;
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            store.take();
            store.take_reads();
            store.take_documents();
            store.take_heads();
            let start = crate::session::Start::read(&ws).await?;
            let documents = [store.take_documents(), store.take_heads()].concat();
            costs.push((store.take_reads(), store.take().read, documents.len()));
            assert_eq!(start.initial.visible.len(), files);
            let drives = start.initial.drives.iter();
            let drives: Vec<_> = drives.map(|drive| drive.key.storage_key()).collect();
            let only = documents.iter().all(|key| drives.contains(key));
            assert!(only, "{documents:?}");
            ws.close().await?;
        }
        let [small, large, other, many] = costs[..] else {
            unreachable!()
        };
        // Its times, its names, its readers and its place in the drive.
        assert_eq!(large.1 - small.1, 4 * 600, "{costs:?}");
        // One more page of each of the first three.
        assert!(large.0 - small.0 <= 3, "{costs:?}");
        assert_eq!(large.2, small.2, "{costs:?}");
        // A closed drive needs no places, but its picture and the place of its
        // last write in each of its scopes.
        assert!(other.1 - small.1 <= 3 * 600 + 9, "{costs:?}");
        assert_eq!(other.2, small.2 + 1, "{costs:?}");
        assert!(many.1 - small.1 <= 30 * (3 + 9), "{costs:?}");
        assert!(many.0 - small.0 <= 30 * 3, "{costs:?}");
        assert_eq!(many.2, small.2 + 30, "{costs:?}");
        assert!(small.0 < 40, "{costs:?}");
        Ok(())
    }

    #[tokio::test]
    async fn a_change_of_a_deleted_document_with_a_policy_reads_only_that() -> Result<()> {
        let store = Watched::new(Arc::new(ph_store::MemoryStore::default()));
        let runtime = ph_runtime::Builder::new(Config::in_memory()).store(store.clone());
        let mut ws = Workspace::open(runtime.open().await?).await?;
        crate::measure::fill(&mut ws, 40).await?;
        let client = ws.runtime.client.clone();
        let plan = client.create_named(ph_examples::SPRINT, "Plan").await?;
        ws.apply(Command::Share(plan.key(), Change::Protect))
            .await?;
        client.delete(&plan.key(), Propagation::Orphan).await?;
        let mut catalog = ws.catalog().await?;
        let before = contents(&catalog);
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        store.take();
        catalog.changed.insert(plan.header.id.clone());
        catalog.refresh(&client.read()).await?;
        let read = store.take().read;
        assert!(read < 10, "{read}");
        assert_eq!(contents(&catalog), before);
        ws.close().await
    }

    /// The files of an import into one drive, while the person works in
    /// another one.
    #[tokio::test]
    async fn a_question_about_another_drive_keeps_the_open_one() -> Result<()> {
        let store = Watched::new(Arc::new(ph_store::MemoryStore::default()));
        let runtime = ph_runtime::Builder::new(Config::in_memory()).store(store.clone());
        let mut ws = Workspace::open(runtime.open().await?).await?;
        crate::measure::fill(&mut ws, 200).await?;
        let mut events = ws.runtime.reactor().subscribe();
        let client = ws.runtime.client.clone();
        let other = client.create_named(ph_drive::DRIVE, "Other").await?.key();
        let mut catalog = ws.catalog().await?;
        let last = ws.show(&mut catalog).await?;
        let ask = |name: &str| Question {
            drive: other.clone(),
            folder: None,
            id: "new".into(),
            name: name.into(),
            model: ph_examples::SPRINT.into(),
            answer: tokio::sync::oneshot::channel().0,
        };
        for n in 0..4 {
            let name = format!("File {n}");
            // The open drive changes too, and its lists must follow.
            client
                .rename(&last.visible[n].key, &format!("Name {n}"))
                .await?;
            let space = client.drive(&other);
            space.create(ph_examples::SPRINT, &name, None).await?;
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            catalog.receive(&mut events);
            store.take();
            let view = client.read();
            catalog.refresh(&view).await?;
            assert!(catalog.has(&view, &ask(&name)).await?);
            assert!(!catalog.has(&view, &ask("Missing")).await?);
            let data = ws.show(&mut catalog).await?;
            let read = store.take().read;
            assert!(read < 100, "{read}");
            assert_eq!(lists(&data), lists(&ws.snapshot().await?));
        }
        ws.close().await
    }

    /// A member can read a group while a live document names it.
    #[tokio::test]
    async fn a_document_shows_and_hides_the_group_that_it_names() -> Result<()> {
        const MEMBER: &str = "0xa2";
        let runtime = Runtime::open(Config::in_memory()).await?;
        let owner: &Client = &runtime.client;
        let named = |name: &str| Creation {
            name: name.into(),
            ..Default::default()
        };
        let create = async |model: &str, name: &str| {
            let job = owner.create_protected(model, named(name)).await?;
            anyhow::Ok(job.document().await?.key())
        };
        let group = create(GROUP, "Team").await?;
        owner.roster(&group).add(MEMBER).await?;
        let view = owner.as_subject(Subject {
            address: Some(MEMBER.into()),
            key: None,
        });
        let mut events = owner.reactor().subscribe();
        let mut catalog = Catalog::read(&view).await?;
        let mut check = async |shown: bool, scopes: &str| {
            catalog.receive(&mut events);
            catalog.refresh(&view).await?;
            let full = Catalog::read(&view).await?;
            assert_eq!(contents(&catalog), contents(&full), "{scopes}");
            let group = catalog.entries.contains_key(&group.document_id);
            assert_eq!(group, shown, "{scopes}");
            anyhow::Ok(())
        };
        // Without `auth` the member cannot see which groups the policy names.
        for scopes in [&[GLOBAL, DOCUMENT, AUTH][..], &[GLOBAL, DOCUMENT]] {
            let name = scopes.join(" ");
            check(false, &name).await?;
            let doc = create(ph_examples::SPRINT, "Launch").await?;
            for scope in scopes {
                let team = Principal::Group(group.document_id.clone());
                let grant = Grant::read(&format!("team-{scope}"), team, scope);
                owner.sharing(&doc).set(grant).await?;
            }
            check(true, &name).await?;
            owner.delete(&doc, Propagation::Orphan).await?;
            check(false, &name).await?;
        }
        runtime.close().await
    }

    /// Each edit makes a snapshot, so its cost must depend neither on the size
    /// of the workspace nor on the length of the history.
    #[tokio::test]
    async fn a_snapshot_after_an_edit_reads_the_same_in_a_large_workspace() -> Result<()> {
        let goals = |count: usize| {
            let goal = |i| Action::new("SET_GOAL", json!({"goal": format!("Goal {i}")}));
            (0..count).map(goal).collect::<Vec<_>>()
        };
        let mut costs = vec![];
        for (documents, operations) in [(60, 120), (200, 120), (60, 600)] {
            let store = Watched::new(std::sync::Arc::new(ph_store::MemoryStore::default()));
            let builder = ph_runtime::Builder::new(Config::in_memory()).store(store.clone());
            let mut ws = Workspace::open(builder.open().await?).await?;
            ws.demo().await?;
            let key = ws.prefs.selected.clone().unwrap();
            let mut left = operations;
            while left > 0 {
                let next = left.min(100);
                ws.apply(Command::Execute(key.clone(), goals(next))).await?;
                left -= next;
            }
            let client = ws.runtime.client.clone();
            let have = client.read().find(&Default::default()).await?.len();
            for i in have..documents {
                let name = format!("Document {i}");
                client.create_named(ph_examples::LEDGER, &name).await?;
            }
            let mut events = ws.runtime.reactor().subscribe();
            let mut catalog = ws.catalog().await?;
            ws.apply(Command::Execute(key.clone(), goals(1))).await?;
            catalog.receive(&mut events);
            store.take();
            catalog.refresh(&client.read()).await?;
            let data = ws.show(&mut catalog).await?;
            assert_eq!(data.documents.len(), documents);
            assert_eq!(data.operations.len(), crate::workspace::PAGE);
            assert_eq!(data.operations[0].action.input["goal"], "Goal 0");
            costs.push(store.take().read);
            ws.close().await?;
        }
        assert_eq!(costs, [costs[0]; 3]);
        assert!(costs[0] < 200, "{costs:?}");
        Ok(())
    }
}
