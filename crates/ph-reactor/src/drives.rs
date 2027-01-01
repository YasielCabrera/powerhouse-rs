//! Read the nodes of a drive. A page reads the entries of its own nodes, so
//! its work does not grow with the drive, and no document of a file is read.
use crate::{
    Document, DocumentKey, DriveLayout, MAX_TRIES, View,
    index::{CARD, Card, DRIVE, Drive, NAME, NODE, ORDER, Part, Turns},
    index::{group, order_prefix, part_of},
    index::{place, placed},
    over_limit,
};
use anyhow::{Context, Result};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use ph_drive::{Child, Kind, Listing, Node, document_drive, numbered};
use ph_store::{Damage, Keys, Scan};
use ph_wire::{DOCUMENT, Fault, GLOBAL};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};

/// The place of a node in the order of TypeScript: when it entered the drive,
/// and its ID.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Place {
    pub created: i64,
    pub id: String,
}
impl Place {
    pub fn of(node: &Node) -> Self {
        Self {
            created: node.created,
            id: node.id.clone(),
        }
    }
    /// The text that a client sends back to get the next page.
    pub fn cursor(&self) -> String {
        URL_SAFE_NO_PAD.encode(json!([self.created, self.id]).to_string())
    }
    /// Read a cursor. `None` for no text, which asks for the first page.
    pub fn parse(cursor: &str) -> Result<Option<Self>> {
        if cursor.is_empty() {
            return Ok(None);
        }
        let bytes = URL_SAFE_NO_PAD.decode(cursor).ok();
        let place = bytes.and_then(|bytes| serde_json::from_slice(&bytes).ok());
        let place: Option<(i64, String)> = place;
        let place = place.filter(|(_, id)| ph_wire::validate_name(id).is_ok());
        let (created, id) =
            place.context(Fault::BAD_USER_INPUT.because("invalid paging cursor"))?;
        Ok(Some(Self { created, id }))
    }
}

/// Which nodes a page has.
#[derive(Clone, Debug, Default)]
pub struct Page<'a> {
    /// `None` is every folder, and `Some(None)` is the drive itself.
    pub folder: Option<Option<&'a str>>,
    pub kind: Option<Kind>,
    /// The last node of the page before. It does not have to exist any more.
    pub after: Option<Place>,
    pub limit: usize,
}

type Visible<'a> = Box<dyn Fn(&str) -> bool + Send + Sync + 'a>;

/// The nodes of a drive that a reader may see. A hidden file leaves no trace,
/// also not in the number of another name.
pub struct DrivePages<'a> {
    view: &'a View,
    /// The drive without its relationships and folders.
    pub document: Document,
    visible: Visible<'a>,
    source: Source,
}
enum Source {
    /// The hash of the drive in the entries of its nodes.
    Parts(String),
    /// Some rows of this drive change several nodes. It also has what the
    /// state of a document-drive declares.
    Listed {
        listing: Listing,
        records: BTreeMap<String, Node>,
        /// The files that the listing does not have, if a damaged record left
        /// out one of them. Usually it is empty.
        unread: BTreeSet<String>,
        /// The listing as if it had the unread files. Only their places are
        /// right, and they say which answers are not complete.
        whole: Listing,
    },
}

/// The start of the keys that follow all keys with this prefix.
fn end(prefix: &str) -> String {
    // Every prefix here ends with a colon.
    format!("{};", &prefix[..prefix.len() - 1])
}

impl View {
    /// Read a drive in pages. `visible` can hide more files than the
    /// permissions of their documents. `None` if the drive is hidden.
    pub async fn drive_pages<'a>(
        &'a self,
        key: &DocumentKey,
        visible: impl Fn(&str) -> bool + Send + Sync + 'a,
    ) -> Result<Option<DrivePages<'a>>> {
        let key = self.resolve(key).await?;
        let visible: Visible = Box::new(visible);
        for tries in 0..MAX_TRIES {
            let Some((mut document, links)) = self.read(&key, None, false).await? else {
                return Ok(None);
            };
            let name = key.storage_key();
            let (_, drive) = self.reactor.record::<Drive>(DRIVE, &name).await?;
            let declares = document.header.document_type == document_drive::ID;
            let shows = |scope| document.state.get(scope).is_some();
            let hidden = declares && !(shows(GLOBAL) && shows(DOCUMENT));
            let source = match drive.filter(|_| !hidden) {
                Some(drive) if drive.in_parts(links) => Source::Parts(part_of(&name)),
                // Another publication came between both reads.
                Some(drive) if drive.is_split() && tries < 8 => continue,
                _ => {
                    if !self.reactor.link(&mut document, links).await? {
                        continue;
                    }
                    let source = self.listed(&document, &visible).await?;
                    document = document.without_links();
                    source
                }
            };
            return Ok(Some(DrivePages {
                view: self,
                document,
                visible,
                source,
            }));
        }
        Err(over_limit())
    }

    /// The nodes from all rows of a drive.
    async fn listed(&self, document: &Document, visible: &Visible<'_>) -> Result<Source> {
        let layout = DriveLayout::read(document)?;
        let files: BTreeSet<_> = layout.files().into_iter().map(str::to_owned).collect();
        let branch = &document.header.branch;
        let all = self.clone().complete();
        let (children, unread) = match all.children(files.clone(), branch, visible).await {
            Err(error) if !self.complete && crate::damage(&error).is_some() => {
                let children = self.children(files.clone(), branch, visible).await?;
                let left = files.into_iter().filter(|id| !children.contains_key(id));
                let left = left.collect();
                (children, left)
            }
            children => (children?, BTreeSet::new()),
        };
        let whole = if unread.is_empty() {
            Listing::default()
        } else {
            let unread = unread.iter().map(|id| (id.clone(), Child::default()));
            layout.nodes(children.clone().into_iter().chain(unread).collect())?
        };
        Ok(Source::Listed {
            listing: layout.nodes(children)?,
            records: layout.into_records(),
            unread,
            whole,
        })
    }

    /// What a listing needs from the documents that this reader may see.
    async fn children(
        &self,
        ids: BTreeSet<String>,
        branch: &str,
        visible: &Visible<'_>,
    ) -> Result<BTreeMap<String, Child>> {
        let ids = self.readable(ids, branch, visible).await?;
        let keys = ids.iter().map(|id| DocumentKey::new(id, branch));
        let keys: Vec<_> = keys.map(|key| key.storage_key()).collect();
        let keys: Vec<_> = keys.iter().map(String::as_str).collect();
        let mut cards = self.found_small::<Card>(CARD, &keys).await?;
        let children = ids.into_iter().zip(keys).filter_map(|(id, key)| {
            let child = cards.remove(key)?.1.child?;
            Some((id, child))
        });
        Ok(children.collect())
    }

    /// The documents among these that the reader may see.
    async fn readable(
        &self,
        ids: BTreeSet<String>,
        branch: &str,
        visible: &Visible<'_>,
    ) -> Result<BTreeSet<String>> {
        let ids = ids.into_iter().filter(|id| visible(id));
        let keys: Vec<_> = ids.map(|id| DocumentKey::new(id, branch)).collect();
        let readable = self.may_read(&keys).await?;
        Ok(readable.into_iter().map(|key| key.document_id).collect())
    }
}

impl DrivePages<'_> {
    pub fn key(&self) -> DocumentKey {
        self.document.key()
    }

    /// One node, without the others. A damaged one is an error, and so it is in
    /// all other answers about certain nodes.
    pub async fn node(&self, id: &str) -> Result<Option<Node>> {
        Ok(self.nodes([id]).await?.pop())
    }
    /// What the state of a document-drive declares about a node, also about a
    /// file without a relationship or without a document.
    pub async fn declared(&self, id: &str) -> Result<Option<Node>> {
        Ok(self.records([id.to_owned()].into()).await?.pop())
    }
    async fn records(&self, ids: BTreeSet<String>) -> Result<Vec<Node>> {
        Ok(match &self.source {
            Source::Listed { records, .. } => {
                let ids = ids.iter().filter_map(|id| records.get(id));
                ids.cloned().collect()
            }
            Source::Parts(part) => {
                let ids = ids.into_iter();
                let ids = ids.filter(|id| ph_wire::validate_name(id).is_ok());
                let view = self.view.clone().complete();
                let parts = self.parts(&view, part, ids).await?.into_iter();
                let drive = &self.document.header.id;
                parts
                    .filter_map(|(id, part)| part.rows.declared(drive, &id))
                    .collect()
            }
        })
    }
    /// The nodes with these IDs, in the order of their IDs.
    pub async fn nodes(&self, ids: impl IntoIterator<Item = &str>) -> Result<Vec<Node>> {
        self.nodes_for(&self.view.clone().complete(), ids).await
    }
    /// `view` decides about the damaged ones.
    async fn nodes_for(
        &self,
        view: &View,
        ids: impl IntoIterator<Item = &str>,
    ) -> Result<Vec<Node>> {
        let ids: BTreeSet<_> = ids.into_iter().map(str::to_owned).collect();
        match &self.source {
            Source::Listed {
                listing, unread, ..
            } => {
                let found = ids.iter().filter_map(|id| listing.get(id));
                let found = found.cloned().collect();
                if view.complete {
                    self.check(view, ids.intersection(unread).cloned()).await?;
                }
                Ok(found)
            }
            Source::Parts(part) => {
                let ids = ids
                    .into_iter()
                    .filter(|id| ph_wire::validate_name(id).is_ok());
                let mut parts = self.parts(view, part, ids).await?;
                let files = BTreeSet::new();
                let readable = self.retain_readable(view, &mut parts, files).await?;
                self.named(part, &parts, readable).await
            }
        }
    }
    /// An error if one of these files that a listing left out is damaged.
    async fn check(&self, view: &View, ids: impl Iterator<Item = String>) -> Result<()> {
        let ids: BTreeSet<_> = ids.collect();
        if !ids.is_empty() {
            let branch = &self.document.header.branch;
            view.children(ids, branch, &self.visible).await?;
        }
        Ok(())
    }
    fn shown(&self, parts: &BTreeMap<String, Part>, id: &str) -> Option<Node> {
        parts.get(id)?.node(&self.document.header.id, id)
    }
    async fn parts(
        &self,
        view: &View,
        part: &str,
        ids: impl Iterator<Item = String>,
    ) -> Result<BTreeMap<String, Part>> {
        let (parts, damaged) = self.parts_around(part, ids).await?;
        for damage in damaged {
            view.leave_out(damage)?;
        }
        Ok(parts)
    }
    /// The same for a caller that decides about the damaged ones.
    async fn parts_around(
        &self,
        part: &str,
        ids: impl Iterator<Item = String>,
    ) -> Result<(BTreeMap<String, Part>, Vec<Damage>)> {
        let keys: Vec<_> = ids.map(|id| format!("{part}:{id}")).collect();
        let keys: Vec<_> = keys.iter().map(String::as_str).collect();
        let (found, damaged) = self.view.found_around::<Part>(NODE, &keys).await?;
        let start = part.len() + 1;
        let found = found.into_iter();
        let parts = found.map(|(key, (_, part))| (key[start..].to_owned(), part));
        Ok((parts.collect(), damaged))
    }
    /// Those that the reader may see: each folder, and the files among `files`
    /// and `parts` whose document they may read. Files that they may not see
    /// leave `parts`. Read `parts` before this decision, so that nobody gets the
    /// entry of a file from after they lost the permission.
    async fn retain_readable(
        &self,
        view: &View,
        parts: &mut BTreeMap<String, Part>,
        mut files: BTreeSet<String>,
    ) -> Result<BTreeSet<String>> {
        let is_file = |id: &str| {
            let node = self.shown(parts, id);
            node.is_some_and(|node| node.kind == Kind::File)
        };
        files.extend(parts.keys().filter(|id| is_file(id)).cloned());
        let branch = &self.document.header.branch;
        let readable = view.readable(files.clone(), branch, &self.visible).await?;
        parts.retain(|id, _| !files.contains(id) || readable.contains(id));
        Ok(readable)
    }

    /// The nodes of these entries, with the numbers of equal names.
    async fn named(
        &self,
        part: &str,
        parts: &BTreeMap<String, Part>,
        mut readable: BTreeSet<String>,
    ) -> Result<Vec<Node>> {
        let nodes = parts.keys().filter_map(|id| self.shown(parts, id));
        let mut nodes: Vec<_> = nodes.collect();
        if self.document.header.document_type == document_drive::ID {
            return Ok(nodes);
        }
        let mut asked = BTreeMap::<_, Vec<_>>::new();
        for node in &mut nodes {
            let group = group(node.parent_folder.as_deref(), &node.name);
            asked.entry(group).or_default().push(node);
        }
        let ranges = asked.keys().map(|group| {
            let start = format!("{part}:{group}:");
            Keys {
                namespace: NAME,
                end: end(&start),
                start,
            }
        });
        let ranges: Vec<_> = ranges.collect();
        let members = self.view.ranges(&ranges).await?;
        let members = members.into_iter().zip(&ranges).map(|(rows, range)| {
            // A node that never met another one has no number.
            let met = rows.len() > 1;
            // A damaged one has no number, like a hidden one.
            let rows = rows.into_iter().filter(|_| met).filter_map(|(key, value)| {
                let id = key[range.start.len()..].to_owned();
                Some((id, serde_json::from_value::<Turns>(value?).ok()?))
            });
            rows.collect::<BTreeMap<_, _>>()
        });
        let shared = asked.into_values().zip(members);
        let shared = shared.filter(|(_, members)| members.len() > 1);
        let mut shared: Vec<_> = shared.collect();
        // Mostly the files have no rules, and one decision is for all of them.
        let (mut guarded, mut others) = (BTreeSet::new(), vec![]);
        for (id, turns) in shared.iter().flat_map(|(_, members)| members) {
            match turns.guarded {
                _ if turns.file.is_empty() || readable.contains(id) => {}
                true => drop(guarded.insert(id.clone())),
                false => others.push(id.clone()),
            }
        }
        if !guarded.is_empty() {
            let branch = &self.document.header.branch;
            let guarded = self.view.readable(guarded, branch, &self.visible);
            readable.extend(guarded.await?);
        }
        if !others.is_empty() && self.view.reads_unguarded().await? {
            let others = others.into_iter();
            readable.extend(others.filter(|id| (self.visible)(id) && self.view.permitted(id)));
        }
        for (nodes, members) in &mut shared {
            let members = members.iter().map(|(id, turns)| {
                let file = !turns.file.is_empty() && readable.contains(id);
                let turns = if file { &turns.file } else { &turns.always };
                (id.as_str(), turns.as_slice())
            });
            let mut names = numbered(members);
            for node in nodes {
                if let Some(name) = names.remove(node.id.as_str()) {
                    node.name = name;
                }
            }
        }
        Ok(nodes)
    }

    /// One page in the order of TypeScript, and the place that the next page
    /// starts after. A node that moves or goes away during the read is not in
    /// this page, and changes no place.
    pub async fn page(&self, page: &Page<'_>) -> Result<(Vec<Node>, Option<Place>)> {
        let part = match &self.source {
            Source::Parts(part) => part,
            Source::Listed { listing, .. } => {
                let nodes = listing.list(page.folder, page.kind);
                let mut nodes = nodes
                    .into_iter()
                    .filter(|node| page.after.as_ref().is_none_or(|p| Place::of(node) > *p));
                let found: Vec<_> = nodes.by_ref().take(page.limit).cloned().collect();
                let last = found.last().filter(|_| nodes.next().is_some());
                let next = last.map(Place::of);
                return Ok((found, next));
            }
        };
        // The entries come before the decision who may see them. So one decision
        // is enough for a page of one round.
        let (mut found, mut damaged) = (vec![], vec![]);
        let (mut parts, mut readable) = (BTreeMap::new(), BTreeSet::new());
        let mut after = page.after.clone();
        let mut rounds = 0;
        while found.len() <= page.limit {
            rounds += 1;
            // Few files are hidden, so mostly one round is enough.
            let count = (page.limit + 1 - found.len()).clamp(16, 1024);
            let kinds = match page.kind {
                None => vec![Kind::File, Kind::Folder],
                Some(kind) => vec![kind],
            };
            let prefixes = kinds.iter().map(|kind| {
                let prefix = order_prefix(part, page.folder, *kind);
                let place = after
                    .as_ref()
                    .map(|after| format!("{prefix}{}", place(after.created, &after.id)));
                (prefix, place)
            });
            let prefixes: Vec<_> = prefixes.collect();
            let scans = prefixes.iter().map(|(prefix, after)| Scan {
                namespace: ORDER,
                prefix,
                after: after.as_deref(),
            });
            let scans: Vec<_> = scans.collect();
            let pages = self.view.reactor.scans_sound(&scans, count as u32).await?;
            let mut next = vec![];
            for ((rows, (prefix, _)), kind) in pages.into_iter().zip(&prefixes).zip(kinds) {
                // The key alone gives the place.
                let damaged = rows.damaged.iter().map(|row| &row.key);
                for key in damaged.chain(rows.entries.iter().map(|row| &row.key)) {
                    next.push((entry(&key[prefix.len()..])?, kind));
                }
            }
            next.sort_by(|(a, _), (b, _)| a.cmp(b));
            let last = next.len() < count;
            next.truncate(count);
            after = next.last().map(|(place, _)| place.clone()).or(after);
            let ids = next.iter().map(|(place, _)| place.id.clone());
            let (mut new, unread) = self.parts_around(part, ids).await?;
            let files = next.iter().filter(|(_, kind)| *kind == Kind::File);
            let files = files.map(|(place, _)| place.id.clone()).collect();
            let shown = self.retain_readable(self.view, &mut new, files).await?;
            let places = next.into_iter();
            let places =
                places.filter(|(place, kind)| *kind == Kind::Folder || shown.contains(&place.id));
            found.extend(places.map(|(place, _)| place));
            damaged.extend(unread);
            parts.extend(new);
            readable.extend(shown);
            if last {
                break;
            }
        }
        let more = found.len() > page.limit;
        found.truncate(page.limit);
        let next = found.last().filter(|_| more).cloned();
        let ids: BTreeSet<_> = found.iter().map(|place| &*place.id).collect();
        // Nobody hears of the damage of a file that they may not see.
        for damage in damaged {
            if ids.contains(&damage.key[part.len() + 1..]) {
                self.view.leave_out(damage)?;
            }
        }
        parts.retain(|id, _| ids.contains(&**id));
        if rounds > 1 {
            // A permission can end between two rounds. The place still counts.
            let files = BTreeSet::new();
            readable = self.retain_readable(self.view, &mut parts, files).await?;
        }
        let mut nodes = self.named(part, &parts, readable).await?;
        nodes.retain(|node| found.binary_search(&Place::of(node)).is_ok());
        nodes.sort_by(|a, b| (a.created, &a.id).cmp(&(b.created, &b.id)));
        Ok((nodes, next))
    }
    /// Leave out the files that the reader may not see.
    async fn shown_places(&self, view: &View, places: Vec<(Place, Kind)>) -> Result<Vec<Place>> {
        let files = places.iter().filter(|(_, kind)| *kind == Kind::File);
        let files = files.map(|(place, _)| place.id.clone()).collect();
        let branch = &self.document.header.branch;
        let readable = view.readable(files, branch, &self.visible).await?;
        let places = places.into_iter();
        let places =
            places.filter(|(place, kind)| *kind == Kind::Folder || readable.contains(&place.id));
        Ok(places.map(|(place, _)| place).collect())
    }
    async fn in_order(&self, view: &View, places: &[Place]) -> Result<Vec<Node>> {
        let ids = places.iter().map(|place| place.id.as_str());
        let mut nodes = self.nodes_for(view, ids).await?;
        nodes.sort_by(|a, b| (a.created, &a.id).cmp(&(b.created, &b.id)));
        Ok(nodes)
    }

    /// The node and everything below it, in the order of TypeScript. Commands on
    /// all of them use this, so a damaged one is an error.
    pub async fn descendants(&self, root: &str) -> Result<Vec<Node>> {
        let view = self.view.clone().complete();
        let part = match &self.source {
            Source::Parts(part) => part,
            Source::Listed {
                listing,
                unread,
                whole,
                ..
            } => {
                let below = whole.descendants(root).into_iter();
                let below = below.map(|node| node.id.clone());
                let below = below.filter(|id| unread.contains(id));
                self.check(&view, below).await?;
                let mut nodes: Vec<_> = listing.descendants(root).into_iter().cloned().collect();
                nodes.sort_by(|a, b| (a.created, &a.id).cmp(&(b.created, &b.id)));
                return Ok(nodes);
            }
        };
        let Some(node) = self.node(root).await? else {
            return Ok(vec![]);
        };
        // As in TypeScript, an edit can also name a file as the parent.
        let mut found = BTreeMap::from([(node.id.clone(), Place::of(&node))]);
        let mut parents = vec![node.id];
        while !parents.is_empty() {
            let mut below = vec![];
            for parents in parents.chunks(128) {
                let ranges = parents.iter().flat_map(|parent| {
                    [Kind::File, Kind::Folder].map(|kind| {
                        let start = order_prefix(part, Some(Some(parent)), kind);
                        let end = end(&start);
                        (
                            kind,
                            Keys {
                                namespace: ORDER,
                                start,
                                end,
                            },
                        )
                    })
                });
                let (kinds, ranges): (Vec<_>, Vec<_>) = ranges.unzip();
                let rows = view.ranges(&ranges).await?;
                for ((rows, range), kind) in rows.into_iter().zip(&ranges).zip(kinds) {
                    for (key, _) in rows {
                        below.push((entry(&key[range.start.len()..])?, kind));
                    }
                }
            }
            below.retain(|(place, _)| !found.contains_key(&place.id));
            parents = vec![];
            for place in self.shown_places(&view, below).await? {
                parents.push(place.id.clone());
                found.insert(place.id.clone(), place);
            }
        }
        let places: Vec<_> = found.into_values().collect();
        self.in_order(&view, &places).await
    }

    /// All nodes.
    pub async fn listing(self) -> Result<Listing> {
        let part = match self.source {
            Source::Listed { listing, .. } => return Ok(listing),
            Source::Parts(ref part) => part.clone(),
        };
        let prefix = format!("{part}:");
        let (rows, damaged) = self.view.reactor.prefixed_around(NODE, &prefix).await?;
        for damage in damaged {
            self.view.leave_out(damage)?;
        }
        let ids = rows.iter().map(|row| &row.key[prefix.len()..]);
        let nodes = self.nodes_for(self.view, ids).await?;
        Ok(nodes.into_iter().collect())
    }

    /// Plans commands about these nodes without the others. It also knows the
    /// folders around `parent`, which a move needs.
    pub async fn layout(&self, ids: &[&str], parent: Option<&str>) -> Result<DriveLayout> {
        let mut nodes = BTreeMap::new();
        for node in self.nodes(ids.iter().copied()).await? {
            nodes.insert(node.id.clone(), node);
        }
        let mut next = parent.map(str::to_owned);
        let mut seen = BTreeSet::new();
        while let Some(id) = next.filter(|id| seen.insert(id.clone())) {
            let node = match nodes.get(&id) {
                Some(node) => Some(node.clone()),
                None => self.node(&id).await?,
            };
            next = node.as_ref().and_then(|node| node.parent_folder.clone());
            nodes.extend(node.map(|node| (id, node)));
        }
        // The drive can declare a file that no relationship confirms.
        let ids = ids.iter().map(|id| (*id).to_owned());
        let ids = ids.chain(nodes.keys().cloned()).collect();
        self.plan(ids, nodes.into_values()).await
    }
    /// As `layout`, for a caller that has the nodes.
    pub async fn planned(&self, nodes: impl IntoIterator<Item = Node>) -> Result<DriveLayout> {
        let nodes: Vec<_> = nodes.into_iter().collect();
        let ids = nodes.iter().map(|node| node.id.clone()).collect();
        self.plan(ids, nodes).await
    }
    async fn plan(
        &self,
        ids: BTreeSet<String>,
        nodes: impl IntoIterator<Item = Node>,
    ) -> Result<DriveLayout> {
        let model = &self.document.header.document_type;
        let layout = DriveLayout::from_parts(self.key(), model, None)?;
        let layout = layout.with_records(self.records(ids).await?);
        Ok(layout.with_nodes(nodes))
    }
}

fn entry(place: &str) -> Result<Place> {
    let (created, id) = placed(place).context("invalid order of a drive")?;
    Ok(Place {
        created,
        id: id.to_owned(),
    })
}
