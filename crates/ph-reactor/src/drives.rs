//! Read the nodes of a drive. A page reads the entries of its own nodes, so
//! its work does not grow with the drive, and no document of a file is read.
use crate::{
    Document, DocumentKey, DriveLayout, MAX_TRIES, View,
    index::{CARD, Card, DRIVE, Drive, NAME, NODE, ORDER, Part, group, order_prefix, part_of},
    index::{place, placed},
    over_limit,
};
use anyhow::{Context, Result};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use ph_drive::{Kind, Listing, Node, document_drive, numbered};
use ph_store::Keys;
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
    Listed(Listing, BTreeMap<String, Node>),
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
        let key = self.reactor.resolve(key).await?;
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
                    let (listing, records) = self.listed(&document, &visible).await?;
                    document = document.without_links();
                    Source::Listed(listing, records)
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
    async fn listed(
        &self,
        document: &Document,
        visible: &Visible<'_>,
    ) -> Result<(Listing, BTreeMap<String, Node>)> {
        let layout = DriveLayout::read(document)?;
        let files = layout.files().into_iter().map(str::to_owned).collect();
        let branch = &document.header.branch;
        let listing = layout.nodes(self.children(files, branch, visible).await?)?;
        Ok((listing, layout.into_records()))
    }

    /// What a listing needs from the documents that this reader may see.
    async fn children(
        &self,
        ids: BTreeSet<String>,
        branch: &str,
        visible: &Visible<'_>,
    ) -> Result<BTreeMap<String, ph_drive::Child>> {
        let ids = self.readable(ids, branch, visible).await?;
        let keys = ids.iter().map(|id| DocumentKey::new(id, branch));
        let keys: Vec<_> = keys.map(|key| key.storage_key()).collect();
        let keys: Vec<_> = keys.iter().map(String::as_str).collect();
        let mut cards = self.reactor.found::<Card>(CARD, &keys).await?;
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

    /// One node, without the others.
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
            Source::Listed(_, records) => {
                let ids = ids.iter().filter_map(|id| records.get(id));
                ids.cloned().collect()
            }
            Source::Parts(part) => {
                let ids = ids.into_iter();
                let ids = ids.filter(|id| ph_wire::validate_name(id).is_ok());
                let parts = self.parts(part, ids).await?.into_iter();
                let drive = &self.document.header.id;
                parts
                    .filter_map(|(id, part)| part.rows.declared(drive, &id))
                    .collect()
            }
        })
    }
    /// The nodes with these IDs, in the order of their IDs.
    pub async fn nodes(&self, ids: impl IntoIterator<Item = &str>) -> Result<Vec<Node>> {
        let ids: BTreeSet<_> = ids.into_iter().map(str::to_owned).collect();
        match &self.source {
            Source::Listed(listing, _) => Ok(ids
                .iter()
                .filter_map(|id| listing.get(id))
                .cloned()
                .collect()),
            Source::Parts(part) => {
                let ids = ids
                    .into_iter()
                    .filter(|id| ph_wire::validate_name(id).is_ok());
                let mut parts = self.parts(part, ids).await?;
                let files = parts.iter().filter(|(id, _)| {
                    let node = self.shown(&parts, id);
                    node.is_some_and(|node| node.kind == Kind::File)
                });
                let files: BTreeSet<_> = files.map(|(id, _)| id.clone()).collect();
                let branch = &self.document.header.branch;
                let readable = self.view.readable(files.clone(), branch, &self.visible);
                let readable = readable.await?;
                parts.retain(|id, _| !files.contains(id) || readable.contains(id));
                self.named(part, parts, readable).await
            }
        }
    }
    fn shown(&self, parts: &BTreeMap<String, Part>, id: &str) -> Option<Node> {
        parts.get(id)?.node(&self.document.header.id, id)
    }
    async fn parts(
        &self,
        part: &str,
        ids: impl Iterator<Item = String>,
    ) -> Result<BTreeMap<String, Part>> {
        let keys: Vec<_> = ids.map(|id| format!("{part}:{id}")).collect();
        let keys: Vec<_> = keys.iter().map(String::as_str).collect();
        let found = self.view.reactor.found::<Part>(NODE, &keys).await?;
        let start = part.len() + 1;
        let found = found.into_iter();
        Ok(found
            .map(|(key, (_, part))| (key[start..].to_owned(), part))
            .collect())
    }

    /// The nodes of these entries, with the numbers of equal names.
    async fn named(
        &self,
        part: &str,
        mut parts: BTreeMap<String, Part>,
        mut readable: BTreeSet<String>,
    ) -> Result<Vec<Node>> {
        let (drive, branch) = (&self.document.header.id, &self.document.header.branch);
        let mut nodes: Vec<_> = parts
            .keys()
            .filter_map(|id| self.shown(&parts, id))
            .collect();
        let model = &self.document.header.document_type;
        if model == document_drive::ID {
            return Ok(nodes);
        }
        let groups = nodes.iter().map(|node| {
            let group = group(node.parent_folder.as_deref(), &node.name);
            (group, node.id.clone())
        });
        let mut asked = BTreeMap::<_, Vec<_>>::new();
        for (group, id) in groups {
            asked.entry(group).or_default().push(id);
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
        let mut members = vec![BTreeSet::new(); ranges.len()];
        for (ranges, members) in ranges.chunks(256).zip(members.chunks_mut(256)) {
            let mut each = |index: usize, entry: ph_store::Entry| {
                let id = entry.key[ranges[index].start.len()..].to_owned();
                members[index].insert(id);
            };
            self.view.reactor.store().visit(ranges, &mut each).await?;
        }
        // A node that never met another one has no number.
        let shared = asked.into_values().zip(members);
        let shared: Vec<_> = shared.filter(|(_, members)| members.len() > 1).collect();
        if shared.is_empty() {
            return Ok(nodes);
        }
        let members: BTreeSet<_> = shared.iter().flat_map(|(_, members)| members).collect();
        let missing = members.iter().filter(|id| !parts.contains_key(**id));
        let missing: Vec<_> = missing.map(|id| (*id).clone()).collect();
        parts.extend(self.parts(part, missing.into_iter()).await?);
        parts.retain(|id, _| members.contains(id));
        let files = parts.iter().filter(|(_, part)| part.rows.is_file());
        let files: BTreeSet<_> = files.map(|(id, _)| id.clone()).collect();
        readable.retain(|id| files.contains(id));
        let others = files.difference(&readable).cloned().collect();
        let children = self.view.children(others, branch, &self.visible).await?;
        let mut children = children;
        let known = readable
            .iter()
            .map(|id| DocumentKey::new(id, branch).storage_key());
        let known: Vec<_> = known.collect();
        let known: Vec<_> = known.iter().map(String::as_str).collect();
        let mut cards = self.view.reactor.found::<Card>(CARD, &known).await?;
        for (id, key) in readable.iter().zip(known) {
            if let Some(child) = cards.remove(key).and_then(|(_, card)| card.child) {
                children.insert(id.clone(), child);
            }
        }
        let steps = parts.values().flat_map(|part| &part.rows.steps);
        let live = numbered(drive, ph_history::edges(model), steps, children);
        let ids: BTreeSet<_> = shared.into_iter().flat_map(|(ids, _)| ids).collect();
        for node in &mut nodes {
            if ids.contains(&node.id)
                && let Some(named) = live.node(&node.id)
            {
                node.name = named.name;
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
            Source::Listed(listing, _) => {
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
        let mut found = vec![];
        let mut after = page.after.clone();
        while found.len() <= page.limit {
            // Few files are hidden, so mostly one round is enough.
            let count = (page.limit + 1 - found.len()).clamp(16, 1024);
            let kinds = match page.kind {
                None => vec![Kind::File, Kind::Folder],
                Some(kind) => vec![kind],
            };
            let mut next = vec![];
            for kind in kinds {
                let prefix = order_prefix(part, page.folder, kind);
                let start = after
                    .as_ref()
                    .map(|after| format!("{prefix}{}", place(after.created, &after.id)));
                let store = self.view.reactor.store();
                let rows = store.scan(ORDER, &prefix, start.as_deref(), count as u32);
                for row in rows.await? {
                    next.push((entry(&row.key[prefix.len()..])?, kind));
                }
            }
            next.sort_by(|(a, _), (b, _)| a.cmp(b));
            let last = next.len() < count;
            next.truncate(count);
            after = next.last().map(|(place, _)| place.clone()).or(after);
            found.extend(self.shown_places(next).await?);
            if last {
                break;
            }
        }
        let more = found.len() > page.limit;
        found.truncate(page.limit);
        let next = found.last().filter(|_| more).cloned();
        let mut nodes = self.in_order(&found).await?;
        nodes.retain(|node| found.binary_search(&Place::of(node)).is_ok());
        Ok((nodes, next))
    }
    /// Leave out the files that the reader may not see.
    async fn shown_places(&self, places: Vec<(Place, Kind)>) -> Result<Vec<Place>> {
        let files = places.iter().filter(|(_, kind)| *kind == Kind::File);
        let files = files.map(|(place, _)| place.id.clone()).collect();
        let branch = &self.document.header.branch;
        let readable = self.view.readable(files, branch, &self.visible).await?;
        let places = places.into_iter();
        let places =
            places.filter(|(place, kind)| *kind == Kind::Folder || readable.contains(&place.id));
        Ok(places.map(|(place, _)| place).collect())
    }
    async fn in_order(&self, places: &[Place]) -> Result<Vec<Node>> {
        let mut nodes = self
            .nodes(places.iter().map(|place| place.id.as_str()))
            .await?;
        nodes.sort_by(|a, b| (a.created, &a.id).cmp(&(b.created, &b.id)));
        Ok(nodes)
    }

    /// The node and everything below it, in the order of TypeScript.
    pub async fn descendants(&self, root: &str) -> Result<Vec<Node>> {
        let part = match &self.source {
            Source::Parts(part) => part,
            Source::Listed(listing, _) => {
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
                let mut each = |index: usize, row: ph_store::Entry| {
                    let place = entry(&row.key[ranges[index].start.len()..]);
                    below.push(place.map(|place| (place, kinds[index])));
                };
                self.view.reactor.store().visit(&ranges, &mut each).await?;
            }
            let mut below = below.into_iter().collect::<Result<Vec<_>>>()?;
            below.retain(|(place, _)| !found.contains_key(&place.id));
            parents = vec![];
            for place in self.shown_places(below).await? {
                parents.push(place.id.clone());
                found.insert(place.id.clone(), place);
            }
        }
        let places: Vec<_> = found.into_values().collect();
        self.in_order(&places).await
    }

    /// All nodes.
    pub async fn listing(self) -> Result<Listing> {
        let part = match self.source {
            Source::Listed(listing, _) => return Ok(listing),
            Source::Parts(ref part) => part.clone(),
        };
        let rows = self
            .view
            .reactor
            .prefixed(NODE, &format!("{part}:"))
            .await?;
        let ids = rows.iter().map(|row| &row.key[part.len() + 1..]);
        Ok(self.nodes(ids).await?.into_iter().collect())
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
