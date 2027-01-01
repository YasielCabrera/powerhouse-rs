//! A page of a drive or of a search reads only what it shows. These tests
//! compare the pages with the complete drive, and count the reads.
use crate::watched;
use anyhow::{Context, Result, ensure};
use ph_drive::{Kind, Listing, Node};
use ph_policy::referenced_group_ids;
use ph_reactor::{
    Action, Config, Creation, DocumentKey, DriveLayout, DrivePages, Filter, Listed, MemoryStore,
    Page, Place, Reactor, Shown, Store, Subject, View, Window,
};
use ph_signing::Identity;
use ph_store::Commit;
use ph_wire::{AUTH, DOCUMENT, Fault, GLOBAL, Relationship, millis_iso, parse_millis, timestamp};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
};
use watched::{Pause, Watched};

const DRIVE: &str = ph_system_models::DRIVE;
const TREE: &str = ph_system_models::document_drive::ID;
const FILE: &str = ph_examples::SPRINT;
const CHILD: &str = ph_drive::CHILD;

fn open(store: Arc<dyn Store>) -> Result<Reactor> {
    open_as(store, Identity::ephemeral())
}
fn open_as(store: Arc<dyn Store>, identity: Identity) -> Result<Reactor> {
    let mut registry = ph_examples::registry()?;
    ph_system_models::register(&mut registry)?;
    if registry.latest(TREE).is_none() {
        registry.register(ph_system_models::document_drive::model()?)?;
    }
    let builder = Reactor::builder(registry).store(store);
    builder.identity(identity).build()
}
async fn create(r: &Reactor, kind: &str, name: &str) -> Result<DocumentKey> {
    let options = Creation {
        name: name.into(),
        ..Default::default()
    };
    Ok(r.create(kind, options).await?.document().await?.key())
}
async fn send(r: &Reactor, key: &DocumentKey, actions: Vec<Action>) -> Result<()> {
    let job = r.submit(key, actions).await?.readable().await?;
    job.ensure_applied()
}

/// The nodes from all documents of the drive.
async fn complete(view: &View, drive: &DocumentKey, hidden: &str) -> Result<Listing> {
    let layout = DriveLayout::read(&view.require(drive).await?)?;
    let mut children = BTreeMap::new();
    for id in layout.files().into_iter().filter(|id| *id != hidden) {
        let key = DocumentKey::new(id, &drive.branch);
        if let Some(file) = view.bare(&key, true).await? {
            children.insert(id.to_owned(), file.child()?);
        }
    }
    layout.nodes(children)
}
fn all(nodes: Vec<&Node>) -> Vec<Node> {
    nodes.into_iter().cloned().collect()
}
async fn walk(drive: &DrivePages<'_>, page: Page<'_>) -> Result<Vec<Node>> {
    let (mut page, mut found) = (page, vec![]);
    loop {
        let (nodes, next) = drive.page(&page).await?;
        assert!(nodes.len() <= page.limit && (next.is_none() || nodes.len() == page.limit));
        assert!(next.is_none() || next == nodes.last().map(Place::of));
        found.extend(nodes);
        if next.is_none() {
            return Ok(found);
        }
        page.after = next;
    }
}
pub(crate) async fn compare(r: &Reactor, drive: &DocumentKey, hidden: &str) -> Result<Listing> {
    let view = r.local();
    let expected = complete(&view, drive, hidden).await?;
    let nodes = all(expected.list(None, None));
    let open = || async {
        let pages = view.drive_pages(drive, |id| id != hidden).await?;
        pages.context("missing drive")
    };
    let pages = open().await?;
    let listed = open().await?.listing().await?;
    assert_eq!(all(listed.list(None, None)), nodes);
    assert!(pages.node(hidden).await?.is_none());
    let mut folders = vec![None];
    for node in &nodes {
        assert_eq!(pages.node(&node.id).await?.as_ref(), Some(node));
        folders.push(Some(node.id.as_str()));
    }
    let folders = folders.into_iter().map(Some).chain([None]);
    for folder in folders {
        for kind in [None, Some(Kind::File), Some(Kind::Folder)] {
            let page = Page {
                folder,
                kind,
                after: None,
                limit: 3,
            };
            assert_eq!(walk(&pages, page).await?, all(expected.list(folder, kind)));
        }
    }
    for node in &nodes {
        let mut below = all(expected.descendants(&node.id));
        below.sort_by(|a, b| (a.created, &a.id).cmp(&(b.created, &b.id)));
        assert_eq!(pages.descendants(&node.id).await?, below);
    }
    Ok(expected)
}

/// Edits of a drive in no special order.
struct Editor {
    random: u64,
    now: i64,
    drive: DocumentKey,
    model: &'static str,
    files: Vec<DocumentKey>,
    /// The edits of a document-drive that a later one can undo.
    sent: Vec<String>,
}
impl Editor {
    fn next(&mut self, end: u64) -> u64 {
        self.random = self
            .random
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1);
        (self.random >> 33) % end
    }
    fn stamp(&mut self, mut action: Action) -> Result<Action> {
        // Some edits arrive late, and then everything after them replays.
        self.now += 10;
        let late = if self.next(8) == 0 { 25 } else { 0 };
        action.timestamp_utc_ms = millis_iso(self.now - late)?;
        Ok(action)
    }
    fn link(&self, kind: &str, id: &str, folder: Option<&str>) -> Action {
        let link = Relationship::new(&self.drive, id, CHILD);
        let link = link.metadata(ph_drive::metadata(FILE, folder));
        link.action(&format!("{kind}_RELATIONSHIP"))
    }
    async fn edit(&mut self, r: &Reactor) -> Result<()> {
        let name = ["Notes", "Notes (2)", "Plan"][self.next(3) as usize];
        let id = format!("folder-{}", self.next(5));
        let folder = match self.next(4) {
            0 => None,
            n => Some(format!("folder-{n}")),
        };
        let folder = folder.as_deref();
        let count = self.files.len() as u64;
        let file = self.next(count) as usize;
        let file = self.files[file].clone();
        let file_id = file.document_id.clone();
        let declares = self.model == TREE;
        let step = self.next(10);
        let drive = self.drive.clone();
        let (key, actions) = match step {
            _ if declares && !self.sent.is_empty() && self.next(6) == 0 => {
                let count = self.sent.len() as u64;
                let target = self.next(count) as usize;
                let target = self.sent[target].clone();
                (
                    drive,
                    vec![Action::new("RETRACT", json!({"target":target}))],
                )
            }
            3 if declares && self.next(2) == 0 => {
                let input = json!({"srcFolder":id,"targetParentFolder":folder});
                (drive, vec![Action::new("MOVE_NODE", input)])
            }
            2 if declares && self.next(3) == 0 => {
                let input = json!({"srcId":"folder-1","targetId":id,"targetParentFolder":folder});
                (drive, vec![Action::new("COPY_NODE", input)])
            }
            0 | 1 if declares => {
                let input = json!({"id":id,"name":name,"parentFolder":folder});
                (drive, vec![Action::new("ADD_FOLDER", input)])
            }
            2 if declares => {
                let input = json!({"id":id,"name":name});
                (drive, vec![Action::new("UPDATE_NODE", input)])
            }
            3 if declares => (drive, vec![Action::new("DELETE_NODE", json!({"id":id}))]),
            0 | 1 => (drive, vec![ph_drive::add_folder(&id, name, folder)]),
            2 => {
                let action = ph_drive::update_folder(&id, Some(name), Some(folder));
                (drive, vec![action])
            }
            3 => (drive, vec![ph_drive::remove_folder(&id)]),
            4 => (file, vec![Action::new("SET_NAME", json!({"name":name}))]),
            5 if self.next(4) == 0 => {
                let input = json!({"documentId":file_id});
                let delete = Action::scoped(DOCUMENT, "DELETE_DOCUMENT", input);
                (file, vec![delete])
            }
            6 => (drive, vec![self.link("REMOVE", &file_id, None)]),
            7 => {
                let moved = [("REMOVE", None), ("ADD", folder)];
                let moved = moved.map(|(kind, folder)| self.link(kind, &file_id, folder));
                (drive, moved.into())
            }
            _ => {
                let mut actions = vec![self.link("ADD", &file_id, folder)];
                if declares {
                    let input = json!({"id":file_id,"name":name,"documentType":FILE,
                        "parentFolder":folder});
                    actions.push(Action::new("ADD_FILE", input));
                }
                (drive, actions)
            }
        };
        let actions = actions.into_iter().map(|action| self.stamp(action));
        let actions = actions.collect::<Result<Vec<_>>>()?;
        if key == self.drive {
            let content = actions.iter().filter(|action| action.scope == GLOBAL);
            self.sent.extend(content.map(|action| action.id.clone()));
        }
        // An edit of a node that is gone is refused, and changes nothing.
        let undo = actions[0].kind == "RETRACT";
        match r.submit(&key, actions).await?.readable().await {
            // A file can be deleted already.
            Err(error) if !Fault::DOCUMENT_DELETED.caused(&error) => {
                // An edit can be undone only once.
                ensure!(undo, error);
            }
            _ => (),
        }
        Ok(())
    }
}

async fn edits_keep_the_pages(model: &'static str, seed: u64) -> Result<()> {
    let store = Arc::new(MemoryStore::default());
    let mut r = open(store.clone())?;
    let drive = create(&r, model, "Drive").await?;
    let mut files = vec![];
    for name in ["Notes", "Notes", "Plan", "Notes (2)", "Other", "Notes"] {
        files.push(create(&r, FILE, name).await?);
    }
    let mut editor = Editor {
        random: seed,
        now: parse_millis(&timestamp())? + 1000,
        drive: drive.clone(),
        model,
        files: files.clone(),
        sent: vec![],
    };
    for step in 0..60 {
        // A server that starts again does not have the nodes in memory.
        if step == 30 {
            r = open(store.clone())?;
        }
        editor.edit(&r).await?;
        if step % 6 == 5 {
            let replayed = r.replay(&drive).await?.document;
            assert_eq!(r.local().require(&drive).await?, replayed);
            compare(&r, &drive, "").await?;
            compare(&r, &drive, &files[0].document_id).await?;
        }
    }
    r.check().await?.passed()?;
    // Another process reads the same, also after it wrote every entry again.
    let again = open(Arc::new(MemoryStore::resume(store.export().await?)?))?;
    let before = compare(&again, &drive, "").await?;
    again.rebuild_all().await?;
    let after = compare(&again, &drive, "").await?;
    assert_eq!(all(before.list(None, None)), all(after.list(None, None)));
    again.check().await?.passed()
}
#[tokio::test]
async fn the_pages_of_a_drive_equal_all_of_its_rows() -> Result<()> {
    for seed in 1..=3 {
        edits_keep_the_pages(DRIVE, seed).await?;
    }
    Ok(())
}
#[tokio::test]
async fn the_pages_of_a_document_drive_equal_its_state() -> Result<()> {
    for seed in 1..=3 {
        edits_keep_the_pages(TREE, seed).await?;
    }
    Ok(())
}

/// One row changes several nodes.
#[tokio::test]
async fn a_drive_without_parts_still_has_pages() -> Result<()> {
    let r = open(Arc::new(MemoryStore::default()))?;
    let drive = create(&r, DRIVE, "Drive").await?;
    let file = create(&r, FILE, "Notes").await?;
    let link = Relationship::new(&drive, &file.document_id, CHILD);
    let link = link.metadata(ph_drive::metadata(FILE, Some("a")));
    let folder = |id: &str, parent| ph_drive::add_folder(id, "Notes", parent);
    let rows = vec![folder("a", None), folder("b", Some("a")), folder("c", None)];
    send(&r, &drive, rows).await?;
    send(&r, &drive, vec![link.action("ADD_RELATIONSHIP")]).await?;
    assert_eq!(compare(&r, &drive, "").await?.list(None, None).len(), 4);
    let row = Action::scoped(DOCUMENT, "DELETE_NODE", json!({"id":"a"}));
    send(&r, &drive, vec![row]).await?;
    assert_eq!(compare(&r, &drive, "").await?.list(None, None).len(), 1);
    send(&r, &drive, vec![folder("d", None)]).await?;
    let nodes = compare(&r, &drive, "").await?;
    // The second one keeps its number, and the next one gets the free name.
    assert_eq!(nodes.get("c").context("no folder")?.name, "Notes (2)");
    assert_eq!(nodes.get("d").context("no folder")?.name, "Notes");
    r.check().await?.passed()
}

/// A replay takes back the row that changed several nodes, because permissions
/// that arrive late refuse it.
#[tokio::test]
async fn a_drive_gets_its_parts_back() -> Result<()> {
    let r = open(Arc::new(MemoryStore::default()))?;
    let drive = create(&r, DRIVE, "Drive").await?;
    let file = create(&r, FILE, "Notes").await?;
    let link = Relationship::new(&drive, &file.document_id, CHILD);
    let link = link.metadata(ph_drive::metadata(FILE, Some("a")));
    let rows = vec![ph_drive::add_folder("a", "Notes", None)];
    send(&r, &drive, rows).await?;
    send(&r, &drive, vec![link.action("ADD_RELATIONSHIP")]).await?;
    let now = parse_millis(&timestamp())?;
    let mut row = Action::scoped(DOCUMENT, "DELETE_NODE", json!({"id":"a"}));
    row.timestamp_utc_ms = millis_iso(now + 2000)?;
    send(&r, &drive, vec![row]).await?;
    assert_eq!(compare(&r, &drive, "").await?.list(None, None).len(), 0);
    // No entry of the drive follows this name.
    let rename = Action::new("SET_NAME", json!({"name":"Plan"}));
    send(&r, &file, vec![rename]).await?;
    send(&r, &drive, vec![refuse_rows(&r, now + 1000)?]).await?;
    let nodes = compare(&r, &drive, "").await?;
    assert_eq!(
        nodes.get(&file.document_id).context("no file")?.name,
        "Plan"
    );
    r.check().await?.passed()
}

/// The new name waits with a drive that has no parts, and the drive gets them
/// back with the old name.
#[tokio::test]
async fn a_new_name_reaches_a_drive_that_gets_its_parts_back() -> Result<()> {
    let inner = Arc::new(MemoryStore::default());
    let held = Watched::new(inner.clone());
    let r = open(held.clone())?;
    let other = open_as(inner, r.identity().clone())?;
    let drive = create(&r, DRIVE, "Drive").await?;
    let file = create(&r, FILE, "Notes").await?;
    let same = create(&r, FILE, "Notes").await?;
    let link = |file: &DocumentKey| {
        let link = Relationship::new(&drive, &file.document_id, CHILD);
        let link = link.metadata(ph_drive::metadata(FILE, None));
        link.action("ADD_RELATIONSHIP")
    };
    send(&r, &drive, vec![link(&file)]).await?;
    send(&r, &drive, vec![link(&same)]).await?;
    let now = parse_millis(&timestamp())?;
    let mut row = Action::scoped(DOCUMENT, "DELETE_NODE", json!({"id":"a"}));
    row.timestamp_utc_ms = millis_iso(now + 2000)?;
    send(&r, &drive, vec![row]).await?;

    held.held.store(true, SeqCst);
    let rename = tokio::spawn({
        let (r, file) = (r.clone(), file.clone());
        let rename = Action::new("SET_NAME", json!({"name":"Plan"}));
        async move { send(&r, &file, vec![rename]).await }
    });
    held.waiting.notified().await;
    send(&other, &drive, vec![refuse_rows(&other, now + 1000)?]).await?;
    held.held.store(false, SeqCst);
    rename.await??;
    let nodes = compare(&r, &drive, "").await?;
    for (file, name) in [(&file, "Plan"), (&same, "Notes (2)")] {
        let node = nodes.get(&file.document_id).context("no file")?;
        assert_eq!(node.name, name);
    }
    r.check().await?.passed()
}
/// Permissions that permit only reads from this time on.
fn refuse_rows(r: &Reactor, time: i64) -> Result<Action> {
    let me = r.identity().user().address.clone();
    let read = |scope: &str| {
        json!({"id":scope,"effect":"allow","description":"",
            "principal":{"address":me},"capability":{"can":"read","scope":scope}})
    };
    let grants = json!({"version":1,"grants":[read(DOCUMENT), read(AUTH), read(GLOBAL)]});
    let mut late = Action::scoped(AUTH, "INITIALIZE_AUTH", grants);
    late.timestamp_utc_ms = millis_iso(time)?;
    Ok(late)
}

/// No reducer refuses a file as the parent of a node.
#[tokio::test]
async fn a_node_below_a_file_is_a_descendant() -> Result<()> {
    let r = open(Arc::new(MemoryStore::default()))?;
    let drive = create(&r, DRIVE, "Drive").await?;
    let file = create(&r, FILE, "Notes").await?;
    let link = Relationship::new(&drive, &file.document_id, CHILD);
    let link = link.metadata(ph_drive::metadata(FILE, Some("a")));
    let below = ph_drive::add_folder("b", "Below", Some(&file.document_id));
    let rows = vec![ph_drive::add_folder("a", "Folder", None), below];
    send(&r, &drive, rows).await?;
    send(&r, &drive, vec![link.action("ADD_RELATIONSHIP")]).await?;
    let all = compare(&r, &drive, "").await?;
    assert_eq!(all.descendants("a").len(), 3);
    // A hidden file hides what is below it.
    let some = compare(&r, &drive, &file.document_id).await?;
    assert_eq!(some.descendants("a").len(), 1);
    Ok(())
}

/// A peer can send a relationship before the document, and two processes can
/// publish the drive and its file at the same time.
#[tokio::test]
async fn a_file_can_arrive_after_its_drive_lists_it() -> Result<()> {
    let from = open(Arc::new(MemoryStore::default()))?;
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let (r, other) = (open(store.clone())?, open(store.clone())?);
    let drive = create(&r, DRIVE, "Drive").await?;
    let mut files = vec![];
    for n in 0..12 {
        let file = create(&from, FILE, &format!("Notes {}", n % 3)).await?;
        let history = from.history(&file).await?;
        let rows = history.streams.into_values().flatten();
        let actions: Vec<_> = rows.map(|op| op.action).collect();
        let link = Relationship::new(&drive, &file.document_id, CHILD);
        let link = link.metadata(ph_drive::metadata(FILE, None));
        let link = vec![link.action("ADD_RELATIONSHIP")];
        let first = async {
            let job = r.submit(&file, actions).await?;
            job.readable().await?.ensure_applied()
        };
        let second = send(&other, &drive, link);
        match n % 3 {
            0 => {
                second.await?;
                assert!(
                    compare(&r, &drive, "")
                        .await?
                        .get(&file.document_id)
                        .is_none()
                );
                first.await?;
            }
            1 => {
                tokio::try_join!(first, second)?;
            }
            _ => {
                tokio::try_join!(second, first)?;
            }
        }
        files.push(file);
        assert_eq!(compare(&r, &drive, "").await?.list(None, None).len(), n + 1);
    }
    let name = |r: &Reactor, file: &DocumentKey, name: &str| {
        let action = Action::new("SET_NAME", json!({"name":name}));
        let (r, file) = (r.clone(), file.clone());
        async move { send(&r, &file, vec![action]).await }
    };
    for pair in files.chunks(2) {
        tokio::try_join!(name(&r, &pair[0], "Same"), name(&other, &pair[1], "Same"))?;
    }
    let nodes = compare(&other, &drive, "").await?;
    let names: BTreeSet<_> = nodes.list(None, None).iter().map(|n| &n.name).collect();
    assert_eq!(names.len(), files.len());
    r.check().await?.passed()
}

/// Another process links a file again while this one gives it a new name.
#[tokio::test]
async fn a_new_name_reaches_a_drive_that_links_the_file_at_the_same_time() -> Result<()> {
    let inner = Arc::new(MemoryStore::default());
    let held = Watched::new(inner.clone());
    let (r, other) = (open(held.clone())?, open(inner)?);
    let drive = create(&r, DRIVE, "Drive").await?;
    let file = create(&r, FILE, "Notes").await?;
    let link = Relationship::new(&drive, &file.document_id, CHILD);
    let link = link.metadata(ph_drive::metadata(FILE, None));
    for kind in ["ADD_RELATIONSHIP", "REMOVE_RELATIONSHIP"] {
        send(&r, &drive, vec![link.action(kind)]).await?;
    }
    // The new name waits with everything that it read about the drive.
    held.held.store(true, SeqCst);
    let rename = Action::new("SET_NAME", json!({"name":"Plan"}));
    let rename = tokio::spawn({
        let (r, file) = (r.clone(), file.clone());
        async move { send(&r, &file, vec![rename]).await }
    });
    held.waiting.notified().await;
    send(&other, &drive, vec![link.action("ADD_RELATIONSHIP")]).await?;
    held.held.store(false, SeqCst);
    rename.await??;
    let nodes = compare(&r, &drive, "").await?;
    assert_eq!(
        nodes.get(&file.document_id).context("no file")?.name,
        "Plan"
    );
    r.check().await?.passed()
}

/// A purge leaves the rows of the drives, and nothing that is wrong.
#[tokio::test]
async fn a_purged_file_leaves_its_drives_in_order() -> Result<()> {
    for model in [DRIVE, TREE] {
        let r = open(Arc::new(MemoryStore::default()))?;
        let drive = create(&r, model, "Drive").await?;
        let mut files = vec![];
        for name in ["Kept", "Purged", "Unlinked"] {
            let file = create(&r, FILE, name).await?;
            let link = Relationship::new(&drive, &file.document_id, CHILD);
            let link = link.metadata(ph_drive::metadata(FILE, None));
            send(&r, &drive, vec![link.action("ADD_RELATIONSHIP")]).await?;
            if name == "Unlinked" {
                send(&r, &drive, vec![link.action("REMOVE_RELATIONSHIP")]).await?;
            }
            files.push(file);
        }
        for file in &files[1..] {
            let input = json!({"documentId":file.document_id});
            let delete = Action::scoped(DOCUMENT, "DELETE_DOCUMENT", input);
            send(&r, file, vec![delete]).await?;
            r.purge(&file.document_id).await?;
            r.check().await?.passed()?;
        }
        compare(&r, &drive, "").await?;
        r.rebuild_all().await?;
        r.check().await?.passed()?;
    }
    Ok(())
}

/// The first file of a page moves after the page found its nodes.
#[tokio::test]
async fn a_move_during_a_page_loses_no_other_node() -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let r = open(store.clone())?;
    let drive = create(&r, DRIVE, "Drive").await?;
    let (mut files, mut links) = (vec![], vec![]);
    for n in 0..6 {
        let file = create(&r, FILE, &format!("File {n}")).await?;
        let link = Relationship::new(&drive, &file.document_id, CHILD);
        let link = link.metadata(ph_drive::metadata(FILE, None));
        send(&r, &drive, vec![link.action("ADD_RELATIONSHIP")]).await?;
        files.push(file.document_id);
        links.push(link);
    }
    let expected = compare(&r, &drive, "").await?;
    let expected: Vec<_> = expected
        .list(None, None)
        .iter()
        .map(|n| n.id.clone())
        .collect();
    let first = files.iter().position(|id| *id == expected[0]);
    let first = &links[first.context("no file")?];
    let view = r.local();
    let pages = view.drive_pages(&drive, |_| true).await?;
    let pages = pages.context("no drive")?;
    let mut page = Page {
        limit: 2,
        ..Page::default()
    };
    let pause = Pause {
        namespace: "reactor.drive-order",
        read: Arc::default(),
        resume: Arc::default(),
    };
    *store.pause.lock().unwrap() = Some(pause.clone());
    let edit = async {
        pause.read.notified().await;
        let kinds = ["REMOVE_RELATIONSHIP", "ADD_RELATIONSHIP"];
        send(&r, &drive, kinds.map(|kind| first.action(kind)).into()).await?;
        pause.resume.notify_one();
        Ok(())
    };
    let ((nodes, next), ()) = tokio::try_join!(pages.page(&page), edit)?;
    let mut found: Vec<_> = nodes.into_iter().map(|node| node.id).collect();
    page.after = Some(next.context("no next page")?);
    found.extend(walk(&pages, page).await?.into_iter().map(|node| node.id));
    // The moved file is the last one now, and each file is there once.
    let mut moved = expected[1..].to_vec();
    moved.push(expected[0].clone());
    assert_eq!(found, moved);
    Ok(())
}

/// A page leaves out a damaged node, but the node keeps its place. The damage of
/// a file that the reader may not see changes nothing.
#[tokio::test]
async fn a_damaged_node_keeps_its_place_in_a_page() -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let r = open(store.clone())?;
    let drive = create(&r, DRIVE, "Drive").await?;
    for n in 0..3 {
        let folder = ph_drive::add_folder(&format!("folder-{n}"), "Same", None);
        send(&r, &drive, vec![folder]).await?;
        for _ in 0..3 {
            let file = create(&r, FILE, "Same").await?;
            let link = Relationship::new(&drive, &file.document_id, CHILD);
            let link = link.metadata(ph_drive::metadata(FILE, None));
            send(&r, &drive, vec![link.action("ADD_RELATIONSHIP")]).await?;
        }
    }
    let records = store.scan("reactor.drive-node", "", None, 100).await?;
    let view = r.local();
    let hidden = compare(&r, &drive, "").await?.list(None, Some(Kind::File))[4]
        .id
        .clone();
    let pages = view.drive_pages(&drive, |id| id != hidden).await?;
    let pages = pages.context("no drive")?;
    let strict = view.clone().complete();
    let strict = strict.drive_pages(&drive, |id| id != hidden).await?;
    let strict = strict.context("no drive")?;
    for kind in [None, Some(Kind::File), Some(Kind::Folder)] {
        let page = |after: Option<Place>| Page {
            kind,
            after,
            limit: 4,
            ..Page::default()
        };
        let mut after = None;
        loop {
            let (nodes, next) = pages.page(&page(after.clone())).await?;
            assert!(nodes.iter().all(|node| node.id != hidden));
            for record in &records {
                let id = record.key.split_once(':').context("no id")?.1;
                store.damage("reactor.drive-node", &record.key);
                let (found, place) = pages.page(&page(after.clone())).await?;
                let left = nodes.iter().filter(|node| node.id != id).cloned();
                assert_eq!((found, &place), (left.collect(), &next));
                let found = strict.page(&page(after.clone())).await;
                match nodes.iter().any(|node| node.id == id) {
                    true => assert!(ph_reactor::damage(&found.unwrap_err()).is_some()),
                    false => assert_eq!(found?, (nodes.clone(), next.clone())),
                }
                store.damaged.lock().unwrap().clear();
            }
            after = next;
            if after.is_none() {
                break;
            }
        }
    }
    Ok(())
}

/// Many hidden files make a page read twice. The reader loses a file of the
/// first read before the second one ends.
#[tokio::test]
async fn a_page_leaves_out_a_file_that_was_lost_while_it_read() -> Result<()> {
    let r = open(Arc::new(MemoryStore::default()))?;
    let drive = create(&r, DRIVE, "Drive").await?;
    for _ in 0..20 {
        let file = create(&r, FILE, "Same").await?;
        let link = Relationship::new(&drive, &file.document_id, CHILD);
        let link = link.metadata(ph_drive::metadata(FILE, None));
        send(&r, &drive, vec![link.action("ADD_RELATIONSHIP")]).await?;
    }
    let files = all(compare(&r, &drive, "").await?.list(None, None));
    let asked = std::sync::atomic::AtomicUsize::new(0);
    let visible = |id: &str| {
        let at = files.iter().position(|file| file.id == id);
        match at.expect("a file of the drive") {
            0 => asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0,
            at => at > 14,
        }
    };
    let view = r.local();
    let pages = view.drive_pages(&drive, visible).await?;
    let page = Page {
        limit: 4,
        ..Page::default()
    };
    let (nodes, next) = pages.context("no drive")?.page(&page).await?;
    // Its place still counts, but not in the numbers of the other names.
    let without = |id: &str| files[15..].iter().any(|file| file.id == id);
    let without = view.drive_pages(&drive, without).await?;
    let (expected, _) = without.context("no drive")?.page(&page).await?;
    assert_eq!(nodes, expected[..3]);
    assert_eq!(Place::of(&nodes[0]), Place::of(&files[15]));
    assert_eq!(next, Some(Place::of(&files[17])));
    Ok(())
}

/// The number of records that each of these reads.
async fn reads(files: usize) -> Result<BTreeMap<&'static str, usize>> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let r = open(store.clone())?;
    let drive = create(&r, DRIVE, "Drive").await?;
    send(&r, &drive, vec![ph_drive::add_folder("last", "Last", None)]).await?;
    let mut ids = vec![];
    for n in 0..files {
        let file = create(&r, FILE, &format!("File {n:05}")).await?;
        ids.push(file.document_id);
    }
    for (n, ids) in ids.chunks(100).enumerate() {
        let links = ids.iter().enumerate().map(|(i, id)| {
            let folder = (n == 0 && i < 20).then_some("last");
            let link = Relationship::new(&drive, id, CHILD);
            let link = link.metadata(ph_drive::metadata(FILE, folder));
            link.action("ADD_RELATIONSHIP")
        });
        send(&r, &drive, links.collect()).await?;
    }
    let view = r.local();
    let mut work = BTreeMap::new();
    let pages = view
        .drive_pages(&drive, |_| true)
        .await?
        .context("no drive")?;
    store.take();
    let mut note = |name, reads| assert!(work.insert(name, reads).is_none());
    let node = pages.node(&ids[files / 2]).await?.context("no node")?;
    assert_eq!(node.name, format!("File {:05}", files / 2));
    note("node", store.take().read);
    drop(view.drive_pages(&drive, |_| true).await?);
    note("drive", store.take().read);
    let mut page = Page {
        limit: 20,
        ..Page::default()
    };
    for name in ["first page", "second page"] {
        store.take_reads();
        let (nodes, next) = pages.page(&page).await?;
        assert!(nodes.len() == 20 && next.is_some());
        page.after = next;
        // The files, the folders, the nodes, who reads them, and the names.
        assert_eq!(store.take_reads(), 5);
        note(name, store.take().read);
    }
    let folder = Page {
        folder: Some(Some("last")),
        limit: 50,
        ..Page::default()
    };
    let (nodes, next) = pages.page(&folder).await?;
    assert!(nodes.len() == 20 && next.is_none());
    note("folder", store.take().read);
    assert_eq!(pages.descendants("last").await?.len(), 21);
    note("descendants", store.take().read);
    let mut filter = Filter {
        document_type: Some(FILE.into()),
        ..Filter::default()
    };
    let window = Window {
        offset: 0,
        limit: 10,
        visible: &|_| true,
    };
    let (found, next) = view.find_page(&filter, &window).await?;
    assert_eq!((found.len(), next), (10, Some(window.offset + 10)));
    let changed = found.iter().map(|doc| &doc.header.last_modified_at_utc_iso);
    assert!(changed.is_sorted_by(|a, b| a >= b));
    note("type", store.take().read);
    filter.parent_id = Some(drive.document_id.clone());
    let (found, next) = view.find_page(&filter, &window).await?;
    assert_eq!((found.len(), next), (10, Some(window.offset + 10)));
    assert_eq!(found[0].header.id, ids[0]);
    note("parent", store.take().read);
    let (found, more) = view
        .edge_page(&drive, false, Some(CHILD), true, &window)
        .await?;
    assert!(found.len() == 10 && more);
    note("relationships", store.take().read);
    let (found, more) = view
        .edge_page(&DocumentKey::main(&ids[0]), true, None, true, &window)
        .await?;
    assert!(found.len() == 1 && !more);
    note("parents", store.take().read);
    Ok(work)
}

#[tokio::test]
async fn a_page_reads_the_same_in_a_small_and_in_a_large_drive() -> Result<()> {
    let (small, large) = tokio::try_join!(reads(100), reads(400))?;
    assert_eq!(small, large);
    assert!(
        small["node"] <= 6 && small["first page"] <= 5 * 21,
        "{small:?}"
    );
    Ok(())
}

/// The relationships and the search, with hidden and deleted documents.
#[tokio::test]
async fn the_pages_of_a_search_leave_out_what_the_reader_may_not_see() -> Result<()> {
    let r = open(Arc::new(MemoryStore::default()))?;
    let drive = create(&r, DRIVE, "Drive").await?;
    let mut files = vec![];
    for n in 0..30 {
        let file = create(&r, FILE, &format!("File {n}")).await?;
        let mut links = vec![];
        for kind in ["child", CHILD] {
            let link = Relationship::new(&drive, &file.document_id, kind);
            links.push(link.action("ADD_RELATIONSHIP"));
        }
        send(&r, &drive, links).await?;
        files.push(file.document_id);
    }
    let gone = DocumentKey::main(&files[4]);
    let delete = json!({"documentId":gone.document_id});
    let delete = Action::scoped(DOCUMENT, "DELETE_DOCUMENT", delete);
    send(&r, &gone, vec![delete]).await?;
    // A relationship that ends and starts again goes to the end.
    let again = Relationship::new(&drive, &files[2], CHILD);
    send(&r, &drive, vec![again.action("REMOVE_RELATIONSHIP")]).await?;
    send(&r, &drive, vec![again.action("ADD_RELATIONSHIP")]).await?;
    // The newest change comes first.
    let first = DocumentKey::main(&files[9]);
    let name = Action::new("SET_NAME", json!({"name":"Changed"}));
    send(&r, &first, vec![name]).await?;

    let hidden = files[6].clone();
    let view = r.local();
    let visible = |id: &str| id != hidden;
    let shown: Vec<_> = files
        .iter()
        .filter(|id| **id != gone.document_id && visible(id))
        .collect();
    let mut by_type = shown.clone();
    by_type.retain(|id| **id != first.document_id);
    by_type.push(&first.document_id);
    by_type.reverse();
    let mut linked = shown.clone();
    linked.retain(|id| **id != files[2]);
    linked.push(&files[2]);
    for (parent, kind, expected) in [
        (None, None, by_type),
        (Some(&drive), None, shown),
        (Some(&drive), Some(CHILD), linked),
    ] {
        let mut found = vec![];
        for offset in (0..).step_by(7) {
            let window = Window {
                offset,
                limit: 7,
                visible: &visible,
            };
            let (ids, more): (Vec<_>, _) = if let (Some(parent), Some(kind)) = (parent, kind) {
                let page = view.edge_page(parent, false, Some(kind), true, &window);
                let (edges, more) = page.await?;
                (edges.into_iter().map(|edge| edge.target_id).collect(), more)
            } else {
                let filter = Filter {
                    document_type: Some(FILE.into()),
                    parent_id: parent.map(|parent| parent.document_id.clone()),
                    ..Filter::default()
                };
                let (docs, next) = view.find_page(&filter, &window).await?;
                (
                    docs.into_iter().map(|doc| doc.header.id).collect(),
                    next.is_some(),
                )
            };
            assert_eq!(ids.len() == 7, more || offset + 7 == expected.len());
            found.extend(ids);
            if !more {
                break;
            }
        }
        assert_eq!(found.iter().collect::<Vec<_>>(), expected);
    }
    r.check().await?.passed()
}

/// A drive that is larger than one step of the conversion.
#[tokio::test]
async fn a_large_drive_of_an_earlier_version_is_prepared_in_steps() -> Result<()> {
    let store = Arc::new(MemoryStore::default());
    let r = open(store.clone())?;
    let drive = create(&r, DRIVE, "Drive").await?;
    let file = create(&r, FILE, "Notes").await?;
    let folder = |n| ph_drive::add_folder(&format!("folder-{n:03}"), "Notes", None);
    let link = Relationship::new(&drive, &file.document_id, CHILD);
    let link = link.metadata(ph_drive::metadata(FILE, Some("folder-007")));
    for part in 0..6 {
        let folders = (part * 100..(part + 1) * 100).map(folder);
        send(&r, &drive, folders.collect()).await?;
    }
    send(&r, &drive, vec![link.action("ADD_RELATIONSHIP")]).await?;
    let mut image = store.export().await?;
    let whole = image.records.clone();
    let added = [
        "reactor.access",
        "reactor.card",
        "reactor.recent",
        "reactor.drive",
        "reactor.drive-node",
        "reactor.drive-name",
        "reactor.drive-order",
    ];
    image
        .records
        .retain(|r| !added.contains(&r.namespace.as_str()));
    for record in &mut image.records {
        if (record.namespace.as_str(), record.key.as_str()) == ("reactor.settings", "records") {
            record.value = Some(json!(3));
        }
    }
    let mut stops = 0;
    loop {
        let store = Watched::new(Arc::new(MemoryStore::resume(image.clone())?));
        store.commits.store(stops, SeqCst);
        let finished = open(store.clone())?.verify_profile().await.is_ok();
        store.commits.store(usize::MAX, SeqCst);
        let largest = store.take();
        assert!(largest.written < 256 * 8 * (stops + 1), "{largest:?}");
        open(store.clone())?.verify_profile().await?;
        let live = |records: Vec<ph_store::StoredRecord>| {
            let live = records
                .into_iter()
                .filter(|r| added.contains(&r.namespace.as_str()));
            let live = live.filter_map(|r| Some(((r.namespace, r.key), r.value?)));
            live.collect::<BTreeMap<_, _>>()
        };
        assert!(
            live(store.export().await?.records) == live(whole.clone()),
            "{stops}"
        );
        if finished {
            break;
        }
        stops += 1;
    }
    // The version, three steps of the drive, its file, and the end.
    assert!(stops >= 6, "{stops}");
    Ok(())
}

/// Read all documents in pages. `between` runs after each of them.
async fn all_pages(
    view: &View,
    limit: usize,
    visible: &(dyn Fn(&str) -> bool + Send + Sync),
    mut between: impl AsyncFnMut(usize) -> Result<()>,
) -> Result<Vec<Vec<String>>> {
    let (mut pages, mut after) = (vec![], None);
    loop {
        let filter = Filter::default();
        let page = view.find_after(&filter, after.as_deref(), limit, visible);
        let (found, next) = page.await?;
        pages.push(found.into_iter().map(|doc| doc.header.id).collect());
        between(pages.len()).await?;
        after = next;
        if after.is_none() {
            return Ok(pages);
        }
    }
}

#[tokio::test]
async fn a_page_of_all_documents_reads_as_much_as_it_returns() -> Result<()> {
    let mut reads = vec![];
    for count in [60, 600] {
        let store = Watched::new(Arc::new(MemoryStore::default()));
        let r = open(store.clone())?;
        for n in 0..count {
            create(&r, FILE, &format!("Notes {n}")).await?;
        }
        store.take();
        let mut read = vec![];
        let (view, all) = (r.local(), |_: &str| true);
        let pages = all_pages(&view, 20, &all, async |_| {
            read.push(store.take().read);
            Ok(())
        });
        let pages = pages.await?;
        assert_eq!(pages.len(), count / 20);
        assert!(pages.iter().all(|page| page.len() == 20));
        let most = read.iter().max().copied().unwrap_or_default();
        assert!(most <= 5 * 21, "{read:?}");
        reads.push(read[0]);
    }
    assert_eq!(reads[0], reads[1]);
    Ok(())
}

/// A change moves a document in the list of its type, and not in this one.
#[tokio::test]
async fn the_pages_of_all_documents_have_each_one_once() -> Result<()> {
    let r = open(Arc::new(MemoryStore::default()))?;
    let mut ids = vec![];
    for n in 0..40 {
        let kind = if n % 4 == 0 { DRIVE } else { FILE };
        ids.push(
            create(&r, kind, &format!("Document {n}"))
                .await?
                .document_id,
        );
    }
    // More than a page of deleted ones, which stay in the index.
    for id in ids.drain(5..25) {
        let delete = Action::scoped(DOCUMENT, "DELETE_DOCUMENT", json!({"documentId":id}));
        send(&r, &DocumentKey::main(&id), vec![delete]).await?;
    }
    let hidden = ids.remove(3);
    let visible = |id: &str| id != hidden;
    let view = r.local();
    let pages = all_pages(&view, 6, &visible, async |page| {
        for id in [&ids[page], &ids[ids.len() - page]] {
            let name = json!({"name":format!("Changed {page}")});
            let name = Action::new("SET_NAME", name);
            send(&r, &DocumentKey::main(id), vec![name]).await?;
        }
        Ok(())
    });
    let mut found = pages.await?.concat();
    found.sort();
    ids.sort();
    assert_eq!(found, ids);

    let filter = Filter::default();
    for cursor in ["6", "0123456789abcdef:id", ":", "x"] {
        let page = view.find_after(&filter, Some(cursor), 6, &visible).await;
        let error = page.expect_err("a cursor of another search");
        assert!(error.to_string().contains("does not belong"), "{error}");
    }
    Ok(())
}

async fn summaries(view: &View) -> Result<BTreeMap<String, Value>> {
    let (mut all, mut after) = (BTreeMap::new(), None);
    loop {
        for summary in view.summaries("main", &mut after).await? {
            all.insert(summary.id.clone(), serde_json::to_value(summary)?);
        }
        if after.is_none() {
            return Ok(all);
        }
    }
}
/// The summaries say of each document what the document itself says.
async fn compare_summaries(view: &View) -> Result<usize> {
    let mut expected = BTreeMap::new();
    for document in view.find(&Filter::default()).await? {
        let header = document.as_ph_document()["header"].clone();
        let pick = |name: &str| header[name].clone();
        // The document also names a scope that has no operations.
        let revision = pick("revision");
        let used = revision.as_object().context("no revision")?.iter();
        let used: BTreeMap<_, _> = used.filter(|(_, count)| **count != json!(0)).collect();
        let summary = json!({
            "id":pick("id"), "slug":pick("slug"), "branch":pick("branch"),
            "documentType":pick("documentType"), "revision":used,
            "createdAtUtcIso":pick("createdAtUtcIso"),
            "lastModifiedAtUtcIso":pick("lastModifiedAtUtcIso"),
        });
        expected.insert(document.header.id, summary);
    }
    assert_eq!(summaries(view).await?, expected);
    let ids: Vec<_> = expected.keys().cloned().collect();
    let some = view.summaries_of("main", &ids).await?;
    assert_eq!(some.len(), expected.len());
    for summary in some {
        assert_eq!(serde_json::to_value(&summary)?, expected[&summary.id]);
    }
    Ok(expected.len())
}

/// A list says of each document what the document itself says, also of the
/// deleted ones.
async fn compare_listed(view: &View) -> Result<usize> {
    let all = Filter {
        include_deleted: true,
        ..Default::default()
    };
    let mut expected = BTreeMap::new();
    for document in view.find(&all).await? {
        let header = &document.header;
        let shown = (!document.deleted()).then(|| Shown {
            created_at_utc_iso: header.created_at_utc_iso.clone(),
            last_modified_at_utc_iso: header.last_modified_at_utc_iso.clone(),
            policy: document.revisions.get(AUTH).copied(),
        });
        let listed = Listed {
            id: header.id.clone(),
            child: document.child()?,
            shown,
            groups: document.state.get(AUTH).map(referenced_group_ids),
        };
        expected.insert(header.id.clone(), listed);
    }
    let mut listed = BTreeMap::new();
    let each = |one: Listed| assert!(listed.insert(one.id.clone(), one).is_none());
    view.list_all("main", each).await?;
    assert_eq!(listed, expected);
    Ok(expected.len())
}

#[tokio::test]
async fn a_summary_tells_only_what_its_reader_may_see() -> Result<()> {
    let r = open(Arc::new(MemoryStore::default()))?;
    let me = r.identity().user().address.clone();
    let grant = |id: &str, scope: &str, principal: Value| {
        json!({"id":id,"effect":"allow","description":"","principal":principal,
            "capability":{"can":"read","scope":scope}})
    };
    let own = |scope: &str| grant(scope, scope, json!({"address":me}));
    let part = grant("everyone", GLOBAL, json!({"anyone":true}));
    let guest = Subject {
        address: Some("0xabc".into()),
        key: None,
    };
    let group = create(&r, ph_policy::GROUP_DOCUMENT_TYPE, "Team").await?;
    let member = Action::new("ADD_MEMBER", json!({"address":guest.address}));
    send(&r, &group, vec![member]).await?;
    let member = grant("member", "*", json!({"group":group.document_id}));
    let while_goal = |goal: &str| {
        let mut grant = grant("guest", "*", json!({"address":guest.address}));
        grant["where"] = json!({"eq":[{"attr":"doc.global.goal"},{"lit":goal}]});
        grant
    };
    let mut files = vec![];
    for n in 0..7 {
        let file = create(&r, FILE, &format!("Notes {n}")).await?;
        let rename = Action::new("SET_GOAL", json!({"goal":"Plan"}));
        send(&r, &file, vec![rename]).await?;
        files.push(file);
    }
    let all = vec![own(DOCUMENT), own(AUTH), own(GLOBAL)];
    for (file, grants) in [
        (&files[1], all.clone()),
        (&files[2], [all.clone(), vec![part]].concat()),
        (&files[4], [all.clone(), vec![while_goal("Plan")]].concat()),
        (&files[5], [all.clone(), vec![while_goal("Other")]].concat()),
        (&files[6], [all, vec![member]].concat()),
    ] {
        let rules = json!({"version":1,"grants":grants});
        send(
            &r,
            file,
            vec![Action::scoped(AUTH, "INITIALIZE_AUTH", rules)],
        )
        .await?;
    }
    let delete = json!({"documentId":files[3].document_id});
    let delete = Action::scoped(DOCUMENT, "DELETE_DOCUMENT", delete);
    send(&r, &files[3], vec![delete]).await?;
    // The group and the first, third, fifth and last file are for the guest.
    for (view, live) in [
        (r.local(), 7),
        (r.view(Subject::default()), 3),
        (r.view(guest), 5),
    ] {
        assert_eq!(compare_summaries(&view).await?, live);
        assert_eq!(compare_listed(&view).await?, live + 1);
    }
    Ok(())
}

/// The views of the documents can be older than the last commit. A list then
/// shows the earlier names, but never to a person who lost the permission.
#[tokio::test]
async fn a_list_before_the_views_follow_shows_nothing_too_much() -> Result<()> {
    let r = open(Arc::new(MemoryStore::default()))?;
    let guest = Subject {
        address: Some("0xabc".into()),
        key: None,
    };
    let grant = |id: &str, can: &str, address: &Option<String>| {
        json!({"id":id,"effect":"allow","description":"","principal":{"address":address},
            "capability":{"can":can,"scope":"*"}})
    };
    let owner = Some(r.identity().user().address.clone());
    let grants = [
        grant("owner", "execute", &owner),
        grant("guest", "read", &guest.address),
    ];
    let rules = json!({"version":1,"grants":grants});
    let rules = Action::scoped(AUTH, "INITIALIZE_AUTH", rules);
    let mut files = vec![];
    for name in ["Notes", "Plan"] {
        let file = create(&r, FILE, name).await?;
        send(&r, &file, vec![rules.clone()]).await?;
        files.push(file);
    }
    let view = r.view(guest);
    let names = async || {
        let mut names = vec![];
        let each = |one: Listed| names.push(one.child.latest().to_owned());
        view.list_all("main", each).await?;
        names.sort();
        anyhow::Ok(names)
    };
    assert_eq!(names().await?, ["Notes", "Plan"]);
    let rename = Action::new("SET_NAME", json!({"name":"New"}));
    let revoke = Action::scoped(AUTH, "REMOVE_GRANT", json!({"id":"guest"}));
    for (file, action, before, after) in [
        (
            &files[0],
            rename,
            vec!["Notes", "Plan"],
            vec!["New", "Plan"],
        ),
        (&files[1], revoke, vec!["New"], vec!["New"]),
    ] {
        r.pause_projections();
        let job = r.submit(file, vec![action]).await?;
        let job = job.wait_status(false).await?;
        job.ensure_applied()?;
        assert_eq!(names().await?, before);
        assert_eq!(compare_listed(&view).await?, before.len());
        r.resume_projections().await?;
        r.wait_for(&job.consistency_token).await?;
        assert_eq!(names().await?, after);
        assert_eq!(compare_listed(&view).await?, after.len());
    }
    Ok(())
}

/// An earlier version can leave the row of an earlier change.
#[tokio::test]
async fn an_older_row_of_a_document_does_not_count() -> Result<()> {
    let store = Arc::new(MemoryStore::default());
    let r = open(store.clone())?;
    let file = create(&r, FILE, "Notes").await?;
    let image = store.export().await?;
    let mut rows = image.records.into_iter();
    let old = rows.find(|row| row.namespace == "reactor.recent");
    let old = old.context("no row")?;
    tokio::time::sleep(std::time::Duration::from_millis(3)).await;
    let goal = Action::new("SET_GOAL", json!({"goal":"Plan"}));
    send(&r, &file, vec![goal]).await?;
    let mut again = ph_store::Commit::default();
    again.changes.push((old.namespace, old.key, old.value));
    store.commit(again).await?;
    let image = store.export().await?;
    let rows = image.records.iter();
    let rows = rows.filter(|row| row.namespace == "reactor.recent" && row.value.is_some());
    assert_eq!(rows.count(), 2);
    assert_eq!(compare_listed(&r.local()).await?, 1);
    Ok(())
}

/// The version before the summaries kept only the order of the documents.
#[tokio::test]
async fn a_store_without_summaries_gets_them_once() -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let r = open(store.clone())?;
    for n in 0..5 {
        create(&r, FILE, &format!("Notes {n}")).await?;
    }
    let expected = summaries(&r.local()).await?;
    let mut image = store.export().await?;
    let mut rows = 0;
    for record in &mut image.records {
        if record.namespace == "reactor.recent" {
            record.value = Some(json!(true));
            rows += 1;
        }
    }
    assert_eq!(rows, 5);
    // The next start prepares the rows.
    let mut older = image.clone();
    let mut version = older.records.iter_mut();
    let version = version.find(|r| r.namespace == "reactor.settings" && r.key == "records");
    version.context("no version")?.value = Some(json!(4));
    let older = Watched::new(Arc::new(MemoryStore::resume(older)?));
    assert_eq!(summaries(&open(older.clone())?.local()).await?, expected);
    older.take();
    let again = open(older.clone())?;
    assert_eq!(summaries(&again.local()).await?, expected);
    assert_eq!(older.take().written, 0);
    again.check().await?.passed()?;
    // An earlier version that still runs can write such a row later.
    let mixed = open(Arc::new(MemoryStore::resume(image)?))?;
    assert_eq!(summaries(&mixed.local()).await?, expected);
    assert_eq!(compare_listed(&mixed.local()).await?, 5);
    Ok(())
}

/// The records that the first page and one node read, without the list of the
/// files that have the name.
async fn reads_of_names(files: usize, equal: bool) -> Result<[usize; 2]> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let r = open(store.clone())?;
    let drive = create(&r, DRIVE, "Drive").await?;
    let mut links = vec![];
    for n in 0..files {
        let name = if equal {
            "Plan".into()
        } else {
            format!("Plan {n}")
        };
        let id = create(&r, FILE, &name).await?.document_id;
        let link = Relationship::new(&drive, id, CHILD);
        let link = link.metadata(ph_drive::metadata(FILE, None));
        links.push(link.action("ADD_RELATIONSHIP"));
    }
    send(&r, &drive, links).await?;
    let view = r.local();
    let pages = view.drive_pages(&drive, |_| true).await?;
    let pages = pages.context("no drive")?;
    let page = Page {
        limit: 20,
        ..Page::default()
    };
    store.take();
    let (nodes, _) = pages.page(&page).await?;
    let first = store.take().read;
    for (n, node) in nodes.iter().enumerate() {
        let expected = match (equal, n) {
            (true, 0) => "Plan".into(),
            (true, n) => format!("Plan ({})", n + 1),
            (false, n) => format!("Plan {n}"),
        };
        assert_eq!(node.name, expected);
    }
    store.take();
    pages.node(&nodes[7].id).await?.context("no node")?;
    let one = store.take().read;
    // One read gives the whole list, and it has no document.
    let list = if equal { files } else { 1 };
    let lists = if equal { files } else { nodes.len() };
    Ok([first - lists, one - list])
}

#[tokio::test]
async fn equal_names_cost_the_same_as_different_ones() -> Result<()> {
    let (equal, different) =
        tokio::try_join!(reads_of_names(300, true), reads_of_names(300, false))?;
    assert_eq!(equal, different);
    Ok(())
}

/// The entries of the names that each commit since the last look changed.
fn count_names(store: &Watched) -> Arc<AtomicUsize> {
    let names = Arc::new(AtomicUsize::new(0));
    let count = names.clone();
    let _ = store.committing.set(Box::new(move |batch| {
        let changes = batch.changes.iter();
        let changes = changes.filter(|(namespace, ..)| namespace == NAMES);
        count.fetch_add(changes.count(), SeqCst);
    }));
    names
}
const NAMES: &str = "reactor.drive-name";
async fn name_entries(store: &Watched) -> Result<BTreeMap<String, Value>> {
    let rows = store.export().await?.records.into_iter();
    let rows = rows.filter(|row| row.namespace == NAMES);
    Ok(rows.filter_map(|row| Some((row.key, row.value?))).collect())
}

/// Only the last name and the next one change, also after a file moved, after
/// a name that arrives late, and in a server that starts again. The entries
/// stay those that a rebuild gives.
#[tokio::test]
async fn a_rename_leaves_the_entries_of_the_earlier_names() -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let names = count_names(&store);
    let mut r = open(store.clone())?;
    let drive = create(&r, DRIVE, "Drive").await?;
    let folders = ["a", "b"].map(|id| ph_drive::add_folder(id, "Plan", None));
    send(&r, &drive, folders.into()).await?;
    let files = [
        create(&r, FILE, "Plan").await?,
        create(&r, FILE, "Plan").await?,
    ];
    let link = |kind: &str, file: &DocumentKey, folder| {
        let link = Relationship::new(&drive, &file.document_id, CHILD);
        let link = link.metadata(ph_drive::metadata(FILE, folder));
        link.action(&format!("{kind}_RELATIONSHIP"))
    };
    let added = files.iter().map(|file| link("ADD", file, None)).collect();
    send(&r, &drive, added).await?;
    let mut now = parse_millis(&timestamp())? + 1000;
    let mut rename = |name: &str, late: i64| -> Result<Action> {
        now += 100;
        let mut action = Action::new("SET_NAME", json!({"name":name}));
        action.timestamp_utc_ms = millis_iso(now - late)?;
        Ok(action)
    };
    for round in 0..4 {
        for part in 0..3 {
            let many = (0..20).map(|n| rename(&format!("Name {round} {part} {n}"), 0));
            send(&r, &files[0], many.collect::<Result<_>>()?).await?;
        }
        let back = format!("Name {round} 2 18");
        for (what, name, late) in [
            ("new", "New", 0),
            ("equal to another", "Plan", 0),
            ("the same again", "Plan", 0),
            ("back to an earlier one", back.as_str(), 0),
            ("late", "Late", 250),
        ] {
            let action = rename(name, late)?;
            names.store(0, SeqCst);
            send(&r, &files[0], vec![action]).await?;
            let count = names.load(SeqCst);
            assert!((1..=3).contains(&count), "{what}: {count}");
        }
        // An edit without a name, and a change of the other file.
        names.store(0, SeqCst);
        let goal = Action::new("SET_GOAL", json!({"goal":"Goal"}));
        send(&r, &files[0], vec![goal]).await?;
        assert_eq!(names.load(SeqCst), 0);
        send(&r, &files[1], vec![rename("Other", 0)?, rename("Plan", 0)?]).await?;
        assert!(names.load(SeqCst) <= 3);

        let folder = [Some("a"), Some("b"), None][round % 3];
        let moved = [
            link("REMOVE", &files[0], None),
            link("ADD", &files[0], folder),
        ];
        send(&r, &drive, moved.into()).await?;
        compare(&r, &drive, "").await?;
        r = open(store.clone())?;
    }
    r.check().await?.passed()?;
    let grown = name_entries(&store).await?;
    assert!(grown.len() > 200, "{}", grown.len());
    r.rebuild_all().await?;
    assert_eq!(name_entries(&store).await?, grown);

    // A repair corrects the entries of old names, which no rename changes: one
    // is lost, one is wrong, and one cannot be read.
    let keys: Vec<_> = grown.keys().take(3).cloned().collect();
    let mut batch = Commit::default();
    batch.delete(NAMES, &keys[0]);
    batch.put(NAMES, &keys[1], json!({"always":[{"at":1,"name":"Wrong"}]}));
    store.commit(batch).await?;
    store.damage(NAMES, &keys[2]);
    assert!(r.check().await?.passed().is_err());
    r.rebuild_all().await?;
    assert!(store.damaged.lock().unwrap().is_empty());
    assert_eq!(name_entries(&store).await?, grown);
    compare(&r, &drive, "").await?;
    r.check().await?.passed()
}

/// A document with rules can be hidden, also when it gets them later. The
/// entries of an earlier version did not say which documents have rules.
#[tokio::test]
async fn a_hidden_document_leaves_no_trace_in_an_equal_name() -> Result<()> {
    let store = Arc::new(MemoryStore::default());
    let r = open(store.clone())?;
    let me = r.identity().user().address.clone();
    let protect = async |file: &DocumentKey| {
        let own = [DOCUMENT, AUTH, GLOBAL].map(|scope| {
            json!({"id":scope,"effect":"allow","description":"",
                "principal":{"address":me},"capability":{"can":"read","scope":scope}})
        });
        let rules = json!({"version":1,"grants":own});
        send(
            &r,
            file,
            vec![Action::scoped(AUTH, "INITIALIZE_AUTH", rules)],
        )
        .await
    };
    let drive = create(&r, DRIVE, "Drive").await?;
    let mut files = vec![];
    for n in 0..4 {
        let file = create(&r, FILE, "Plan").await?;
        if n == 1 {
            protect(&file).await?;
        }
        let link = Relationship::new(&drive, &file.document_id, CHILD);
        let link = link.metadata(ph_drive::metadata(FILE, None));
        send(&r, &drive, vec![link.action("ADD_RELATIONSHIP")]).await?;
        files.push(file);
    }
    let names = async |view: View| {
        let pages = view.drive_pages(&drive, |_| true).await?;
        let pages = pages.context("no drive")?;
        let page = Page {
            limit: 3,
            ..Page::default()
        };
        let nodes = walk(&pages, page);
        let names = nodes.await?.into_iter().map(|node| node.name);
        anyhow::Ok(names.collect::<Vec<_>>().join(", "))
    };
    let guest = Subject::default;
    let all = "Plan, Plan (2), Plan (3), Plan (4)";
    assert_eq!(names(r.local()).await?, all);
    assert_eq!(names(r.view(guest())).await?, "Plan, Plan (2), Plan (3)");
    protect(&files[0]).await?;
    assert_eq!(names(r.local()).await?, all);
    assert_eq!(names(r.view(guest())).await?, "Plan, Plan (2)");
    r.check().await?.passed()?;

    let image = store.export().await?;
    let mut earlier = image.clone();
    for record in &mut earlier.records {
        let Some(value) = &mut record.value else {
            continue;
        };
        match record.namespace.as_str() {
            "reactor.drive-name" => *value = json!(true),
            "reactor.card" => drop(value.as_object_mut().unwrap().remove("guarded")),
            "reactor.settings" if record.key == "records" => *value = json!(5),
            _ => {}
        }
    }
    let store = Arc::new(MemoryStore::resume(earlier)?);
    let r = open(store.clone())?;
    assert_eq!(names(r.view(guest())).await?, "Plan, Plan (2)");
    r.check().await?.passed()?;
    let live = |image: ph_store::Snapshot| -> BTreeMap<_, _> {
        let live = image
            .records
            .into_iter()
            .filter(|record| record.value.is_some());
        live.map(|record| ((record.namespace, record.key), record.value))
            .collect()
    };
    assert_eq!(live(store.export().await?), live(image));
    Ok(())
}

/// A host with little memory replays only a history that it can hold.
#[tokio::test]
async fn a_check_for_a_request_needs_a_history_that_fits() -> Result<()> {
    let config = Config {
        page_weight: Some(35_000),
        ..Config::default()
    };
    let store: Arc<dyn Store> = Arc::new(MemoryStore::default());
    let r = Reactor::builder(ph_examples::registry()?);
    let r = r.store(store).config(config).build()?;
    let file = create(&r, FILE, "File").await?;
    let mut refused = None;
    for n in 0..8 {
        let goal = Action::new("SET_GOAL", json!({"goal": "g".repeat(10_000)}));
        send(&r, &file, vec![goal]).await?;
        match r.validate_document(&file).await {
            Ok(found) => assert!(found.is_consistent && refused.is_none(), "{found:?}"),
            Err(error) => {
                assert!(Fault::HISTORY_TOO_LARGE.caused(&error), "{error:#}");
                let text = error.to_string();
                assert!(text.contains("70000 bytes") && text.contains("ph-rs doctor"));
                refused.get_or_insert(n);
            }
        }
    }
    let first = refused.context("every history was checked")?;
    assert!((2..=6).contains(&first), "{first}");
    // What the text names has no such limit.
    r.check().await?.passed()?;
    Ok(())
}

/// Documents and operations of about 10 kB each, on a host where so much is a
/// full page.
#[tokio::test]
async fn a_page_ends_before_it_weighs_too_much() -> Result<()> {
    let mut registry = ph_examples::registry()?;
    ph_system_models::register(&mut registry)?;
    let config = Config {
        page_weight: Some(35_000),
        ..Config::default()
    };
    let r = Reactor::builder(registry).config(config).build()?;
    let goal = |size: usize| Action::new("SET_GOAL", json!({"goal": "g".repeat(size)}));
    let drive = create(&r, DRIVE, "Drive").await?;
    let mut files = vec![];
    for n in 0..10 {
        let file = create(&r, FILE, &format!("File {n}")).await?;
        // One of them is larger than a page.
        send(&r, &file, vec![goal(if n == 5 { 50_000 } else { 10_000 })]).await?;
        let link = Relationship::new(&drive, &file.document_id, CHILD);
        send(&r, &drive, vec![link.action("ADD_RELATIONSHIP")]).await?;
        files.push(file.document_id);
    }
    let view = r.local();
    for parent_id in [None, Some(drive.document_id.clone())] {
        let filter = Filter {
            document_type: Some(FILE.into()),
            parent_id,
            ..Filter::default()
        };
        let (mut found, mut sizes, mut offset) = (vec![], vec![], Some(0));
        while let Some(start) = offset {
            let window = Window {
                offset: start,
                limit: 7,
                visible: &|_| true,
            };
            let (page, next) = view.find_page(&filter, &window).await?;
            sizes.push(page.len());
            found.extend(page.into_iter().map(|doc| doc.header.id));
            offset = next;
        }
        found.sort();
        let mut all = files.clone();
        all.sort();
        assert_eq!(found, all);
        assert!(sizes.iter().all(|size| (1..=3).contains(size)), "{sizes:?}");
        assert!(sizes.contains(&1) && sizes.len() <= 6, "{sizes:?}");
    }
    // Two scopes, whose operations come in the order of their times.
    let file = DocumentKey::main(&files[0]);
    for n in 0..12 {
        let name = Action::new(
            "SET_NAME",
            json!({"name": format!("{n}{}", "n".repeat(200))}),
        );
        send(&r, &file, vec![goal(9_000 + n), name]).await?;
    }
    let ids = |page: &[ph_reactor::Operation]| -> Vec<_> {
        page.iter().map(|op| op.action.id.clone()).collect()
    };
    let all = view.operations(&file, &Default::default()).await?;
    let all: Vec<_> = all.into_iter().map(|row| row.operation).collect();
    let (mut found, mut pages, mut cursor) = (vec![], 0, String::new());
    loop {
        let filter = Default::default();
        let page = view.operation_page(&file, &filter, &cursor, None).await?;
        ensure!(!page.items.is_empty() && page.items.len() < all.len());
        found.extend(ids(&page.items));
        pages += 1;
        match page.next_cursor {
            Some(next) => cursor = next,
            None => break,
        }
    }
    assert!((4..=8).contains(&pages), "{pages}");
    found.sort();
    let mut all = ids(&all);
    all.sort();
    assert_eq!(found, all);
    Ok(())
}

/// Other documents that a document names are not below it.
#[tokio::test]
async fn a_search_below_a_parent_finds_its_children_only() -> Result<()> {
    let r = open(Arc::new(MemoryStore::default()))?;
    let parent = create(&r, FILE, "Parent").await?;
    let mut ids = vec![];
    for kind in ["reference", "child", CHILD] {
        let target = create(&r, FILE, kind).await?.document_id;
        let link = Relationship::new(&parent, &target, kind);
        send(&r, &parent, vec![link.action("ADD_RELATIONSHIP")]).await?;
        ids.push(target);
    }
    let filter = Filter {
        parent_id: Some(parent.document_id.clone()),
        ..Filter::default()
    };
    let window = Window {
        offset: 0,
        limit: 10,
        visible: &|_| true,
    };
    let view = r.local();
    let (page, next) = view.find_page(&filter, &window).await?;
    let page: Vec<_> = page.into_iter().map(|doc| doc.header.id).collect();
    assert_eq!((page.as_slice(), next), (&ids[1..], None));
    let found = view.find(&filter).await?.into_iter();
    let found: BTreeSet<_> = found.map(|doc| doc.header.id).collect();
    assert_eq!(found, ids[1..].iter().cloned().collect());
    Ok(())
}
