//! What the page of a package editor gets. Each edit makes a new packet, and an
//! editor with `readDrive` has all documents of the drive in it. So a packet
//! takes over from the one before what did not change, and the page gets only
//! the other parts.
use crate::{catalog::Catalog, workspace::Preferences};
use anyhow::Result;
use ph_drive::{Kind, Node};
use ph_runtime::Runtime;
use ph_sdk::{Document, DocumentKey, Registry, View, reactor::unless_closed};
use serde::Serialize;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

/// The JSON of one part. The next packet has the same one while the text is
/// the same, so a comparison does not look at the text.
type Text = Arc<str>;

#[derive(Clone, Default)]
pub(crate) struct Packet {
    parts: BTreeMap<&'static str, Text>,
    /// The other documents of the drive that this account can read.
    documents: BTreeMap<String, Text>,
    /// What the documents of the drive were at the last read of each one, also
    /// of the drive itself.
    known: BTreeMap<String, Known>,
    /// The models in `parts` come from here.
    models: Option<(Arc<Registry>, BTreeSet<String>)>,
}
#[derive(Clone)]
struct Known {
    /// None if nobody tells about a change.
    version: Option<u64>,
    /// The type and the content. None if this account cannot read it.
    found: Option<(String, Text)>,
}
impl std::fmt::Debug for Packet {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Packet")
            .field("parts", &self.parts.keys())
            .field("documents", &self.documents.len())
            .finish_non_exhaustive()
    }
}
fn text(value: &impl Serialize) -> Result<String> {
    Ok(serde_json::to_string(value)?)
}
/// The earlier text if it is the same.
fn keep(before: Option<&Text>, now: String) -> Text {
    match before {
        Some(before) if **before == *now => before.clone(),
        _ => now.into(),
    }
}
fn same(a: Option<&Text>, b: &Text) -> bool {
    a.is_some_and(|a| Arc::ptr_eq(a, b))
}

/// One read of a packet.
pub(crate) struct Reading<'a> {
    catalog: &'a Catalog,
    before: Option<&'a Packet>,
    packet: Packet,
}
impl<'a> Reading<'a> {
    pub fn new(catalog: &'a Catalog) -> Self {
        Self {
            catalog,
            before: catalog.packet.as_deref(),
            packet: Packet::default(),
        }
    }
    pub fn put(&mut self, name: &'static str, value: &impl Serialize) -> Result<()> {
        let before = self.before.and_then(|packet| packet.parts.get(name));
        let part = keep(before, text(value)?);
        self.packet.parts.insert(name, part);
        Ok(())
    }
    /// Read a document of the drive, but only after a change.
    async fn document(&mut self, view: &View, key: &DocumentKey) -> Result<Known> {
        let id = &key.document_id;
        let version = self.catalog.version(key);
        let before = self.before.and_then(|packet| packet.known.get(id));
        let known = match before {
            Some(before) if version.is_some() && before.version == version => before.clone(),
            _ => {
                let found = unless_closed(view.get(key).await)?.flatten();
                let content = |doc: Document| {
                    let text = text(&doc.as_ph_document())?;
                    let before = before.and_then(|before| before.found.as_ref());
                    let text = keep(before.map(|(_, text)| text), text);
                    anyhow::Ok((doc.header.document_type, text))
                };
                let found = found.map(content).transpose()?;
                Known { version, found }
            }
        };
        self.packet.known.insert(id.clone(), known.clone());
        Ok(known)
    }
    /// The drive with its documents and folders. It gives their types.
    pub async fn drive(
        &mut self,
        view: &View,
        prefs: &Preferences,
        drive: &DocumentKey,
        open: &str,
        nodes: &[Node],
    ) -> Result<BTreeSet<String>> {
        let mut types = BTreeSet::new();
        // Only such an editor gets the links of the drive.
        let Some((ty, content)) = self.document(view, drive).await?.found else {
            return Ok(types);
        };
        types.insert(ty);
        self.packet.parts.insert("drive", content);
        let mut allowed = BTreeSet::new();
        for node in nodes.iter().filter(|node| node.kind == Kind::File) {
            let key = DocumentKey::new(&node.id, &drive.branch);
            let Some((ty, content)) = self.document(view, &key).await?.found else {
                continue;
            };
            types.insert(ty);
            allowed.insert(&node.id);
            if node.id != open {
                self.packet.documents.insert(node.id.clone(), content);
            }
        }
        let shown = |node: &&Node| node.kind == Kind::Folder || allowed.contains(&node.id);
        let shown: Vec<_> = nodes.iter().filter(shown).collect();
        self.put("nodes", &shown)?;
        self.put("folderId", &prefs.folder)?;
        Ok(types)
    }
    /// The definitions of these types. They are large, and only another
    /// package or another type changes them.
    pub fn end(mut self, rt: &Runtime, types: BTreeSet<String>) -> Result<Packet> {
        let registry = rt.reactor().registry();
        let models = self.before.and_then(|packet| packet.models.as_ref());
        let old = self.before.and_then(|packet| packet.parts.get("models"));
        match (models, old) {
            (Some((from, of)), Some(old)) if Arc::ptr_eq(from, &registry) && *of == types => {
                self.packet.parts.insert("models", old.clone());
            }
            _ => {
                let models = registry.iter().filter(|m| types.contains(m.id()));
                let models = models.map(|m| {
                    json!({"version": m.version(), "definition": m.definition(), "from": m.upgrade_from()})
                });
                self.put("models", &models.collect::<Vec<_>>())?;
            }
        }
        self.packet.models = Some((registry, types));
        Ok(self.packet)
    }
}

/// What the page of one editor has.
#[derive(Default)]
pub(crate) struct Page(Option<Arc<Packet>>);
impl Page {
    /// The JSON of the parts that the page does not have, and None if it has
    /// everything. A part that is gone is `null`. `js/page.js` puts them
    /// together again.
    pub fn next(&mut self, packet: &Arc<Packet>) -> Option<String> {
        let before = self.0.replace(packet.clone());
        if before.as_ref().is_some_and(|old| Arc::ptr_eq(old, packet)) {
            return None;
        }
        let before = before.as_deref();
        let documents = changes(before.map(|packet| &packet.documents), &packet.documents);
        let mut parts = changes(before.map(|packet| &packet.parts), &packet.parts);
        let documents = object(&documents);
        if let Some(documents) = &documents {
            parts.push(("driveDocuments", documents));
        }
        object(&parts)
    }
}
fn changes<'a, K: Ord + AsRef<str>>(
    before: Option<&'a BTreeMap<K, Text>>,
    now: &'a BTreeMap<K, Text>,
) -> Vec<(&'a str, &'a str)> {
    let gone = before.into_iter().flat_map(BTreeMap::keys);
    let gone = gone.filter(|name| !now.contains_key(name));
    let gone = gone.map(|name| (name.as_ref(), "null"));
    let new = now
        .iter()
        .filter(|(name, text)| !same(before.and_then(|before| before.get(name)), text));
    gone.chain(new.map(|(name, text)| (name.as_ref(), &**text)))
        .collect()
}
/// The texts are JSON already. None without any.
fn object(entries: &[(&str, &str)]) -> Option<String> {
    let entries: Vec<_> = entries
        .iter()
        .map(|(name, text)| format!("{}:{text}", Value::from(*name)))
        .collect();
    (!entries.is_empty()).then(|| format!("{{{}}}", entries.join(",")))
}

#[cfg(test)]
impl Packet {
    /// What a new page gets.
    pub fn whole(self: &Arc<Self>) -> Value {
        let all = Page::default().next(self).expect("a packet has parts");
        serde_json::from_str(&all).unwrap()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Command, Config, Workspace, watched::Watched};
    use anyhow::Context;
    use ph_sdk::{Action, Client, Creation, Event, Grant, Principal, Reactor};
    use tokio::sync::broadcast::Receiver;

    /// An open editor that reads its drive.
    struct Open {
        ws: Workspace,
        store: Arc<Watched>,
        events: Receiver<Event>,
        catalog: Catalog,
        page: Page,
        /// The open document.
        own: DocumentKey,
        _package: tempfile::TempDir,
    }
    impl Open {
        async fn new(documents: usize) -> Result<Self> {
            let package = tempfile::tempdir()?;
            let manifest = package.path().join("powerhouse.json");
            std::fs::write(package.path().join("editor.js"), "void 0")?;
            let options = json!({"documentTypes": [ph_examples::SPRINT], "readDrive": true});
            let content = json!({
                "formatVersion": 1, "hostApi": 1, "name": "test/editor",
                "artifacts": [{"path": "editor.js", "sha256": ph_packages::sha256(b"void 0")}],
                "extensions": [
                    {"kind": "editor", "path": "editor.js", "export": "Test", "options": options}
                ],
            });
            std::fs::write(&manifest, content.to_string())?;
            let mut config = Config::in_memory();
            config.packages.push(manifest);
            // The store sees each read.
            config.record_cache_mb = Some(0);
            let store = Watched::new(Arc::new(ph_store::MemoryStore::default()));
            let builder = ph_runtime::Builder::new(config).store(store.clone());
            let mut ws = Workspace::open(builder.open().await?).await?;
            crate::measure::fill(&mut ws, documents).await?;
            let events = ws.runtime.reactor().subscribe();
            let catalog = ws.catalog().await?;
            let mut all = catalog.documents.iter();
            let own = all.find(|item| item.title == "Document 00001");
            let own = own.context("no document")?.key.clone();
            ws.apply(Command::Select(own.clone())).await?;
            Ok(Self {
                ws,
                store,
                events,
                catalog,
                page: Page::default(),
                own,
                _package: package,
            })
        }
        fn id(&self, title: &str) -> DocumentKey {
            let mut all = self.catalog.documents.iter();
            all.find(|item| item.title == title).unwrap().key.clone()
        }
        /// What the page gets now, and the other documents of the drive that
        /// the app read for it. The window itself shows the open one.
        async fn next(&mut self) -> Result<(Value, BTreeSet<String>)> {
            self.catalog.receive(&mut self.events);
            self.store.take_documents();
            let view = self.ws.runtime.client.read();
            self.catalog.refresh(&view).await?;
            let shown = self.ws.show(&mut self.catalog).await?;
            let read = self.store.take_documents();
            let packet = shown.editor_context.context("no editor")?;
            let files = self.catalog.nodes();
            let was_read = |node: &&Node| read.contains(&DocumentKey::main(&node.id).storage_key());
            let others = files.iter().filter(|node| node.id != self.own.document_id);
            let read = others.filter(was_read).map(|node| node.id.clone());
            // A first read of everything gives the same.
            let fresh = self.ws.snapshot().await?.editor_context;
            assert_eq!(packet.whole(), fresh.context("no editor")?.whole());
            let sent = self.page.next(&packet);
            let sent = sent.map(|text| serde_json::from_str(&text)).transpose()?;
            Ok((sent.unwrap_or_default(), read.collect()))
        }
    }
    fn names(packet: &Value) -> Vec<&str> {
        let parts = packet.as_object().into_iter().flatten();
        parts.map(|(name, _)| name.as_str()).collect()
    }
    fn goal(text: &str) -> Vec<Action> {
        vec![Action::new("SET_GOAL", json!({"goal": text}))]
    }

    #[tokio::test]
    async fn an_editor_gets_only_what_changed() -> Result<()> {
        let mut open = Open::new(101).await?;
        let (first, _) = open.next().await?;
        assert_eq!(first["driveDocuments"].as_object().unwrap().len(), 100);
        assert_eq!(first["nodes"].as_array().unwrap().len(), 101);
        assert!(first["models"].as_array().unwrap().len() > 1);
        assert_eq!(open.next().await?.0, Value::Null);

        // Another document is of no interest.
        let client = open.ws.runtime.client.clone();
        let other = client.create_named(ph_examples::SPRINT, "Other").await?;
        let edit = client.execute(&other.key(), goal("Elsewhere")).await?;
        edit.readable().await?.ensure_applied()?;
        assert_eq!(open.next().await?, (Value::Null, BTreeSet::new()));

        let sibling = open.id("Document 00003");
        let id = sibling.document_id.clone();
        let edit = client.execute(&sibling, goal("Next")).await?;
        edit.readable().await?.ensure_applied()?;
        let (sent, read) = open.next().await?;
        assert_eq!(names(&sent), ["driveDocuments"]);
        assert_eq!(names(&sent["driveDocuments"]), [&id]);
        let state = &sent["driveDocuments"][&id]["state"];
        assert_eq!(state["global"]["goal"], "Next");
        assert_eq!(read, [id.clone()].into());

        let own = Command::Execute(open.own.clone(), goal("Mine"));
        open.ws.apply(own).await?;
        assert_eq!(names(&open.next().await?.0), ["document"]);

        let rename = Command::RenameNode {
            id: id.clone(),
            name: "Renamed".into(),
        };
        open.ws.apply(rename).await?;
        let (sent, _) = open.next().await?;
        assert_eq!(sent["driveDocuments"][&id]["header"]["name"], "Renamed");
        assert!(sent["nodes"].to_string().contains("Renamed"));
        assert!(!names(&sent).contains(&"models"));

        let remove = Command::RemoveNode {
            id: id.clone(),
            delete: true,
        };
        open.ws.apply(remove).await?;
        let (sent, _) = open.next().await?;
        assert_eq!(sent["driveDocuments"], json!({ &id: null }));
        assert!(!sent["nodes"].to_string().contains(&id));
        open.ws.close().await
    }

    /// The store can take a change without an answer. Then nobody tells which
    /// document it was.
    #[tokio::test]
    async fn an_editor_gets_a_change_that_has_no_event() -> Result<()> {
        let mut open = Open::new(3).await?;
        open.next().await?;
        let sibling = open.id("Document 00003");
        let client = open.ws.runtime.client.clone();
        let edit = client.execute(&sibling, goal("Next")).await?;
        edit.readable().await?.ensure_applied()?;
        open.events = open.ws.runtime.reactor().subscribe();
        open.catalog.note(Some(Event::Missed));
        let (sent, _) = open.next().await?;
        assert_eq!(names(&sent), ["driveDocuments"]);
        assert_eq!(names(&sent["driveDocuments"]), [&sibling.document_id]);
        open.ws.close().await
    }

    #[tokio::test]
    async fn an_editor_loses_a_document_with_its_right() -> Result<()> {
        let mut open = Open::new(3).await?;
        let models = (*open.ws.runtime.reactor().registry()).clone();
        let owner = Client::new(Reactor::memory(models)?);
        let named = Creation {
            name: "Of a server".into(),
            ..Default::default()
        };
        let created = owner.create_protected(ph_examples::SPRINT, named).await?;
        let key = created.document().await?.key();
        let id = key.document_id.clone();
        let scopes = ["global", "document", "auth"];
        for scope in scopes {
            let grant = Grant::read(scope, Principal::Anyone, scope);
            owner.sharing(&key).set(grant).await?;
        }
        let remote = ph_sync::Remote::drive("server", "hub").only(vec![id.clone()]);
        open.ws.sync.register(&remote, None).await?;
        let bring = async |ws: &Workspace| {
            let rows = owner.read().operations(&key, &Default::default()).await?;
            let page = ph_sync::Envelope::operations("server", id.clone(), vec![], rows);
            let role = ph_sync::Role::Request;
            ws.sync.receive(role, "server", &[page]).await?;
            anyhow::Ok(())
        };
        bring(&open.ws).await?;
        let client = open.ws.runtime.client.clone();
        let doc = client.read().require(&key).await?;
        let drive = open.ws.prefs.drive.clone().context("no drive")?;
        client.drive(&drive).put(&doc, None).await?;
        let (first, _) = open.next().await?;
        assert_eq!(
            first["driveDocuments"][&id]["header"]["name"],
            "Of a server"
        );
        for scope in scopes {
            owner.sharing(&key).remove(scope).await?;
        }
        bring(&open.ws).await?;
        let (sent, _) = open.next().await?;
        assert_eq!(sent["driveDocuments"], json!({ &id: null }));
        assert!(!sent["nodes"].to_string().contains(&id));
        assert!(!names(&sent).contains(&"models"));
        open.ws.close().await
    }
}
