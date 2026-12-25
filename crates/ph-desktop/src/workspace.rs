//! The same controller powers native windows and headless application tests.
//! UI code only sends commands. All reads, files and networking run off the UI thread.
use crate::{
    ModelInfo,
    catalog::Catalog,
    save::{self, Access},
    theme::Look,
};
use anyhow::{Context, Result, ensure};
use futures::{TryStreamExt, stream};
use ph_attachments::{Options, Service, parse_ref};
use ph_drive::{Kind, Node};
use ph_runtime::SyncReport;
use ph_runtime::{Peer, Runtime};
use ph_sdk::{
    Action, Document, DocumentKey, DriveLayout, Filter, GLOBAL, OperationFilter, Propagation,
    reactor::Operation,
};
use ph_store::Commit;
use ph_sync::SyncManager;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    time::Duration,
};
use uuid::Uuid;
const UI: &str = "connect.workspace";
pub fn is_drive(ty: &str) -> bool {
    matches!(
        ty,
        ph_drive::DRIVE | ph_examples::DRIVE | ph_sdk::system_models::document_drive::ID
    )
}

#[derive(Clone, Debug)]
pub enum Command {
    Select(DocumentKey),
    /// Remember an editor for this model. None selects the native view.
    SelectEditor(DocumentKey, Option<String>),
    Location {
        drive: Option<DocumentKey>,
        folder: Option<String>,
    },
    New {
        model: String,
        name: String,
    },
    NewProtected {
        model: String,
        name: String,
    },
    Share(DocumentKey, crate::sharing::Change),
    Folder(String),
    Move {
        id: String,
        folder: Option<String>,
    },
    RenameNode {
        id: String,
        name: String,
    },
    RemoveNode {
        id: String,
        delete: bool,
    },
    Rename(DocumentKey, String),
    Duplicate(DocumentKey, String),
    Delete(DocumentKey),
    Execute(DocumentKey, Vec<Action>),
    #[doc(hidden)]
    Dispatch(
        DocumentKey,
        u64,
        Vec<Action>,
        std::sync::mpsc::Sender<serde_json::Value>,
    ),
    #[doc(hidden)]
    EditorRead(
        DocumentKey,
        u64,
        crate::EditorQuery,
        std::sync::mpsc::Sender<serde_json::Value>,
    ),
    Undo(DocumentKey, String),
    Redo(DocumentKey, String),
    Upgrade(DocumentKey, u32),
    Account(crate::account::Change),
    SaveCredential(PathBuf),
    Connect(Peer),
    Disconnect(String),
    Sync,
    Offline(bool),
    /// Remember the theme of the window.
    Look(Look),
    Attach(DocumentKey, PathBuf),
    SaveAttachment(DocumentKey, String, PathBuf),
    Import(PathBuf),
    Export(DocumentKey, PathBuf),
    Refresh,
    Close,
}
#[derive(Clone, Default, Debug, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct Preferences {
    pub selected: Option<DocumentKey>,
    pub drive: Option<DocumentKey>,
    pub folder: Option<String>,
    pub editors: BTreeMap<String, String>,
    #[serde(skip)]
    pub(crate) editor_epoch: u64,
    pub peers: Vec<Peer>,
    #[serde(skip)]
    configured_peers: BTreeSet<String>,
    pub offline: bool,
    /// The theme of the window.
    pub look: Look,
}
impl Preferences {
    async fn attach_configured(&mut self, runtime: &Runtime) -> Result<()> {
        for peer in runtime.declared_peers().await? {
            if self.configured_peers.insert(peer.id.clone()) {
                ensure!(
                    !self.peers.iter().any(|old| old.id == peer.id),
                    "host peer id already in use"
                );
                self.peers.push(peer);
            }
        }
        Ok(())
    }
}
#[derive(Clone, Debug)]
pub struct Item {
    pub key: DocumentKey,
    pub title: String,
    pub model: String,
    pub modified: String,
}
impl From<&Document> for Item {
    fn from(doc: &Document) -> Self {
        Self {
            key: doc.key(),
            title: doc.header.name.clone(),
            model: doc.header.document_type.clone(),
            modified: doc.header.last_modified_at_utc_iso.clone(),
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct Snapshot {
    pub account: crate::account::Account,
    pub sharing: Option<crate::sharing::Access>,
    pub prefs: Preferences,
    pub documents: Vec<Item>,
    pub visible: Vec<Item>,
    pub folders: Vec<Node>,
    pub selected: Option<Document>,
    pub operations: Vec<Operation>,
    pub(crate) editor_context: Option<serde_json::Value>,
    pub undo: bool,
    pub redo: bool,
    pub head: u64,
    pub holds: usize,
}
pub struct Workspace {
    #[cfg(feature = "embedded")]
    pub(crate) host: crate::services::LocalHost,
    pub runtime: Runtime,
    pub sync: SyncManager,
    pub attachments: Service,
    pub(crate) transfers: crate::editor_files::Transfers,
    pub prefs: Preferences,
    revision: u64,
    include_history: bool,
}
impl Workspace {
    pub async fn open(runtime: Runtime) -> Result<Self> {
        let sync = SyncManager::new(runtime.reactor().clone());
        sync.recover().await?;
        let attachments = runtime.attachment_cache()?;
        let record = runtime.store().get(UI, "active").await?;
        let mut prefs: Preferences = record
            .value
            .map(serde_json::from_value)
            .transpose()?
            .unwrap_or_default();
        // Project peers are provisioned from the active host configuration.
        // Do not keep following declarations removed by a later release.
        if !prefs.offline {
            prefs.attach_configured(&runtime).await?;
        }
        Ok(Self {
            #[cfg(feature = "embedded")]
            host: Default::default(),
            runtime,
            sync,
            attachments,
            transfers: Default::default(),
            prefs,
            revision: record.revision,
            include_history: true,
        })
    }
    /// Applications without a history drawer can skip enumerating the
    /// entire log on each repaint. Undo targets still come from the head.
    pub fn include_history(&mut self, enabled: bool) {
        self.include_history = enabled;
    }
    /// Only used by explicit demo mode. Every item is a real signed document.
    pub async fn demo(&mut self) -> Result<()> {
        let client = &self.runtime.client;
        if !client.read().find(&Filter::default()).await?.is_empty() {
            return Ok(());
        }
        let drive = client
            .create_named(ph_drive::DRIVE, "Product studio")
            .await?;
        let space = client.drive(&drive.key());
        let doc = space
            .create(ph_examples::SPRINT, "Desktop beta", None)
            .await?;
        let mut tasks = vec![Action::new(
            "SET_GOAL",
            json!({"goal":"Ship the first offline workspace to the pilot team."}),
        )];
        for (i, label) in [
            "Map the document lifecycle",
            "Check offline edits on two devices",
            "Invite the pilot team",
            "Publish release notes",
        ]
        .iter()
        .enumerate()
        {
            tasks.push(Action::new(
                "ADD_TASK",
                json!({"id":format!("beta-{i}"),"title":label}),
            ));
        }
        for id in ["beta-0", "beta-1"] {
            tasks.push(Action::new("COMPLETE_TASK", json!({"id":id})));
        }
        client
            .execute(&doc.key(), tasks)
            .await?
            .readable()
            .await?
            .ensure_applied()?;
        let ledger = space.create(ph_examples::LEDGER, "Capacity", None).await?;
        client
            .apply(
                &ledger.key(),
                Action::new(
                    "ADD_ENTRY",
                    json!({"id":"review","label":"Design review","points":3}),
                ),
            )
            .await?;
        space
            .create(ph_examples::files::ID, "Release files", None)
            .await?;
        space.mkdir("Research", None).await?;
        self.prefs.drive = Some(drive.key());
        self.prefs.selected = Some(doc.key());
        self.persist().await
    }
    async fn persist(&mut self) -> Result<()> {
        let mut batch = Commit::default();
        let mut stored = self.prefs.clone();
        stored
            .peers
            .retain(|p| !stored.configured_peers.contains(&p.id));
        batch
            .guard(UI, "active", self.revision)
            .put(UI, "active", json!(stored));
        self.revision = self.runtime.store().commit(batch).await?.revisions[0];
        Ok(())
    }
    fn drive(&self) -> Result<ph_sdk::Drive> {
        Ok(self
            .runtime
            .client
            .drive(self.prefs.drive.as_ref().context("select a drive")?))
    }
    pub async fn snapshot(&self) -> Result<Snapshot> {
        Box::pin(self.show(&self.catalog().await?)).await
    }
    pub(crate) async fn catalog(&self) -> Result<Catalog> {
        Catalog::read(&self.runtime.client.read()).await
    }
    pub(crate) async fn show(&self, catalog: &Catalog) -> Result<Snapshot> {
        let view = self.runtime.client.read();
        let mut prefs = self.prefs.clone();
        let live = catalog.documents.values().filter(|doc| !doc.deleted());
        let mut docs: Vec<_> = live
            .map(|doc| (doc.header.name.to_lowercase(), doc))
            .collect();
        docs.sort_by(|(a, left), (b, right)| {
            let created = |doc: &&Document| doc.header.created_at_utc_iso.clone();
            a.cmp(b).then_with(|| created(left).cmp(&created(right)))
        });
        let docs: Vec<Item> = docs.into_iter().map(|(_, doc)| Item::from(doc)).collect();
        let mut drive = None;
        if let Some(key) = &prefs.drive {
            drive = view.get(key).await?.filter(|doc| doc.key() == *key);
            if drive.is_none() {
                prefs.drive = None;
                prefs.folder = None;
            }
        }
        let mut folders = vec![];
        let mut nodes = vec![];
        let visible: Vec<Item> = if let Some(drive) = &drive {
            let listing = DriveLayout::read(drive)?.listing(&catalog.documents)?;
            nodes = listing.list(None, None).into_iter().cloned().collect();
            folders = listing
                .list(None, Some(Kind::Folder))
                .into_iter()
                .cloned()
                .collect();
            if prefs
                .folder
                .as_ref()
                .is_some_and(|id| !folders.iter().any(|d| d.id == *id))
            {
                prefs.folder = None;
            }
            let ids = listing
                .list(Some(prefs.folder.as_deref()), Some(Kind::File))
                .into_iter()
                .map(|d| &d.id)
                .collect::<BTreeSet<_>>();
            docs.iter()
                .filter(|d| ids.contains(&d.key.document_id))
                .cloned()
                .collect()
        } else {
            docs.clone()
        };
        let selected = if let Some(key) = &prefs.selected {
            view.get(key).await?
        } else {
            None
        };
        let sharing = if let Some(doc) = selected.as_ref().or(drive.as_ref()) {
            Some(crate::sharing::Access::read(&self.runtime.client, doc).await?)
        } else {
            None
        };
        let editor_context = crate::editor_bridge::snapshot(
            &self.runtime,
            &prefs,
            selected.as_ref(),
            drive.as_ref(),
            &nodes,
        )
        .await?;
        let mut operations = vec![];
        let mut undo = false;
        let mut redo = false;
        if let Some(doc) = &selected {
            if self.include_history {
                operations = view
                    .operations(
                        &doc.key(),
                        &OperationFilter {
                            effective: true,
                            ..Default::default()
                        },
                    )
                    .await?
                    .into_iter()
                    .map(|row| row.operation)
                    .collect();
                operations.reverse();
            }
            if doc.state.get(GLOBAL).is_some() {
                let targets = view.targets(&doc.key(), GLOBAL).await?;
                undo = targets.undo_target.is_some();
                redo = targets.redo_target.is_some();
            }
        }
        let holds = self
            .sync
            .states()
            .await?
            .iter()
            .map(|c| c.holds.len())
            .sum();
        Ok(Snapshot {
            account: crate::account::Account::from_runtime(&self.runtime),
            sharing,
            prefs,
            documents: docs,
            visible,
            folders,
            selected,
            operations,
            editor_context,
            undo,
            redo,
            head: self.runtime.store().head().await?,
            holds,
        })
    }
    pub async fn exchange(&self) -> Result<BTreeMap<String, SyncReport>> {
        ensure!(!self.prefs.offline, "offline mode");
        let mut result = BTreeMap::new();
        for peer in &self.prefs.peers {
            let progress = peer
                .session(&self.runtime, &self.sync, Some(&self.attachments))?
                .sync(Duration::from_secs(20))
                .await?;
            result.insert(peer.id.clone(), progress);
        }
        Ok(result)
    }
    pub async fn apply(&mut self, cmd: Command) -> Result<()> {
        // The future has the state of all commands. In a box it does not use
        // the stack of each caller.
        Box::pin(self.change(cmd)).await
    }
    async fn change(&mut self, cmd: Command) -> Result<()> {
        let c = &self.runtime.client;
        let mut prefs = self.prefs.clone();
        let protected = matches!(cmd, Command::NewProtected { .. });
        match cmd {
            Command::Select(key) => {
                c.read().require(&key).await?;
                prefs.selected = Some(key);
            }
            Command::SelectEditor(key, selection) => {
                ensure!(
                    prefs.selected.as_ref() == Some(&key),
                    "Editor selection changed"
                );
                let model = c.read().require(&key).await?.header.document_type;
                if let Some(name) = &selection {
                    ensure!(
                        crate::editor_bridge::available(&self.runtime.packages, &model)
                            .any(|(id, _)| id == *name),
                        "Unknown editor for {model}"
                    );
                }
                prefs.editors.insert(model, selection.unwrap_or_default());
            }
            Command::Location { drive, folder } => {
                if let Some(key) = &drive {
                    let d = c.read().require(key).await?;
                    ensure!(is_drive(&d.header.document_type), "not a drive");
                    if let Some(id) = &folder {
                        ensure!(
                            c.drive(key).node(id).await?.kind == Kind::Folder,
                            "missing folder"
                        );
                    }
                } else {
                    ensure!(folder.is_none(), "folder requires drive");
                }
                prefs.drive = drive;
                prefs.folder = folder;
                prefs.selected = None;
            }
            Command::Share(key, change) => {
                change.apply(c, &key).await?;
            }
            Command::New { model, name } | Command::NewProtected { model, name } => {
                ensure!(!name.trim().is_empty(), "name is required");
                let doc = if is_drive(&model) || prefs.drive.is_none() {
                    if protected {
                        c.create_protected(
                            &model,
                            ph_sdk::Creation {
                                name,
                                ..Default::default()
                            },
                        )
                        .await?
                        .document()
                        .await?
                    } else {
                        c.create_named(&model, &name).await?
                    }
                } else if protected {
                    self.drive()?
                        .create_protected(&model, &name, prefs.folder.as_deref())
                        .await?
                } else {
                    self.drive()?
                        .create(&model, &name, prefs.folder.as_deref())
                        .await?
                };
                if is_drive(&model) {
                    prefs.drive = Some(doc.key());
                    prefs.folder = None;
                    prefs.selected = None;
                } else {
                    prefs.selected = Some(doc.key());
                }
            }
            Command::Folder(name) => {
                self.drive()?.mkdir(&name, prefs.folder.as_deref()).await?;
            }
            Command::Move { id, folder } => {
                self.drive()?.move_node(&id, folder.as_deref()).await?;
            }
            Command::RenameNode { id, name } => {
                self.drive()?.rename(&id, &name).await?;
            }
            Command::RemoveNode { id, delete } => {
                self.drive()?.remove(&id, delete).await?;
                if prefs.selected.as_ref().is_some_and(|k| k.document_id == id) {
                    prefs.selected = None;
                }
            }
            Command::Rename(key, name) => {
                c.rename(&key, &name).await?;
            }
            Command::Delete(key) => {
                c.delete(&key, Propagation::Orphan).await?;
                if prefs.drive.as_ref() == Some(&key) {
                    prefs.drive = None;
                    prefs.folder = None;
                }
                if prefs.selected.as_ref() == Some(&key) {
                    prefs.selected = None;
                }
            }
            Command::Duplicate(key, name) => {
                let doc = c.duplicate(&key, &name).await?;
                if prefs.drive.is_some() && !is_drive(&doc.header.document_type) {
                    self.drive()?.add(&doc, prefs.folder.as_deref()).await?;
                }
                prefs.selected = Some(doc.key());
            }
            Command::Execute(key, ops) => {
                c.execute(&key, ops)
                    .await?
                    .readable()
                    .await?
                    .ensure_applied()?;
            }
            Command::EditorRead(key, epoch, query, responder) => {
                let response = if self.prefs.selected.as_ref() == Some(&key)
                    && self.prefs.editor_epoch == epoch
                {
                    query.run(self, &key).await
                } else {
                    Err(anyhow::anyhow!("Editor selection changed"))
                };
                let _ = responder.send(match response {
                    Ok(result) => json!({"result":result}),
                    Err(error) => json!({"error":error.to_string()}),
                });
            }
            Command::Dispatch(key, epoch, actions, responder) => {
                let response = async {
                    ensure!(
                        self.prefs.selected.as_ref() == Some(&key)
                            && self.prefs.editor_epoch == epoch,
                        "Editor selection changed"
                    );
                    crate::editor_bridge::write(c, &key, actions).await
                }
                .await;
                let _ = responder.send(match &response {
                    Ok(outcome) => outcome.clone(),
                    Err(error) => json!({"error":error.to_string()}),
                });
                response?;
            }
            Command::Undo(key, scope) => {
                c.undo(&key, &scope).await?;
            }
            Command::Redo(key, scope) => {
                c.redo(&key, &scope).await?;
            }
            Command::Upgrade(key, v) => {
                c.upgrade(&key, v).await?;
            }
            Command::SaveCredential(path) => {
                let proof = self
                    .runtime
                    .config
                    .profile()
                    .read()?
                    .context("no wallet delegation")?;
                save_bytes(&path, &serde_json::to_vec_pretty(&proof)?).await?;
            }
            Command::Account(change) => {
                let proof = change.prepare(&self.runtime).await?;
                // Pause all saved endpoints before changing who would sign
                // their requests, including after a crash during this step.
                let previous = self.prefs.clone();
                self.prefs.offline = true;
                self.prefs.editor_epoch = self.prefs.editor_epoch.wrapping_add(1);
                self.clear_transfers().await;
                self.prefs.selected = None;
                self.prefs.drive = None;
                self.prefs.folder = None;
                if let Err(error) = self.persist().await {
                    self.prefs = previous;
                    return Err(error);
                }
                #[cfg(feature = "embedded")]
                self.host.stop().await?;
                let changed = if let Some(proof) = proof {
                    self.runtime.sign_in(&proof)
                } else {
                    self.runtime.sign_out()
                };
                self.sync = SyncManager::new(self.runtime.reactor().clone());
                self.attachments = self.runtime.attachment_cache()?;
                #[cfg(feature = "embedded")]
                self.mount_services().await?;
                return changed;
            }
            Command::Connect(peer) => {
                prefs.attach_configured(&self.runtime).await?;
                ensure!(
                    !prefs.configured_peers.contains(&peer.id),
                    "host peer id already in use"
                );
                let peer = peer.resolve_link(&self.runtime).await?;
                let transport = peer.transport(&self.runtime)?;
                self.sync
                    .register(&peer.remote(), ph_sync::Transport::source(&transport))
                    .await?;
                prefs.peers.retain(|p| p.id != peer.id);
                prefs.peers.push(peer);
                prefs.offline = false;
            }
            Command::Disconnect(id) => {
                self.sync.remove(ph_sync::Role::Request, &id).await?;
                prefs.peers.retain(|p| p.id != id);
            }
            Command::Sync => {
                self.exchange().await?;
            }
            Command::Offline(offline) => {
                if !offline {
                    prefs.attach_configured(&self.runtime).await?;
                }
                prefs.offline = offline;
            }
            Command::Look(look) => prefs.look = look,
            Command::Attach(key, path) => self.attach(&key, &path).await?,
            Command::SaveAttachment(key, reference, path) => {
                self.download(&key, &reference, &path).await?
            }
            Command::Import(path) => {
                crate::start::open::check(&path)?;
                let doc = c
                    .import_bytes(&tokio::fs::read(path).await?)
                    .await?
                    .document;
                if prefs.drive.is_some() && !is_drive(&doc.header.document_type) {
                    self.drive()?.add(&doc, prefs.folder.as_deref()).await?;
                }
                prefs.selected = Some(doc.key());
            }
            Command::Export(key, path) => {
                let data = c.export(&key).await?.encode()?;
                save_bytes(&path, &data).await?;
            }
            Command::Refresh | Command::Close => {}
        }
        if json!(&prefs) != json!(&self.prefs) {
            if prefs.editors != self.prefs.editors || prefs.selected != self.prefs.selected {
                self.clear_transfers().await;
                prefs.editor_epoch = prefs.editor_epoch.wrapping_add(1);
            }
            let previous = std::mem::replace(&mut self.prefs, prefs);
            if let Err(error) = self.persist().await {
                self.prefs = previous;
                return Err(error);
            }
        }
        Ok(())
    }
    async fn attach(&self, key: &DocumentKey, path: &Path) -> Result<()> {
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .context("invalid filename")?;
        let doc = self.runtime.client.read().require(key).await?;
        ensure!(
            doc.header.document_type == ph_examples::files::ID,
            "this editor requires lab/files"
        );
        let file = tokio::fs::File::open(path).await?;
        ensure!(
            file.metadata().await?.len() <= self.attachments.max_bytes,
            "file exceeds attachment limit"
        );
        let mime = mime_guess::from_path(path).first_or_octet_stream();
        let mut options = Options::new(name, mime.essence_str());
        options.document_id = Some(key.document_id.clone());
        options.extension = path.extension().and_then(|s| s.to_str()).map(str::to_owned);
        let owner = self.runtime.reactor().subject();
        let reservation = self.attachments.reserve(&owner, options).await?;
        let stream = tokio_util::io::ReaderStream::new(file).map_err(Into::into);
        let upload = self
            .attachments
            .upload(&owner, &reservation.reservation_id, stream)
            .await?;
        self.runtime
            .client
            .apply(
                key,
                Action::new(
                    "ADD_FILE",
                    json!({"name":name,"attachment":upload.reference}),
                ),
            )
            .await?;
        Ok(())
    }
    async fn download(&self, key: &DocumentKey, reference: &str, path: &Path) -> Result<()> {
        let doc = self.runtime.client.read().require(key).await?;
        ensure!(
            doc.state["global"]["entries"]
                .as_array()
                .is_some_and(|v| v.iter().any(|item| item["attachment"] == reference)),
            "missing attachment"
        );
        let hash = parse_ref(reference)?;
        self.save_file(&hash, path).await
    }
    pub(crate) async fn save_file(&self, hash: &str, path: &Path) -> Result<()> {
        let (_, object) = self.attachments.get(hash).await?;
        let bytes = object.into_stream().map_err(Into::into);
        save::stream(path, Access::Usual, bytes).await
    }
    pub async fn close(mut self) -> Result<()> {
        self.clear_transfers().await;
        #[cfg(feature = "embedded")]
        let drained = self.host.stop().await;
        #[cfg(not(feature = "embedded"))]
        let drained = Ok(());
        drained.and(self.runtime.close().await)
    }
}
/// Write a file that only this user can read. It replaces a file with the
/// same name at once, and a failure leaves that file.
pub async fn save_bytes(path: &Path, bytes: &[u8]) -> Result<()> {
    save::stream(path, Access::Private, stream::iter([Ok(bytes)])).await
}
/// The suggested name for an export: `Name.<model extension>.phd`.
pub fn archive_name(doc: &Document, model: Option<&ModelInfo>) -> String {
    // The extension of a document model is a part of its own state.
    let extension = if doc.header.document_type == "powerhouse/document-model" {
        doc.state["global"]["extension"].as_str()
    } else {
        model.map(|m| m.extension.as_str())
    };
    let name = match doc.header.name.as_str() {
        "" => "Untitled",
        name => name,
    };
    let name = match extension.unwrap_or_default().trim_matches('.') {
        "" => format!("{name}.phd"),
        extension => format!("{name}.{extension}.phd"),
    };
    // A file system refuses these characters, or reads them as a folder.
    name.replace(|c: char| c.is_control() || r#"/\:*?"<>|"#.contains(c), "_")
}
/// The files that Connect imports, and `phdoc` from earlier versions of this
/// workspace.
pub const ARCHIVES: [&str; 4] = ["phd", "phdm", "zip", "phdoc"];
pub fn is_archive(path: &Path) -> bool {
    path.extension()
        .and_then(|e| e.to_str())
        .is_some_and(|e| ARCHIVES.iter().any(|a| a.eq_ignore_ascii_case(e)))
}
pub fn peer_id() -> String {
    format!("desktop-{}", Uuid::new_v4())
}
