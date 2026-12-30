//! The same controller powers native windows and headless application tests.
//! UI code only sends commands. All reads, files and networking run off the UI thread.
use crate::{
    ModelInfo,
    account::{Account, Portal, SignIn},
    catalog::Catalog,
    save::{self, Access},
    theme::Look,
    work::Step,
};
use anyhow::{Context, Result, ensure};
use futures::{FutureExt, future::BoxFuture, stream};
use ph_attachments::Service;
use ph_drive::Node;
use ph_identity::Person;
use ph_runtime::SyncReport;
use ph_runtime::{Peer, Runtime};
use ph_sdk::{
    Action, Document, DocumentKey, Filter, GLOBAL, Propagation,
    reactor::{Older, Operation, Recent},
};
use ph_store::Commit;
use ph_sync::SyncManager;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use uuid::Uuid;
/// The person with this address, or nothing without an answer.
pub(crate) type Named = Option<(String, Person)>;
pub(crate) const UI: &str = "connect.workspace";
/// How many operations a snapshot has.
pub(crate) const PAGE: usize = 50;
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
    /// The same for a document type, also without an open document.
    UseEditor(String, Option<String>),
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
    /// Add a folder to the open folder and open it.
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
    /// Copy a file, or a folder with its content, into the open folder. The
    /// person stays there.
    Copy {
        id: String,
        name: String,
    },
    Rename(DocumentKey, String),
    /// Only the entry in the drive, after an editor renamed the document.
    FollowName(DocumentKey),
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
    /// Install or remove a package while the app runs.
    Package(crate::packages::Change),
    SaveCredential(PathBuf),
    Connect(Peer),
    /// Connect to a drive that the person adds. Its server has to permit it, and
    /// a drive that has a server already stays as it is.
    AddDrive(Peer),
    /// Delete a drive with all of its documents, but only here: it first loses
    /// its servers. Then open the other drive.
    DeleteDrive {
        drive: DocumentKey,
        then: Option<DocumentKey>,
    },
    Disconnect(String),
    Sync,
    Offline(bool),
    /// End a slow command of `Update::Jobs`.
    Cancel(u64),
    /// Remember the theme of the window.
    Look(Look),
    /// Show or hide what only a developer needs on the page of a document.
    Developer(bool),
    /// Open the page of this document on the server of its drive in the
    /// browser. Without a server it does nothing.
    Switchboard(DocumentKey),
    Attach(DocumentKey, PathBuf),
    SaveAttachment(DocumentKey, String, PathBuf),
    Import(PathBuf),
    /// Change the files that go to a drive. `Update::Uploads` has their list.
    Upload(crate::uploads::Change),
    Export(DocumentKey, PathBuf),
    /// Ask where to save this document, and write it there.
    Download(DocumentKey),
    /// The same for a folder of the open drive, as a zip file.
    DownloadFolder {
        id: String,
        name: String,
    },
    Refresh,
    Close,
}
impl Command {
    /// It does not matter which account this command came from.
    pub(crate) fn is_of_window(&self) -> bool {
        matches!(
            self,
            Self::Account(_)
                | Self::Cancel(_)
                | Self::Close
                | Self::Developer(_)
                | Self::Look(_)
                | Self::Offline(_)
                | Self::Package(_)
                | Self::Refresh
                | Self::Sync
                | Self::UseEditor(..)
        )
    }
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
    /// Whether a document also has its actions, its state and its timeline.
    pub developer: bool,
    /// The person of the account, if it is one of a Renown service.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) person: Option<Person>,
}
impl Preferences {
    /// Add the peers of the host configuration.
    pub(crate) fn attach(&mut self, declared: Vec<Peer>) -> Result<()> {
        for peer in declared {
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
    /// What a person keeps when they delete the local data. The servers and the
    /// open drive belong to the data: with its servers, the new store would get
    /// the same drives again.
    pub(crate) fn without_data(&self) -> Self {
        Self {
            editors: self.editors.clone(),
            look: self.look,
            developer: self.developer,
            // They stay signed in.
            person: self.person.clone(),
            ..Self::default()
        }
    }
    /// The servers of this drive.
    pub(crate) fn of_drive(&self, drive: &DocumentKey) -> impl Iterator<Item = &Peer> {
        let peers = self.peers.iter();
        peers.filter(|peer| peer.drive == drive.document_id && peer.branch == drive.branch)
    }
    pub(crate) fn configured(&self, peer: &str) -> bool {
        self.configured_peers.contains(peer)
    }
}
#[derive(Clone, Debug)]
pub struct Item {
    pub key: DocumentKey,
    pub title: String,
    pub model: String,
    pub modified: String,
    pub created: String,
    /// The address of the picture of a drive, if it has its own.
    pub icon: Option<Arc<str>>,
}
/// A folder of the open drive.
#[derive(Clone, Debug)]
pub struct Folder {
    pub node: Node,
    /// The number of documents directly in it.
    pub files: usize,
}
impl std::ops::Deref for Folder {
    type Target = Node;
    fn deref(&self) -> &Node {
        &self.node
    }
}
impl From<&Document> for Item {
    fn from(doc: &Document) -> Self {
        Self {
            key: doc.key(),
            title: doc.header.name.clone(),
            model: doc.header.document_type.clone(),
            modified: doc.header.last_modified_at_utc_iso.clone(),
            created: doc.header.created_at_utc_iso.clone(),
            icon: None,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct Snapshot {
    pub account: crate::account::Account,
    /// Each account has its own documents on this computer.
    pub separate: bool,
    pub sharing: Option<crate::sharing::Access>,
    pub prefs: Preferences,
    /// All documents by name. A snapshot shares its lists with the one
    /// before, so its cost does not depend on the number of documents.
    pub documents: Arc<Vec<Arc<Item>>>,
    /// The drives, each type for itself. The one with the last change is the
    /// first since a drive last came or went.
    pub drives: Arc<Vec<Arc<Item>>>,
    /// The documents in the open folder by name, or all without a drive.
    pub visible: Arc<Vec<Arc<Item>>>,
    /// All folders of the open drive, oldest first.
    pub folders: Arc<Vec<Arc<Folder>>>,
    /// The folders in the open folder by name.
    pub inside: Arc<Vec<Arc<Folder>>>,
    /// The open folder with the ones above it, from the top.
    pub path: Vec<Arc<Folder>>,
    pub selected: Option<Document>,
    /// The newest operations of `selected`, with the newest one first. The
    /// view of the client reads the others with `recent_operations`.
    pub operations: Vec<Operation>,
    /// Where the operations before these start. None if there are no others.
    pub older: Option<Older>,
    pub(crate) editor_context: Option<Arc<crate::packet::Packet>>,
    pub undo: bool,
    pub redo: bool,
    pub head: u64,
    pub holds: usize,
}
pub struct Workspace {
    /// Each account has its own documents.
    pub(crate) accounts: bool,
    #[cfg(feature = "embedded")]
    pub(crate) host: crate::services::LocalHost,
    pub runtime: Runtime,
    pub sync: SyncManager,
    pub attachments: Service,
    pub(crate) transfers: crate::editor_files::Transfers,
    pub(crate) history: crate::editor_bridge::History,
    pub prefs: Preferences,
    pub(crate) save_dialog: crate::work::SaveDialog,
    /// Opens a page in the browser of the system.
    pub(crate) browser: fn(&str) -> Result<()>,
    pub(crate) portal: Portal,
    pub(crate) imports: crate::work::Turns,
    /// How often the person went to another place.
    pub(crate) moves: u64,
    /// How often the account changed, or tried to. What somebody read before
    /// can be for another reader.
    pub(crate) logins: u64,
    revision: u64,
    include_history: bool,
}
/// Refuse a drive that the person deleted here. Its store still has the signed
/// deletion, and an exchange would delete the drive on the server too.
pub(crate) async fn never_deleted(client: &ph_sdk::Client, peer: &Peer) -> Result<()> {
    let drive = DocumentKey::new(&peer.drive, &peer.branch);
    let known = client.read().outline(&drive, true).await?;
    if let Some(known) = known.filter(Document::deleted) {
        anyhow::bail!(
            "You deleted the drive \"{}\" on this computer, and a new connection would delete it on the server too. To get it back, clear the storage in the settings, or use another profile",
            known.header.name
        );
    }
    Ok(())
}
impl Workspace {
    pub async fn open(mut runtime: Runtime) -> Result<Self> {
        // The packages have no other parts that start here.
        runtime.starting.clear();
        match Self::read(&runtime).await {
            Ok((sync, attachments, prefs, revision)) => {
                Ok(Self::with(runtime, sync, attachments, prefs, revision))
            }
            Err(error) => {
                // The next one must not wait for the end of the lease.
                let _ = runtime.close().await;
                Err(error)
            }
        }
    }
    /// The servers of this app decide about the documents that they share, so
    /// their erasures count here, and the files go too.
    fn services(runtime: &Runtime) -> Result<(SyncManager, Service)> {
        let attachments = runtime.attachment_cache()?;
        attachments.follow_erasures();
        let sync = SyncManager::new(runtime.reactor().clone()).follow_erasures();
        Ok((sync, attachments))
    }
    async fn read(runtime: &Runtime) -> Result<(SyncManager, Service, Preferences, u64)> {
        let (sync, attachments) = Self::services(runtime)?;
        sync.recover_reactor().await?;
        let record = runtime.store().get(UI, "active").await?;
        let mut prefs: Preferences = record
            .value
            .map(serde_json::from_value)
            .transpose()?
            .unwrap_or_default();
        // Project peers are provisioned from the active host configuration.
        // Do not keep following declarations removed by a later release. A link
        // without its server yet waits for `link`, because that needs the
        // network.
        prefs.attach(runtime.known_peers().await?)?;
        Ok((sync, attachments, prefs, record.revision))
    }
    fn with(
        runtime: Runtime,
        sync: SyncManager,
        attachments: Service,
        prefs: Preferences,
        revision: u64,
    ) -> Self {
        Self {
            accounts: false,
            #[cfg(feature = "embedded")]
            host: Default::default(),
            runtime,
            sync,
            attachments,
            transfers: Default::default(),
            history: Default::default(),
            prefs,
            save_dialog: crate::work::save_dialog(),
            browser: crate::external::browse_server,
            portal: Portal::default(),
            imports: Default::default(),
            moves: 0,
            logins: 0,
            revision,
            include_history: true,
        }
    }
    /// An app that does not show a history can leave the operations out of its
    /// snapshots. Undo targets still come from the head.
    pub fn include_history(&mut self, enabled: bool) {
        self.include_history = enabled;
    }
    /// Only used by explicit demo mode. Every item is a real signed document.
    pub async fn demo(&mut self) -> Result<()> {
        let client = &self.runtime.client;
        let all = client.read().complete();
        if !all.find(&Filter::default()).await?.is_empty() {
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
    pub(crate) fn drive(&self) -> Result<ph_sdk::Drive> {
        Ok(self
            .runtime
            .client
            .drive(self.prefs.drive.as_ref().context("select a drive")?))
    }
    pub async fn snapshot(&self) -> Result<Snapshot> {
        Box::pin(self.show(&mut self.catalog().await?)).await
    }
    pub(crate) async fn catalog(&self) -> Result<Catalog> {
        Catalog::read(&self.runtime.client.read()).await
    }
    /// Whether somebody deleted or erased this document. One that this account
    /// may not read now is still there.
    async fn is_gone(&self, key: &DocumentKey) -> Result<bool> {
        if self.runtime.store().is_purged(&key.document_id).await? {
            return Ok(true);
        }
        let read = self.runtime.client.read().outline(key, true).await;
        let found = ph_sdk::reactor::unless_closed(read)?.flatten();
        Ok(found.is_some_and(|doc| doc.deleted()))
    }
    pub(crate) async fn show(&self, catalog: &mut Catalog) -> Result<Snapshot> {
        let view = self.runtime.client.read();
        let mut prefs = self.prefs.clone();
        let mut result = Snapshot {
            visible: catalog.documents.clone(),
            documents: catalog.documents.clone(),
            drives: catalog.drives.clone(),
            ..Default::default()
        };
        let mut drive = None;
        if let Some(key) = &prefs.drive {
            if let Some((doc, place)) = catalog.enter(&view, key, prefs.folder.as_deref()).await? {
                drive = Some(doc);
                prefs.folder.clone_from(&place.folder);
                result.visible = place.visible.clone();
                result.folders = place.folders.clone();
                result.inside = place.inside.clone();
                result.path.clone_from(&place.path);
            } else {
                prefs.drive = None;
                prefs.folder = None;
            }
        }
        let selected = if let Some(key) = &prefs.selected {
            // The window must open although the document names a closed group.
            let found = ph_sdk::reactor::unless_closed(view.get(key).await)?.flatten();
            if found.is_none() && self.is_gone(key).await? {
                prefs.selected = None;
            }
            found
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
            catalog,
        )
        .await?
        .map(Arc::new);
        catalog.packet.clone_from(&editor_context);
        let mut operations = vec![];
        let mut older = None;
        let mut undo = false;
        let mut redo = false;
        if let Some(doc) = &selected {
            if self.include_history {
                Recent {
                    items: operations,
                    older,
                } = view.recent_operations(&doc.key(), None, PAGE).await?;
            }
            if doc.state.get(GLOBAL).is_some() {
                let targets = view.targets(&doc.key(), GLOBAL).await?;
                undo = targets.undo_target.is_some();
                redo = targets.redo_target.is_some();
            }
        }
        let holds = self.sync.states().await?.iter().map(|c| c.held()).sum();
        Ok(Snapshot {
            account: Account::from_runtime(&self.runtime).with(prefs.person.as_ref()),
            separate: self.accounts,
            sharing,
            prefs,
            selected,
            operations,
            older,
            editor_context,
            undo,
            redo,
            head: self.runtime.store().head().await?,
            holds,
            ..result
        })
    }
    /// The page of a document of the open drive on its server. None if the
    /// drive has no server.
    pub async fn switchboard_link(&self, key: &DocumentKey) -> Result<Option<String>> {
        let drive = self.prefs.drive.as_ref();
        let peers = &mut self.prefs.peers.iter();
        let Some(peer) = peers.find(|p| drive.is_some_and(|d| d.document_id == p.drive)) else {
            return Ok(None);
        };
        let doc = self.runtime.client.read().outline(key, false).await?;
        let doc = doc.with_context(|| ph_wire::Fault::not_found(&key.document_id))?;
        let registry = self.runtime.reactor().registry();
        let model = registry.latest(&doc.header.document_type);
        // Connect gives the page as much time.
        let audience = peer.audience.as_ref().unwrap_or(&peer.url).clone();
        let token = peer
            .authenticated
            .then(|| self.runtime.token_provider(600, Some(audience))())
            .transpose()?;
        Ok(Some(crate::switchboard_link::address(
            &peer.url,
            key,
            model.map(|model| model.definition()),
            token.as_deref(),
        )))
    }
    /// Whether a drive link of the configuration still needs its server.
    pub(crate) fn unlinked(&self) -> bool {
        let drives = self.runtime.config.drives.iter();
        let links = drives.filter(|drive| drive.remote.is_some()).count();
        !self.prefs.offline && self.prefs.configured_peers.len() < links
    }
    /// Use the servers of these drive links.
    pub(crate) async fn attach(&mut self, declared: Vec<Peer>) -> Result<()> {
        let mut prefs = self.prefs.clone();
        prefs.attach(declared)?;
        self.keep(prefs).await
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
        // Only the files of erased documents.
        self.attachments.remove_unused().await?;
        Ok(result)
    }
    /// Apply a command and wait for its end, also if it needs the network. A
    /// window runs such a command beside the others.
    pub async fn apply(&mut self, cmd: Command) -> Result<()> {
        // These futures have the state of all commands. In a box they do not
        // use the stack of each caller.
        match self.begin(cmd)? {
            Step::Now(cmd) => self.run(*cmd).boxed().await,
            Step::Later(work) => {
                let finished = work.task.await?;
                self.finish(finished).boxed().await
            }
        }
    }
    /// Apply a command that `begin` found to be quick.
    pub(crate) async fn run(&mut self, cmd: Command) -> Result<()> {
        let c = &self.runtime.client;
        let mut prefs = self.prefs.clone();
        let protected = matches!(cmd, Command::NewProtected { .. });
        match cmd {
            Command::Select(key) => {
                let found = c.read().outline(&key, false).await?;
                found.with_context(|| ph_wire::Fault::not_found(&key.document_id))?;
                prefs.selected = Some(key);
            }
            Command::SelectEditor(key, selection) => {
                ensure!(
                    prefs.selected.as_ref() == Some(&key),
                    "Editor selection changed"
                );
                let model = c.read().require(&key).await?.header.document_type;
                self.choose_editor(&mut prefs, model, selection)?;
            }
            Command::UseEditor(model, selection) => {
                self.choose_editor(&mut prefs, model, selection)?;
            }
            Command::Location { drive, folder } => {
                if let Some(key) = &drive {
                    let found = c.read().outline(key, false).await?;
                    let d = found.with_context(|| ph_wire::Fault::not_found(&key.document_id))?;
                    // The next snapshot opens the drive itself without the
                    // folder.
                    ensure!(is_drive(&d.header.document_type), "not a drive");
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
                let key = self.create(&model, name, protected).await?;
                if is_drive(&model) {
                    prefs.drive = Some(key);
                    prefs.folder = None;
                    prefs.selected = None;
                } else {
                    prefs.selected = Some(key);
                }
            }
            Command::Folder(name) => {
                let id = Uuid::now_v7().to_string();
                let folder = prefs.folder.as_deref();
                self.drive()?.put_folder(&id, &name, folder).await?;
                prefs.folder = Some(id);
            }
            Command::Move { id, folder } => {
                self.drive()?.set_parent(&id, folder.as_deref()).await?;
            }
            Command::RenameNode { id, name } => {
                self.drive()?.set_name(&id, &name).await?;
            }
            Command::RemoveNode { id, delete } => {
                self.drive()?.remove(&id, delete).await?;
                if prefs.selected.as_ref().is_some_and(|k| k.document_id == id) {
                    prefs.selected = None;
                }
            }
            Command::Rename(key, name) => {
                ensure!(!name.trim().is_empty(), "The name is empty");
                self.rename(&key, Some(name)).await?;
            }
            Command::FollowName(key) => self.rename(&key, None).await?,
            Command::Delete(key) => {
                let found = c.read().require(&key).await?;
                if is_drive(&found.header.document_type) {
                    // The other people of a drive on a server keep it.
                    self.delete_drive(&key).await?;
                    prefs = self.prefs.clone();
                    self.leave_deleted(&mut prefs).await?;
                } else {
                    c.delete(&key, Propagation::Orphan).await?;
                }
                if prefs.drive.as_ref() == Some(&key) {
                    prefs.drive = None;
                    prefs.folder = None;
                }
                if prefs.selected.as_ref() == Some(&key) {
                    prefs.selected = None;
                }
            }
            Command::Copy { id, name } => {
                let folder = prefs.folder.as_deref();
                self.drive()?.put_copy(&id, folder, &name).await?;
            }
            Command::Duplicate(key, name) => {
                let doc = c.duplicate(&key, &name).await?;
                if prefs.drive.is_some() && !is_drive(&doc.header.document_type) {
                    self.drive()?.put(&doc, prefs.folder.as_deref()).await?;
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
                let upgraded = c.upgrade(&key, v).await;
                upgraded.context("The document could not be updated")?;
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
            Command::DeleteDrive { drive, then } => {
                self.delete_drive(&drive).await?;
                prefs = self.prefs.clone();
                if prefs.drive.as_ref() == Some(&drive) {
                    prefs.drive = then;
                    prefs.folder = None;
                    prefs.selected = None;
                }
                self.leave_deleted(&mut prefs).await?;
            }
            Command::Disconnect(id) => {
                self.sync.remove(ph_sync::Role::Request, &id).await?;
                prefs.peers.retain(|p| p.id != id);
            }
            // Only without a window, which finds the servers itself.
            Command::Sync => {
                if self.unlinked() {
                    prefs.attach(self.runtime.declared_peers().await?)?;
                    self.keep(prefs.clone()).await?;
                    prefs = self.prefs.clone();
                }
                self.exchange().await?;
            }
            Command::Offline(offline) => prefs.offline = offline,
            Command::Look(look) => prefs.look = look,
            Command::Developer(on) => prefs.developer = on,
            Command::Switchboard(key) => self.open_switchboard(&key).await?,
            Command::Refresh | Command::Close | Command::Cancel(_) => {}
            Command::Connect(_)
            | Command::AddDrive(_)
            | Command::Package(_)
            | Command::Account(_)
            | Command::Attach(..)
            | Command::SaveAttachment(..)
            | Command::Import(_)
            | Command::Export(..)
            | Command::Download(_)
            | Command::DownloadFolder { .. } => unreachable!("`begin` gives these a task"),
            Command::Upload(_) => anyhow::bail!("Only a session has a list of uploads"),
        }
        let place = |prefs: &Preferences| {
            let Preferences {
                selected,
                drive,
                folder,
                ..
            } = prefs;
            (selected.clone(), drive.clone(), folder.clone())
        };
        if place(&prefs) != place(&self.prefs) {
            self.moves += 1;
        }
        self.keep(prefs).await
    }
    fn choose_editor(
        &self,
        prefs: &mut Preferences,
        model: String,
        editor: Option<String>,
    ) -> Result<()> {
        if let Some(name) = &editor {
            ensure!(
                crate::editor_bridge::available(&self.runtime.packages, &model)
                    .any(|(id, _)| id == *name),
                "Unknown editor for {model}"
            );
        }
        prefs.editors.insert(model, editor.unwrap_or_default());
        Ok(())
    }
    // `run` has room on the stack for each future that it awaits. The large
    // ones below come from functions of their own, already in a box.
    fn create<'a>(
        &'a self,
        model: &'a str,
        name: String,
        protected: bool,
    ) -> BoxFuture<'a, Result<DocumentKey>> {
        Box::pin(async move {
            let c = &self.runtime.client;
            let folder = self.prefs.folder.as_deref();
            let top = is_drive(model) || self.prefs.drive.is_none();
            let doc = match (top, protected) {
                (true, true) => {
                    let creation = ph_sdk::Creation {
                        name,
                        ..Default::default()
                    };
                    let created = c.create_protected(model, creation).await?;
                    created.document().await?
                }
                (true, false) => c.create_named(model, &name).await?,
                (false, true) => {
                    let drive = self.drive()?;
                    drive.create_protected(model, &name, folder).await?
                }
                (false, false) => self.drive()?.create(model, &name, folder).await?,
            };
            Ok(doc.key())
        })
    }
    /// Close the document that the person deleted together with its drive. They
    /// need no message about it.
    async fn leave_deleted(&self, prefs: &mut Preferences) -> Result<()> {
        if let Some(key) = &prefs.selected
            && self.is_gone(key).await?
        {
            prefs.selected = None;
        }
        Ok(())
    }
    fn delete_drive<'a>(&'a mut self, drive: &'a DocumentKey) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let client = self.runtime.client.clone();
            client.read().require(drive).await?;
            let before = self.prefs.clone();
            ensure!(
                !before
                    .of_drive(drive)
                    .any(|peer| before.configured(&peer.id)),
                "The configuration of this app has this drive, so each start would bring it back. Remove it there"
            );
            // The servers keep the drive, as in Connect. So they must be gone
            // before there is a deletion that could reach them.
            let peers: Vec<_> = before.of_drive(drive).cloned().collect();
            for peer in &peers {
                self.sync.remove(ph_sync::Role::Request, &peer.id).await?;
            }
            let mut prefs = before.clone();
            prefs
                .peers
                .retain(|peer| !peers.iter().any(|gone| gone.id == peer.id));
            self.keep(prefs).await?;
            let deleted = client.delete(drive, Propagation::CascadeFiles).await;
            if let Err(error) = deleted {
                for peer in &peers {
                    self.register(peer).await?;
                }
                self.keep(before).await?;
                return Err(error);
            }
            Ok(())
        })
    }
    /// Give this server a channel of its own.
    pub(crate) async fn register(&self, peer: &Peer) -> Result<()> {
        never_deleted(&self.runtime.client, peer).await?;
        let transport = peer.transport(&self.runtime)?;
        let source = ph_sync::Transport::source(&transport);
        self.sync.register(&peer.remote(), source).await?;
        Ok(())
    }
    /// Rename this document, or take the name that it has already. Its entry
    /// in the open drive follows. A person can have the right to change only
    /// the document.
    fn rename<'a>(
        &'a self,
        key: &'a DocumentKey,
        name: Option<String>,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let client = &self.runtime.client;
            if let Some(name) = name {
                client.rename(key, &name).await?;
            }
            let Some(drive) = &self.prefs.drive else {
                return Ok(());
            };
            let drive = client.drive(drive);
            if !drive.has_file(&key.document_id).await? {
                return Ok(());
            }
            let name = client.read().require(key).await?.header.name;
            let followed = drive.follow_name(&key.document_id, &name).await;
            followed.context("The document has its new name, but its drive shows the old one")
        })
    }
    fn open_switchboard<'a>(&'a self, key: &'a DocumentKey) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            match self.switchboard_link(key).await? {
                Some(address) => (self.browser)(&address),
                None => Ok(()),
            }
        })
    }
    /// Use and store these preferences.
    pub(crate) async fn keep(&mut self, mut prefs: Preferences) -> Result<()> {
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
    /// Sign in with this credential, or sign out without one.
    pub(crate) async fn change_account(&mut self, signed: Option<SignIn>) -> Result<()> {
        self.logins += 1;
        let (proof, person) = signed.map(|it| (it.credential, it.person)).unzip();
        let person = person.flatten();
        if self.accounts {
            let documents = crate::accounts::next(&self.runtime.config, proof.as_ref())?;
            if documents != self.runtime.config.documents {
                return self.enter(proof, person, documents).await;
            }
        }
        self.clear_transfers().await;
        self.prefs.editor_epoch = self.prefs.editor_epoch.wrapping_add(1);
        let renewal = self.is_renewal(proof.as_ref());
        if !renewal {
            // Pause all saved endpoints before changing who would sign
            // their requests, including after a crash during this step.
            let previous = self.prefs.clone();
            self.prefs.offline = true;
            self.prefs.selected = None;
            self.prefs.drive = None;
            self.prefs.folder = None;
            self.moves += 1;
            if let Err(error) = self.persist().await {
                self.prefs = previous;
                return Err(error);
            }
        }
        #[cfg(feature = "embedded")]
        self.host.stop().await?;
        let changed = if let Some(proof) = proof {
            self.runtime.sign_in(&proof)
        } else {
            self.runtime.sign_out()
        };
        self.follow_runtime()?;
        #[cfg(feature = "embedded")]
        self.mount_services().await?;
        changed?;
        self.name(person, renewal).await
    }
    /// Keep how the person shows their account. Without a new answer, the one
    /// of the same account stays.
    async fn name(&mut self, person: Option<Person>, same: bool) -> Result<()> {
        let mut prefs = self.prefs.clone();
        prefs.person = person.or(prefs.person.filter(|_| same));
        self.keep(prefs).await
    }
    /// Ask again for the name of the person, as Connect does at each start.
    pub(crate) fn find_person(&self) -> Option<impl Future<Output = Named> + Send + use<>> {
        let account = &self.runtime.account;
        let known = self.prefs.person.is_some() && account.expires_at.is_some();
        let (portal, address) = (self.portal.address.clone(), account.address.clone());
        (known && !self.prefs.offline).then_some(async move {
            let person = Person::find(&portal, &address).await.ok()?;
            Some((address, person))
        })
    }
    /// Use the answer to `find_person`, unless another account is here now.
    pub(crate) async fn found_person(&mut self, named: Named) -> Result<()> {
        let now = &self.runtime.account.address;
        match named.filter(|(address, _)| address == now) {
            Some((_, person)) => self.name(Some(person), true).await,
            None => Ok(()),
        }
    }
    /// The runtime has another session.
    fn follow_runtime(&mut self) -> Result<()> {
        (self.sync, self.attachments) = Self::services(&self.runtime)?;
        Ok(())
    }
    /// Whether this is a newer credential of the same account.
    fn is_renewal(&self, proof: Option<&Value>) -> bool {
        let now = &self.runtime.account;
        let next = proof.and_then(|proof| ph_runtime::verify_issued_credential(proof).ok());
        now.expires_at.is_some()
            && next.is_some_and(|next| next.address.eq_ignore_ascii_case(&now.address))
    }
    /// Change the account together with its documents. After an error, this
    /// workspace goes on as it was.
    async fn enter(
        &mut self,
        proof: Option<Value>,
        person: Option<Person>,
        documents: Option<PathBuf>,
    ) -> Result<()> {
        self.clear_transfers().await;
        let before = self.runtime.config.profile().read()?;
        let changed = async {
            let runtime = self.runtime.switch(proof.as_ref(), documents).await?;
            let mut next = Self::open(runtime).await?;
            // These belong to the window, and not to the documents.
            let mut prefs = next.prefs.clone();
            prefs.look = self.prefs.look;
            prefs.editors.clone_from(&self.prefs.editors);
            prefs.developer = self.prefs.developer;
            prefs.offline = self.prefs.offline;
            prefs.person = person.or(prefs.person);
            if let Err(error) = next.keep(prefs).await {
                let _ = next.close().await;
                return Err(error);
            }
            anyhow::Ok(next)
        };
        let mut next = match changed.await {
            Ok(next) => next,
            Err(error) => {
                self.runtime.take_back(before.as_ref())?;
                self.follow_runtime()?;
                return Err(error.context("The account did not change"));
            }
        };
        next.accounts = true;
        next.save_dialog = self.save_dialog.clone();
        next.browser = self.browser;
        next.portal = self.portal.clone();
        next.include_history = self.include_history;
        // An answer to a question from before must not fit any more.
        next.prefs.editor_epoch = self.prefs.editor_epoch.wrapping_add(1);
        next.moves = self.moves + 1;
        next.logins = self.logins;
        let old = std::mem::replace(self, next);
        if let Err(error) = old.close().await {
            tracing::warn!("the documents of the earlier account did not close well: {error:#}");
        }
        Ok(())
    }
    /// Leave a drive or folder that the snapshot no longer found, for example
    /// because another person deleted it.
    pub(crate) fn stay(&mut self, snapshot: &Snapshot) {
        if snapshot.editor_context.is_none() {
            self.history = Default::default();
        }
        self.prefs.drive.clone_from(&snapshot.prefs.drive);
        self.prefs.folder.clone_from(&snapshot.prefs.folder);
        self.prefs.selected.clone_from(&snapshot.prefs.selected);
    }
    /// Why the snapshot has no page for what the person looked at, in the words
    /// of `deleted-selection.ts` in Connect. None if nobody deleted it.
    pub(crate) async fn gone(&self, snapshot: &Snapshot) -> Result<Option<String>> {
        let left = |own: &Option<DocumentKey>, next: &Option<DocumentKey>| {
            own.clone().filter(|_| next.is_none())
        };
        let drive = left(&self.prefs.drive, &snapshot.prefs.drive);
        let document = left(&self.prefs.selected, &snapshot.prefs.selected);
        let viewed = drive.map(|key| (key, "drive you were viewing"));
        let edited = document.map(|key| (key, "document you were editing"));
        for (key, what) in viewed.into_iter().chain(edited) {
            // The owner can take away the access to a drive that is still there.
            if self.is_gone(&key).await? {
                let erased = self.runtime.store().is_purged(&key.document_id).await?;
                let how = if erased { "erased" } else { "deleted" };
                return Ok(Some(format!("The {what} has been {how}")));
            }
        }
        Ok(None)
    }
    /// End within two seconds. A write that takes longer, for example of a large
    /// import, runs at the next start.
    pub async fn close(mut self) -> Result<()> {
        self.clear_transfers().await;
        #[cfg(feature = "embedded")]
        let drained = self.host.stop().await;
        #[cfg(not(feature = "embedded"))]
        let drained = Ok(());
        drained.and(self.runtime.close_within(Duration::from_secs(1)).await)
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
    file_name(&doc.header.name, extension)
}
pub(crate) fn file_name(name: &str, extension: Option<&str>) -> String {
    let name = match name {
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
