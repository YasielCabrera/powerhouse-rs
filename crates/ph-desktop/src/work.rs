//! Commands that wait for the network, a dialog or a large file. Each one runs
//! in its own task, so that edits never wait for it. Only its result comes
//! back to the task that applies edits.
use crate::{
    Command, EditorQuery, Workspace,
    account::{Change, SignIn},
    downloads, editor_bridge, editor_files,
    save::{self, Access},
    session::{Answer as Answered, Job},
    workspace::{ARCHIVES, is_drive},
};
use anyhow::{Context, Result, ensure};
use futures::{TryStreamExt, future::BoxFuture};
use ph_attachments::{Options, Service, parse_ref};
use ph_runtime::{PackageChange, Peer};
use ph_sdk::{Action, CancellationToken, Client, Document, DocumentKey, Subject, Unplaced};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{Arc, mpsc::Sender},
    time::Duration,
};
use tokio::{
    sync::Mutex,
    task::{AbortHandle, Id, JoinSet},
};

/// How to apply a command.
pub(crate) enum Step {
    /// At once.
    Now(Box<Command>),
    Later(Work),
}
pub(crate) struct Work {
    /// What the window shows while this runs. None for the work of a moment.
    name: Option<String>,
    /// Going offline ends it.
    network: bool,
    /// The result goes to a web editor and not to the window.
    pub quiet: bool,
    /// It changes the account, and ends an earlier one that still waits.
    account: bool,
    /// It takes back what it did, and ends itself after this. Without it, the
    /// task just stops.
    stop: Option<CancellationToken>,
    pub task: BoxFuture<'static, Result<Finished>>,
}
/// The dialog that asked for a task closed and so cancelled it.
#[derive(Debug)]
pub(crate) struct Left;
impl std::fmt::Display for Left {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("The dialog closed")
    }
}
/// What is left for the task that applies edits.
pub(crate) enum Finished {
    Nothing,
    /// It is ready, with a message for the person.
    Told(String),
    Connected(Box<Peer>),
    /// The same, or none for a drive that has a server already.
    Added(Option<Box<Peer>>),
    Uploaded {
        key: DocumentKey,
        name: String,
        reference: String,
    },
    Imported {
        document: Box<Document>,
        place: Place,
    },
    Account(Option<Box<SignIn>>),
    /// The change, and what to tell the person when it is done.
    Package(Box<(PackageChange, String)>),
}
/// Only the import that has the lock runs, because each one is in memory. A
/// cancelled import keeps it until its document is stored.
pub(crate) type Turns = Arc<Mutex<()>>;
/// Where the person was when the import started.
pub(crate) struct Place {
    drive: Option<DocumentKey>,
    folder: Option<String>,
    moves: u64,
}

/// Ask the person where to save a file with this name.
pub(crate) type SaveDialog =
    Arc<dyn Fn(String) -> BoxFuture<'static, Option<PathBuf>> + Send + Sync>;
pub(crate) fn save_dialog() -> SaveDialog {
    Arc::new(|name| {
        Box::pin(async move {
            let dialog = rfd::AsyncFileDialog::new().set_title("Save as");
            let file = dialog.set_file_name(name).save_file().await?;
            Some(file.path().to_owned())
        })
    })
}

/// The answer to a web editor. It also comes when the task ends early.
struct Answer(Option<Sender<Value>>, &'static str);
impl Answer {
    fn send(mut self, result: Result<Value>) {
        let value = match result {
            Ok(result) => json!({"result": result}),
            Err(error) => json!({"error": error.to_string()}),
        };
        if let Some(sender) = self.0.take() {
            let _ = sender.send(value);
        }
    }
}
impl Drop for Answer {
    fn drop(&mut self) {
        if let Some(sender) = self.0.take() {
            let _ = sender.send(json!({"error": self.1}));
        }
    }
}

pub(crate) fn file_name(path: &Path) -> String {
    let name = path.file_name().unwrap_or(path.as_os_str());
    name.to_string_lossy().into_owned()
}
/// The name of a server in a message.
pub(crate) fn host(url: &str) -> String {
    let url = url::Url::parse(url).ok();
    let host = url.and_then(|url| url.host_str().map(str::to_owned));
    host.unwrap_or("a server".into())
}
/// The bytes go from one disk to the other in small parts.
async fn save_file(files: &Service, hash: &str, path: &Path) -> Result<()> {
    let (_, object) = files.get(hash).await?;
    let bytes = object.into_stream().map_err(Into::into);
    save::stream(path, Access::Usual, bytes).await
}
async fn download(
    client: Client,
    files: Service,
    key: DocumentKey,
    reference: String,
    path: PathBuf,
) -> Result<Finished> {
    let doc = client.read().require(&key).await?;
    let entries = doc.state["global"]["entries"].as_array();
    ensure!(
        entries.is_some_and(|v| v.iter().any(|item| item["attachment"] == reference)),
        "missing attachment"
    );
    save_file(&files, &parse_ref(&reference)?, &path).await?;
    Ok(Finished::Nothing)
}
async fn upload(
    client: Client,
    files: Service,
    owner: Subject,
    key: DocumentKey,
    path: PathBuf,
) -> Result<Finished> {
    let name = path.file_name().and_then(|n| n.to_str());
    let name = name.context("invalid filename")?.to_owned();
    let doc = client.read().require(&key).await?;
    ensure!(
        doc.header.document_type == ph_examples::files::ID,
        "this editor requires lab/files"
    );
    let file = tokio::fs::File::open(&path).await?;
    ensure!(
        file.metadata().await?.len() <= files.max_bytes,
        "file exceeds attachment limit"
    );
    let mime = mime_guess::from_path(&path).first_or_octet_stream();
    let mut options = Options::new(&name, mime.essence_str());
    options.document_id = Some(key.document_id.clone());
    options.extension = path.extension().and_then(|s| s.to_str()).map(str::to_owned);
    let reservation = files.reserve(&owner, options).await?;
    let bytes = tokio_util::io::ReaderStream::new(file).map_err(Into::into);
    let id = &reservation.reservation_id;
    let reference = files.upload(&owner, id, bytes).await?.reference;
    Ok(Finished::Uploaded {
        key,
        name,
        reference,
    })
}
/// Put a new document into a drive. Without its folder, it goes to the drive
/// itself.
pub(crate) async fn place(
    client: &Client,
    document: &Document,
    drive: &DocumentKey,
    folder: Option<String>,
) -> Result<()> {
    let found = client.read().outline(drive, false).await?;
    found.with_context(|| {
        let name = &document.header.name;
        format!("The drive was deleted, so {name} is only in the list of all documents")
    })?;
    let drive = client.drive(drive);
    let folder = match &folder {
        Some(id) => drive.has_folder(id).await?.then_some(id.as_str()),
        None => None,
    };
    drive.put(document, folder).await?;
    Ok(())
}
async fn import(
    client: Client,
    path: PathBuf,
    place: Place,
    token: CancellationToken,
) -> Result<Finished> {
    crate::start::open::known(&path, &ARCHIVES)?;
    crate::start::open::fits(&path)?;
    let bytes = tokio::fs::read(&path).await?;
    let reader = client.clone();
    let read = move || reader.read_archive(&bytes);
    let archive = tokio::task::spawn_blocking(read).await?;
    let archive = archive.with_context(|| {
        let name = file_name(&path);
        format!("{name} is not one document. Drop an archive with folders on an open drive")
    })?;
    if let Some(drive) = &place.drive {
        let found = client.read().outline(drive, false).await?;
        found.context("The drive was deleted, so the import stopped")?;
    }
    crate::uploads::check_version(&archive, &client.reactor().registry())?;
    ensure!(!token.is_cancelled(), "cancelled");
    let document = client.import_archive(archive).await?.document;
    Ok(Finished::Imported {
        document: Box::new(document),
        place,
    })
}

impl Workspace {
    fn extensions(&self) -> downloads::Extensions {
        let mut extensions = downloads::Extensions::new();
        for model in self.runtime.reactor().registry().iter() {
            let name = model.definition()["model"]["extension"].as_str();
            extensions.insert(model.id().into(), name.unwrap_or_default().into());
        }
        extensions
    }
    /// Check a command, and separate the part of it that can take long.
    pub(crate) fn begin(&mut self, command: Command) -> Result<Step> {
        let client = self.runtime.client.clone();
        let files = self.attachments.clone();
        let mut network = false;
        let mut quiet = false;
        let mut account = false;
        let mut stop = None;
        let (name, task): (String, BoxFuture<'static, _>) = match command {
            Command::Connect(peer) => {
                network = true;
                let name = format!("Connecting to {}", host(&peer.url));
                let peer = peer.resolve_link(&self.runtime);
                let task = async move { Ok(Finished::Connected(Box::new(peer.await?))) };
                (name, Box::pin(task))
            }
            Command::AddDrive(peer) => {
                network = true;
                let name = format!("Connecting to {}", host(&peer.url));
                let drive = DocumentKey::new(&peer.drive, &peer.branch);
                let known = self.prefs.of_drive(&drive).next().is_some();
                let ask = (!known)
                    .then(|| peer.transport(&self.runtime))
                    .transpose()?;
                let hello = peer.remote().touch(&self.sync);
                let task = async move {
                    let Some(server) = ask else {
                        return Ok(Finished::Added(None));
                    };
                    crate::workspace::never_deleted(&client, &peer).await?;
                    ph_sync::Transport::touch(&server, hello).await?;
                    Ok(Finished::Added(Some(Box::new(peer))))
                };
                (name, Box::pin(task))
            }
            Command::Account(change) => {
                account = true;
                network = matches!(change, Change::Browser);
                let name = if network {
                    "Waiting for the sign-in in your browser"
                } else {
                    "Changing the account"
                };
                let task = change.prepare(&self.runtime, &self.portal)?;
                let task = async move { Ok(Finished::Account(task.await?.map(Box::new))) };
                (name.into(), Box::pin(task))
            }
            Command::Package(change) => {
                let name = change.job();
                (name, change.prepare(self))
            }
            Command::Attach(key, path) => {
                let owner = self.runtime.reactor().subject();
                let name = format!("Adding {}", file_name(&path));
                (name, Box::pin(upload(client, files, owner, key, path)))
            }
            Command::SaveAttachment(key, reference, path) => {
                let name = format!("Saving {}", file_name(&path));
                let task = download(client, files, key, reference, path);
                (name, Box::pin(task))
            }
            Command::Copy { id, name } => {
                let drive = self.drive()?;
                let folder = self.prefs.folder.clone();
                let title = format!("Copying \"{name}\"…");
                let ended = stop.insert(CancellationToken::new()).clone();
                let task = async move {
                    let copy = drive.put_copy(&id, folder.as_deref(), &name, &ended);
                    match copy.await {
                        // Whoever stopped it knows that, unless a part is left.
                        Err(error) if ended.is_cancelled() && !error.is::<Unplaced>() => {}
                        copied => drop(copied?),
                    }
                    Ok(Finished::Nothing)
                };
                (title, Box::pin(task))
            }
            Command::Export(key, path) => {
                let name = format!("Exporting {}", file_name(&path));
                let task = async move {
                    let archive = client.export(&key).await?;
                    let encode = move || archive.encode();
                    let bytes = tokio::task::spawn_blocking(encode).await??;
                    crate::workspace::save_bytes(&path, &bytes).await?;
                    Ok(Finished::Nothing)
                };
                (name, Box::pin(task))
            }
            Command::Download(key) => {
                let task =
                    downloads::document(client, self.save_dialog.clone(), key, self.extensions());
                let task = async move { task.await.map(|()| Finished::Nothing) };
                (DOWNLOADING.into(), Box::pin(task))
            }
            Command::DownloadFolder { id, name } => {
                let (drive, ask) = (self.drive()?, self.save_dialog.clone());
                let task = downloads::folder(client, drive, ask, id, self.extensions());
                let task = async move {
                    let message = task.await?;
                    Ok(message.map_or(Finished::Nothing, Finished::Told))
                };
                (format!("Downloading \"{name}\"…"), Box::pin(task))
            }
            Command::Import(path) => {
                let name = format!("Importing {}", file_name(&path));
                let place = Place {
                    drive: self.prefs.drive.clone(),
                    folder: self.prefs.folder.clone(),
                    moves: self.moves,
                };
                let turns = self.imports.clone();
                let task = async move {
                    let turn = turns.lock_owned().await;
                    let token = CancellationToken::new();
                    let _cancel = token.clone().drop_guard();
                    // The end of this task does not end the other one.
                    let import = async move {
                        let result = import(client, path, place, token).await;
                        drop(turn);
                        result
                    };
                    tokio::spawn(import).await?
                };
                (name, Box::pin(task))
            }
            Command::EditorRead(
                key,
                epoch,
                EditorQuery::Attachment { operation, input },
                sender,
            ) if operation == "save" => {
                quiet = true;
                let answer = Answer(Some(sender), "Save cancelled");
                let checked = self.check_editor(&key, epoch, &input);
                let ask = self.save_dialog.clone();
                let packages = self.runtime.packages.clone();
                let editors = self.prefs.editors.clone();
                let task = async move {
                    let save = async move {
                        checked?;
                        let read = async || {
                            let doc = client.read().require(&key).await?;
                            ensure!(
                                editor_files::allowed(
                                    &packages,
                                    &editors,
                                    &doc.header.document_type
                                ),
                                "Attachment service unavailable"
                            );
                            editor_files::reference(&files, &doc, &input).await
                        };
                        let (_, header) = read().await?;
                        let name = input["fileName"]
                            .as_str()
                            .or_else(|| header["fileName"].as_str())
                            .unwrap_or("attachment");
                        let name = editor_files::file_name(name).to_owned();
                        let path = ask(name).await.context("Save cancelled")?;
                        // The document can have changed since then.
                        let (hash, _) = read().await?;
                        save_file(&files, &hash, &path).await?;
                        Ok(Value::Null)
                    };
                    answer.send(save.await);
                    Ok(Finished::Nothing)
                };
                ("Saving a file".into(), Box::pin(task))
            }
            Command::EditorRead(
                key,
                epoch,
                EditorQuery::Operations {
                    filter,
                    offset,
                    limit,
                },
                sender,
            ) => {
                quiet = true;
                let answer = Answer(Some(sender), "The editor closed");
                let open = self.check_open(&key, epoch);
                let kept = self.history.clone();
                let task = async move {
                    let read = async {
                        open?;
                        editor_bridge::history(&client, &key, &kept, &filter, offset, limit).await
                    };
                    answer.send(read.await);
                    Ok(Finished::Nothing)
                };
                (String::new(), Box::pin(task))
            }
            command => return Ok(Step::Now(Box::new(command))),
        };
        Ok(Step::Later(Work {
            name: (!name.is_empty()).then_some(name),
            network,
            quiet,
            account,
            stop,
            task,
        }))
    }
    /// Apply the result of a task. The caller drops the results of an earlier
    /// account.
    pub(crate) async fn finish(&mut self, finished: Finished) -> Result<()> {
        let mut prefs = self.prefs.clone();
        match finished {
            Finished::Nothing | Finished::Told(_) | Finished::Added(None) => return Ok(()),
            Finished::Account(signed) => return self.change_account(signed.map(|it| *it)).await,
            Finished::Package(change) => {
                let reactor = self.runtime.reactor().clone();
                change.0.commit(&reactor, || Ok(()), || ()).await?;
                self.runtime.packages = self.runtime.manager.packages();
                self.prefs.editor_epoch = self.prefs.editor_epoch.wrapping_add(1);
                #[cfg(feature = "embedded")]
                {
                    self.host.stop().await?;
                    self.mount_services().await?;
                }
                return Ok(());
            }
            Finished::Connected(peer) | Finished::Added(Some(peer)) => {
                let peer = *peer;
                ensure!(!prefs.configured(&peer.id), "host peer id already in use");
                self.register(&peer).await?;
                prefs.peers.retain(|p| p.id != peer.id);
                prefs.peers.push(peer);
                prefs.offline = false;
            }
            Finished::Uploaded {
                key,
                name,
                reference,
            } => {
                let client = &self.runtime.client;
                let found = client.read().get(&key).await?;
                found.with_context(|| {
                    format!("The document was deleted, so {name} was not added")
                })?;
                let input = json!({"name": name, "attachment": reference});
                client.apply(&key, Action::new("ADD_FILE", input)).await?;
            }
            Finished::Imported { document, place } => {
                let key = document.key();
                if let Some(drive) = place.drive
                    && !is_drive(&document.header.document_type)
                {
                    let client = &self.runtime.client;
                    self::place(client, &document, &drive, place.folder).await?;
                }
                // A person who went somewhere else stays there.
                if place.moves == self.moves {
                    prefs.selected = Some(key);
                }
            }
        }
        self.keep(prefs).await
    }
}

/// The name of the job that asks where to save a document and writes it.
pub(crate) const DOWNLOADING: &str = "Downloading a document";
/// How long the end of the app, or of an account, waits for a copy that takes
/// back its documents.
const CLEANUP: Duration = Duration::from_secs(10);
/// The tasks that run now.
#[derive(Default)]
pub(crate) struct Jobs {
    tasks: JoinSet<Result<Finished>>,
    running: HashMap<Id, Running>,
    last: u64,
}
struct Running {
    id: u64,
    name: Option<String>,
    network: bool,
    quiet: bool,
    account: bool,
    /// It has no answer if the person cancels the job.
    answer: Option<Answered>,
    /// As in [`Work`].
    stop: Option<CancellationToken>,
    task: AbortHandle,
}
impl Jobs {
    pub fn start(&mut self, work: Work, answer: Option<Answered>) {
        if work.account {
            self.stop(|job| job.account);
        }
        let left = answer.as_ref().and_then(Answered::left);
        let left = left.filter(|_| work.stop.is_none());
        let task = self.tasks.spawn(async move {
            let Some(left) = left else {
                return work.task.await;
            };
            tokio::select! {
                result = work.task => result,
                () = left.cancelled() => Err(anyhow::Error::msg(Left)),
            }
        });
        self.last += 1;
        let running = Running {
            id: self.last,
            name: work.name,
            network: work.network,
            quiet: work.quiet,
            account: work.account,
            answer,
            stop: work.stop,
            task: task.clone(),
        };
        self.running.insert(task.id(), running);
    }
    /// What the window shows. The oldest one is the first.
    pub fn list(&self) -> Vec<Job> {
        let running = self.running.values();
        let mut jobs: Vec<_> = running
            .filter_map(|job| {
                let name = job.name.clone()?;
                Some(Job { id: job.id, name })
            })
            .collect();
        jobs.sort_by_key(|job| job.id);
        jobs
    }
    fn stop(&mut self, which: impl Fn(&Running) -> bool) {
        self.running.retain(|_, job| {
            if !which(job) {
                return true;
            }
            let Some(stop) = &job.stop else {
                job.task.abort();
                return false;
            };
            stop.cancel();
            // Only an error is of interest now.
            (job.name, job.answer) = (None, None);
            true
        });
    }
    pub fn cancel(&mut self, id: u64) {
        self.stop(|job| job.id == id);
    }
    pub fn cancel_network(&mut self) {
        self.stop(|job| job.network);
    }
    /// End all of them, and wait until they took back what they have to. It
    /// gives what they could not.
    pub async fn cancel_all(&mut self) -> Vec<anyhow::Error> {
        self.stop(|_| true);
        let mut errors = vec![];
        let all = async {
            while !self.running.is_empty() {
                let Some((.., result)) = self.next().await else {
                    break;
                };
                errors.extend(result.err());
            }
        };
        if tokio::time::timeout(CLEANUP, all).await.is_err() {
            errors.push(anyhow::anyhow!(
                "A copy took too long to stop. Its documents can be without a place in the drive"
            ));
        }
        errors
    }
    /// End all of them. A task that is busy with a computation, for example for a
    /// large import, does not delay the window.
    pub async fn close(&mut self) {
        for error in self.cancel_all().await {
            tracing::warn!("a task did not end well: {error:#}");
        }
        self.running.clear();
        let end = self.tasks.shutdown();
        let _ = tokio::time::timeout(Duration::from_millis(500), end).await;
    }
    /// The next result, and whether the window has to know that it worked. It
    /// never has the result of a task that was cancelled. None without a task.
    pub async fn next(&mut self) -> Option<(bool, Option<Answered>, Result<Finished>)> {
        loop {
            let (id, result) = match self.tasks.join_next_with_id().await? {
                Ok((id, result)) => (id, result),
                Err(error) => (error.id(), Err(error.into())),
            };
            if let Some(job) = self.running.remove(&id) {
                return Some((job.quiet, job.answer, result));
            }
        }
    }
}
