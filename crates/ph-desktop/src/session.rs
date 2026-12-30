use crate::catalog::Catalog;
use crate::egui;
use crate::network::{Links, Resumed, Servers};
use crate::online::Online;
use crate::theme::Notice;
use crate::uploads::{NewerVersion, Upload, Uploads};
use crate::work::{Finished, Jobs, Step};
use crate::workspace::{Command, Snapshot, Workspace, is_drive};
use anyhow::Result;
use futures::FutureExt;
use ph_runtime::{SyncReport, Writer};
use ph_sdk::{CancellationToken, Event};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::SeqCst},
        mpsc,
    },
};
use tokio::{
    sync::{broadcast, mpsc as channel, oneshot, watch},
    task::{JoinHandle, JoinSet},
};
use tokio_util::sync::DropGuard;
const ADDED: &str = "New drive successfully added";

#[derive(Clone)]
pub struct ModelInfo {
    pub id: String,
    pub name: String,
    pub version: u32,
    /// The end of a file name, without a dot. It can be empty.
    pub extension: String,
    pub specification: Value,
}
#[derive(Clone)]
pub struct Commands {
    sender: channel::UnboundedSender<Request>,
    /// How often the account changed, or tried to.
    changes: Arc<AtomicU64>,
    /// The changes that the window shows, if it wants no command for documents
    /// of another account.
    shown: Option<u64>,
}
impl Commands {
    pub fn send(&self, cmd: Command) -> bool {
        self.put(cmd, None)
    }
    fn put(&self, cmd: Command, answer: Option<Answer>) -> bool {
        let shown = self.shown;
        self.sender.send(Request { cmd, answer, shown }).is_ok()
    }
    /// From now on, refuse the commands from before a change of the account.
    pub(crate) fn guard(&mut self) {
        self.shown = Some(0);
    }
    /// The window shows the next account.
    pub(crate) fn follow(&mut self) {
        self.shown = self.shown.map(|shown| shown + 1);
    }
    /// The account that the window shows, for [`Self::is_now`].
    pub(crate) fn shown(&self) -> Option<u64> {
        self.shown
    }
    pub(crate) fn is_now(&self, shown: Option<u64>) -> bool {
        shown.is_none_or(|shown| shown == self.changes.load(SeqCst))
    }
    /// Send a command and get its end. The window also shows an error of it, as
    /// for `send`.
    pub fn track(&self, cmd: Command) -> Ticket {
        self.post(cmd, false)
    }
    /// The same for a dialog that shows an error itself. A slow command ends
    /// when the dialog drops the ticket.
    pub fn ask(&self, cmd: Command) -> Ticket {
        self.post(cmd, true)
    }
    fn post(&self, cmd: Command, quiet: bool) -> Ticket {
        let (sender, receiver) = oneshot::channel();
        let left = quiet.then(CancellationToken::new);
        let _left = left.clone().map(CancellationToken::drop_guard);
        let answer = Some(Answer { sender, left });
        self.put(cmd, answer);
        Ticket { receiver, _left }
    }
}
struct Request {
    cmd: Command,
    answer: Option<Answer>,
    shown: Option<u64>,
}
/// Who waits for the end of a command.
pub(crate) struct Answer {
    sender: oneshot::Sender<std::result::Result<(), Refused>>,
    /// Only the sender of the command shows its error, and this tells that it
    /// does not wait any more.
    left: Option<CancellationToken>,
}
impl Answer {
    pub fn left(&self) -> Option<CancellationToken> {
        self.left.clone()
    }
}
/// Why a command did not work.
pub(crate) type Refused = Arc<anyhow::Error>;
/// The end of a command that a window sent.
pub struct Ticket {
    receiver: oneshot::Receiver<std::result::Result<(), Refused>>,
    _left: Option<DropGuard>,
}
impl Ticket {
    #[cfg(test)]
    pub(crate) fn of(receiver: oneshot::Receiver<std::result::Result<(), Refused>>) -> Self {
        let _left = None;
        Self { receiver, _left }
    }
    /// None while the app works on the command. The answer comes only once. The
    /// window draws a frame when it is there.
    pub fn answer(&mut self) -> Option<std::result::Result<(), String>> {
        let result = self.result()?;
        Some(result.map_err(|error| format!("{error:#}")))
    }
    pub(crate) fn result(&mut self) -> Option<std::result::Result<(), Refused>> {
        match self.receiver.try_recv() {
            Ok(result) => Some(result),
            Err(oneshot::error::TryRecvError::Empty) => None,
            Err(oneshot::error::TryRecvError::Closed) => {
                Some(Err(Arc::new(anyhow::anyhow!("The command was cancelled"))))
            }
        }
    }
}
/// A slow command that runs beside the others. `Command::Cancel` ends it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Job {
    pub id: u64,
    /// What it does, for example "Importing Notes.phd".
    pub name: String,
}
pub enum Update {
    Account(ph_sdk::Client),
    Snapshot(Arc<Snapshot>),
    Saved,
    Error(String),
    /// The person installed or removed a package.
    Packages {
        packages: ph_runtime::Packages,
        models: BTreeMap<String, ModelInfo>,
    },
    /// A document of a file needs a newer package.
    Newer(NewerVersion),
    /// Something that the person asked for is ready.
    Told(Notice, String),
    /// The files that go to a drive, in the order in which they start. A file
    /// stays there until the person takes it off.
    Uploads(Vec<Arc<Upload>>),
    /// All slow commands that run now. The oldest one is the first.
    Jobs(Vec<Job>),
    /// An exchange with each server starts. Each one sends its own end.
    Syncing,
    Synced {
        channel: String,
        report: SyncReport,
    },
    SyncError {
        channel: String,
        error: String,
        /// The server does not permit the drive to this account.
        refused: bool,
    },
    /// Whether the app can still write to its store.
    Writer(Writer),
    /// Nobody works for the window any more, and it did not ask for that.
    Closed,
}
struct ReturnPath {
    context: egui::Context,
    target: mpsc::Sender<Update>,
    /// For the account that is signed in now.
    online: watch::Sender<Online>,
    /// As in `Commands`.
    changes: Arc<AtomicU64>,
    /// The window asked for the end.
    closing: bool,
}
impl Drop for ReturnPath {
    /// Also after a panic, so that a window never waits for nobody.
    fn drop(&mut self) {
        if self.closing {
            return;
        }
        if !std::thread::panicking() {
            return self.send(Update::Closed);
        }
        let _ = self.target.send(Update::Closed);
        // The lock of the window can be what failed: in a debug build it panics
        // after 10 seconds. A second panic here would end the app at once, and
        // a test program then says nothing at all.
        let context = self.context.clone();
        let _ = std::thread::Builder::new().spawn(move || context.request_repaint());
    }
}
impl ReturnPath {
    fn send(&self, msg: Update) {
        let _ = self.target.send(msg);
        self.context.request_repaint();
    }
    /// Show an error, unless the one who sent the command does it. A dialog
    /// that closed before the end shows nothing any more.
    fn fail(&self, answer: Option<&Answer>, error: &anyhow::Error) {
        let left = answer.and_then(|answer| answer.left.as_ref());
        if left.is_none_or(CancellationToken::is_cancelled) && !error.is::<crate::work::Left>() {
            let newer = error.downcast_ref::<NewerVersion>().cloned();
            let error = || Update::Error(format!("{error:#}"));
            self.send(newer.map_or_else(error, Update::Newer));
        }
    }
    fn answer(&self, answer: Option<Answer>, result: std::result::Result<(), Refused>) {
        if let Some(answer) = answer {
            let _ = answer.sender.send(result);
            self.context.request_repaint();
        }
    }
}
/// Window-side handles. Drain updates each frame. Schedule slow reads
/// on the background executor instead of blocking the native event loop.
pub struct Session {
    #[cfg(feature = "embedded")]
    pub graphql: crate::GraphClient,
    pub client: ph_sdk::Client,
    /// The one that has the exchanges, because it remembers their channels.
    pub(crate) online: watch::Receiver<Online>,
    pub executor: tokio::runtime::Handle,
    pub packages: ph_runtime::Packages,
    pub commands: Commands,
    pub updates: mpsc::Receiver<Update>,
    /// The documents that the system opens, for a window that asks for their
    /// drive.
    pub(crate) offers: mpsc::Receiver<std::path::PathBuf>,
    pub models: BTreeMap<String, ModelInfo>,
    pub did: String,
    /// Whether a person can delete the local data here, or why not.
    pub(crate) clearable: std::result::Result<(), String>,
    pub initial: Arc<Snapshot>,
}
impl Session {
    /// A session without a window, for the tests of an editor. It uses the
    /// current Tokio runtime and ends when it is dropped.
    pub async fn headless(ws: Workspace, context: egui::Context) -> Result<Self> {
        let start = Start::read(&ws).await?;
        let executor = tokio::runtime::Handle::current();
        Ok(launch(&executor, ws, start, context).0)
    }
}
pub(crate) fn models(w: &Workspace) -> BTreeMap<String, ModelInfo> {
    w.runtime
        .reactor()
        .registry()
        .iter()
        .map(|model| {
            let about = &model.definition()["model"];
            let name = about["name"].as_str().unwrap_or(model.id());
            (
                model.id().into(),
                ModelInfo {
                    id: model.id().into(),
                    name: name.into(),
                    version: model.version(),
                    extension: about["extension"].as_str().unwrap_or_default().into(),
                    specification: model.specification().clone(),
                },
            )
        })
        .collect()
}
/// What a window starts with.
pub(crate) struct Start {
    /// Received since before the read of the catalog.
    events: broadcast::Receiver<Event>,
    catalog: Catalog,
    pub initial: Snapshot,
}
impl Start {
    pub fn look(&self) -> crate::theme::Look {
        self.initial.prefs.look
    }
    pub async fn read(ws: &Workspace) -> Result<Self> {
        Listed::read(ws).await?.start(ws).await
    }
}
/// The long part of a start. It does not know yet what the window shows.
pub(crate) struct Listed {
    events: broadcast::Receiver<Event>,
    catalog: Catalog,
    logins: u64,
}
impl Listed {
    pub async fn read(ws: &Workspace) -> Result<Self> {
        let events = ws.runtime.reactor().subscribe();
        let catalog = ws.catalog().await?;
        Ok(Self {
            events,
            catalog,
            logins: ws.logins,
        })
    }
    /// Also with what the workspace got since the read.
    pub async fn start(mut self, ws: &Workspace) -> Result<Start> {
        if self.logins != ws.logins {
            // Another account can read other documents, also in another store.
            self = Self::read(ws).await?;
        }
        self.catalog.receive(&mut self.events);
        self.catalog.sort_again();
        self.catalog.refresh(&ws.runtime.client.read()).await?;
        let initial = ws.show(&mut self.catalog).await?;
        Ok(Start {
            events: self.events,
            catalog: self.catalog,
            initial,
        })
    }
}
pub(crate) fn launch(
    executor: &tokio::runtime::Handle,
    mut ws: Workspace,
    start: Start,
    context: egui::Context,
) -> (Session, JoinHandle<Result<()>>) {
    ws.stay(&start.initial);
    let (sender, receive) = channel::unbounded_channel();
    let (target, updates) = mpsc::channel();
    let (online, current) = watch::channel(Online::new(&ws));
    let changes = Arc::<AtomicU64>::default();
    let session = Session {
        #[cfg(feature = "embedded")]
        graphql: ws.graphql(),
        client: ws.runtime.client.clone(),
        online: current,
        executor: executor.clone(),
        packages: ws.runtime.manager.packages(),
        commands: Commands {
            sender,
            changes: changes.clone(),
            shown: None,
        },
        updates,
        offers: mpsc::channel().1,
        clearable: ws.runtime.config.clearable().map_err(|e| e.to_string()),
        models: models(&ws),
        did: ws.runtime.key.did().into(),
        initial: Arc::new(start.initial),
    };
    let back = ReturnPath {
        context,
        target,
        online,
        changes,
        closing: false,
    };
    let actor = actor(ws, start.catalog, start.events, receive, back);
    let job = executor.spawn(actor.boxed());
    (session, job)
}

async fn actor(
    mut ws: Workspace,
    mut catalog: Catalog,
    mut events: broadcast::Receiver<Event>,
    mut commands: channel::UnboundedReceiver<Request>,
    mut ui: ReturnPath,
) -> Result<()> {
    let mut writer = ws.runtime.writer();
    let mut servers = Servers::default();
    let mut resumed = Resumed::default();
    resumed.start(&ws.sync).await;
    let mut jobs = Jobs::default();
    let mut uploads = Uploads::default();
    let mut links = Links::default();
    let mut people = JoinSet::new();
    people.extend(ws.find_person());
    if servers.follow(&ws).await {
        ui.send(Update::Syncing);
    }
    // The next snapshot is the first one of this account.
    let mut arrived = false;
    loop {
        links.follow(&ws);
        if uploads.start(&ws.runtime.client, &ws.imports) {
            ui.send(Update::Uploads(uploads.list()));
        } else if uploads.idle() {
            catalog.end_questions();
        }
        // It comes after the snapshot, so that a window never shows the state
        // from before a command that worked.
        let mut answer = None;
        // Nothing here waits for a server, a dialog or a large file. All of
        // that runs in `servers`, `jobs` and `uploads`.
        tokio::select! {
            Ok(()) = writer.changed() => {
                let state = *writer.borrow_and_update();
                ui.send(Update::Writer(state));
                match state {
                    Writer::Taken | Writer::Broken => break,
                    // What the outage hid comes with the next snapshot.
                    Writer::Ready => catalog.forget(),
                    Writer::Waiting => continue,
                }
            }
            request = commands.recv() => {
                let Some(Request { cmd: command, answer: asked, shown }) = request else { break };
                let same = shown.is_none_or(|shown| shown == ui.changes.load(SeqCst));
                if !same && !command.is_of_window() {
                    let error = anyhow::anyhow!("The account changed before this was done. Do it again if you still want it.");
                    ui.fail(asked.as_ref(), &error);
                    ui.answer(asked, Err(Arc::new(error)));
                    continue;
                }
                let edited = !matches!(
                    command,
                    Command::Refresh
                        | Command::Location { .. }
                        | Command::Select(_)
                        | Command::Look(_)
                        | Command::Developer(_)
                        | Command::Switchboard(_)
                );
                let answered = matches!(command, Command::EditorRead(..));
                let message = match &command {
                    Command::RemoveNode { id, .. } if catalog.has_folder(id) => {
                        Some((Notice::Deleted, "Folder deleted"))
                    }
                    Command::RemoveNode { .. } => Some((Notice::Deleted, "File deleted")),
                    Command::New { model, .. } | Command::NewProtected { model, .. }
                        if is_drive(model) =>
                    {
                        Some((Notice::Success, ADDED))
                    }
                    Command::DeleteDrive { .. } => {
                        Some((Notice::Deleted, "Drive successfully deleted"))
                    }
                    _ => None,
                };
                match &command {
                    Command::Close => {
                        ui.closing = true;
                        break;
                    }
                    Command::Sync => {
                        if servers.wake() {
                            ui.send(Update::Syncing);
                        }
                        ui.answer(asked, Ok(()));
                        continue;
                    }
                    Command::Cancel(id) => {
                        jobs.cancel(*id);
                        ui.send(Update::Jobs(jobs.list()));
                        ui.answer(asked, Ok(()));
                        continue;
                    }
                    Command::Upload(change) => {
                        uploads.apply(change.clone(), &ws.prefs);
                        ui.send(Update::Uploads(uploads.list()));
                        ui.answer(asked, Ok(()));
                        continue;
                    }
                    Command::Refresh => catalog.forget(),
                    Command::DeleteDrive { drive, .. } => {
                        for peer in ws.prefs.of_drive(drive) {
                            servers.stop(&peer.id).await;
                        }
                    }
                    // No exchange may use a channel that is removed.
                    Command::Disconnect(id) => servers.stop(id).await,
                    Command::Offline(true) => {
                        jobs.cancel_network();
                        ui.send(Update::Jobs(jobs.list()));
                    }
                    _ => (),
                }
                let result = match ws.begin(command) {
                    Ok(Step::Later(work)) => {
                        jobs.start(work, asked);
                        ui.send(Update::Jobs(jobs.list()));
                        continue;
                    }
                    Ok(Step::Now(command)) => ws.run(*command).boxed().await,
                    Err(error) => Err(error),
                };
                if answered {
                    ui.answer(asked, result.map_err(Arc::new));
                    continue;
                }
                if let (Ok(()), Some((notice, message))) = (&result, message) {
                    ui.send(Update::Told(notice, message.into()));
                }
                match &result {
                    Ok(()) if edited => ui.send(Update::Saved),
                    Ok(()) => (),
                    Err(error) => ui.fail(asked.as_ref(), error),
                }
                answer = Some((asked, result));
            }
            Some((quiet, asked, result)) = jobs.next() => {
                if quiet {
                    ui.send(Update::Jobs(jobs.list()));
                    continue;
                }
                let account = matches!(result, Ok(Finished::Account(_)));
                let changed = matches!(result, Ok(Finished::Package(_)));
                if changed || account {
                    // They work for the account or the services that end here.
                    servers.stop_all().await;
                    resumed.stop().await;
                }
                if account {
                    for error in jobs.cancel_all().await {
                        ui.send(Update::Error(format!(
                            "In the data of the earlier account: {error}. When you use that account again, these documents are in Settings, All documents"
                        )));
                    }
                    uploads.clear();
                    ui.send(Update::Uploads(vec![]));
                    catalog.forget();
                }
                let message = match &result {
                    Ok(Finished::Told(message)) => Some(message.clone()),
                    Ok(Finished::Added(_)) => Some(ADDED.into()),
                    Ok(Finished::Package(change)) => Some(change.1.clone()),
                    _ => None,
                };
                let result = match result {
                    Ok(finished) => ws.finish(finished).boxed().await,
                    Err(error) => Err(error),
                };
                if changed || account {
                    // The new model can be the one that documents wait for.
                    resumed.start(&ws.sync).await;
                }
                if changed {
                    // Also after an error: the services can have failed alone.
                    ui.send(Update::Packages {
                        packages: ws.runtime.manager.packages(),
                        models: models(&ws),
                    });
                }
                if let (Ok(()), Some(message)) = (&result, message) {
                    ui.send(Update::Told(Notice::Success, message));
                }
                if account {
                    arrived = result.is_ok();
                    // The account can have a store of its own.
                    writer = ws.runtime.writer();
                    ui.changes.fetch_add(1, SeqCst);
                    events = ws.runtime.reactor().subscribe();
                    ui.send(Update::Packages {
                        packages: ws.runtime.manager.packages(),
                        models: models(&ws),
                    });
                    ui.online.send_replace(Online::new(&ws));
                    ui.send(Update::Account(ws.runtime.client.clone()));
                    let state = *writer.borrow_and_update();
                    ui.send(Update::Writer(state));
                }
                ui.send(Update::Jobs(jobs.list()));
                match &result {
                    Ok(()) => ui.send(Update::Saved),
                    Err(error) => ui.fail(asked.as_ref(), error),
                }
                answer = Some((asked, result));
            }
            question = uploads.next() => {
                let Some(question) = question else {
                    if let Some(newer) = uploads.newer() {
                        ui.send(Update::Newer(newer));
                    }
                    ui.send(Update::Uploads(uploads.list()));
                    continue;
                };
                catalog.receive(&mut events);
                let view = ws.runtime.client.read();
                let answer = async {
                    catalog.refresh(&view).await?;
                    catalog.has(&view, &question).await
                };
                let answer = answer.await;
                let _ = question.answer.send(answer);
            }
            event = events.recv() => {
                if matches!(event, Ok(Event::Job { .. })) {
                    continue;
                }
                catalog.note(event.ok());
            }
            Some(Ok(named)) = people.join_next() => {
                if let Err(error) = ws.found_person(named).await {
                    ui.send(Update::Error(format!("{error:#}")));
                }
            }
            (found, first) = links.next() => {
                let found = match found {
                    Ok(found) => Ok(found),
                    Err(error) => {
                        if first {
                            ui.send(Update::Error(format!(
                                "A drive of the configuration has no connection yet. The app tries again. {error:#}"
                            )));
                        }
                        // The other servers can have answered.
                        ws.runtime.known_peers().await
                    }
                };
                let attached = match found {
                    Ok(found) => ws.attach(found).await,
                    Err(error) => Err(error),
                };
                if let Err(error) = attached {
                    ui.send(Update::Error(format!("{error:#}")));
                }
            }
            end = servers.next() => {
                if end.news {
                    let channel = end.server;
                    ui.send(match end.result {
                        Ok(report) => Update::Synced { channel, report },
                        Err(error) => Update::SyncError {
                            channel,
                            error: error.to_string(),
                            refused: crate::online::is_forbidden(&error),
                        },
                    });
                }
                if !end.changed {
                    continue;
                }
            }
        }
        let started = servers.follow(&ws).await;
        // Coalesce multiple job and projection notifications. The view,
        // never a broadcast payload, is the source of the next frame.
        catalog.receive(&mut events);
        let snapshot = async {
            catalog.refresh(&ws.runtime.client.read()).await?;
            ws.show(&mut catalog).await
        };
        match snapshot.await {
            Ok(snapshot) => {
                // As at a start: what closed while the account was away is old.
                if !std::mem::take(&mut arrived) {
                    match ws.gone(&snapshot).await {
                        Ok(Some(message)) => ui.send(Update::Told(Notice::Plain, message)),
                        Ok(None) => (),
                        Err(error) => ui.send(Update::Error(error.to_string())),
                    }
                }
                ws.stay(&snapshot);
                ui.send(Update::Snapshot(Arc::new(snapshot)));
            }
            Err(error) => ui.send(Update::Error(error.to_string())),
        }
        if let Some((asked, result)) = answer {
            ui.answer(asked, result.map_err(Arc::new));
        }
        // The window has the names of the new servers now. The others have an
        // exchange too, so that each of them reports its end.
        if started && servers.wake() {
            ui.send(Update::Syncing);
        }
    }
    tokio::join!(jobs.close(), servers.stop_all(), resumed.stop());
    ws.close().await
}

#[cfg(test)]
pub(crate) mod tests;
