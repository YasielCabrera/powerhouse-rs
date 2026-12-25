use crate::catalog::Catalog;
use crate::egui;
use crate::network::{Links, Servers};
use crate::theme::Notice;
use crate::uploads::{Upload, Uploads};
use crate::work::{Finished, Jobs, Step};
use crate::workspace::{Command, Snapshot, Workspace};
use anyhow::Result;
use ph_runtime::SyncReport;
use ph_sdk::{CancellationToken, Event};
use ph_sync::SyncManager;
use serde_json::Value;
use std::{
    collections::BTreeMap,
    sync::{Arc, mpsc},
};
use tokio::{
    sync::{broadcast, mpsc as channel, watch},
    task::JoinHandle,
};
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
pub struct Commands(channel::UnboundedSender<Command>);
impl Commands {
    pub fn send(&self, cmd: Command) -> bool {
        self.0.send(cmd).is_ok()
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
    },
    Closed,
}
struct ReturnPath {
    context: egui::Context,
    target: mpsc::Sender<Update>,
    /// For the account that is signed in now.
    sync: watch::Sender<SyncManager>,
}
impl ReturnPath {
    fn send(&self, msg: Update) {
        let _ = self.target.send(msg);
        self.context.request_repaint();
    }
}
/// Window-side handles. Drain updates each frame. Schedule slow reads
/// on the background executor instead of blocking the native event loop.
pub struct Session {
    #[cfg(feature = "embedded")]
    pub graphql: crate::GraphClient,
    pub client: ph_sdk::Client,
    /// The one that has the exchanges, because it remembers their channels.
    pub(crate) sync: watch::Receiver<SyncManager>,
    pub executor: tokio::runtime::Handle,
    pub packages: ph_runtime::Packages,
    pub commands: Commands,
    pub updates: mpsc::Receiver<Update>,
    pub models: BTreeMap<String, ModelInfo>,
    pub did: String,
    pub initial: Arc<Snapshot>,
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
    initial: Snapshot,
}
impl Start {
    pub fn look(&self) -> crate::theme::Look {
        self.initial.prefs.look
    }
    pub async fn read(ws: &Workspace) -> Result<Self> {
        let events = ws.runtime.reactor().subscribe();
        let mut catalog = ws.catalog().await?;
        let initial = ws.show(&mut catalog).await?;
        Ok(Self {
            events,
            catalog,
            initial,
        })
    }
}
pub(crate) fn launch(
    rt: &tokio::runtime::Runtime,
    mut ws: Workspace,
    start: Start,
    context: egui::Context,
) -> (Session, JoinHandle<Result<()>>) {
    ws.stay(&start.initial);
    let (sender, receive) = channel::unbounded_channel();
    let (target, updates) = mpsc::channel();
    let (sync, current) = watch::channel(ws.sync.clone());
    let session = Session {
        #[cfg(feature = "embedded")]
        graphql: ws.graphql(),
        client: ws.runtime.client.clone(),
        sync: current,
        executor: rt.handle().clone(),
        packages: ws.runtime.manager.packages(),
        commands: Commands(sender),
        updates,
        models: models(&ws),
        did: ws.runtime.key.did().into(),
        initial: Arc::new(start.initial),
    };
    let job = rt.spawn(actor(
        ws,
        start.catalog,
        start.events,
        receive,
        ReturnPath {
            context,
            target,
            sync,
        },
    ));
    (session, job)
}

async fn actor(
    mut ws: Workspace,
    mut catalog: Catalog,
    mut events: broadcast::Receiver<Event>,
    mut commands: channel::UnboundedReceiver<Command>,
    ui: ReturnPath,
) -> Result<()> {
    let lost: CancellationToken = ws.runtime.lost();
    let mut servers = Servers::default();
    let mut jobs = Jobs::default();
    let mut uploads = Uploads::default();
    let mut links = Links::default();
    if servers.follow(&ws).await {
        ui.send(Update::Syncing);
    }
    loop {
        links.follow(&ws);
        if uploads.start(&ws.runtime.client, &ws.imports) {
            ui.send(Update::Uploads(uploads.list()));
        } else if uploads.idle() {
            catalog.end_questions();
        }
        // Nothing here waits for a server, a dialog or a large file. All of
        // that runs in `servers`, `jobs` and `uploads`.
        tokio::select! {
            () = lost.cancelled() => {
                ui.send(Update::Closed);
                break;
            }
            command = commands.recv() => {
                let Some(command) = command else { break };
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
                let removed = match &command {
                    Command::RemoveNode { id, .. } => Some(catalog.has_folder(id)),
                    _ => None,
                };
                match &command {
                    Command::Close => break,
                    Command::Sync => {
                        if servers.wake() {
                            ui.send(Update::Syncing);
                        }
                        continue;
                    }
                    Command::Cancel(id) => {
                        jobs.cancel(*id);
                        ui.send(Update::Jobs(jobs.list()));
                        continue;
                    }
                    Command::Upload(change) => {
                        uploads.apply(change.clone(), &ws.prefs);
                        ui.send(Update::Uploads(uploads.list()));
                        continue;
                    }
                    Command::Refresh => catalog.forget(),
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
                        jobs.start(work);
                        ui.send(Update::Jobs(jobs.list()));
                        continue;
                    }
                    Ok(Step::Now(command)) => ws.run(*command).await,
                    Err(error) => Err(error),
                };
                if answered {
                    continue;
                }
                if let (Ok(()), Some(folder)) = (&result, removed) {
                    let message = if folder { "Folder deleted" } else { "File deleted" };
                    ui.send(Update::Told(Notice::Deleted, message.into()));
                }
                match result {
                    Ok(()) if edited => ui.send(Update::Saved),
                    Ok(()) => (),
                    Err(error) => ui.send(Update::Error(format!("{error:#}"))),
                }
            }
            Some((quiet, result)) = jobs.next() => {
                if quiet {
                    ui.send(Update::Jobs(jobs.list()));
                    continue;
                }
                let account = matches!(result, Ok(Finished::Account(_)));
                if account {
                    // They work for the account that ends here.
                    servers.stop_all().await;
                    jobs.cancel_all();
                    uploads.clear();
                    ui.send(Update::Uploads(vec![]));
                    catalog.forget();
                }
                if let Ok(Finished::Told(message)) = &result {
                    ui.send(Update::Told(Notice::Success, message.clone()));
                }
                let result = match result {
                    Ok(finished) => ws.finish(finished).await,
                    Err(error) => Err(error),
                };
                if account {
                    ui.sync.send_replace(ws.sync.clone());
                    ui.send(Update::Account(ws.runtime.client.clone()));
                }
                ui.send(Update::Jobs(jobs.list()));
                match result {
                    Ok(()) => ui.send(Update::Saved),
                    Err(error) => ui.send(Update::Error(format!("{error:#}"))),
                }
            }
            question = uploads.next() => {
                let Some(question) = question else {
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
                        Err(error) => Update::SyncError { channel, error: error.to_string() },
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
                ws.stay(&snapshot);
                ui.send(Update::Snapshot(Arc::new(snapshot)));
            }
            Err(error) => ui.send(Update::Error(error.to_string())),
        }
        // The window has the names of the new servers now. The others have an
        // exchange too, so that each of them reports its end.
        if started && servers.wake() {
            ui.send(Update::Syncing);
        }
    }
    tokio::join!(jobs.close(), servers.stop_all());
    ws.close().await
}

#[cfg(test)]
mod tests;
