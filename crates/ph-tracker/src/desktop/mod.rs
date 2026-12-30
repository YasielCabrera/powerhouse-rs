//! Application-owned desktop window. The SDK supplies the signed workspace,
//! asynchronous storage, network ownership and shutdown.
mod board;
mod dialogs;
mod journey;
use crate::{Board, Card, Priority, Stage, TYPE, model};
use anyhow::{Context as _, Result, ensure};
use clap::Parser;
use dialogs::Dialog;
use ph_desktop::theme::{
    self, Field, Tokens, label, modal_title, primary, quiet, secondary, select, text, tool,
    weighted,
};
use ph_desktop::{
    Command, Config, Desktop, Session, Update, Workspace, eframe,
    egui::*,
    icons as icon,
    runtime::{Peer, Writer},
    sdk::{Action, DocumentKey, Filter, system_models},
    start::Report,
    workspace::Snapshot,
};
use serde_json::json;
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{Arc, mpsc},
};
use uuid::Uuid;

#[derive(Parser)]
#[command(about = "Project tracker • local-first Powerhouse desktop")]
pub struct Options {
    #[arg(long, env = "PH_USER_DATA_DIR")]
    data_dir: Option<PathBuf>,
    #[arg(long)]
    demo: bool,
    /// Join a server's code-first project drive and remember the connection.
    #[arg(long, requires = "drive")]
    url: Option<String>,
    #[arg(long, requires = "url", allow_hyphen_values = true)]
    drive: Option<String>,
    #[arg(long, requires = "url")]
    authenticate: bool,
    #[arg(long)]
    audience: Option<String>,
    #[arg(long, default_value_t = 1250)]
    width: u16,
    #[arg(long, default_value_t = 828)]
    height: u16,
    /// Capture the native window after rendering.
    #[arg(long)]
    capture: Option<PathBuf>,
    #[arg(long, hide = true, requires = "capture")]
    exercise: bool,
    #[arg(long, hide = true, requires = "capture", conflicts_with = "exercise")]
    reconnect: bool,
    /// Import these .phd or .phdm files.
    files: Vec<PathBuf>,
}
impl Options {
    /// A captured window is a test, so it opens no dialog.
    pub fn report(&self) -> Report {
        if self.capture.is_some() {
            Report::Print
        } else {
            Report::Dialog
        }
    }
}
async fn prepare(ws: &mut Workspace, opts: &Options) -> Result<()> {
    ws.include_history(opts.capture.is_some());
    if let (Some(url), Some(drive)) = (&opts.url, &opts.drive) {
        let mut peer = Peer::new("project-hub", url, drive);
        peer.authenticated = opts.authenticate;
        peer.audience = opts.audience.clone();
        ws.apply(Command::Connect(peer)).await?;
        ws.exchange().await?;
        ws.apply(Command::Location {
            drive: Some(DocumentKey::main(drive)),
            folder: None,
        })
        .await?;
    }
    if opts.reconnect {
        ensure!(ws.prefs.offline, "expected saved offline preference");
        let current = ws.snapshot().await?.selected.context("no reopened board")?;
        let state: Board = serde_json::from_value(current.state["global"].clone())?;
        ensure!(
            state.cards.iter().any(|v| v.title == journey::TITLE),
            "offline work missing after restart"
        );
        ws.apply(Command::Offline(false)).await?;
        ws.exchange().await?;
    }
    let filter = Filter {
        document_type: Some(TYPE.into()),
        parent_id: ws.prefs.drive.as_ref().map(|k| k.document_id.clone()),
        ..Default::default()
    };
    let all = ws.runtime.client.read().complete();
    let boards = all.find(&filter).await?;
    if boards.is_empty() {
        if ws.prefs.drive.is_none() {
            ws.apply(Command::New {
                model: system_models::DRIVE.into(),
                name: "Studio".into(),
            })
            .await?;
        }
        ws.apply(Command::New {
            model: TYPE.into(),
            name: if opts.demo {
                "Launch readiness"
            } else {
                "My project"
            }
            .into(),
        })
        .await?;
        if opts.demo {
            seed(ws).await?;
        }
    } else if !boards
        .iter()
        .any(|b| ws.prefs.selected.as_ref() == Some(&b.key()))
    {
        ws.apply(Command::Select(boards[0].key())).await?;
    }
    if opts.exercise {
        ws.apply(Command::Offline(true)).await?;
    }
    let selected = ws.prefs.selected.as_ref().context("no board selected")?;
    println!(
        "{}",
        json!({"board":selected.document_id,"drive":ws.prefs.drive.as_ref().map(|k|&k.document_id),"key":ws.runtime.key.did()})
    );
    Ok(())
}

async fn seed(ws: &mut Workspace) -> Result<()> {
    let adds = crate::sample()
        .into_iter()
        .map(|card| Action::new("ADD_CARD", json!({"card":card})))
        .collect();
    let key = ws.prefs.selected.clone().context("missing board")?;
    ws.apply(Command::Execute(key, adds)).await
}

pub fn run(opts: Options) -> Result<()> {
    let (mut cfg, title) = ph_desktop::launch(
        Config::at(".tracker"),
        "Project tracker",
        opts.data_dir.clone(),
        option_env!("PH_DESKTOP_BUNDLE"),
    )?;
    cfg.examples = false;
    cfg.document_drive = true;
    let app = Desktop::new(cfg)
        .model(model()?)?
        .title(title)
        .window_size(opts.width.into(), opts.height.into())
        .open(opts.files.iter().cloned());
    let (tx, rx) = mpsc::channel();
    let capture = opts.capture.clone();
    let testing = capture.is_some();
    let exercise = opts.exercise;
    app.run_window(
        async |ws| prepare(ws, &opts).await,
        move |_, session| {
            let journey = capture.map(|file| journey::Test::new(file, exercise, tx));
            Ok(Box::new(Window::new(session, journey)))
        },
    )?;
    if testing {
        rx.try_recv().context("capture was interrupted")??;
    }
    Ok(())
}

struct Window {
    session: Session,
    data: Arc<Snapshot>,
    search: String,
    owner: Option<String>,
    priority: Option<Priority>,
    dialog: Option<Dialog>,
    notice: Option<String>,
    channels: Channels,
    syncing: bool,
    journey: Option<journey::Test>,
    targets: journey::Targets,
}
/// The channels that do not work. The session tells each error only once.
#[derive(Default)]
struct Channels {
    failed: BTreeMap<String, String>,
    /// The person closed the message. The status still shows the problem.
    dismissed: bool,
}
impl Channels {
    fn fail(&mut self, channel: String, error: String) {
        self.failed.insert(channel, error);
        self.dismissed = false;
    }
    fn message(&self) -> Option<&String> {
        self.failed.values().next().filter(|_| !self.dismissed)
    }
}
impl Window {
    fn new(session: Session, journey: Option<journey::Test>) -> Self {
        Self {
            data: session.initial.clone(),
            session,
            search: String::new(),
            owner: None,
            priority: None,
            dialog: None,
            notice: None,
            channels: Channels::default(),
            syncing: false,
            journey,
            targets: Default::default(),
        }
    }
    fn send(&self, command: Command) {
        self.session.commands.send(command);
    }
    fn board(&self) -> Option<Board> {
        let doc = self.data.selected.as_ref()?;
        if doc.header.document_type != TYPE {
            return None;
        }
        serde_json::from_value(doc.state["global"].clone()).ok()
    }
    fn key(&self) -> Option<DocumentKey> {
        self.data.selected.as_ref().map(|d| d.key())
    }
    /// Send these edits, if there are any. The dialog shows their error.
    fn actions(&self, ops: Vec<Action>) -> Option<ph_desktop::Ticket> {
        let key = self.key().filter(|_| !ops.is_empty())?;
        Some(self.session.commands.ask(Command::Execute(key, ops)))
    }
    fn poll(&mut self) {
        for update in self.session.updates.try_iter() {
            match update {
                Update::Snapshot(data) => {
                    let peers = &data.prefs.peers;
                    let failed = &mut self.channels.failed;
                    failed.retain(|id, _| peers.iter().any(|peer| peer.id == *id));
                    self.data = data;
                }
                Update::Account(client) => {
                    self.session.client = client;
                    self.channels = Channels::default();
                }
                Update::Saved => self.notice = None,
                Update::Error(err) => self.notice = Some(err),
                Update::Newer(newer) => self.notice = Some(newer.to_string()),
                Update::Packages { packages, models } => {
                    self.session.packages = packages;
                    self.session.models = models;
                }
                Update::Jobs(_) | Update::Told(..) | Update::Uploads(_) => {}
                Update::Syncing => self.syncing = true,
                Update::Synced { channel, .. } => {
                    self.syncing = false;
                    self.channels.failed.remove(&channel);
                }
                Update::SyncError { channel, error, .. } => {
                    self.syncing = false;
                    self.channels.fail(channel, error);
                }
                Update::Writer(Writer::Taken) => {
                    self.notice = Some("This workspace is now owned by another process.".into())
                }
                Update::Closed if self.notice.is_none() => {
                    self.notice = Some("This workspace stopped. Start the app again.".into())
                }
                Update::Writer(_) | Update::Closed => {}
            }
        }
    }
}
impl eframe::App for Window {
    fn ui(&mut self, ui: &mut Ui, _: &mut eframe::Frame) {
        self.poll();
        self.render(ui);
        self.modal(ui.ctx());
        if let Some(test) = &mut self.journey {
            test.frame(ui.ctx(), &self.data, &self.targets, self.notice.as_deref());
        }
    }
    fn raw_input_hook(&mut self, _: &Context, raw: &mut RawInput) {
        if let Some(t) = &mut self.journey {
            t.input(raw);
        }
    }
    fn on_exit(&mut self, _: Option<&eframe::glow::Context>) {
        self.send(Command::Close);
    }
}

#[cfg(test)]
mod tests {
    use super::Channels;

    #[test]
    fn a_channel_that_works_does_not_hide_another_one_that_fails() {
        let mut channels = Channels::default();
        channels.fail("a".into(), "no connection".into());
        channels.failed.remove("b");
        assert!(channels.message().is_some());
        channels.dismissed = true;
        assert!(channels.message().is_none());
        assert!(!channels.failed.is_empty());
        channels.fail("b".into(), "refused".into());
        assert!(channels.message().is_some());
    }
}
