//! The window of `Desktop::run`. The rail is always there, and next to it is
//! one page. A new screen is one more `Page` with a file in `shell/`, or one
//! more `Dialog`.
use crate::{
    EditorFactory, ModelInfo,
    dialogs::{Around, Dialog, DialogState, Next},
    editor::{Actions, Editor, EditorContext},
    egui::*,
    icons as icon,
    measure::Measure,
    session::{Job, Session, Update},
    smoke::{Smoke, Still},
    start::open,
    theme::*,
    unused::{Unused, give_back},
    uploads::Upload,
    workspace::{
        ARCHIVES, Command, Item, Preferences, Snapshot, archive_name, is_archive, is_drive,
    },
};
use ph_runtime::Packages;
use ph_sdk::{Document, DocumentKey};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};

mod about;
mod account;
pub(crate) mod assets;
mod connection;
mod document;
mod documents;
mod drive;
mod gate;
mod home;
mod missing;
mod packages;
mod pictures;
mod rail;
mod revisions;
mod settings;
mod states;
mod status;
mod timeline;
mod toolbar;
mod upgrade;
mod uploads;
#[cfg(not(target_os = "macos"))]
pub(crate) use assets::icon;
use assets::{Asset, Assets};
pub(crate) use rail::drive_icon;
use settings::Settings;

/// What is next to the rail.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Page {
    Home,
    /// The folders and documents of the open drive.
    Drive,
    /// The server does not permit the open drive to this account.
    Refused,
    Document,
    Settings,
}
/// The number of commands with a message. The last one counts the others.
const SHOWN_JOBS: usize = 3;
/// How long a message stays that closes itself.
const TOLD: Duration = Duration::from_secs(5);
/// How long the window waits for a drive that the person added, to open it.
const ARRIVES: Duration = Duration::from_secs(30);
/// A command that ends before this gets no message.
const SHOW_JOB: Duration = Duration::from_millis(300);

#[derive(Debug, Default, Clone, Copy, Eq, PartialEq)]
pub(crate) enum Tab {
    #[default]
    Editor,
    Actions,
    State,
}
/// What the person wants to see of a document that opens now.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Wanted {
    History,
    Sharing,
}
pub(crate) struct Shell {
    session: Session,
    data: Arc<Snapshot>,
    explorer: drive::Explorer,
    statuses: status::Statuses,
    gradient: home::Gradient,
    assets: Assets,
    pictures: pictures::Pictures,
    /// The open entry of the settings. The session does not remember it.
    settings: Option<Settings>,
    /// The entry of the settings that opened the document. The person gets
    /// back to it.
    opened_from: Option<Settings>,
    /// The page of a document closes now.
    leaves: bool,
    tab: Tab,
    wanted: Option<(DocumentKey, Wanted)>,
    naming: Option<toolbar::Naming>,
    history: Option<revisions::Revisions>,
    timeline: timeline::Timeline,
    states: states::States,
    upgrade: Option<upgrade::Upgrade>,
    /// The documents whose message about a newer version is closed.
    current: BTreeSet<DocumentKey>,
    missing: missing::Missing,
    /// Another program has the store now.
    connection: connection::Connection,
    search: String,
    dialog: Option<DialogState>,
    /// The documents that the system opened. They wait for a drive.
    offered: Vec<PathBuf>,
    /// A document that needs a newer package. The message about it waits too.
    newer: Option<crate::uploads::NewerVersion>,
    /// The ID of a drive that the person added, and when.
    expected: Option<(String, Instant)>,
    servers: crate::online::Servers,
    packages: packages::Packages,
    /// The page of the account in the settings.
    account: crate::account::Panel,
    /// When the person copied the address of the account.
    copied: Option<Instant>,
    /// The person wants to see the versions of the parts of the app.
    versions: bool,
    actions: Actions,
    factories: BTreeMap<String, EditorFactory>,
    editors: BTreeMap<DocumentKey, Box<dyn Editor>>,
    web: crate::web::Editors,
    saved: Option<Instant>,
    pub(crate) errors: Option<String>,
    /// Messages that close themselves.
    told: Vec<(Notice, String, Instant)>,
    /// When an editor of a package last opened a window outside of the app.
    outside: Option<Instant>,
    sync: BTreeMap<String, std::result::Result<String, String>>,
    /// The servers with an exchange that the window shows.
    syncing: BTreeSet<String>,
    gate: gate::Gate,
    /// The slow commands, and since when each of them runs.
    jobs: Vec<(Job, Instant)>,
    uploads: Vec<Arc<Upload>>,
    list: uploads::List,
    smoke: Option<Smoke>,
    measure: Option<Measure>,
    still: Option<Still>,
    unused: Unused,
}
impl Shell {
    pub(crate) fn new(
        mut session: Session,
        factories: BTreeMap<String, EditorFactory>,
        web: crate::web::Editors,
        smoke: Option<Smoke>,
        measure: Option<Measure>,
        still: Option<Still>,
    ) -> Self {
        let data = session.initial.clone();
        session.commands.guard();
        let unused = Unused::new(&session.executor, give_back);
        let mut shell = Self {
            session,
            data,
            explorer: Default::default(),
            statuses: Default::default(),
            gradient: Default::default(),
            assets: Default::default(),
            pictures: Default::default(),
            settings: None,
            opened_from: None,
            leaves: false,
            tab: Tab::Editor,
            wanted: None,
            naming: None,
            history: None,
            timeline: Default::default(),
            states: Default::default(),
            upgrade: None,
            current: Default::default(),
            missing: Default::default(),
            connection: Default::default(),
            search: String::new(),
            dialog: None,
            offered: vec![],
            newer: None,
            expected: None,
            servers: Default::default(),
            packages: Default::default(),
            account: Default::default(),
            copied: None,
            versions: false,
            actions: Default::default(),
            factories,
            web,
            editors: BTreeMap::new(),
            saved: None,
            errors: None,
            told: vec![],
            outside: None,
            sync: Default::default(),
            syncing: Default::default(),
            gate: Default::default(),
            jobs: vec![],
            uploads: vec![],
            list: Default::default(),
            smoke,
            measure,
            still,
            unused,
        };
        shell.find_missing();
        // A long history is measured with its page.
        if shell.measure.is_some()
            && let Some(doc) = &shell.data.clone().selected
        {
            shell.open_history(doc);
        }
        shell
    }
    fn send(&self, c: Command) {
        self.session.commands.send(c);
    }
    fn updates(&mut self) {
        while let Ok(update) = self.session.updates.try_recv() {
            match update {
                Update::Account(client) => {
                    self.session.client = client;
                    self.session.commands.follow();
                    // It asked about the documents of the other account.
                    self.dialog = None;
                    self.editors.clear();
                    self.actions = Default::default();
                    self.history = None;
                    self.timeline = Default::default();
                    self.states = Default::default();
                    self.sync.clear();
                    self.syncing.clear();
                    self.gate = Default::default();
                    self.statuses = Default::default();
                    self.account = Default::default();
                }
                Update::Writer(writer) => self.connection.writer = writer,
                Update::Closed => self.connection.closed = true,
                Update::Saved => {
                    // An error stays until the person closes it.
                    self.saved = Some(Instant::now());
                }
                Update::Uploads(uploads) => self.uploads = uploads,
                Update::Packages { packages, models } => {
                    self.replace_packages(packages, models);
                }
                Update::Newer(newer) => self.newer = Some(newer),
                Update::Told(notice, message) => {
                    self.told.push((notice, message, Instant::now()));
                }
                Update::Error(error) => {
                    self.explorer.settle(false);
                    self.errors = Some(error);
                }
                Update::Snapshot(data) => {
                    self.unused.expect();
                    if data.prefs.selected != self.data.prefs.selected {
                        self.tab = Tab::Editor;
                        self.actions.error = None;
                        self.naming = None;
                        self.history = None;
                        self.timeline = Default::default();
                        self.states = Default::default();
                    }
                    if data.prefs.selected.is_none() && !self.leaves {
                        self.opened_from = None;
                    }
                    self.editors
                        .retain(|k, _| data.documents.iter().any(|d| &d.key == k));
                    let peer = |id: &String| data.prefs.peers.iter().any(|p| &p.id == id);
                    self.sync.retain(|id, _| peer(id));
                    self.syncing.retain(|id| peer(id) && !data.prefs.offline);
                    let place = |data: &Snapshot| {
                        let Preferences {
                            selected, drive, ..
                        } = &data.prefs;
                        (selected.clone(), drive.clone())
                    };
                    let next = place(&data);
                    let moved = next != place(&self.data);
                    if moved && std::mem::take(&mut self.leaves) {
                        self.settings = self.opened_from.take();
                    } else if moved && next != (None, None) {
                        self.settings = None;
                    }
                    let folder = data.prefs.folder != self.data.prefs.folder;
                    self.explorer.settle(moved || folder);
                    self.statuses.change();
                    if data.prefs.offline {
                        self.pictures.stop();
                    }
                    self.data = data;
                    self.web.follow(&self.data);
                    self.find_missing();
                    self.arrive();
                    self.enter();
                }
                Update::Jobs(jobs) => {
                    let since = |job: &Job| self.jobs.iter().find(|(old, _)| old == job);
                    let jobs = jobs.into_iter().map(|job| {
                        let since = since(&job).map_or_else(Instant::now, |(_, since)| *since);
                        (job, since)
                    });
                    self.jobs = jobs.collect();
                }
                Update::Syncing => {
                    let peers = self.data.prefs.peers.iter();
                    self.syncing = peers.map(|peer| peer.id.clone()).collect();
                }
                Update::Synced { channel, report } => {
                    self.statuses.change();
                    self.syncing.remove(&channel);
                    self.gate.change(&channel, false);
                    self.sync.insert(
                        channel,
                        Ok(format!(
                            "{} received, {} sent, {} held · {} files pending, {} failed",
                            report.received,
                            report.pushed,
                            report.held,
                            report.attachments.pending,
                            report.attachments.failed
                        )),
                    );
                }
                Update::SyncError {
                    channel,
                    error,
                    refused,
                } => {
                    self.statuses.change();
                    self.syncing.remove(&channel);
                    self.gate.change(&channel, refused);
                    self.sync.insert(channel, Err(error));
                }
            }
        }
    }
    /// A package was installed, replaced or removed.
    fn replace_packages(&mut self, packages: Packages, models: BTreeMap<String, ModelInfo>) {
        match crate::web::approved(&packages) {
            Ok(sources) => self.web.replace(sources),
            Err(error) => self.errors = Some(format!("{error:#}")),
        }
        self.session.packages = packages;
        self.session.models = models;
        self.packages.change();
        self.missing = Default::default();
        self.find_missing();
    }
    pub(crate) fn pretend(&mut self, it: crate::Pretend) {
        for (id, version) in it.models {
            match (version, self.session.models.get_mut(&id)) {
                (Some(version), Some(model)) => model.version = version,
                _ => drop(self.session.models.remove(&id)),
            }
        }
        if it.without_editors {
            self.factories.clear();
        }
        if let Some(message) = it.broken {
            self.web.fail(&self.data, message);
        }
        self.connection.pretend(it.connection.as_deref());
        if let Some((name, address)) = it.person {
            let account = &mut Arc::make_mut(&mut self.data).account;
            account.name = Some(name).filter(|name| !name.is_empty());
            account.address = address;
            account.expires_at = Some(i64::MAX);
        }
        let drive = || {
            let key = self.data.prefs.drive.clone()?;
            let drives = &self.data.drives;
            drives.iter().find(|item| item.key == key).cloned()
        };
        let dialog = match it.dialog.as_deref() {
            Some("drive-settings") => {
                drive().map(|item| Dialog::DriveSettings(item.key.clone(), item.title.clone()))
            }
            Some("delete-drive") => drive().map(|item| Dialog::DeleteDrive(item.key.clone())),
            Some("no-access") => Some(Dialog::NoAccess),
            Some("refused-drive") => {
                let data = Arc::make_mut(&mut self.data);
                if let Some(drive) = &data.prefs.drive {
                    let url = "https://example.com/graphql/r";
                    let peer = ph_runtime::Peer::new("team", url, &drive.document_id);
                    data.prefs.peers.push(peer);
                }
                // As in a profile that has a folder.
                data.separate = true;
                self.gate.change("team", true);
                None
            }
            Some("erased") => {
                let words = "The document you were editing has been erased".to_owned();
                self.told.push((Notice::Plain, words, Instant::now()));
                None
            }
            Some("newer-package") => {
                self.packages.offer("3.0.0");
                None
            }
            Some("inspector") => Some(Dialog::Inspector),
            Some("newer") => Some(Dialog::Newer(crate::uploads::NewerVersion {
                model: "lab/sprint".into(),
                required: 2,
                installed: vec![1],
            })),
            _ => None,
        };
        if let Some(dialog) = dialog {
            self.open(dialog);
        }
        self.missing = Default::default();
        self.find_missing();
    }
    /// Whether a dialog is in front of the page.
    fn blocked(&self) -> bool {
        self.dialog.is_some() || self.upgrade.is_some() || self.missing.open || self.list.asks()
    }
    /// Open a document with its history or its access.
    fn visit(&mut self, item: &Item, wanted: Wanted) {
        self.wanted = Some((item.key.clone(), wanted));
        self.select(item);
        // It can be the document below the settings.
        self.arrive();
    }
    /// Show what the person wanted to see of the document that is open now.
    fn arrive(&mut self) {
        let data = self.data.clone();
        let Some(doc) = &data.selected else { return };
        let Some((key, wanted)) = self.wanted.take_if(|(key, _)| *key == doc.key()) else {
            return;
        };
        match wanted {
            Wanted::History => self.open_history(doc),
            Wanted::Sharing => self.open(Dialog::Sharing(key)),
        }
    }
    /// Open the drive that the person added, unless they went somewhere else.
    fn enter(&mut self) {
        let wanted = self.expected.take_if(|(_, since)| {
            since.elapsed() > ARRIVES || self.data.prefs.drive.is_some() || self.settings.is_some()
        });
        if wanted.is_some() {
            return;
        }
        let Some((id, _)) = &self.expected else {
            return;
        };
        let drives = self.data.drives.iter();
        let found = drives
            .map(|item| &item.key)
            .find(|key| key.document_id == *id);
        if let Some(key) = found.cloned() {
            self.expected = None;
            self.go(Some(key), None);
        }
    }
    /// Take the documents that the system opened. They wait until no other
    /// dialog is open, as in Connect.
    fn take_offers(&mut self) {
        let before = self.offered.len();
        for path in self.session.offers.try_iter() {
            if !self.offered.contains(&path) {
                self.offered.push(path);
            }
        }
        let more = self.offered.len() > before;
        if more && self.dialog.as_ref().is_some_and(DialogState::has_files) {
            self.dialog = None;
        }
        if self.blocked() {
            return;
        }
        if let Some(newer) = self.newer.take() {
            self.open(Dialog::Newer(newer));
        } else if !self.offered.is_empty() {
            self.open(Dialog::Files(self.offered.clone()));
        }
    }
    fn open(&mut self, dialog: Dialog) {
        self.dialog = Some(DialogState::new(dialog));
    }
    pub(crate) fn open_settings(&mut self) {
        self.settings.get_or_insert_default();
    }
    fn page(&self) -> Page {
        if self.settings.is_some() {
            Page::Settings
        } else if self.gated() {
            Page::Refused
        } else if self.data.selected.is_some() {
            Page::Document
        } else if self.data.prefs.drive.is_some() {
            Page::Drive
        } else {
            Page::Home
        }
    }
    fn go(&self, drive: Option<DocumentKey>, folder: Option<String>) {
        self.send(Command::Location { drive, folder });
    }
    fn select(&mut self, item: &Item) {
        self.search.clear();
        let from = self.settings.take();
        if is_drive(&item.model) {
            self.go(Some(item.key.clone()), None);
        } else {
            self.opened_from = from;
            self.send(Command::Select(item.key.clone()));
        }
    }
    fn status(&self, t: &Tokens) -> (&'static str, &'static str, Color32) {
        if self.data.prefs.offline {
            return (icon::CLOUD_SLASH, "Offline mode", t.muted_foreground);
        }
        if self.data.prefs.peers.is_empty() {
            return (icon::HDD, "Local workspace", t.foreground);
        }
        if self.sync.values().any(std::result::Result::is_err) {
            return (icon::ERROR, "Retrying sync", t.destructive);
        }
        if self.data.holds > 0 {
            return (icon::ERROR, "Sync needs attention", t.destructive);
        }
        if !self.syncing.is_empty() || self.sync.len() < self.data.prefs.peers.len() {
            return (icon::SYNCING, "Syncing", t.muted_foreground);
        }
        (icon::SYNCED, "In sync", t.success)
    }
    fn import_file(&mut self) {
        let dialog = rfd::FileDialog::new().add_filter("Powerhouse documents", &ARCHIVES);
        if let Some(path) = dialog.pick_file() {
            self.send(Command::Import(path));
        }
    }
    fn import_dropped(&mut self, paths: Vec<PathBuf>) {
        let (archives, others): (Vec<_>, Vec<_>) = paths.into_iter().partition(|p| is_archive(p));
        for path in archives {
            self.send(Command::Import(path));
        }
        if let Some(path) = others.first() {
            let refused = open::known(path, &ARCHIVES);
            self.errors = refused.err().map(|error| error.to_string());
        }
    }
    /// The commands that run long enough to show them. The first ones are the
    /// oldest.
    fn slow_jobs(&self) -> impl Iterator<Item = &Job> {
        let slow = |(_, since): &&(Job, Instant)| since.elapsed() >= SHOW_JOB;
        self.jobs.iter().filter(slow).map(|(job, _)| job)
    }
    fn notices(&mut self, ctx: &Context) {
        if self
            .jobs
            .iter()
            .any(|(_, since)| since.elapsed() < SHOW_JOB)
        {
            ctx.request_repaint_after(SHOW_JOB);
        }
        self.told.retain(|(.., since)| since.elapsed() < TOLD);
        if let Some((.., since)) = self.told.first() {
            ctx.request_repaint_after(TOLD.saturating_sub(since.elapsed()));
        }
        let outdated = self.outdated();
        if self.errors.is_none()
            && self.told.is_empty()
            && outdated.is_none()
            && self.slow_jobs().next().is_none()
        {
            return;
        }
        let mut update = None;
        let (closed, cancelled) = corner(ctx, Id::unique("notices"), |ui| {
            let mut cancelled = None;
            let others = self.slow_jobs().count().saturating_sub(SHOWN_JOBS);
            for (i, job) in self.slow_jobs().take(SHOWN_JOBS).enumerate() {
                let name = match i + 1 {
                    SHOWN_JOBS if others > 0 => format!("{} (and {others} more)", job.name),
                    _ => job.name.clone(),
                };
                let cancel = ui.push_id(job.id, |ui| toast_body(ui, Notice::Working, &name));
                if cancel.inner {
                    cancelled = Some(job.id);
                }
            }
            let mut index = 0;
            self.told.retain(|(notice, message, _)| {
                index += 1;
                let body = |ui: &mut Ui| toast_body(ui, *notice, message);
                !ui.push_id(("told", index), body).inner
            });
            if outdated.is_some() {
                let words = "A newer version of this document type is installed.";
                let add =
                    |ui: &mut Ui| message(ui, Notice::Warning, words, Some("Update document"));
                update = ui.push_id("outdated", add).inner;
            }
            let error = self.errors.as_ref();
            let closed = error.is_some_and(|error| toast_body(ui, Notice::Warning, error));
            (closed, cancelled)
        });
        if closed {
            self.errors = None;
        }
        if let Some(job) = cancelled {
            self.send(Command::Cancel(job));
        }
        match (update, &self.data.clone().selected) {
            (Some(true), Some(doc)) => self.start_upgrade(ctx, doc),
            (Some(false), _) => self.current.extend(outdated),
            _ => (),
        }
    }
    fn shortcuts(&mut self, ctx: &Context) {
        if self.blocked() || ctx.text_edit_focused() {
            return;
        }
        if ctx.input_mut(|i| i.consume_key(Modifiers::COMMAND, Key::N)) {
            self.open(Dialog::New { protect: false });
        }
        // The settings can be above a document that is still selected.
        if self.page() == Page::Document {
            // Connect repeats with Shift+Command+Z on a Mac and with Ctrl+Y
            // elsewhere. The check for undo ignores Shift, so it comes last.
            let mac = ctx.os().is_mac();
            let (redo, undo) = ctx.input_mut(|i| {
                let other = !mac && i.consume_key(Modifiers::COMMAND, Key::Y);
                let redo = i.consume_key(Modifiers::COMMAND | Modifiers::SHIFT, Key::Z) || other;
                (redo, i.consume_key(Modifiers::COMMAND, Key::Z))
            });
            if redo || undo {
                self.step(redo);
            }
        }
    }
    /// Undo or redo after its keys, which can come from an editor of a package.
    fn step(&self, redo: bool) {
        if self.blocked() || self.page() != Page::Document {
            return;
        }
        let Some(key) = self.data.selected.as_ref().map(Document::key) else {
            return;
        };
        if redo && self.data.redo {
            self.send(Command::Redo(key, "global".into()));
        } else if !redo && self.data.undo {
            self.send(Command::Undo(key, "global".into()));
        }
    }
}
/// Add only the rows that the user can see, each `height` points high, in a
/// scroll area. `line` is the height of a second widget in each row, or 0.
fn rows(ui: &mut Ui, count: usize, height: f32, line: f32, mut add: impl FnMut(&mut Ui, usize)) {
    let gap = ui.spacing().item_spacing.y;
    let step = height + gap + if line > 0. { line + gap } else { 0. };
    let top = ui.cursor().top();
    let seen = ui.clip_rect();
    let first = ((seen.top() - top) / step).floor().max(0.) as usize;
    let last = ((seen.bottom() - top) / step).ceil().max(0.) as usize;
    let (first, last) = (first.min(count), last.min(count));
    let space = |ui: &mut Ui, rows: usize| {
        if rows > 0 {
            ui.allocate_space(vec2(0., rows as f32 * step - gap));
        }
    };
    space(ui, first);
    for i in first..last {
        // The number of the first visible row must not change the IDs.
        ui.push_id(i, |ui| add(ui, i));
    }
    space(ui, count - last);
}
impl Shell {
    fn window(&mut self, ui: &mut Ui) {
        self.web.rect = None;
        self.missing_banner(ui);
        self.connection_banner(ui.ctx());
        self.rail(ui);
        match (self.page(), self.settings) {
            (Page::Settings, Some(tab)) => self.plain(ui, |shell, ui| shell.settings(ui, tab)),
            (Page::Document, _) => self.plain(ui, |shell, ui| shell.document(ui)),
            (Page::Drive, _) => self.plain(ui, |shell, ui| shell.drive(ui)),
            (Page::Refused, _) => self.plain(ui, |shell, ui| shell.refusal(ui)),
            _ => self.plain(ui, |shell, ui| shell.home(ui)),
        }
    }
    /// What is in front of the page.
    fn above(&mut self, ctx: &Context) {
        self.uploads(ctx);
        self.notices(ctx);
        self.upgrade_dialog(ctx);
        self.missing_dialog(ctx);
        self.take_offers();
        let drives = self.drives();
        let Some(dialog) = &mut self.dialog else {
            return;
        };
        let session = &self.session;
        let mut around = Around {
            data: &self.data,
            drives: &drives,
            models: &session.models,
            commands: &session.commands,
            sync: &self.sync,
            client: &session.client,
            executor: &session.executor,
            online: session.online.borrow().clone(),
            settings: self.settings.is_some(),
            servers: &mut self.servers,
        };
        let next = dialog.show(ctx, &mut around);
        if matches!(next, Next::Stay) {
            return;
        }
        self.dialog = None;
        // What waits for this dialog comes with the next frame.
        ctx.request_repaint();
        match next {
            Next::Stay | Next::Close => (),
            Next::Taken => self.offered.clear(),
            Next::Open(dialog) => self.open(dialog),
            Next::Enter(id) => {
                self.expected = Some((id, Instant::now()));
                self.enter();
            }
            Next::Packages => self.settings = Some(Settings::Packages),
            Next::Clear => {
                let shown = self.session.commands.shown();
                crate::start::clear_after_close(&self.data.prefs, shown);
                ctx.send_viewport_cmd(ViewportCommand::Close);
            }
        }
    }
    /// A page that draws all of its room itself.
    fn plain(&mut self, ui: &mut Ui, add: impl FnOnce(&mut Self, &mut Ui)) {
        let frame = Frame::new().fill(Tokens::of(ui).background);
        CentralPanel::default()
            .frame(frame)
            .show(ui, |ui| add(self, ui));
    }
}
impl eframe::App for Shell {
    fn ui(&mut self, ui: &mut Ui, frame: &mut eframe::Frame) {
        self.updates();
        let ctx = ui.ctx().clone();
        self.shortcuts(&ctx);
        let dropped = ctx.input(|i| {
            let files = i.raw.dropped_files.iter();
            files.map(|f| f.path().to_owned()).collect()
        });
        self.dropped(dropped);
        self.window(ui);
        self.above(&ctx);
        if let Err(error) = self.web.present(
            frame,
            &ctx,
            &self.data,
            &self.session.commands,
            self.blocked() || Popup::is_any_open(&ctx),
        ) {
            self.web.fail(&self.data, format!("{error:#}"));
            ctx.request_repaint();
        }
        self.answer(&ctx);
        if let Some(smoke) = &mut self.smoke {
            let error = self.errors.as_deref().or(self.web.failure());
            smoke.step(&ctx, &self.data, &self.session.commands, error, &self.web);
            if smoke.wants_sharing()
                && let Some(doc) = &self.data.selected
            {
                let key = doc.key();
                self.open(Dialog::Sharing(key));
            }
        }
        if self
            .saved
            .is_some_and(|t| t.elapsed() < Duration::from_secs(3))
        {
            ctx.request_repaint_after(Duration::from_secs(1));
        }
        if let Some(measure) = &mut self.measure {
            let history = self.history.as_ref();
            measure.step(&ctx, frame, history.and_then(|history| history.took));
        }
        if let Some(still) = &mut self.still {
            still.step(&ctx);
        }
    }
    fn logic(&mut self, ctx: &Context, _: &mut eframe::Frame) {
        if self.still.is_some() {
            Still::draw_hidden(ctx);
        }
    }
    fn raw_input_hook(&mut self, _ctx: &Context, raw: &mut RawInput) {
        if let Some(test) = &mut self.smoke {
            test.inject(raw);
        }
        if let Some(measure) = &mut self.measure {
            measure.inject(raw);
        }
        if let Some(still) = &mut self.still {
            still.inject(raw);
        }
        // A person can also pull a list or its bar.
        let scrolls = |event: &Event| {
            matches!(
                event,
                Event::MouseWheel { .. } | Event::PointerButton { .. } | Event::Touch { .. }
            )
        };
        if raw.events.iter().any(scrolls) {
            self.unused.expect();
        } else if !raw.events.is_empty() {
            self.unused.postpone();
        }
    }
    fn on_exit(&mut self, _gl: Option<&eframe::glow::Context>) {
        // A stopped queue must go on before the last jobs can end.
        self.dialog = None;
        self.send(Command::Close);
    }
}

#[cfg(test)]
mod pages;
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_long_list_adds_only_the_rows_in_the_window() {
        let ctx = Context::default();
        crate::theme::configure(&ctx);
        let screen = Rect::from_min_size(Pos2::ZERO, vec2(400., 300.));
        let mut seen = vec![];
        let mut full = 0.;
        for offset in [0., 100_000.] {
            let input = RawInput {
                screen_rect: Some(screen),
                ..Default::default()
            };
            let mut output = ctx.run_ui(input, |ui| {
                seen.clear();
                let list = ScrollArea::vertical().vertical_scroll_offset(offset);
                let output = list.show(ui, |ui| {
                    ui.spacing_mut().item_spacing.y = 4.;
                    rows(ui, 10_000, 36., 0., |ui, i| {
                        seen.push(i);
                        ui.allocate_space(vec2(100., 36.));
                    });
                });
                full = output.content_size.y;
            });
            output.textures_delta.clear();
            let first = (offset / 40.) as usize;
            assert!(seen.contains(&(first + 1)), "{seen:?}");
            assert!(seen.len() < 12, "{seen:?}");
            // The scroll bar covers the rows that are not there.
            assert!((full - (10_000. * 40. - 4.)).abs() < 1., "{full}");
        }
    }
}
