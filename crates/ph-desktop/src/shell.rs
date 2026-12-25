use crate::{
    EditorFactory,
    dialogs::{Dialog, DialogState},
    editor::{Actions, Editor, EditorContext},
    egui::*,
    icons as icon,
    measure::Measure,
    session::{Job, Session, Update},
    smoke::{Smoke, Still},
    theme::*,
    workspace::{ARCHIVES, Command, Item, Snapshot, archive_name, is_archive, is_drive},
};
use ph_sdk::{Document, DocumentKey};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};

/// A command that ends before this gets no message.
const SHOW_JOB: Duration = Duration::from_millis(300);

#[derive(Debug, Default, Clone, Copy, Eq, PartialEq)]
pub(crate) enum Tab {
    #[default]
    Editor,
    Actions,
    State,
    History,
}
pub(crate) struct Shell {
    session: Session,
    data: Arc<Snapshot>,
    title: String,
    tab: Tab,
    sidebar: bool,
    activity: bool,
    search: String,
    dialog: Option<DialogState>,
    actions: Actions,
    factories: BTreeMap<String, EditorFactory>,
    editors: BTreeMap<DocumentKey, Box<dyn Editor>>,
    web: crate::web::Editors,
    saved: Option<Instant>,
    pub(crate) errors: Option<String>,
    sync: BTreeMap<String, std::result::Result<String, String>>,
    /// The servers with an exchange that the window shows.
    syncing: BTreeSet<String>,
    /// The slow commands, and since when each of them runs.
    jobs: Vec<(Job, Instant)>,
    smoke: Option<Smoke>,
    measure: Option<Measure>,
    still: Option<Still>,
}
impl Shell {
    pub(crate) fn new(
        session: Session,
        title: String,
        factories: BTreeMap<String, EditorFactory>,
        web: crate::web::Editors,
        smoke: Option<Smoke>,
        measure: Option<Measure>,
        still: Option<Still>,
    ) -> Self {
        let data = session.initial.clone();
        Self {
            session,
            data,
            title,
            tab: Tab::Editor,
            sidebar: true,
            activity: true,
            search: String::new(),
            dialog: None,
            actions: Default::default(),
            factories,
            web,
            editors: BTreeMap::new(),
            saved: None,
            errors: None,
            sync: Default::default(),
            syncing: Default::default(),
            jobs: vec![],
            smoke,
            measure,
            still,
        }
    }
    fn send(&self, c: Command) {
        self.session.commands.send(c);
    }
    fn updates(&mut self) {
        while let Ok(update) = self.session.updates.try_recv() {
            match update {
                Update::Account(client) => {
                    self.session.client = client;
                    self.editors.clear();
                    self.actions = Default::default();
                    self.sync.clear();
                    self.syncing.clear();
                }
                Update::Closed => {
                    self.errors = Some(
                        "Storage ownership was lost. Reopen the workspace to resume editing."
                            .into(),
                    );
                }
                Update::Saved => {
                    self.errors = None;
                    self.saved = Some(Instant::now());
                }
                Update::Error(error) => {
                    self.errors = Some(error);
                }
                Update::Snapshot(data) => {
                    if data.prefs.selected != self.data.prefs.selected {
                        self.tab = Tab::Editor;
                        self.actions.error = None;
                    }
                    self.editors
                        .retain(|k, _| data.documents.iter().any(|d| &d.key == k));
                    let peer = |id: &String| data.prefs.peers.iter().any(|p| &p.id == id);
                    self.sync.retain(|id, _| peer(id));
                    self.syncing.retain(|id| peer(id) && !data.prefs.offline);
                    self.data = data;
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
                    self.syncing.remove(&channel);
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
                Update::SyncError { channel, error } => {
                    self.syncing.remove(&channel);
                    self.sync.insert(channel, Err(error));
                }
            }
        }
    }
    fn open(&mut self, dialog: Dialog) {
        self.dialog = Some(DialogState::new(dialog, &self.session.models));
    }
    fn select(&mut self, item: &Item) {
        self.search.clear();
        if is_drive(&item.model) {
            self.send(Command::Location {
                drive: Some(item.key.clone()),
                folder: None,
            });
        } else {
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
    fn document_row(&mut self, ui: &mut Ui, item: &Item) {
        let active = self.data.prefs.selected.as_ref() == Some(&item.key)
            || (is_drive(&item.model) && self.data.prefs.drive.as_ref() == Some(&item.key));
        let response = row(ui, glyph(&item.model), &item.title, active);
        if response.clicked() {
            self.select(item);
        }
        context_menu(&response, |ui| {
            if is_drive(&item.model)
                && menu_item(ui, Some(icon::SETTINGS), "Edit drive settings").clicked()
            {
                self.send(Command::Select(item.key.clone()));
            }
            if menu_item(ui, Some(icon::PENCIL), "Rename…").clicked() {
                self.open(Dialog::Rename(item.key.clone(), item.title.clone()));
            }
            if !is_drive(&item.model)
                && menu_item(ui, Some(icon::DUPLICATED), "Duplicate…").clicked()
            {
                self.open(Dialog::Duplicate(item.key.clone(), item.title.clone()));
            }
            if self.data.prefs.drive.is_some()
                && !is_drive(&item.model)
                && menu_item(ui, Some(icon::FOLDER_CLOSE), "Move to folder…").clicked()
            {
                self.open(Dialog::Move(item.key.document_id.clone()));
            }
            if menu_item(ui, Some(icon::COPY), "Copy document ID").clicked() {
                ui.ctx().copy_text(item.key.document_id.clone());
            }
            if menu_danger(ui, Some(icon::TRASH), "Delete…").clicked() {
                self.open(Dialog::Delete(item.key.clone(), item.title.clone()));
            }
        });
    }
    fn document_rows(&mut self, ui: &mut Ui, items: &[&Item]) {
        rows(ui, items.len(), ROW, 0., |ui, i| {
            self.document_row(ui, items[i]);
        });
    }
    fn sidebar(&mut self, ui: &mut Ui) {
        let t = Tokens::of(ui);
        let data = self.data.clone();
        ui.spacing_mut().item_spacing.y = 4.;
        ui.horizontal(|ui| {
            let (rect, _) = ui.allocate_exact_size(vec2(28., 28.), Sense::hover());
            icon_at(ui, rect.center(), icon::CONNECT_SMALL, 28., t.foreground);
            ui.label(weighted(&self.title, 18., 600., t.foreground));
        });
        ui.add_space(19.);
        search(ui, &mut self.search, "Search documents");
        ui.add_space(13.);
        let (g, status, color) = self.status(t);
        let mut body = ui.available_height() - 127.;
        body = body.max(90.);
        ui.allocate_ui_with_layout(
            vec2(ui.available_width(), body),
            Layout::top_down(Align::Min),
            |ui| {
                ScrollArea::vertical()
                    .id_salt("sidebar")
                    .max_height(body)
                    .auto_shrink([false, false])
                    .show(ui, |ui| {
                        if !self.search.is_empty() {
                            let filter = self.search.to_lowercase();
                            label(ui, "Search results");
                            let found = data.documents.iter().filter(|d| {
                                d.title.to_lowercase().contains(&filter)
                                    || d.model.to_lowercase().contains(&filter)
                            });
                            self.document_rows(ui, &found.collect::<Vec<_>>());
                            return;
                        }
                        if row(
                            ui,
                            icon::FILES_EARMARK,
                            "All documents",
                            data.prefs.drive.is_none() && data.prefs.selected.is_none(),
                        )
                        .clicked()
                        {
                            self.send(Command::Location {
                                drive: None,
                                folder: None,
                            });
                        }
                        ui.add_space(13.);
                        ui.horizontal(|ui| {
                            label(ui, "Drives");
                            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                                if tool(ui, icon::PLUS, "Create a drive").clicked() {
                                    self.open(Dialog::Drive)
                                }
                            });
                        });
                        for item in data.documents.iter().filter(|d| is_drive(&d.model)) {
                            self.document_row(ui, item);
                        }
                        ui.add_space(13.);
                        ui.horizontal(|ui| {
                            label(ui, "Documents");
                            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                                if tool(ui, icon::PLUS, "New document").clicked() {
                                    self.open(Dialog::New)
                                }
                                if data.prefs.drive.is_some()
                                    && tool(ui, icon::FOLDER_PLUS, "New folder").clicked()
                                {
                                    self.open(Dialog::Folder)
                                }
                            });
                        });
                        if let Some(id) = &data.prefs.folder
                            && let Some(node) = data.folders.iter().find(|n| &n.id == id)
                            && row(ui, icon::BASE_ARROW_LEFT, "Up one folder", false).clicked()
                        {
                            self.send(Command::Location {
                                drive: data.prefs.drive.clone(),
                                folder: node.parent_folder.clone(),
                            });
                        }
                        for f in data
                            .folders
                            .iter()
                            .filter(|d| d.parent_folder == data.prefs.folder)
                        {
                            let r = row(ui, icon::FOLDER_CLOSE, &f.name, false);
                            if r.clicked() {
                                self.send(Command::Location {
                                    drive: data.prefs.drive.clone(),
                                    folder: Some(f.id.clone()),
                                });
                            }
                            context_menu(&r, |ui| {
                                if menu_item(ui, Some(icon::PENCIL), "Rename…").clicked() {
                                    self.open(Dialog::RenameFolder(f.id.clone(), f.name.clone()));
                                }
                                if menu_item(ui, Some(icon::FOLDER_CLOSE), "Move…").clicked() {
                                    self.open(Dialog::Move(f.id.clone()));
                                }
                                if menu_danger(ui, Some(icon::TRASH), "Remove folder…").clicked()
                                {
                                    self.open(Dialog::RemoveFolder(f.id.clone(), f.name.clone()));
                                }
                            });
                        }
                        let files = data.visible.iter().filter(|d| !is_drive(&d.model));
                        self.document_rows(ui, &files.collect::<Vec<_>>());
                        if data.visible.is_empty() {
                            muted(ui, "No documents yet");
                        }
                    });
            },
        );
        divider(ui);
        ui.add_space(6.);
        if quiet(ui, format!("{g} {status}"), color).clicked() {
            self.open(Dialog::Network);
        }
        let account = &data.account;
        let label = if account.expires_at.is_some() {
            format!("{}  {}", account.label(), terse(&account.address))
        } else {
            account.label().to_owned()
        };
        let account_control = quiet(ui, format!("{} {label}", icon::PERSON), t.muted_foreground)
            .on_hover_text("Wallet and app key");
        ui.data_mut(|d| {
            d.insert_temp(Id::unique("account-control"), account_control.rect.center())
        });
        if account_control.clicked() {
            self.open(Dialog::Account);
        }
        ui.add_space(4.);
        let mut look = data.prefs.look;
        if theme_switch(ui, &mut look) {
            look.apply(ui.ctx());
            self.send(Command::Look(look));
        }
    }
    fn header(&mut self, ui: &mut Ui) {
        let t = Tokens::of(ui);
        let data = self.data.clone();
        ui.horizontal(|ui| {
            if tool(ui, icon::COLLAPSE, "Toggle sidebar").clicked() {
                self.sidebar = !self.sidebar;
            }
            ui.add_space(3.);
            let title = data
                .documents
                .iter()
                .find(|d| data.prefs.drive.as_ref() == Some(&d.key))
                .map(|i| i.title.as_str())
                .unwrap_or("All documents");
            if quiet(ui, title, t.muted_foreground).clicked() {
                self.send(Command::Location {
                    drive: data.prefs.drive.clone(),
                    folder: None,
                });
            }
            if let Some(folder) = data
                .folders
                .iter()
                .find(|f| Some(&f.id) == data.prefs.folder.as_ref())
            {
                muted(ui, icon::CARET_RIGHT);
                if quiet(ui, &folder.name, t.muted_foreground).clicked() {
                    self.send(Command::Location {
                        drive: data.prefs.drive.clone(),
                        folder: Some(folder.id.clone()),
                    });
                }
            }
            if let Some(doc) = &data.selected
                && ui.available_width() > 390.
            {
                muted(ui, icon::CARET_RIGHT);
                ui.allocate_ui_with_layout(
                    vec2(ui.available_width().min(218.) - 8., 24.),
                    Layout::left_to_right(Align::Center),
                    |ui| {
                        ui.add_space(6.);
                        ui.add(Label::new(text(&doc.header.name, 14., t.foreground)).truncate());
                    },
                );
            }
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                if primary(ui, format!("{}  New", icon::PLUS)).clicked() {
                    self.open(Dialog::New)
                }
                if let Some(access) = &data.sharing {
                    let response = tool(
                        ui,
                        if access.protected() {
                            icon::LOCK
                        } else {
                            icon::PEOPLE
                        },
                        "Manage access",
                    );
                    ui.data_mut(|d| {
                        d.insert_temp(Id::unique("sharing-control"), response.rect.center())
                    });
                    if response.clicked() {
                        self.open(Dialog::Sharing(access.key.clone()));
                    }
                }
                if tool(ui, icon::ARROW_UP, "Import document archive").clicked()
                    && let Some(path) = rfd::FileDialog::new()
                        .add_filter("Powerhouse documents", &ARCHIVES)
                        .pick_file()
                {
                    self.send(Command::Import(path));
                }
                if let Some(doc) = &data.selected {
                    let button = tool(ui, icon::DOWNLOAD_FILE, "Export document");
                    ui.data_mut(|d| {
                        d.insert_temp(Id::unique("export-control"), button.rect.center())
                    });
                    if button.clicked() {
                        self.export(doc);
                    }
                    if tool(ui, icon::HISTORY, "Toggle activity").clicked() {
                        self.activity = !self.activity;
                    }
                    if !ui.ctx().egui_wants_keyboard_input() && ui.available_width() > 100. {
                        ui.add_enabled_ui(data.redo, |ui| {
                            if tool(ui, icon::REDO_ARROW, "Redo").clicked() {
                                self.send(Command::Redo(doc.key(), "global".into()))
                            }
                        });
                        ui.add_enabled_ui(data.undo, |ui| {
                            if tool(ui, icon::UNDO_ARROW, "Undo").clicked() {
                                self.send(Command::Undo(doc.key(), "global".into()))
                            }
                        });
                    }
                }
            });
        });
    }
    fn home(&mut self, ui: &mut Ui) {
        let t = Tokens::of(ui);
        let data = self.data.clone();
        let name = data
            .folders
            .iter()
            .find(|f| Some(&f.id) == data.prefs.folder.as_ref())
            .map(|n| n.name.as_str())
            .or_else(|| {
                data.documents
                    .iter()
                    .find(|d| Some(&d.key) == data.prefs.drive.as_ref())
                    .map(|d| d.title.as_str())
            })
            .unwrap_or("All documents");
        ui.label(weighted(name, 24., 600., t.foreground));
        ui.add_space(8.);
        ui.horizontal(|ui| {
            if primary(ui, "New document").clicked() {
                self.open(Dialog::New);
            }
            if data.prefs.drive.is_some() && secondary(ui, "New folder").clicked() {
                self.open(Dialog::Folder);
            }
            if secondary(ui, "Connect a drive").clicked() {
                self.open(Dialog::Network);
            }
        });
        ui.add_space(18.);
        divider(ui);
        if data.visible.is_empty() {
            ui.add_space(56.);
            ui.vertical_centered(|ui| {
                ui.label(text(icon::FILES_EARMARK, 46., t.foreground));
                ui.label(weighted("Start with a document", 18., 600., t.foreground));
                muted(ui, "Create one here or import a signed archive.");
            });
        }
        // Each row has the space of its line and of the divider below it.
        rows(ui, data.visible.len(), 36., 1., |ui, i| {
            let item = &data.visible[i];
            ui.horizontal(|ui| {
                ui.label(text(glyph(&item.model), 22., t.foreground));
                let width = (ui.available_width() * 0.49).max(80.);
                let title = ui.allocate_ui(vec2(width, 36.), |ui| {
                    let title = quiet(ui, &item.title, t.foreground);
                    ui.add_space((width - title.rect.width()).max(0.));
                    title
                });
                if title.inner.clicked() {
                    self.select(item);
                }
                muted(
                    ui,
                    self.session
                        .models
                        .get(&item.model)
                        .map(|m| m.name.as_str())
                        .unwrap_or(&item.model),
                );
                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                    muted(ui, date(&item.modified));
                });
            });
            divider(ui);
        });
    }
    fn document(&mut self, ui: &mut Ui, doc: &Document, wide: bool) {
        let t = Tokens::of(ui);
        let model_id = &doc.header.document_type;
        let Some(model) = self.session.models.get(model_id) else {
            ui.label("Model unavailable");
            return;
        };
        let model_name = model.name.clone();
        ui.horizontal(|ui| {
            ui.label(text(glyph(model_id), 20., t.foreground));
            ui.label(text(
                format!("{}  ·  v{}", model_name, doc.version()),
                13.,
                t.muted_foreground,
            ));
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                if tool(ui, icon::COPY, "Duplicate document").clicked() {
                    self.open(Dialog::Duplicate(doc.key(), doc.header.name.clone()));
                }
                if tool(ui, icon::TRASH, "Delete document").clicked() {
                    self.open(Dialog::Delete(doc.key(), doc.header.name.clone()));
                }
                if ui.available_width() > 115. {
                    let saved = self
                        .saved
                        .is_some_and(|t| t.elapsed() < Duration::from_secs(2));
                    let status = if saved {
                        "Saved just now"
                    } else {
                        "Saved locally"
                    };
                    ui.label(text(
                        format!("{}  {status}", icon::CHECK_CIRCLE),
                        12.,
                        t.foreground,
                    ));
                }
            });
        });
        ui.horizontal(|ui| {
            ui.add(Label::new(weighted(&doc.header.name, 24., 600., t.foreground)).wrap());
            if tool(ui, icon::PENCIL, "Rename").clicked() {
                self.open(Dialog::Rename(doc.key(), doc.header.name.clone()));
            }
        });
        ui.add_space(6.);
        let mut items = vec![
            (Tab::Editor, "Editor"),
            (Tab::Actions, "Actions"),
            (Tab::State, "State"),
        ];
        if !wide {
            items.push((Tab::History, "History"));
        }
        tabs(ui, &mut self.tab, &items);
        muted(ui, format!("{} {}", icon::BRANCH, doc.header.branch));
        divider(ui);
        ui.add_space(12.);
        let Some(model) = self.session.models.get(model_id) else {
            return;
        };
        let ctx = EditorContext {
            #[cfg(feature = "embedded")]
            graphql: &self.session.graphql,
            executor: &self.session.executor,
            document: doc,
            model,
            commands: &self.session.commands,
        };
        if model.version > doc.version()
            && secondary(ui, format!("Upgrade to v{}", model.version)).clicked()
        {
            self.send(Command::Upgrade(doc.key(), model.version));
        }
        let noticed = self.errors.is_some() || self.slow_jobs().next().is_some();
        ui.push_id(doc.key(), |ui| match self.tab {
            Tab::Editor => {
                if self
                    .web
                    .picker(ui, doc, &self.data.prefs, &self.session.commands)
                    && self.data.editor_context.is_some()
                {
                    let mut rect = ui.clip_rect();
                    rect.min = ui.cursor().min.max(rect.min);
                    rect.max.x = rect.max.x.min(ui.max_rect().max.x);
                    if noticed {
                        match above_toast(ui.ctx(), Id::unique("notices")) {
                            Some(y) => rect.max.y = rect.max.y.min(y).max(rect.min.y + 20.),
                            None => ui.ctx().request_repaint(),
                        }
                    }
                    self.web.rect = Some(rect.shrink(2.));
                    ui.allocate_space(rect.size().max(vec2(1., 1.)));
                } else if let Some(make) = self.factories.get(model_id) {
                    let editor = self.editors.entry(doc.key()).or_insert_with(make);
                    editor.show(ui, &ctx);
                } else {
                    state_fields(ui, &doc.state["global"]);
                    ui.add_space(10.);
                    self.actions.show(ui, &ctx);
                }
            }
            Tab::Actions => self.actions.show(ui, &ctx),
            Tab::State => {
                let state = serde_json::to_string_pretty(&doc.state).unwrap_or_default();
                if secondary(ui, format!("{}  Copy state", icon::COPY)).clicked() {
                    ui.ctx().copy_text(state.clone());
                }
                ui.add_space(6.);
                ui.add(
                    Label::new(RichText::new(state).monospace().size(13.))
                        .wrap()
                        .selectable(true),
                );
            }
            Tab::History => activity(ui, &self.data),
        });
    }
    fn export(&self, doc: &Document) {
        let model = self.session.models.get(&doc.header.document_type);
        let name = archive_name(doc, model);
        // An acceptance run must not wait for a dialog of the system.
        let path = match &self.smoke {
            Some(smoke) => smoke.save_dialog(&name),
            None => rfd::FileDialog::new()
                .add_filter("Powerhouse document", &["phd"])
                .set_file_name(name)
                .save_file(),
        };
        if let Some(path) = path {
            self.send(Command::Export(doc.key(), path));
        }
    }
    fn import_dropped(&mut self, paths: Vec<PathBuf>) {
        let (archives, others): (Vec<_>, Vec<_>) = paths.into_iter().partition(|p| is_archive(p));
        for path in archives {
            self.send(Command::Import(path));
        }
        if let Some(name) = others.first().and_then(|p| p.file_name()) {
            self.errors = Some(format!(
                "{} is not a Powerhouse document. Drop a .phd file.",
                name.to_string_lossy()
            ));
        }
    }
    /// The commands that run long enough to show them. The first ones are the
    /// oldest.
    fn slow_jobs(&self) -> impl Iterator<Item = &Job> {
        let slow = |(_, since): &&(Job, Instant)| since.elapsed() >= SHOW_JOB;
        self.jobs.iter().filter(slow).map(|(job, _)| job).take(3)
    }
    fn notices(&mut self, ctx: &Context) {
        if self
            .jobs
            .iter()
            .any(|(_, since)| since.elapsed() < SHOW_JOB)
        {
            ctx.request_repaint_after(SHOW_JOB);
        }
        if self.errors.is_none() && self.slow_jobs().next().is_none() {
            return;
        }
        let (closed, cancelled) = corner(ctx, Id::unique("notices"), |ui| {
            let mut cancelled = None;
            for job in self.slow_jobs() {
                let cancel = ui.push_id(job.id, |ui| toast_body(ui, Notice::Working, &job.name));
                if cancel.inner {
                    cancelled = Some(job.id);
                }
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
    }
    fn shortcuts(&mut self, ctx: &Context) {
        if self.dialog.is_some() || ctx.egui_wants_keyboard_input() {
            return;
        }
        if ctx.input_mut(|i| i.consume_key(Modifiers::COMMAND, Key::N)) {
            self.open(Dialog::New)
        }
        if let Some(doc) = &self.data.selected {
            if self.data.redo
                && ctx.input_mut(|i| i.consume_key(Modifiers::COMMAND | Modifiers::SHIFT, Key::Z))
            {
                self.send(Command::Redo(doc.key(), "global".into()));
            } else if self.data.undo && ctx.input_mut(|i| i.consume_key(Modifiers::COMMAND, Key::Z))
            {
                self.send(Command::Undo(doc.key(), "global".into()));
            }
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
fn state_fields(ui: &mut Ui, state: &Value) {
    let t = Tokens::of(ui);
    if let Some(fields) = state.as_object() {
        for (k, v) in fields {
            label(ui, k);
            let value = match v {
                Value::String(s) => s.clone(),
                v => serde_json::to_string_pretty(v).unwrap_or_default(),
            };
            ui.add(
                Label::new(text(value, 14., t.foreground))
                    .wrap()
                    .selectable(true),
            );
            divider(ui);
        }
    }
}
fn activity(ui: &mut Ui, data: &Snapshot) {
    let t = Tokens::of(ui);
    ui.horizontal(|ui| {
        ui.label(weighted("Activity", 16., 600., t.foreground));
        ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
            pill(ui, &data.operations.len().to_string());
        });
    });
    ui.add_space(9.);
    for op in &data.operations {
        let kind = op.action.kind.replace('_', " ").to_lowercase();
        let mut chars = kind.chars();
        let title = chars
            .next()
            .map(|c| c.to_uppercase().collect::<String>() + chars.as_str())
            .unwrap_or_default();
        let color = if op.error.is_some() || op.denied_reason.is_some() {
            t.destructive
        } else if op.action.scope == "document" {
            t.muted_foreground
        } else {
            t.foreground
        };
        ui.horizontal_top(|ui| {
            ui.label(text(
                if op.error.is_some() {
                    icon::ERROR
                } else {
                    icon::RING
                },
                16.,
                color,
            ));
            ui.vertical(|ui| {
                ui.spacing_mut().item_spacing.y = 3.;
                let title =
                    ui.add(Label::new(text(title, 14., t.foreground)).sense(Sense::click()));
                if title.clicked() {
                    ui.ctx()
                        .copy_text(serde_json::to_string_pretty(op).unwrap_or_default());
                }
                title.on_hover_text("Copy signed operation");
                if let Some(s) = op
                    .action
                    .input
                    .get("title")
                    .or_else(|| op.action.input.get("label"))
                    .and_then(Value::as_str)
                {
                    ui.add(Label::new(text(s, 12., t.muted_foreground)).truncate());
                }
                if let Some(reason) = op.error.as_ref().or(op.denied_reason.as_ref()) {
                    ui.label(text(reason, 12., t.destructive));
                }
                ui.label(text(
                    format!("{}  ·  {}", op.action.scope, date(&op.timestamp_utc_ms)),
                    12.,
                    t.muted_foreground,
                ));
            });
        });
        ui.add_space(3.);
    }
    divider(ui);
    if let Some(d) = &data.selected {
        label(ui, "Document ID");
        let copy = format!("{} {}", terse(&d.header.id), icon::COPY);
        if quiet(ui, copy, t.foreground)
            .on_hover_text(&d.header.id)
            .clicked()
        {
            ui.ctx().copy_text(d.header.id.clone());
        }
    }
}
impl eframe::App for Shell {
    fn ui(&mut self, ui: &mut Ui, frame: &mut eframe::Frame) {
        let t = Tokens::of(ui);
        self.updates();
        self.web.rect = None;
        let ctx = ui.ctx().clone();
        self.shortcuts(&ctx);
        let dropped = ctx.input(|i| {
            let files = i.raw.dropped_files.iter();
            files.map(|f| f.path().to_owned()).collect()
        });
        self.import_dropped(dropped);
        let width = ui.available_width();
        if self.sidebar && width >= 710. {
            Panel::left("nav")
                .exact_size(244.)
                .resizable(false)
                .frame(
                    Frame::new()
                        .fill(t.muted)
                        .inner_margin(Margin::symmetric(15, 22)),
                )
                .show(ui, |ui| self.sidebar(ui));
        }
        Panel::top("header")
            .exact_size(66.)
            .resizable(false)
            .frame(
                Frame::new()
                    .fill(t.background)
                    .inner_margin(Margin::symmetric(20, 15)),
            )
            .show(ui, |ui| self.header(ui));
        let wide = self.activity && ui.available_width() >= 818. && self.data.selected.is_some();
        if wide {
            if self.tab == Tab::History {
                self.tab = Tab::Editor;
            }
            Panel::right("activity")
                .exact_size(263.)
                .resizable(false)
                .frame(
                    Frame::new()
                        .fill(t.background)
                        .inner_margin(Margin::symmetric(21, 27)),
                )
                .show(ui, |ui| {
                    ScrollArea::vertical()
                        .id_salt("log")
                        .show(ui, |ui| activity(ui, &self.data));
                });
        }
        CentralPanel::default()
            .frame(
                Frame::new()
                    .fill(t.background)
                    .inner_margin(Margin::symmetric(if width < 910. { 18 } else { 36 }, 26)),
            )
            .show(ui, |ui| {
                let data = self.data.clone();
                ScrollArea::vertical()
                    .id_salt(("editor", &data.prefs.selected))
                    .stick_to_bottom(self.smoke.is_some())
                    .auto_shrink([false, false])
                    .show(ui, |ui| {
                        ui.set_width(ui.available_width());
                        if let Some(doc) = &data.selected {
                            self.document(ui, doc, wide);
                        } else {
                            self.home(ui);
                        }
                    });
            });
        self.notices(&ctx);
        if let Some(dialog) = &mut self.dialog
            && dialog.show(
                &ctx,
                &self.data,
                &self.session.models,
                &self.session.commands,
                &self.sync,
            )
        {
            self.dialog = None;
        }
        if let Err(error) = self.web.present(
            frame,
            &ctx,
            &self.data,
            &self.session.commands,
            self.dialog.is_some() || Popup::is_any_open(&ctx),
        ) {
            self.errors = Some(error.to_string());
            self.tab = Tab::Actions;
        }
        if let Some(smoke) = &mut self.smoke {
            smoke.step(
                &ctx,
                &self.data,
                &self.session.commands,
                self.errors.as_deref(),
                &self.web,
            );
        }
        if self
            .saved
            .is_some_and(|t| t.elapsed() < Duration::from_secs(3))
        {
            ctx.request_repaint_after(Duration::from_secs(1));
        }
        if let Some(measure) = &mut self.measure {
            measure.step(&ctx, frame);
        }
        if let Some(still) = &mut self.still {
            still.step(&ctx);
        }
    }
    fn raw_input_hook(&mut self, _ctx: &Context, raw: &mut RawInput) {
        if let Some(test) = &mut self.smoke {
            test.inject(raw);
        }
        if let Some(measure) = &mut self.measure {
            measure.inject(raw);
        }
        if let Some(still) = &self.still {
            still.inject(raw);
        }
    }
    fn on_exit(&mut self, _gl: Option<&eframe::glow::Context>) {
        self.send(Command::Close);
    }
}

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
