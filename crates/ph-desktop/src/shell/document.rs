//! The page of one document, and the line above it.
use super::*;

impl Shell {
    pub(super) fn header(&mut self, ui: &mut Ui) {
        let t = Tokens::of(ui);
        let data = self.data.clone();
        ui.horizontal(|ui| {
            // A long name leaves room for the tools.
            let tools = if data.selected.is_some() { 5. } else { 3. };
            let crumb = |ui: &mut Ui, name: &str| {
                let room = ui.available_width() - 96. - 40. * tools;
                ui.scope(|ui| {
                    ui.set_max_width(room.max(48.));
                    quiet(ui, name, t.muted_foreground)
                })
                .inner
            };
            let title = data
                .documents
                .iter()
                .find(|d| data.prefs.drive.as_ref() == Some(&d.key))
                .map(|i| i.title.as_str())
                .unwrap_or("Home");
            if crumb(ui, title).clicked() {
                self.go(data.prefs.drive.clone(), None);
            }
            if let Some(folder) = data
                .folders
                .iter()
                .find(|f| Some(&f.id) == data.prefs.folder.as_ref())
            {
                muted(ui, icon::CARET_RIGHT);
                if crumb(ui, &folder.name).clicked() {
                    self.go(data.prefs.drive.clone(), Some(folder.id.clone()));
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
                    self.open(Dialog::New { protect: false });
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
                if tool(ui, icon::ARROW_UP, "Import document archive").clicked() {
                    self.import_file();
                }
                let (glyph, status, color) = self.status(t);
                if !data.prefs.peers.is_empty() && icon_button(ui, glyph, status, color).clicked() {
                    self.open(Dialog::Network);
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
    pub(super) fn document(&mut self, ui: &mut Ui, doc: &Document, wide: bool) {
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
            Tab::History => self.history.show(ui, &self.session, &self.data),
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
