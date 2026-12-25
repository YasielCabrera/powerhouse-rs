//! The page of one document. Its frame is the one of `editors.tsx` in Connect
//! and of the editors that Connect generates.
use super::{
    toolbar::{COLUMN, SPACE},
    *,
};

/// Why an editor cannot show a document.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Problem {
    Model,
    /// The document needs this version, and the app has only this one.
    Version(u32, u32),
    Editor,
}
impl Problem {
    fn title(&self) -> &'static str {
        match self {
            Self::Model => "Document type not supported",
            Self::Version(..) => "Document version not supported",
            Self::Editor => "No editor available",
        }
    }
    fn text(&self, model: &str) -> String {
        match self {
            Self::Model => format!(
                "This document can't be opened because the \"{model}\" document model isn't installed. Install the package that provides it to open the document."
            ),
            Self::Version(needed, installed) => format!(
                "This document requires version {needed} of the \"{model}\" document model, but only version {installed} is installed. Update the package that provides \"{model}\" to open it."
            ),
            Self::Editor => format!(
                "The \"{model}\" document model is installed, but no editor for it was found. Install a package that provides an editor for this document type."
            ),
        }
    }
}

impl Shell {
    pub(super) fn document(&mut self, ui: &mut Ui) {
        let data = self.data.clone();
        let Some(doc) = &data.selected else { return };
        self.connection_banner(ui);
        if self.history.is_some() {
            return self.revisions(ui, doc);
        }
        let problem = self.problem(doc);
        if let Some(problem @ (Problem::Model | Problem::Version(..))) = &problem {
            return self.refuse(ui, doc, problem);
        }
        let developer = data.prefs.developer;
        if !developer {
            self.tab = Tab::Editor;
        }
        let editor = self.tab == Tab::Editor;
        if editor && let Some(error) = self.web.failure() {
            let error = error.to_owned();
            if developer {
                self.developer_tabs(ui);
            }
            return broken(ui, &error);
        }
        if editor && problem.is_some() && !developer {
            return self.refuse(ui, doc, &Problem::Editor);
        }
        if editor && self.web.shows(doc, &data.prefs) {
            if developer {
                self.developer_tabs(ui);
            }
            return self.web_page(ui);
        }
        ScrollArea::vertical()
            .id_salt(("editor", &data.prefs.selected))
            .stick_to_bottom(self.smoke.is_some())
            .auto_shrink([false, false])
            .show(ui, |ui| {
                let page = ui.available_rect_before_wrap();
                let column = page.width().min(COLUMN) - 2. * SPACE;
                let left = page.center().x - column / 2.;
                let place = Rect::from_min_size(
                    pos2(left, page.top() + SPACE),
                    vec2(column.max(1.), f32::INFINITY),
                );
                let inner = ui.scope_builder(UiBuilder::new().max_rect(place), |ui| {
                    ui.set_width(column);
                    self.toolbar(ui, doc);
                    ui.add_space(SPACE - ui.spacing().item_spacing.y);
                    if developer {
                        self.tabs(ui);
                        ui.add_space(20. - ui.spacing().item_spacing.y);
                    }
                    self.part(ui, doc, problem.is_some());
                });
                let end = vec2(1., inner.response.rect.height() + 2. * SPACE);
                ui.allocate_rect(Rect::from_min_size(page.min, end), Sense::hover());
            });
    }
    /// The selected part below the toolbar.
    fn part(&mut self, ui: &mut Ui, doc: &Document, without_editor: bool) {
        if without_editor && self.tab == Tab::Editor {
            let width = ui.available_width();
            return self.card(ui, width, doc, &Problem::Editor);
        }
        let model_id = &doc.header.document_type;
        let Self {
            session,
            factories,
            editors,
            actions,
            timeline,
            states,
            tab,
            ..
        } = self;
        let Some(model) = session.models.get(model_id) else {
            return;
        };
        let ctx = EditorContext {
            #[cfg(feature = "embedded")]
            graphql: &session.graphql,
            executor: &session.executor,
            document: doc,
            model,
            commands: &session.commands,
        };
        ui.push_id(doc.key(), |ui| match tab {
            Tab::Editor => {
                if let Some(make) = factories.get(model_id) {
                    let editor = editors.entry(doc.key()).or_insert_with(make);
                    editor.show(ui, &ctx);
                }
            }
            Tab::Actions => actions.show(ui, &ctx),
            Tab::State => {
                ui.spacing_mut().item_spacing.y = 0.;
                timeline.show(ui, session, doc);
                match timeline.past() {
                    Some(Ok(past)) => states.show(ui, past),
                    Some(Err(message)) => muted(ui, message),
                    None => states.show(ui, doc),
                }
            }
        });
    }
    fn tabs(&mut self, ui: &mut Ui) {
        let items = [
            (Tab::Editor, "Editor"),
            (Tab::Actions, "Actions"),
            (Tab::State, "State"),
        ];
        tabs(ui, &mut self.tab, &items);
    }
    /// The same tabs above an editor of a package, which has all other room.
    fn developer_tabs(&mut self, ui: &mut Ui) {
        ui.add_space(8.);
        ui.horizontal(|ui| {
            ui.add_space(SPACE);
            let width = ui.available_width() - SPACE;
            ui.vertical(|ui| {
                ui.set_width(width);
                self.tabs(ui);
            });
        });
    }
    /// An editor of a package draws its whole page itself, as in Connect.
    fn web_page(&mut self, ui: &mut Ui) {
        let mut rect = ui.available_rect_before_wrap();
        if self.errors.is_some()
            || self.outdated().is_some()
            || !self.told.is_empty()
            || self.slow_jobs().next().is_some()
        {
            match above_toast(ui.ctx(), Id::unique("notices")) {
                Some(y) => rect.max.y = rect.max.y.min(y).max(rect.min.y + 20.),
                None => ui.ctx().request_repaint(),
            }
        }
        self.web.rect = Some(rect);
        ui.allocate_space(rect.size().max(vec2(1., 1.)));
    }

    pub(super) fn problem(&self, doc: &Document) -> Option<Problem> {
        let id = &doc.header.document_type;
        let Some(model) = self.session.models.get(id) else {
            return Some(Problem::Model);
        };
        if doc.version() > model.version {
            return Some(Problem::Version(doc.version(), model.version));
        }
        let editor = self.factories.contains_key(id) || self.web.shows(doc, &self.data.prefs);
        (!editor).then_some(Problem::Editor)
    }
    /// The card that Connect shows in the middle of the page.
    fn refuse(&mut self, ui: &mut Ui, doc: &Document, problem: &Problem) {
        let room = ui.available_rect_before_wrap();
        let width = (room.width() - 2. * SPACE).clamp(1., 512.);
        let id = ui.scope_id().with("card");
        let height = ui.data(|d| d.get_temp::<f32>(id));
        let top = room.center().y - height.unwrap_or_default() / 2.;
        let at = pos2(room.center().x - width / 2., top.max(room.top() + SPACE));
        let place = Rect::from_min_size(at, vec2(width, f32::INFINITY));
        let inner = ui.scope_builder(UiBuilder::new().max_rect(place), |ui| {
            self.card(ui, width, doc, problem);
        });
        let now = inner.response.rect.height();
        if height != Some(now) {
            ui.data_mut(|d| d.insert_temp(id, now));
            ui.ctx().request_discard("the card got its height");
        }
    }
    fn card(&mut self, ui: &mut Ui, width: f32, doc: &Document, problem: &Problem) {
        let text = problem.text(&doc.header.document_type);
        if error_card(ui, width, problem.title(), &text, "Open package manager") {
            self.settings = Some(Settings::Packages);
        }
    }
    /// The message about a newer model stays until the person closes it or
    /// updates the document.
    pub(super) fn outdated(&self) -> Option<DocumentKey> {
        let doc = self.data.selected.as_ref()?;
        let open = self.page() == Page::Document && self.newer(doc).is_some();
        let key = doc.key();
        (open && !self.current.contains(&key)).then_some(key)
    }
    /// A line about a lost store or a server that does not answer.
    fn connection_banner(&mut self, ui: &mut Ui) {
        let drive = self.data.prefs.drive.as_ref();
        let server = |id: &str| {
            let mut peers = self.data.prefs.peers.iter();
            let peer = peers.find(|peer| peer.id == id);
            peer.is_some_and(|peer| drive.is_some_and(|d| d.document_id == peer.drive))
        };
        let failed = self.sync.iter().find_map(|(id, result)| {
            let error = result.as_ref().err()?;
            server(id).then(|| error.clone())
        });
        let (title, detail) = if self.lost {
            (
                "Lost connection to the reactor",
                "Another window or program has the documents of this profile now. Reload to reconnect.".to_owned(),
            )
        } else if let Some(error) = failed.filter(|_| !self.data.prefs.offline) {
            (
                "Lost connection to the server",
                format!("{error}. Your changes stay on this computer. Reload to reconnect."),
            )
        } else {
            return;
        };
        if banner(ui, title, &detail) {
            if self.lost {
                self.reload(ui.ctx());
            } else {
                self.send(Command::Sync);
            }
        }
    }
    /// Start the app again after its window closed.
    pub(super) fn reload(&self, ctx: &Context) {
        crate::start::reload_after_close();
        ctx.send_viewport_cmd(ViewportCommand::Close);
    }
    pub(super) fn export(&self, doc: &Document) {
        let model = self.session.models.get(&doc.header.document_type);
        let name = archive_name(doc, model);
        // An acceptance run must not wait for a dialog of the system.
        let Some(smoke) = &self.smoke else {
            return self.send(Command::Download(doc.key()));
        };
        if let Some(path) = smoke.save_dialog(&name) {
            self.send(Command::Export(doc.key(), path));
        }
    }
}

/// Connect shows only the message of an editor that stopped, in the middle.
fn broken(ui: &mut Ui, error: &str) {
    let t = Tokens::of(ui);
    let room = ui.available_rect_before_wrap();
    let width = (room.width() - 2. * SPACE).clamp(1., 512.);
    let mut line = Line::new(18., 600., t.foreground).format(18.);
    line.line_height = Some(28.);
    let mut job = text::LayoutJob::single_section(error.into(), line);
    job.wrap.max_width = width;
    job.halign = Align::Center;
    let galley = ui.painter().layout_job(job);
    let at = pos2(room.center().x, room.center().y - galley.size().y / 2.);
    let place = Rect::from_center_size(room.center(), vec2(width, galley.size().y));
    ui.painter().galley(at, galley, t.foreground);
    let response = ui.interact(place, ui.scope_id().with("broken"), Sense::hover());
    response.widget_info(|| WidgetInfo::labeled(Role::Label, true, error));
}

/// The card of Connect for something that cannot be shown. True if the
/// person used its button.
pub(crate) fn error_card(ui: &mut Ui, width: f32, title: &str, body: &str, button: &str) -> bool {
    let t = Tokens::of(ui);
    raised(ui, t.card, Some(t.border), 8., SMALL, |ui| {
        let frame = Frame::new().inner_margin(25);
        let inner = frame.show(ui, |ui| {
            ui.set_width(width - 50.);
            ui.spacing_mut().item_spacing = vec2(8., 0.);
            ui.spacing_mut().interact_size.y = 0.;
            ui.horizontal(|ui| {
                let (icon, _) = ui.allocate_exact_size(vec2(24., 28.), Sense::hover());
                icon_at(ui, icon.center(), icon::ERROR, 24., t.destructive);
                let title = weighted(title, 18., 600., t.foreground).line_height(Some(28.));
                ui.add(Label::new(title).wrap());
            });
            ui.add_space(12.);
            let mut format = Line::new(14., 400., t.foreground).format(14.);
            format.line_height = Some(20.);
            let mut body = text::LayoutJob::single_section(body.into(), format);
            body.wrap.max_width = wrap_at(14., ui.available_width());
            let body = ui.painter().layout_job(body);
            ui.add(Label::new(body));
            ui.add_space(16.);
            compact_button(ui, button).clicked()
        });
        inner.inner
    })
}
/// The line that Connect shows above a page without a connection. True if
/// the person wants to try it again.
fn banner(ui: &mut Ui, title: &str, detail: &str) -> bool {
    let t = Tokens::of(ui);
    ui.add_space(12.);
    let room = (ui.available_width() - 24.).clamp(200., 768.) - 34.;
    let reload = "Reload";
    let button = Line::new(14., 500., t.primary_foreground).galley(ui, reload);
    let button = button.size().x.ceil() + 24. + 12.;
    let lay = |value: &str, weight: f32, color: Color32| {
        let mut format = Line::new(14., weight, color).format(14.);
        format.line_height = Some(20.);
        let mut job = text::LayoutJob::single_section(value.into(), format);
        job.wrap.max_width = wrap_at(14., room - button);
        ui.painter().layout_job(job)
    };
    let title = lay(title, 600., t.warning_foreground);
    let detail = lay(detail, 400., t.foreground);
    let words = title.size().x.max(detail.size().x).min(room - button);
    let lines = title.size().y + detail.size().y;
    let size = vec2(words + button + 34., lines + 26.);
    // Connect has it in the middle of the window, not of the page.
    let page = ui.available_rect_before_wrap();
    let most = (page.right() - 12. - size.x).max(page.left() + 12.);
    let middle = ui.ctx().content_rect().center().x;
    let left = (middle - size.x / 2.).clamp(page.left() + 12., most);
    let place = Rect::from_min_size(pos2(left, page.top()), size);
    ui.allocate_space(vec2(1., size.y));
    shadows(ui.painter(), place, 8., LARGE);
    let edge = Stroke::new(1., t.destructive);
    ui.painter()
        .rect(place, 8., t.warning, edge, StrokeKind::Inside);
    let inside = place.shrink2(vec2(17., 13.));
    let mut left = ui.new_child(UiBuilder::new().max_rect(inside));
    left.spacing_mut().item_spacing.y = 0.;
    left.add(Label::new(title));
    left.add(Label::new(detail));
    let layout = Layout::right_to_left(Align::Center);
    let mut right = ui.new_child(UiBuilder::new().max_rect(inside).layout(layout));
    let clicked = small_button(&mut right, reload).clicked();
    ui.add_space(12.);
    clicked
}
