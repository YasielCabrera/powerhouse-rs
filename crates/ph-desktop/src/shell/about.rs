//! The pages "Default Editors", "Danger Zone" and "About" of the settings:
//! `settings-modal-v2/` in the design system of Connect.
use super::*;

const COMPANY: &str = "https://www.powerhouse.inc/";

impl Shell {
    /// Which editor shows the documents of a type.
    pub(super) fn default_editors(&mut self, ui: &mut Ui) {
        let t = Tokens::of(ui);
        settings::heading(ui, "Default Editor Selection");
        ui.add_space(16.);
        let mut change = None;
        let mut any = false;
        for id in self.web.types() {
            let (mut chosen, mut items) = self.web.choices(id, &self.data.prefs);
            if self.factories.contains_key(id) {
                items.insert(0, (None, "Native editor".into()));
            }
            // An app can lose the native editor that the person chose before.
            if items.len() < 2 && chosen.is_some() {
                continue;
            }
            any = true;
            let name = self.session.models.get(id).map_or(id, |model| &model.name);
            write(ui, name, Line::new(14., 500., t.foreground), 20.);
            ui.add_space(8.);
            if select_small(ui, ("editor", id), name, &mut chosen, &items) {
                change = Some(Command::UseEditor(id.clone(), chosen));
            }
            ui.add_space(16.);
        }
        if !any {
            let words = "Each document type has one editor. A choice appears here when a package brings another one.";
            settings::sentence(ui, words);
        }
        if let Some(command) = change {
            self.send(command);
        }
    }
    pub(super) fn danger_zone(&mut self, ui: &mut Ui) {
        settings::heading(ui, "Modify Drives");
        ui.add_space(16.);
        let data = self.data.clone();
        for (i, item) in data.drives.iter().enumerate() {
            if i > 0 {
                ui.add_space(16.);
            }
            ui.push_id(&item.key, |ui| self.dangerous(ui, item));
        }
        ui.add_space(16.);
        settings::heading(ui, "Local Storage");
        ui.add_space(16.);
        let clearable = self.session.clearable.clone();
        let button = ui.add_enabled_ui(clearable.is_ok(), |ui| {
            let name = format!("Clear Storage  {}", icon::TRASH);
            edge_button(ui, &name, Tokens::of(ui).destructive)
        });
        if button.inner.clicked() {
            self.open(Dialog::ClearStorage);
        }
        if let Err(reason) = clearable {
            ui.add_space(8.);
            let words = format!("The app cannot clear the storage: {reason}.");
            settings::sentence(ui, &words);
        }
    }
    /// The card of a drive that the person can delete.
    fn dangerous(&mut self, ui: &mut Ui, item: &Item) {
        let t = Tokens::of(ui);
        let size = vec2(ui.available_width().min(384.), 56.);
        let (rect, _) = ui.allocate_exact_size(size, Sense::hover());
        shadows(ui.painter(), rect, 6., SMALL);
        let edge = Stroke::new(1., t.border);
        ui.painter()
            .rect(rect, 6., t.background, edge, StrokeKind::Inside);
        let remote = rail::peers(&self.data, &item.key).next().is_some();
        let glyph = drive_icon(&self.data, &item.key);
        let middle = rect.center().y;
        icon_at(
            ui,
            pos2(rect.left() + 21., middle),
            glyph,
            16.,
            t.foreground,
        );
        let left = rect.left() + 37.;
        let line = |ui: &Ui, left: f32, y: f32, value: &str, weight, color| {
            let line = Line {
                icon: 16.,
                width: rect.right() - 40. - left,
                ..Line::new(14., weight, color)
            };
            let galley = line.galley(ui, value);
            let at = pos2(left, y - galley.rect.center().y);
            let end = left + galley.size().x;
            ui.painter().galley(at, galley, color);
            end
        };
        line(ui, left, middle - 10., &item.title, 500., t.foreground);
        let kind = if remote { "Public App" } else { "Local App" };
        let end = line(ui, left, middle + 9., kind, 400., t.foreground) + 8.;
        let words = format!("By Powerhouse  {}", icon::EXTERNAL_LINK);
        let width = Line::new(14., 400., t.muted_foreground)
            .galley(ui, &words)
            .size()
            .x;
        let place = Rect::from_min_size(pos2(end, middle), vec2(width + 4., 18.));
        let link = ui.interact(place, ui.scope_id().with("company"), Sense::click());
        link.widget_info(|| WidgetInfo::labeled(Role::Link, true, "By Powerhouse"));
        let color = state(ui, &link).1(t.muted_foreground);
        line(ui, end, middle + 9., &words, 400., color);
        focus(ui, &link, place, 2.);
        if link.on_hover_cursor(CursorIcon::PointingHand).clicked() {
            self.browse(COMPANY);
        }
        let place = Rect::from_center_size(pos2(rect.right() - 21., middle), vec2(24., 24.));
        let name = format!("Actions for {}", item.title);
        let more = ui.interact(place, ui.scope_id().with("more"), Sense::click());
        more.widget_info(|| WidgetInfo::labeled(Role::Button, true, &name));
        let color = state(ui, &more).1(t.foreground);
        icon_at(ui, place.center(), icon::VERTICAL_DOTS, 16., color);
        focus(ui, &more, place, 4.);
        menu(&more.on_hover_cursor(CursorIcon::PointingHand), |ui| {
            if menu_danger(ui, Some(icon::TRASH), "Delete").clicked() {
                self.open(Dialog::DeleteDrive(item.key.clone()));
            }
        });
    }
    pub(super) fn about(&mut self, ui: &mut Ui) {
        let t = Tokens::of(ui);
        settings::heading(ui, "About");
        settings::sentence(
            ui,
            "Connect is the hub for your most important documents and processes translated into software. Easily capture data in a structured way with Connect.",
        );
        ui.add_space(16.);
        let version = format!("App version: {}", env!("CARGO_PKG_VERSION"));
        let packages = self.session.packages.clone();
        let line = Line::new(14., 600., t.foreground);
        disclosure_in(ui, &version, line, &mut self.versions, |ui| {
            let part = |ui: &mut Ui, name: &str, version: &str| {
                ui.add_space(4.);
                ui.horizontal(|ui| {
                    ui.label(text(format!("{name}:"), 14., t.foreground).line_height(Some(20.)));
                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                        ui.label(text(version, 14., t.foreground).line_height(Some(20.)));
                    });
                });
                ui.add_space(4.);
            };
            part(ui, "ph-desktop", env!("CARGO_PKG_VERSION"));
            if let Some(version) = crate::web::version() {
                part(ui, "web view of the system", version);
            }
            let installed = self.session.online.borrow().manager.installed();
            for package in packages.iter() {
                let mut known = installed.iter().filter(|known| known.name == package.name);
                let version = known.next().and_then(|known| known.version.as_deref());
                part(ui, &package.name, version.unwrap_or("no version"));
            }
        });
        ui.add_space(16. + 12.);
        if let Some(hash) = option_env!("PH_GIT_HASH") {
            ui.add_space(12.);
            fact(ui, 14., 600., "Git hash:", short(hash));
            ui.add_space(12.);
        }
        ui.add_space(16. + 12.);
        settings::heading(ui, "Connected drives");
        ui.add_space(8.);
        let mut any = false;
        let data = self.data.clone();
        for item in data.drives.iter() {
            let Some(peer) = data.prefs.of_drive(&item.key).next() else {
                continue;
            };
            if std::mem::replace(&mut any, true) {
                ui.add_space(12.);
            }
            let executor = &self.session.executor;
            let about = self.servers.about(executor, ui.ctx(), peer);
            ui.horizontal_wrapped(|ui| {
                ui.spacing_mut().item_spacing.x = 8.;
                let name = weighted(&item.title, 14., 500., t.foreground);
                ui.label(name.line_height(Some(20.)));
                if matches!(about, Some(Ok(_))) {
                    let host = crate::work::host(&peer.url);
                    ui.label(text(host, 12., t.muted_foreground));
                }
            });
            ui.add_space(4.);
            let small = |color| Line::new(12., 400., color);
            match about {
                None => write(ui, "Loading…", small(t.muted_foreground), 16.),
                Some(Err(_)) => {
                    write(ui, "Could not load system info", small(t.destructive), 16.);
                }
                Some(Ok(about)) => {
                    fact(ui, 12., 500., "Version:", &about.version);
                    fact(ui, 12., 500., "Git hash:", short(&about.git_hash));
                }
            }
        }
        if !any {
            settings::sentence(ui, "No connected remote drives.");
        }
        ui.add_space(12. + 16. + 12.);
        settings::heading(ui, "Inspector");
        ui.add_space(8.);
        let words = "Explore the local database and sync state for debugging.";
        settings::sentence(ui, words);
        ui.add_space(12.);
        let name = format!("Open Inspector  {}", icon::CIRCLE_INFO);
        if edge_button(ui, &name, t.foreground).clicked() {
            self.settings = None;
            self.open(Dialog::Inspector);
        }
    }
}
/// `shortGitSha`.
fn short(hash: &str) -> &str {
    hash.get(..7).unwrap_or(hash)
}
