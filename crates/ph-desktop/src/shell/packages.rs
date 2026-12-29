//! The page "Package Manager" of the settings: `package-manager/` in the
//! design system of Connect.
use super::*;
use crate::packages::{Change, Entry, List};

#[derive(Clone, Copy, Default, Eq, PartialEq)]
enum Panel {
    #[default]
    Installed,
    Available,
}
#[derive(Default)]
pub(super) struct Packages {
    panel: Panel,
    installed: String,
    available: String,
    /// It is read once for each change of the packages.
    list: Option<Arc<List>>,
    /// A newer version of each package, only for a picture.
    newer: Option<String>,
}
impl Packages {
    pub fn offer(&mut self, version: &str) {
        self.newer = Some(version.to_owned());
        self.change();
    }
    pub fn change(&mut self) {
        self.list = None;
    }
}
enum Action {
    Install,
    Update,
    Uninstall,
    /// Open the page of the publisher.
    Visit,
}
impl Shell {
    pub(super) fn packages(&mut self, ui: &mut Ui) {
        let t = Tokens::of(ui);
        let newer = &self.packages.newer;
        let read = || {
            let mut list = List::read(&self.session.online.borrow().manager);
            for entry in list.installed.iter_mut().filter(|_| newer.is_some()) {
                (entry.managed, entry.update) = (true, Some(newer.clone()));
            }
            list.into()
        };
        let list = self.packages.list.get_or_insert_with(read).clone();
        ui.set_max_width(ui.available_width().min(768. - 24.));
        ui.spacing_mut().interact_size.y = 0.;
        settings::heading(ui, "Packages");
        ui.add_space(16.);
        let installed = format!("Installed ({})", list.installed.len());
        let panels = [
            (Panel::Installed, installed.as_str()),
            (Panel::Available, "Available"),
        ];
        tabs(ui, &mut self.packages.panel, &panels);
        ui.add_space(8. + 12.);
        let mut action = None;
        if self.packages.panel == Panel::Installed {
            let query = &mut self.packages.installed;
            search(ui, query, "Search installed packages");
            ui.add_space(12.);
            let found = |managed| {
                let entries = list.installed.iter().filter(move |e| e.managed == managed);
                entries
                    .filter(|entry| has(entry, query))
                    .collect::<Vec<_>>()
            };
            let parts = [
                ("LOCALLY INSTALLED", found(false)),
                ("INSTALLED FROM REGISTRY", found(true)),
            ];
            let nothing = parts.iter().all(|(_, entries)| entries.is_empty());
            scroll(ui, "installed", |ui| {
                if list.installed.is_empty() {
                    settings::sentence(ui, "No packages installed.");
                } else if nothing {
                    settings::sentence(ui, "No installed packages match your search.");
                }
                for (title, entries) in parts {
                    if entries.is_empty() {
                        continue;
                    }
                    section(ui, title, entries.len());
                    for entry in entries {
                        action = card(ui, entry, true)
                            .map(|a| (a, entry.clone()))
                            .or(action.take());
                    }
                }
            });
        } else {
            let query = &mut self.packages.available;
            search(ui, query, "Search available packages");
            ui.add_space(12.);
            let found = list.available.iter().filter(|entry| has(entry, query));
            let found: Vec<_> = found.collect();
            scroll(ui, "available", |ui| {
                if !query.trim().is_empty() && found.is_empty() {
                    settings::sentence(ui, "No packages match your search.");
                } else if found.is_empty() {
                    settings::sentence(ui, "No packages available to install.");
                }
                for entry in &found {
                    let new = card(ui, entry, false).map(|a| (a, Entry::clone(entry)));
                    action = new.or(action.take());
                }
                let words = "The configuration of this app approves the packages that you can install here. The app does not download others. To load another package, start the app with --package and the path of its powerhouse.json, or add the package to the configuration of the project.";
                let line = Line::new(12., 400., t.muted_foreground);
                write(ui, words, line, 16.);
            });
        }
        match action {
            Some((Action::Install | Action::Update, entry)) => {
                self.open(Dialog::Install(Box::new(entry)));
            }
            Some((Action::Uninstall, entry)) => {
                self.send(Command::Package(Change::Uninstall(entry.name)));
            }
            Some((
                Action::Visit,
                Entry {
                    page: Some(page), ..
                },
            )) => self.browse(&page),
            _ => (),
        }
    }
    /// Open a page in the browser of the system.
    pub(super) fn browse(&mut self, address: &str) {
        let opened = crate::external::browse_server(address);
        self.errors = opened.err().map(|error| format!("{error:#}"));
    }
}
fn scroll(ui: &mut Ui, id: &str, add: impl FnOnce(&mut Ui)) {
    let list = ScrollArea::vertical().id_salt(id);
    list.auto_shrink([false, false]).show(ui, |ui| {
        ui.spacing_mut().item_spacing = Vec2::ZERO;
        add(ui);
    });
}
fn has(entry: &Entry, query: &str) -> bool {
    let query = query.trim().to_lowercase();
    let mut texts = entry.details.iter().map(|(_, text)| text);
    entry.name.to_lowercase().contains(&query)
        || texts.any(|text| text.to_lowercase().contains(&query))
}
fn section(ui: &mut Ui, title: &str, count: usize) {
    let t = Tokens::of(ui);
    ui.horizontal(|ui| {
        ui.spacing_mut().item_spacing.x = 8.;
        let title = weighted(title, 12., 600., t.foreground).extra_letter_spacing(0.3);
        ui.label(title.line_height(Some(16.)));
        let count = format!("({count})");
        ui.label(weighted(count, 12., 500., t.muted_foreground).line_height(Some(16.)));
    });
    ui.add_space(8.);
}
/// The mark of a package that has a newer version.
fn newer(ui: &mut Ui, value: &str) {
    let t = Tokens::of(ui);
    let words = Line::new(11., 500., t.foreground).galley(ui, value);
    let size = vec2(9. + 10. + 4. + words.size().x + 9., 26.);
    let (rect, response) = ui.allocate_exact_size(size, Sense::hover());
    response.widget_info(|| WidgetInfo::labeled(Role::Label, true, value));
    let edge = Stroke::new(1., t.border);
    ui.painter()
        .rect(rect, 13., t.muted, edge, StrokeKind::Inside);
    let left = rect.left_center();
    let arrow = left + vec2(14., 0.);
    icon_at(ui, arrow, icon::ARROW_UP, 10., t.muted_foreground);
    let at = left + vec2(23., -words.rect.center().y);
    ui.painter().galley(at, words, t.foreground);
}
fn card(ui: &mut Ui, entry: &Entry, installed: bool) -> Option<Action> {
    let t = Tokens::of(ui);
    let mut action = None;
    let top = ui.cursor().left_top();
    raised(ui, t.background, Some(t.border), 6., SMALL, |ui| {
        let frame = Frame::new().inner_margin(13);
        frame.show(ui, |ui| {
            ui.set_width(ui.available_width());
            ui.spacing_mut().item_spacing = Vec2::ZERO;
            // The mark is higher than the text, and all are in one middle.
            ui.spacing_mut().interact_size.y = if entry.update.is_some() { 26. } else { 0. };
            ui.horizontal_wrapped(|ui| {
                ui.set_max_width(ui.available_width() - 32.);
                ui.spacing_mut().item_spacing = vec2(8., 4.);
                let name = weighted(&entry.name, 14., 600., t.foreground);
                ui.label(name.line_height(Some(20.)));
                if let Some(update) = &entry.update {
                    let version = update.as_ref();
                    let version = version.map(|version| format!(" → v{version}"));
                    newer(ui, &format!("Update available{}", version.unwrap_or_default()));
                }
                if let Some(version) = &entry.version {
                    ui.label(text(format!("v{version}"), 12., t.muted_foreground));
                }
            });
            ui.spacing_mut().interact_size.y = 0.;
            for (name, value) in &entry.details {
                ui.horizontal_wrapped(|ui| {
                    ui.spacing_mut().item_spacing.x = 8.;
                    let name = format!("{name}:");
                    ui.label(text(name, 14., t.foreground).line_height(Some(20.)));
                    let line = text(value, 14., t.foreground).line_height(Some(20.));
                    if entry.page.as_ref() == Some(value) {
                        let link = Label::new(line.underline()).sense(Sense::click());
                        let link = ui.add(link).on_hover_cursor(CursorIcon::PointingHand);
                        link.widget_info(|| WidgetInfo::labeled(Role::Link, true, value));
                        if link.clicked() {
                            action = Some(Action::Visit);
                        }
                    } else {
                        ui.add(Label::new(line).wrap());
                    }
                });
            }
            if installed && !entry.managed {
                let words = "The app loads this package at each start. To remove it, take it out of the configuration, or leave out its --package.";
                let line = Line::new(12., 400., t.muted_foreground);
                write(ui, words, line, 16.);
            }
        });
    });
    if !installed || entry.managed {
        let right = ui.min_rect().right();
        let place = Rect::from_min_size(pos2(right - 36., top.y + 12.), vec2(24., 24.));
        let name = format!("Package actions for {}", entry.name);
        let more = ui.interact(place, ui.scope_id().with(&name), Sense::click());
        more.widget_info(|| WidgetInfo::labeled(Role::Button, true, &name));
        let color = state(ui, &more).1(t.foreground);
        icon_at(ui, place.center(), icon::VERTICAL_DOTS, 24., color);
        focus(ui, &more, place, 4.);
        let more = more.on_hover_cursor(CursorIcon::PointingHand);
        menu_below(&more, |ui| {
            if !installed && menu_large(ui, icon::DOWNLOAD_FILE, "Install", t.foreground).clicked()
            {
                action = Some(Action::Install);
            }
            if entry.update.is_some()
                && menu_large(ui, icon::RELOAD, "Update", t.foreground).clicked()
            {
                action = Some(Action::Update);
            }
            if installed && menu_large(ui, icon::TRASH, "Uninstall", t.destructive).clicked() {
                action = Some(Action::Uninstall);
            }
        });
    }
    ui.add_space(16.);
    action
}
