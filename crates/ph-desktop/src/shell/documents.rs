//! The list of all documents of the settings.
use super::*;

/// Each row has the space of its line and of the divider below it.
const LINE: f32 = 36.;

impl Shell {
    /// The documents of all drives, and those outside of a drive.
    pub(super) fn all_documents(&mut self, ui: &mut Ui) {
        ui.horizontal_wrapped(|ui| {
            if primary(ui, "New document").clicked() {
                self.open(Dialog::New { protect: true });
            }
            if secondary(ui, "Import document archive").clicked() {
                self.import_file();
            }
        });
        ui.add_space(8.);
        search(ui, &mut self.search, "Search documents");
        ui.add_space(8.);
        let data = self.data.clone();
        let filter = self.search.to_lowercase();
        let found = data.documents.iter().filter(|d| {
            d.title.to_lowercase().contains(&filter) || d.model.to_lowercase().contains(&filter)
        });
        let entries: Vec<_> = found.collect();
        if entries.is_empty() {
            let nothing = if filter.is_empty() {
                "Start with a document"
            } else {
                "No documents match your search"
            };
            self.nothing(ui, nothing);
        }
        self.list(ui, &entries);
    }
    fn nothing(&self, ui: &mut Ui, title: &str) {
        let t = Tokens::of(ui);
        ui.add_space(56.);
        ui.vertical_centered(|ui| {
            ui.label(text(icon::FILES_EARMARK, 46., t.foreground));
            ui.label(weighted(title, 18., 600., t.foreground));
            muted(ui, "Create one here or import a signed archive.");
        });
    }
    fn list(&mut self, ui: &mut Ui, entries: &[&Arc<Item>]) {
        rows(ui, entries.len(), LINE, 1., |ui, i| {
            self.line(ui, entries[i]);
            divider(ui);
        });
    }
    fn line(&mut self, ui: &mut Ui, item: &Item) {
        let t = Tokens::of(ui);
        let data = self.data.clone();
        let glyph = if is_drive(&item.model) {
            rail::drive_icon(&data, &item.key)
        } else {
            glyph(&item.model)
        };
        let name = item.title.as_str();
        ui.horizontal(|ui| {
            ui.label(text(glyph, 22., t.foreground));
            let wide = ui.available_width() > 420.;
            let share = if wide { 0.49 } else { 1. };
            let width = (ui.available_width() * share - 36.).max(80.);
            let title = ui.allocate_ui(vec2(width, LINE), |ui| {
                ui.set_max_width(width);
                let title = quiet(ui, name, t.foreground);
                ui.add_space((width - title.rect.width()).max(0.));
                title
            });
            let title = title.inner;
            if title.clicked() {
                self.select(item);
            }
            context_menu(&title, |ui| self.document_menu(ui, item));
            let right = Layout::right_to_left(Align::Center);
            if wide {
                let model = self.session.models.get(&item.model);
                let model = model.map_or(item.model.as_str(), |m| m.name.as_str());
                muted(ui, model);
            }
            ui.with_layout(right, |ui| {
                let more = tool(ui, icon::VERTICAL_DOTS, &format!("Actions for {name}"));
                menu(&more, |ui| self.document_menu(ui, item));
                if wide {
                    muted(ui, date(&item.modified));
                }
            });
        });
    }
    pub(super) fn document_menu(&mut self, ui: &mut Ui, item: &Item) {
        let (key, title) = (|| item.key.clone(), || item.title.clone());
        let drive = is_drive(&item.model);
        if drive && menu_item(ui, Some(icon::SETTINGS), "Edit drive settings").clicked() {
            self.open(Dialog::DriveSettings(key(), title()));
        }
        // Its operations and its state, as for each other document.
        let developer = self.data.prefs.developer;
        if drive && developer && menu_item(ui, Some(icon::BRACES), "Open as a document").clicked() {
            self.settings = None;
            self.send(Command::Select(key()));
        }
        if menu_item(ui, Some(icon::PENCIL), "Rename…").clicked() {
            self.open(Dialog::Rename(key(), title()));
        }
        if !drive && menu_item(ui, Some(icon::DUPLICATED), "Duplicate…").clicked() {
            self.open(Dialog::Duplicate(key(), title()));
        }
        if !drive && menu_item(ui, Some(icon::DOWNLOAD_FILE), "Download").clicked() {
            self.send(Command::Download(key()));
        }
        // Only a document of the open drive has a place there.
        let here = self.data.visible.iter().any(|other| other.key == item.key);
        if self.data.prefs.drive.is_some()
            && here
            && !drive
            && menu_item(ui, Some(icon::FOLDER_CLOSE), "Move to folder…").clicked()
        {
            self.open(Dialog::Move(item.key.document_id.clone()));
        }
        // The page of an editor of a package has no place for these.
        if !drive && menu_item(ui, Some(icon::HISTORY), "Revision history").clicked() {
            self.visit(item, Wanted::History);
        }
        if !drive && menu_item(ui, Some(icon::PEOPLE), "Manage access").clicked() {
            self.visit(item, Wanted::Sharing);
        }
        let access = self.data.sharing.as_ref();
        if access.is_some_and(|access| drive && access.key == item.key)
            && menu_item(ui, Some(icon::PEOPLE), "Manage access").clicked()
        {
            self.open(Dialog::Sharing(key()));
        }
        if menu_item(ui, Some(icon::COPY), "Copy document ID").clicked() {
            ui.ctx().copy_text(item.key.document_id.clone());
        }
        if menu_danger(ui, Some(icon::TRASH), "Delete…").clicked() {
            self.open(if drive {
                Dialog::DeleteDrive(key())
            } else {
                Dialog::Delete(key(), title())
            });
        }
    }
}
