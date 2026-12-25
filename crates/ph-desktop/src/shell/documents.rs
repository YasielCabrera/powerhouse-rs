//! The content of a drive, and the list of all documents of the settings.
use super::*;

/// One line of a list.
enum Entry<'a> {
    Up(Option<String>),
    Folder(&'a Node),
    Document(&'a Item),
}
/// Each row has the space of its line and of the divider below it.
const LINE: f32 = 36.;

impl Shell {
    pub(super) fn drive(&mut self, ui: &mut Ui) {
        let t = Tokens::of(ui);
        let data = self.data.clone();
        let folder = data
            .folders
            .iter()
            .find(|f| Some(&f.id) == data.prefs.folder.as_ref());
        let drive = data
            .documents
            .iter()
            .find(|d| Some(&d.key) == data.prefs.drive.as_ref());
        let name = folder.map(|folder| folder.name.as_str());
        let name = name.or(drive.map(|drive| drive.title.as_str()));
        ui.horizontal(|ui| {
            let title = weighted(name.unwrap_or_default(), 24., 600., t.foreground);
            let room = (ui.available_width() - 36.).max(40.);
            ui.scope(|ui| {
                ui.set_max_width(room);
                ui.add(Label::new(title).truncate());
            });
            let more = tool(ui, icon::VERTICAL_DOTS, "More actions");
            menu(&more, |ui| match (folder, drive) {
                (Some(folder), _) => self.folder_menu(ui, folder),
                (_, Some(drive)) => self.document_menu(ui, drive),
                _ => {}
            });
        });
        ui.add_space(8.);
        ui.horizontal_wrapped(|ui| {
            if primary(ui, "New document").clicked() {
                self.open(Dialog::New);
            }
            if secondary(ui, "New folder").clicked() {
                self.open(Dialog::Folder);
            }
            if secondary(ui, "Connect a drive").clicked() {
                self.open(Dialog::Network);
            }
        });
        ui.add_space(18.);
        divider(ui);
        let up = folder.map(|folder| Entry::Up(folder.parent_folder.clone()));
        let folders = data.folders.iter();
        let folders = folders.filter(|d| d.parent_folder == data.prefs.folder);
        let entries: Vec<_> = up
            .into_iter()
            .chain(folders.map(|folder| Entry::Folder(folder)))
            .chain(data.visible.iter().map(|item| Entry::Document(item)))
            .collect();
        if entries.is_empty() {
            self.nothing(ui, "Start with a document");
        }
        self.list(ui, &entries);
    }
    /// The documents of all drives, and those outside of a drive.
    pub(super) fn all_documents(&mut self, ui: &mut Ui) {
        ui.horizontal_wrapped(|ui| {
            if primary(ui, "New document").clicked() {
                self.open(Dialog::New);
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
        let entries: Vec<_> = found.map(|item| Entry::Document(item)).collect();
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
    fn list(&mut self, ui: &mut Ui, entries: &[Entry]) {
        rows(ui, entries.len(), LINE, 1., |ui, i| {
            self.line(ui, &entries[i]);
            divider(ui);
        });
    }
    fn line(&mut self, ui: &mut Ui, entry: &Entry) {
        let t = Tokens::of(ui);
        let data = self.data.clone();
        let (glyph, name) = match entry {
            Entry::Up(_) => (icon::BASE_ARROW_LEFT, "Up one folder"),
            Entry::Folder(folder) => (icon::FOLDER_CLOSE, folder.name.as_str()),
            Entry::Document(item) if is_drive(&item.model) => {
                (rail::drive_icon(&data, &item.key), item.title.as_str())
            }
            Entry::Document(item) => (glyph(&item.model), item.title.as_str()),
        };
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
                match entry {
                    Entry::Up(folder) => self.go(data.prefs.drive.clone(), folder.clone()),
                    Entry::Folder(f) => self.go(data.prefs.drive.clone(), Some(f.id.clone())),
                    Entry::Document(item) => self.select(item),
                }
            }
            if matches!(entry, Entry::Up(_)) {
                return;
            }
            context_menu(&title, |ui| self.entry_menu(ui, entry));
            let right = Layout::right_to_left(Align::Center);
            if let Entry::Document(item) = entry
                && wide
            {
                let model = self.session.models.get(&item.model);
                let model = model.map_or(item.model.as_str(), |m| m.name.as_str());
                muted(ui, model);
            }
            ui.with_layout(right, |ui| {
                let more = tool(ui, icon::VERTICAL_DOTS, &format!("Actions for {name}"));
                menu(&more, |ui| self.entry_menu(ui, entry));
                if let Entry::Document(item) = entry
                    && wide
                {
                    muted(ui, date(&item.modified));
                }
            });
        });
    }
    fn entry_menu(&mut self, ui: &mut Ui, entry: &Entry) {
        match entry {
            Entry::Up(_) => {}
            Entry::Folder(folder) => self.folder_menu(ui, folder),
            Entry::Document(item) => self.document_menu(ui, item),
        }
    }
    pub(super) fn document_menu(&mut self, ui: &mut Ui, item: &Item) {
        let (key, title) = (|| item.key.clone(), || item.title.clone());
        let drive = is_drive(&item.model);
        if drive && menu_item(ui, Some(icon::SETTINGS), "Edit drive settings").clicked() {
            self.settings = None;
            self.send(Command::Select(key()));
        }
        if menu_item(ui, Some(icon::PENCIL), "Rename…").clicked() {
            self.open(Dialog::Rename(key(), title()));
        }
        if !drive && menu_item(ui, Some(icon::DUPLICATED), "Duplicate…").clicked() {
            self.open(Dialog::Duplicate(key(), title()));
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
        if menu_item(ui, Some(icon::COPY), "Copy document ID").clicked() {
            ui.ctx().copy_text(item.key.document_id.clone());
        }
        if menu_danger(ui, Some(icon::TRASH), "Delete…").clicked() {
            self.open(Dialog::Delete(key(), title()));
        }
    }
    fn folder_menu(&mut self, ui: &mut Ui, folder: &Node) {
        let (id, name) = (|| folder.id.clone(), || folder.name.clone());
        if menu_item(ui, Some(icon::PENCIL), "Rename…").clicked() {
            self.open(Dialog::RenameFolder(id(), name()));
        }
        if menu_item(ui, Some(icon::FOLDER_CLOSE), "Move…").clicked() {
            self.open(Dialog::Move(id()));
        }
        if menu_danger(ui, Some(icon::TRASH), "Remove folder…").clicked() {
            self.open(Dialog::RemoveFolder(id(), name()));
        }
    }
}
