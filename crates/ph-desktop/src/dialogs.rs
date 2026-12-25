use crate::{
    Commands, ModelInfo,
    egui::*,
    icons as icon,
    online::{self, Online},
    session::Ticket,
    theme::*,
    uploads::NewerVersion,
    workspace::{Command, Snapshot, is_drive, peer_id},
};
use ph_runtime::Peer;
use ph_sdk::{Client, DocumentKey};
use std::{collections::BTreeMap, path::PathBuf};

mod confirm;
mod drive;
mod files;
mod parts;
use parts::Confirmation;

pub(crate) enum Dialog {
    Drive,
    /// A document in the open folder. The list of all documents also offers
    /// to protect it, because Connect has no place for that.
    New {
        protect: bool,
    },
    Move(String),
    /// Delete a document of the open drive, or a folder with this number of
    /// documents.
    Remove {
        id: String,
        name: String,
        documents: Option<usize>,
    },
    Rename(DocumentKey, String),
    Duplicate(DocumentKey, String),
    Delete(DocumentKey, String),
    Network,
    Account,
    Sharing(DocumentKey),
    /// The name and the other settings of a drive.
    DriveSettings(DocumentKey, String),
    DeleteDrive(DocumentKey),
    /// The server does not permit a drive to this account.
    NoAccess,
    /// The system opened these with the app.
    Files(Vec<PathBuf>),
    Newer(NewerVersion),
    ClearStorage,
    /// Install this package, or replace it by the approved files.
    Install(Box<crate::packages::Entry>),
}
/// What the window has for a dialog.
pub(crate) struct Around<'a> {
    pub data: &'a Snapshot,
    pub models: &'a BTreeMap<String, ModelInfo>,
    pub commands: &'a Commands,
    /// The end of the last exchange with each server.
    pub sync: &'a BTreeMap<String, Result<String, String>>,
    pub client: &'a Client,
    pub executor: &'a tokio::runtime::Handle,
    pub online: Online,
    /// The settings are open, and a deletion does not leave them.
    pub settings: bool,
    pub servers: &'a mut online::Servers,
}
/// What the window does after a frame of a dialog.
pub(crate) enum Next {
    Stay,
    Close,
    /// Close it. The files that the system opened need no dialog any more.
    Taken,
    Open(Dialog),
    /// Close it, and open the drive with this ID when it arrives.
    Enter(String),
    /// Show the packages in the settings.
    Packages,
    /// Delete the local data and start again.
    Clear,
}
/// A dialog that keeps a state of its own.
trait Card {
    fn show(&mut self, ctx: &Context, around: &mut Around) -> Next;
}
fn card(kind: &Dialog) -> Option<Box<dyn Card>> {
    Some(match kind {
        Dialog::Drive => Box::new(drive::AddDrive::default()),
        Dialog::DriveSettings(key, name) => {
            Box::new(drive::DriveSettings::new(key.clone(), name.clone()))
        }
        Dialog::DeleteDrive(key) => Box::new(drive::DeleteDrive::new(key.clone())),
        Dialog::NoAccess => Box::new(drive::NoAccess),
        Dialog::Files(paths) => Box::new(files::OpenFiles::new(paths.clone())),
        Dialog::Newer(version) => Box::new(confirm::Newer(version.clone())),
        Dialog::Install(entry) => Box::new(confirm::Install::new(entry)),
        Dialog::ClearStorage => Box::new(confirm::ClearStorage::default()),
        _ => return None,
    })
}
pub(crate) struct DialogState {
    kind: Dialog,
    card: Option<Box<dyn Card>>,
    name: String,
    /// Empty until the person selects one.
    model: String,
    folder: Option<String>,
    url: String,
    drive: String,
    authenticate: bool,
    audience: String,
    focus: bool,
    account: crate::account::Panel,
    sharing: crate::sharing::Panel,
    protected: bool,
}
impl DialogState {
    pub(crate) fn new(kind: Dialog) -> Self {
        let name = match &kind {
            Dialog::Duplicate(_, name) => format!("{name} copy"),
            Dialog::Rename(_, name) => name.clone(),
            _ => String::new(),
        };
        Self {
            card: card(&kind),
            kind,
            name,
            model: String::new(),
            folder: None,
            url: "http://127.0.0.1:4001/graphql/r".into(),
            drive: String::new(),
            authenticate: false,
            audience: String::new(),
            focus: true,
            account: Default::default(),
            sharing: Default::default(),
            protected: false,
        }
    }
    /// Whether it is about the files that the system opened.
    pub(crate) fn has_files(&self) -> bool {
        matches!(self.kind, Dialog::Files(_))
    }
    pub(crate) fn show(&mut self, ctx: &Context, around: &mut Around) -> Next {
        if let Some(card) = &mut self.card {
            return card.show(ctx, around);
        }
        if self.draw(ctx, around) {
            Next::Close
        } else {
            Next::Stay
        }
    }
    /// The dialogs with one form. True if this one ends.
    fn draw(&mut self, ctx: &Context, around: &Around) -> bool {
        let Around {
            data,
            models,
            commands,
            sync,
            ..
        } = around;
        match &self.kind {
            Dialog::New { protect } => return self.create(ctx, models, commands, *protect),
            Dialog::Remove {
                id,
                name,
                documents,
            } => return remove(ctx, commands, id, name, *documents),
            _ => (),
        }
        let mut close = false;
        let wide = matches!(self.kind, Dialog::Account | Dialog::Sharing(_));
        let width = if wide { 526. } else { 448. };
        let modal = modal(ctx, Id::unique("workspace-dialog"), width, |ui| {
            let (title, submit) = match self.kind {
                Dialog::Rename(..) => ("Rename", "Rename"),
                Dialog::Move(_) => ("Move to folder", "Move"),
                Dialog::Duplicate(..) => ("Duplicate document", "Duplicate"),
                Dialog::Delete(..) => ("Delete document?", "Delete"),
                Dialog::Network => ("Sync settings", "Connect"),
                Dialog::Account => ("Account", ""),
                Dialog::Sharing(_) => ("Manage access", ""),
                _ => ("", ""),
            };
            ui.horizontal(|ui| {
                modal_title(ui, title);
                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                    close |= tool(ui, icon::XMARK_LIGHT, "Close").clicked();
                });
            });
            ui.add_space(12.);
            let room = ctx.content_rect().height() - 150.;
            if let Dialog::Sharing(key) = &self.kind {
                if let Some(access) = data.sharing.as_ref().filter(|s| s.key == *key) {
                    // Permit the centered area to grow after the policy changes.
                    // A max alone keeps the previous, shorter modal height.
                    let height = room.max(160.);
                    ScrollArea::vertical()
                        .min_scrolled_height(height)
                        .max_height(height)
                        .show(ui, |ui| self.sharing.show(ui, access, data, commands));
                } else {
                    close = true;
                }
                return;
            }
            if matches!(self.kind, Dialog::Account) {
                let height = room.max(180.);
                ScrollArea::vertical()
                    .min_scrolled_height(height.min(420.))
                    .max_height(height)
                    .show(ui, |ui| {
                        close |= self.account.show(ui, &data.account, commands);
                    });
                return;
            }
            let (valid, enter) = self.form(ui, data, commands, sync);
            ui.add_space(16.);
            let answer = modal_buttons(ui, "Cancel", submit, valid);
            if answer == Some(false) {
                close = true;
            }
            if valid
                && (enter || answer == Some(true))
                && let Some(command) = self.command()
            {
                commands.send(command);
                close = true;
            }
        });
        close || modal.should_close()
    }
    /// The fields. The answer tells whether their values are valid, and
    /// whether the person ended the last one with Enter.
    fn form(
        &mut self,
        ui: &mut Ui,
        data: &Snapshot,
        commands: &Commands,
        sync: &BTreeMap<String, Result<String, String>>,
    ) -> (bool, bool) {
        let t = Tokens::of(ui);
        let mut valid = true;
        let mut enter = false;
        match &self.kind {
            Dialog::Network => {
                if self.focus {
                    let drive = data.prefs.drive.as_ref();
                    self.drive = drive.map(|k| k.document_id.clone()).unwrap_or_default();
                    self.focus = false;
                }
                let mut offline = data.prefs.offline;
                if checkbox(ui, &mut offline, "Work offline").changed() {
                    commands.send(Command::Offline(offline));
                }
                if !data.prefs.peers.is_empty() {
                    ScrollArea::vertical().max_height(150.).show(ui, |ui| {
                        for peer in &data.prefs.peers {
                            let status = sync.get(&peer.id);
                            group(ui).show(ui, |ui| peer_status(ui, peer, status, commands));
                        }
                    });
                    if secondary(ui, "Sync now").clicked() {
                        commands.send(Command::Sync);
                    }
                }
                label(ui, "Drive link or Switchboard endpoint");
                Field::new(&mut self.url).show(ui);
                if !Peer::is_drive_link(self.url.trim()) {
                    label(ui, "Drive ID");
                    Field::new(&mut self.drive).show(ui);
                }
                checkbox(
                    ui,
                    &mut self.authenticate,
                    "Sign requests with this app key",
                );
                if self.authenticate {
                    Field::new(&mut self.audience)
                        .hint("Audience (optional)")
                        .show(ui);
                }
                muted(
                    ui,
                    "Connect shares edits with this endpoint and turns on sync.",
                );
                valid = !self.url.trim().is_empty()
                    && (Peer::is_drive_link(self.url.trim()) || !self.drive.trim().is_empty());
            }
            Dialog::Delete(_, name) => {
                let question = format!(
                    "Delete “{name}” from this workspace and its replicas? Its signed history remains until a separate purge."
                );
                ui.label(text(question, 16., t.foreground));
            }
            Dialog::Move(id) => {
                label(ui, "Destination");
                let folders = data.folders.iter().filter(|f| &f.id != id);
                let folders = folders.map(|f| (Some(f.id.clone()), f.name.clone()));
                let items: Vec<_> = std::iter::once((None, "Drive root".to_owned()))
                    .chain(folders)
                    .collect();
                select(ui, "folder", &mut self.folder, &items);
            }
            _ => {
                label(ui, "Name");
                let field = Field::new(&mut self.name).show(ui);
                if self.focus {
                    field.request_focus();
                    self.focus = false;
                }
                enter = field.lost_focus() && ui.input(|i| i.key_pressed(Key::Enter));
                valid &= !self.name.trim().is_empty();
            }
        }
        (valid, enter)
    }
    fn protect(&mut self, ui: &mut Ui) {
        checkbox(ui, &mut self.protected, "Restrict access to this app key");
        if self.protected {
            muted(ui, "You can add collaborators later in Manage access.");
        }
    }
    /// `create-document-with-type-modal.tsx` of Connect.
    fn create(
        &mut self,
        ctx: &Context,
        models: &BTreeMap<String, ModelInfo>,
        commands: &Commands,
        protect: bool,
    ) -> bool {
        let shown = modal(ctx, Id::unique("workspace-dialog"), 400., |ui| {
            ui.spacing_mut().item_spacing = Vec2::ZERO;
            let t = Tokens::of(ui);
            modal_title(ui, "Create a new document");
            ui.add_space(8. + 24.);
            let name = !self.name.trim().is_empty() && !self.name.contains(char::is_control);
            if !name && !self.name.is_empty() {
                let error = "Document name must not be empty or contain control characters.";
                ui.label(text(error, 16., t.destructive).line_height(Some(24.)));
                ui.add_space(8.);
            }
            let field = Field::new(&mut self.name)
                .icon(icon::BRICK_GLOBE)
                .hint("Document name")
                .show(ui);
            if std::mem::take(&mut self.focus) {
                field.request_focus();
            }
            ui.add_space(24.);
            let title = weighted("Document type", 14., 500., t.foreground);
            ui.label(title.line_height(Some(20.)));
            ui.add_space(8.);
            let items: Vec<_> = models
                .iter()
                .filter(|(id, _)| !is_drive(id))
                .map(|(id, model)| (id.clone(), model.name.clone()))
                .collect();
            select_or(
                ui,
                "model",
                &mut self.model,
                &items,
                "Select Document Type…",
            );
            if protect {
                ui.add_space(16.);
                self.protect(ui);
            }
            ui.add_space(32.);
            let valid = name && !self.model.is_empty();
            let enter = field.lost_focus() && ui.input(|i| i.key_pressed(Key::Enter));
            let answer = modal_buttons(ui, "Cancel", "Create", valid);
            if !valid || !(enter || answer == Some(true)) {
                return answer == Some(false);
            }
            let (model, name) = (self.model.clone(), self.name.trim().into());
            commands.send(if self.protected {
                Command::NewProtected { model, name }
            } else {
                Command::New { model, name }
            });
            true
        });
        shown.inner || shown.should_close()
    }
    fn command(&self) -> Option<Command> {
        let name = self.name.trim().to_string();
        Some(match &self.kind {
            Dialog::Rename(key, _) => Command::Rename(key.clone(), name),
            Dialog::Duplicate(key, _) => Command::Duplicate(key.clone(), name),
            Dialog::Delete(key, _) => Command::Delete(key.clone()),
            Dialog::Move(id) => Command::Move {
                id: id.clone(),
                folder: self.folder.clone(),
            },
            Dialog::Network => {
                let url = self.url.trim();
                let id = if Peer::is_drive_link(url) {
                    ""
                } else {
                    self.drive.trim()
                };
                let mut peer = Peer::new(&peer_id(), url, id);
                let audience = self.audience.trim();
                peer.authenticated = self.authenticate;
                peer.audience = (!audience.is_empty()).then(|| audience.into());
                Command::Connect(peer)
            }
            _ => return None,
        })
    }
}
/// `confirmation-modal.tsx` of Connect with the texts of `DeleteItemModal.tsx`.
fn remove(
    ctx: &Context,
    commands: &Commands,
    id: &str,
    name: &str,
    documents: Option<usize>,
) -> bool {
    let (kind, question) = match documents {
        None => (
            "file",
            "Are you sure you want to delete this file?".to_owned(),
        ),
        Some(count) => {
            let count = match count {
                0 => "It has no documents.".to_owned(),
                1 => "It has 1 document.".to_owned(),
                n => format!("It has {n} documents."),
            };
            let question = "Are you sure you want to delete this folder? All files and subfolders within it will be removed.";
            ("folder", format!("{question} {count}"))
        }
    };
    let question = Confirmation {
        title: &format!("Delete “{name}” {kind}?"),
        body: &question,
        cancel: "Cancel",
        confirm: "Delete",
        nested: false,
    };
    let answer = question.show(ctx, |_| (true, false));
    if answer == Some(true) {
        commands.send(Command::RemoveNode {
            id: id.into(),
            delete: true,
        });
    }
    answer.is_some()
}
fn peer_status(
    ui: &mut Ui,
    peer: &Peer,
    status: Option<&Result<String, String>>,
    commands: &Commands,
) {
    let t = Tokens::of(ui);
    ui.set_width(ui.available_width());
    ui.horizontal(|ui| {
        ui.add(Label::new(text(&peer.url, 14., t.foreground)).truncate());
        ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
            if tool(ui, icon::XMARK_LIGHT, "Disconnect this channel").clicked() {
                commands.send(Command::Disconnect(peer.id.clone()));
            }
        });
    });
    muted(ui, format!("Drive  {}", terse(&peer.drive)));
    match status {
        Some(Ok(status)) => muted(ui, status),
        Some(Err(error)) => {
            ui.label(text(error, 12., t.destructive));
        }
        None => {}
    }
}
