use crate::{
    Commands, ModelInfo,
    egui::*,
    icons as icon,
    theme::*,
    workspace::{Command, Snapshot, is_drive, peer_id},
};
use ph_runtime::Peer;
use ph_sdk::DocumentKey;
use std::collections::BTreeMap;

pub(crate) enum Dialog {
    Drive,
    New,
    Folder,
    Move(String),
    RenameFolder(String, String),
    RemoveFolder(String, String),
    Rename(DocumentKey, String),
    Duplicate(DocumentKey, String),
    Delete(DocumentKey, String),
    Network,
    Account,
    Sharing(DocumentKey),
}
pub(crate) struct DialogState {
    kind: Dialog,
    name: String,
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
    pub(crate) fn new(kind: Dialog, models: &BTreeMap<String, ModelInfo>) -> Self {
        let name = match &kind {
            Dialog::Duplicate(_, name) => format!("{name} copy"),
            Dialog::Rename(_, name) | Dialog::RenameFolder(_, name) => name.clone(),
            _ => String::new(),
        };
        let model = if models.contains_key(ph_examples::SPRINT) {
            ph_examples::SPRINT.into()
        } else {
            models
                .keys()
                .find(|s| !is_drive(s))
                .cloned()
                .unwrap_or_default()
        };
        Self {
            kind,
            name,
            model,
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
    pub(crate) fn show(
        &mut self,
        ctx: &Context,
        data: &Snapshot,
        models: &BTreeMap<String, ModelInfo>,
        commands: &Commands,
        sync: &BTreeMap<String, Result<String, String>>,
    ) -> bool {
        let mut close = false;
        let wide = matches!(self.kind, Dialog::Account | Dialog::Sharing(_));
        let width = if wide { 526. } else { 448. };
        let modal = modal(ctx, Id::unique("workspace-dialog"), width, |ui| {
            let (title, submit) = match self.kind {
                Dialog::Drive => ("New drive", "Create drive"),
                Dialog::New => ("New document", "Create document"),
                Dialog::Folder => ("New folder", "Create folder"),
                Dialog::RenameFolder(..) | Dialog::Rename(..) => ("Rename", "Rename"),
                Dialog::Move(_) => ("Move to folder", "Move"),
                Dialog::Duplicate(..) => ("Duplicate document", "Duplicate"),
                Dialog::Delete(..) => ("Delete document?", "Delete"),
                Dialog::RemoveFolder(..) => ("Remove folder?", "Remove"),
                Dialog::Network => ("Sync settings", "Connect"),
                Dialog::Account => ("Account", ""),
                Dialog::Sharing(_) => ("Manage access", ""),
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
            let (valid, enter) = self.form(ui, data, models, commands, sync);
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
        models: &BTreeMap<String, ModelInfo>,
        commands: &Commands,
        sync: &BTreeMap<String, Result<String, String>>,
    ) -> (bool, bool) {
        let t = Tokens::of(ui);
        let mut valid = true;
        let mut enter = false;
        if matches!(self.kind, Dialog::New) {
            label(ui, "Document model");
            let items: Vec<_> = models
                .iter()
                .filter(|(id, _)| !is_drive(id))
                .map(|(id, model)| (id.clone(), model.name.clone()))
                .collect();
            select(ui, "model", &mut self.model, &items);
            valid &= !self.model.is_empty();
        }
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
            Dialog::RemoveFolder(_, name) => {
                let question = format!("Remove “{name}” from the drive? Documents are retained.");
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
        if matches!(self.kind, Dialog::New | Dialog::Drive) {
            ui.add_space(4.);
            checkbox(ui, &mut self.protected, "Restrict access to this app key");
            if self.protected {
                muted(ui, "You can add collaborators later in Manage access.");
            }
        }
        (valid, enter)
    }
    fn command(&self) -> Option<Command> {
        let name = self.name.trim().to_string();
        Some(match &self.kind {
            Dialog::Account | Dialog::Sharing(_) => return None,
            Dialog::Drive if self.protected => Command::NewProtected {
                model: ph_drive::DRIVE.into(),
                name,
            },
            Dialog::New if self.protected => Command::NewProtected {
                model: self.model.clone(),
                name,
            },
            Dialog::Drive => Command::New {
                model: ph_drive::DRIVE.into(),
                name,
            },
            Dialog::New => Command::New {
                model: self.model.clone(),
                name,
            },
            Dialog::Folder => Command::Folder(name),
            Dialog::Rename(key, _) => Command::Rename(key.clone(), name),
            Dialog::Duplicate(key, _) => Command::Duplicate(key.clone(), name),
            Dialog::Delete(key, _) => Command::Delete(key.clone()),
            Dialog::Move(id) => Command::Move {
                id: id.clone(),
                folder: self.folder.clone(),
            },
            Dialog::RenameFolder(id, _) => Command::RenameNode {
                id: id.clone(),
                name,
            },
            Dialog::RemoveFolder(id, _) => Command::RemoveNode {
                id: id.clone(),
                delete: false,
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
        })
    }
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
