//! The dialogs of a drive: `add-drive-modal`, `drive-settings-modal`,
//! `delete-drive-modal` and `drive-auth-gate` of Connect.
use super::{parts::*, *};
use crate::online::{Pending, is_forbidden};
use ph_sync_graphql::DriveInfo;
use std::time::{Duration, Instant};

/// Connect asks the server when the person stops to type for this time.
const PAUSE: Duration = Duration::from_millis(500);
/// A server that answers in this time needs no message.
const QUICK: Duration = Duration::from_millis(300);
const NAMELESS: &str = "Drive name is required";

#[derive(Clone, Copy, Eq, PartialEq)]
enum Way {
    Create,
    Add,
}
struct Lookup {
    url: String,
    since: Instant,
    found: Pending<Result<DriveInfo, String>>,
}
pub(super) struct AddDrive {
    way: Way,
    focus: bool,
    name: String,
    /// The person tried to create a drive.
    tried: bool,
    url: String,
    /// When the person changed the address, until there is a question.
    changed: Option<Instant>,
    lookup: Option<Lookup>,
    /// The drive that the person wants to add.
    chosen: Option<DriveInfo>,
    location: bool,
    sent: Option<Ticket>,
    problem: Option<String>,
}
impl Default for AddDrive {
    fn default() -> Self {
        Self {
            way: Way::Create,
            focus: true,
            name: String::new(),
            tried: false,
            url: String::new(),
            changed: None,
            lookup: None,
            chosen: None,
            location: false,
            sent: None,
            problem: None,
        }
    }
}
impl Card for AddDrive {
    fn show(&mut self, ctx: &Context, around: &mut Around) -> Next {
        if let Some(end) = self.sent.as_mut().and_then(Ticket::result) {
            self.sent = None;
            match end {
                Ok(()) => {
                    let drive = self.chosen.take().filter(|_| self.way == Way::Add);
                    return drive.map_or(Next::Close, |drive| Next::Enter(drive.id));
                }
                Err(error) if is_forbidden(&error) => return Next::Open(Dialog::NoAccess),
                Err(error) => self.problem = Some(format!("{error:#}")),
            }
        }
        self.ask(ctx, around);
        let sheet = Sheet {
            above: Some(0.15),
            ..Sheet::new(408.)
        };
        let shown = sheet.show(ctx, Id::unique("workspace-dialog"), |ui| {
            ui.spacing_mut().item_spacing = Vec2::ZERO;
            let ways = [(Way::Create, "Create Drive"), (Way::Add, "Add Drive")];
            ui.add_enabled_ui(self.sent.is_none(), |ui| {
                if tabs(ui, &mut self.way, &ways) {
                    self.focus = true;
                    self.problem = None;
                }
                ui.add_space(20.);
                match self.way {
                    Way::Create => self.create(ui, around),
                    Way::Add => self.add(ui, around),
                }
            });
            problem(ui, &self.problem);
        });
        if shown.should_close() {
            Next::Close
        } else {
            Next::Stay
        }
    }
}
impl AddDrive {
    /// `add-local-drive-form.impl.tsx`.
    fn create(&mut self, ui: &mut Ui, around: &Around) {
        field_name(ui, "Drive Name");
        let missing = self.name.trim().is_empty();
        let error = (self.tried && missing).then_some(NAMELESS);
        let field = Field::new(&mut self.name).hint("Drive name").error(error);
        let field = named(field.show(ui), "Drive name");
        if std::mem::take(&mut self.focus) {
            field.request_focus();
        }
        ui.add_space(if error.is_some() { 16. } else { 20. });
        field_name(ui, "Drive App");
        let app = Choice {
            about: "Built by Powerhouse".into(),
            icon: Some((icon::POWERHOUSE_LOGO_SMALL, 24.)),
            ..Choice::new((), "Drive Explorer App")
        };
        choose(ui, "drive-app", &mut (), &[app], "");
        ui.add_space(24.);
        let enter = entered(ui, &field);
        let name = if self.sent.is_some() {
            "Creating the drive…"
        } else {
            "Create new drive"
        };
        if !wide_button(ui, Tone::Dark, false, name).clicked() && !enter {
            return;
        }
        self.tried = true;
        if missing {
            field.request_focus();
            return;
        }
        self.problem = None;
        self.sent = Some(around.commands.ask(Command::New {
            model: ph_drive::DRIVE.into(),
            name: self.name.trim().into(),
        }));
    }
    /// Look for the drive behind the address, some time after the last key.
    fn ask(&mut self, ctx: &Context, around: &Around) {
        let Some(changed) = self.changed else { return };
        let left = PAUSE.saturating_sub(changed.elapsed());
        if !left.is_zero() {
            ctx.request_repaint_after(left);
            return;
        }
        self.changed = None;
        let url = self.url.trim().to_owned();
        self.lookup = (!url.is_empty()).then(|| Lookup {
            found: Pending::new(around.executor, ctx, around.online.find(&url)),
            since: Instant::now(),
            url,
        });
    }
    /// `add-remote-drive-form.impl.tsx`.
    fn add(&mut self, ui: &mut Ui, around: &Around) {
        if let Some(drive) = self.chosen.clone() {
            return self.confirm(ui, around, &drive);
        }
        let mut found = None;
        let mut error = None;
        let mut waits = self.changed.is_some();
        if let Some(lookup) = &mut self.lookup {
            match lookup.found.get() {
                Some(Ok(drive)) if lookup.url == self.url.trim() => found = Some(drive.clone()),
                Some(Ok(_)) => (),
                Some(Err(text)) => error = Some(text.clone()),
                None => {
                    let left = QUICK.saturating_sub(lookup.since.elapsed());
                    waits = left.is_zero();
                    ui.ctx().request_repaint_after(left.max(QUICK));
                }
            }
        }
        let field = Field::new(&mut self.url)
            .hint("Drive URL")
            .error(error.as_deref());
        let field = named(field.show(ui), "Drive URL");
        if std::mem::take(&mut self.focus) {
            field.request_focus();
        }
        if field.changed() {
            self.changed = Some(Instant::now());
            ui.ctx().request_repaint_after(PAUSE);
        }
        if error.is_none() && waits && self.changed.is_none() {
            ui.add_space(4.);
            let line = Line::new(12., 400., Tokens::of(ui).muted_foreground);
            write(ui, "Looking for the drive…", line, 16.);
        }
        ui.add_space(16.);
        let ready = found.is_some() && self.changed.is_none();
        let button = ui.add_enabled_ui(ready, |ui| wide_button(ui, Tone::Dark, true, "Add drive"));
        let enter = entered(ui, &field);
        if ready && (button.inner.clicked() || enter) {
            self.chosen = found;
        } else if enter {
            field.request_focus();
        }
    }
    fn confirm(&mut self, ui: &mut Ui, around: &Around, drive: &DriveInfo) {
        let t = Tokens::of(ui);
        let size = vec2(ui.available_width(), 48.);
        let (rect, _) = ui.allocate_exact_size(size, Sense::hover());
        ui.painter().rect_filled(rect, 12., t.muted);
        let center = pos2(rect.left() + 24., rect.center().y);
        icon_at(ui, center, icon::DRIVE, 24., t.foreground);
        let line = Line {
            width: rect.width() - 56.,
            ..Line::new(16., 600., t.muted_foreground)
        };
        let galley = line.galley(ui, &drive.name);
        let at = pos2(rect.left() + 44., rect.center().y - galley.rect.center().y);
        ui.painter().galley(at, galley, line.color);
        rule(ui, 12.);
        disclosure(ui, "Location", &mut self.location, |ui| location(ui, true));
        ui.add_space(16.);
        if around.data.prefs.offline {
            let line = Line::new(14., 400., t.muted_foreground);
            write(ui, "This ends the offline mode for all servers.", line, 20.);
            ui.add_space(16.);
        }
        let name = if self.sent.is_some() {
            "Adding the drive…"
        } else {
            "Add new drive"
        };
        let button = wide_button(ui, Tone::Dark, false, name);
        if std::mem::take(&mut self.focus) || self.problem.is_none() && self.sent.is_none() {
            // The last field is gone, so that Enter goes to the button.
            ui.memory(|memory| memory.focused())
                .is_none()
                .then(|| button.request_focus());
        }
        if button.clicked() && self.sent.is_none() {
            self.problem = None;
            let peer = around.online.peer(&drive.graphql_endpoint, &drive.id);
            self.sent = Some(around.commands.ask(Command::AddDrive(peer)));
        }
    }
}

/// The name for a screen reader. The hint of a field is not a name.
pub(super) fn named(response: Response, name: &str) -> Response {
    let ctx = response.ctx.clone();
    ctx.accesskit_node_builder(response.id, |node| node.set_label(name));
    response
}

const SURE: &str = "Are you sure you want to delete this drive? All files and subfolders within it will be removed. Do you want to proceed?";
/// Connect does not say this, and there a new connection can delete the drive
/// on its server.
const FOREVER: &str = "The server keeps the drive for its other people. This app cannot add it again later, unless you clear its storage.";
fn remains(ui: &mut Ui, around: &Around, drive: &DocumentKey) {
    if around.data.prefs.of_drive(drive).next().is_some() {
        ui.add_space(8.);
        let line = Line::new(14., 400., Tokens::of(ui).muted_foreground);
        ui.vertical_centered(|ui| {
            ui.set_max_width(328.);
            write(ui, FOREVER, line, 20.);
        });
    }
}
const TYPE_NAME: &str = "Enter drive name...";
/// Delete this drive and go to one that stays, if it is open.
fn delete(around: &Around, drive: &DocumentKey) -> Ticket {
    let others = around.drives.iter().filter(|_| !around.settings);
    let then = others.map(|item| &item.key).find(|key| *key != drive);
    around.commands.ask(Command::DeleteDrive {
        drive: drive.clone(),
        then: then.cloned(),
    })
}
fn title<'a>(around: &'a Around, drive: &DocumentKey) -> Option<&'a str> {
    let item = around.data.drives.iter().find(|item| item.key == *drive);
    item.map(|item| item.title.as_str())
}

pub(super) struct DriveSettings {
    key: DocumentKey,
    name: String,
    location: bool,
    about: bool,
    danger: bool,
    /// What the person typed to delete the drive.
    typed: Option<String>,
    leaves: bool,
    sent: Option<Ticket>,
    problem: Option<String>,
}
impl DriveSettings {
    pub fn new(key: DocumentKey, name: String) -> Self {
        Self {
            key,
            name,
            location: false,
            about: false,
            danger: false,
            typed: None,
            leaves: false,
            sent: None,
            problem: None,
        }
    }
    /// `drive-settings-form.impl.tsx`.
    fn form(&mut self, ui: &mut Ui, around: &mut Around, title: &str) {
        let t = Tokens::of(ui);
        let peer = around.data.prefs.of_drive(&self.key).next();
        let field = Field::new(&mut self.name)
            .icon(icon::DRIVE)
            .hint("Drive name");
        let field = named(field.show(ui), "Drive name");
        let mut confirmed = entered(ui, &field);
        rule(ui, 16.);
        let line = Line::new(16., 600., t.muted_foreground);
        write(ui, "Sharing settings", line, 24.);
        let option = |name, about: &str, glyph, enabled| Choice {
            about: about.into(),
            icon: Some((glyph, 16.)),
            enabled,
            ..Choice::new(name, name)
        };
        // "Manage access" has the choices that this app can make.
        let options = [
            option("Local", "Only available to you", icon::LOCK, false),
            option(
                "Cloud",
                "Only available to people in this drive",
                icon::PEOPLE,
                false,
            ),
            option("Public", "Available to everyone", icon::GLOBE, false),
        ];
        let mut sharing = if peer.is_some() { "Public" } else { "Local" };
        choose(ui, "sharing", &mut sharing, &options, "");
        rule(ui, 12.);
        disclosure(ui, "Location", &mut self.location, |ui| {
            location(ui, peer.is_some());
        });
        rule(ui, 12.);
        let servers = &mut *around.servers;
        let (executor, ctx) = (around.executor, ui.ctx().clone());
        disclosure(ui, "About this drive", &mut self.about, |ui| {
            ui.add_space(8.);
            let quiet = Line::new(14., 400., t.muted_foreground);
            match peer.map(|peer| servers.about(executor, &ctx, peer)) {
                None => write(ui, "Local drive — N/A", quiet, 20.),
                Some(None) => write(ui, "Loading…", quiet, 20.),
                Some(Some(Err(_))) => {
                    let line = Line::new(14., 400., t.destructive);
                    write(ui, "Could not load system info", line, 20.);
                }
                Some(Some(Ok(about))) => {
                    fact(ui, 14., 500., "Version:", &about.version);
                    fact(ui, 14., 500., "Git hash:", &about.git_hash);
                }
            }
            ui.add_space(8.);
        });
        rule(ui, 12.);
        let typed = &mut self.typed;
        disclosure(ui, "Danger zone", &mut self.danger, |ui| {
            let size = vec2(130., 48.);
            let (rect, response) = ui.allocate_exact_size(size, Sense::click());
            response.widget_info(|| WidgetInfo::labeled(Role::Button, true, "Delete drive"));
            let color = state(ui, &response).1(t.destructive);
            let line = Line {
                icon: 24.,
                ..Line::new(16., 600., color)
            };
            let galley = line.galley(ui, &format!("{} Delete drive", icon::TRASH));
            let at = rect.left_center() - vec2(0., galley.rect.center().y);
            ui.painter().galley(at, galley, color);
            focus(ui, &response, rect, 4.);
            if response.on_hover_cursor(CursorIcon::PointingHand).clicked() {
                typed.get_or_insert_default();
            }
        });
        if let Some(typed) = self.typed.as_mut().filter(|_| self.danger) {
            ui.add_space(16.);
            ui.vertical_centered(|ui| {
                ui.set_max_width(328.);
                write(ui, SURE, Line::new(16., 400., t.foreground), 24.);
            });
            remains(ui, around, &self.key);
            ui.add_space(16. + 8.);
            let field = Field::new(typed).icon(icon::LOCK).hint(TYPE_NAME);
            let field = named(field.show(ui), TYPE_NAME);
            ui.add_space(4.);
            let right = typed == title;
            let mut answer = None;
            ui.spacing_mut().item_spacing.x = 12.;
            ui.columns(2, |columns| {
                if wide_button(&mut columns[0], Tone::Light, false, "Cancel").clicked() {
                    answer = Some(false);
                }
                columns[1].add_enabled_ui(right, |ui| {
                    if wide_button(ui, Tone::Red, false, "Delete").clicked() {
                        answer = Some(true);
                    }
                });
            });
            if answer == Some(true) || right && entered(ui, &field) {
                self.problem = None;
                self.sent = Some(delete(around, &self.key));
            } else if answer == Some(false) {
                self.typed = None;
            }
            return;
        }
        rule(ui, 12.);
        confirmed |= wide_button(ui, Tone::Dark, false, "Confirm").clicked();
        ui.add_space(16.);
        if confirmed && self.sent.is_none() {
            self.problem = None;
            if self.name == title {
                self.leaves = true;
                return;
            }
            let rename = Command::Rename(self.key.clone(), self.name.clone());
            self.sent = Some(around.commands.ask(rename));
        }
    }
}
impl Card for DriveSettings {
    fn show(&mut self, ctx: &Context, around: &mut Around) -> Next {
        if ended(&mut self.sent, &mut self.problem) {
            return Next::Close;
        }
        let Some(title) = title(around, &self.key).map(str::to_owned) else {
            return Next::Close;
        };
        let sheet = Sheet {
            radius: 16.,
            ..Sheet::new(408.)
        };
        let room = sheet.room(ctx);
        let shown = sheet.show(ctx, Id::unique("workspace-dialog"), |ui| {
            ui.spacing_mut().item_spacing = Vec2::ZERO;
            let t = Tokens::of(ui);
            let (rect, _) = ui.allocate_exact_size(vec2(ui.available_width(), 32.), Sense::hover());
            let galley = Line::new(20., 700., t.foreground).galley(ui, "Drive settings");
            let at = rect.left_top() + vec2(0., 14. - galley.rect.center().y);
            ui.painter().galley(at, galley, t.foreground);
            let place = Rect::from_min_size(rect.right_top() - vec2(32., 0.), vec2(32., 32.));
            let close = ui.interact(place, ui.scope_id().with("close"), Sense::click());
            close.widget_info(|| WidgetInfo::labeled(Role::Button, true, "Close"));
            let (painter, color) = state(ui, &close);
            painter.rect_filled(place, 6., color(t.muted));
            icon_at(
                ui,
                place.center(),
                icon::XMARK_LIGHT,
                24.,
                color(t.muted_foreground),
            );
            focus(ui, &close, place, 6.);
            rule(ui, 16.);
            let list = ScrollArea::vertical().max_height((room - 65.).max(80.));
            let list = list.min_scrolled_height((room - 65.).max(80.));
            list.show(ui, |ui| {
                ui.add_enabled_ui(self.sent.is_none(), |ui| self.form(ui, around, &title));
                problem(ui, &self.problem);
            });
            close.clicked()
        });
        if shown.inner || self.leaves || shown.should_close() {
            Next::Close
        } else {
            Next::Stay
        }
    }
}

/// `delete-drive-modal.tsx`, from the danger zone of the settings.
pub(super) struct DeleteDrive {
    key: DocumentKey,
    typed: String,
    focus: bool,
    sent: Option<Ticket>,
    problem: Option<String>,
}
impl DeleteDrive {
    pub fn new(key: DocumentKey) -> Self {
        Self {
            key,
            typed: String::new(),
            focus: true,
            sent: None,
            problem: None,
        }
    }
}
impl Card for DeleteDrive {
    fn show(&mut self, ctx: &Context, around: &mut Around) -> Next {
        if ended(&mut self.sent, &mut self.problem) {
            return Next::Close;
        }
        let Some(name) = title(around, &self.key).map(str::to_owned) else {
            return Next::Close;
        };
        let question = Confirmation {
            title: &format!("Delete \"{name}\" drive?"),
            body: SURE,
            cancel: "Cancel",
            confirm: "Delete",
            nested: true,
        };
        let answer = question.show(ctx, |ui| {
            remains(ui, around, &self.key);
            ui.add_space(24.);
            let field = Field::new(&mut self.typed).icon(icon::LOCK).hint(TYPE_NAME);
            let show = |ui: &mut Ui| {
                ui.set_max_width(320.);
                named(field.show(ui), TYPE_NAME)
            };
            let field = ui.vertical_centered(show).inner;
            if std::mem::take(&mut self.focus) {
                field.request_focus();
            }
            ui.add_space(4.);
            problem(ui, &self.problem);
            ui.add_space(16.);
            let valid = self.typed == name && self.sent.is_none();
            (valid, entered(ui, &field))
        });
        match answer {
            Some(true) => self.sent = Some(delete(around, &self.key)),
            Some(false) => return Next::Close,
            None => (),
        }
        Next::Stay
    }
}

/// The message about a drive that the server does not permit to this account:
/// `drive-auth-gate.tsx`. The answer tells if the person closed it, and if
/// they want to change the account. `kept` tells where the copy of a drive
/// stays that is already here.
pub(crate) fn no_access(ui: &mut Ui, signed: bool, kept: Option<&str>) -> (bool, bool) {
    let (title, words) = if signed {
        (
            "You don't have access to this drive",
            "The account you're signed in with isn't authorized to view or edit this drive. Only its owner has access.",
        )
    } else {
        (
            "Log in to access this drive",
            "This drive requires you to sign in with Renown to view or edit it.",
        )
    };
    let t = Tokens::of(ui);
    ui.spacing_mut().item_spacing = Vec2::ZERO;
    let corner = ui.max_rect().right_top() + vec2(4., -4.);
    let place = Rect::from_center_size(corner, vec2(24., 24.));
    let close = ui.interact(place, ui.scope_id().with("close"), Sense::click());
    close.widget_info(|| WidgetInfo::labeled(Role::Button, true, "Close"));
    icon_at(ui, corner, icon::XMARK_LIGHT, 18., t.muted_foreground);
    focus(ui, &close, place, 6.);
    let mut clicked = false;
    ui.vertical_centered(|ui| {
        write(ui, title, Line::new(20., 600., t.foreground), 28.);
        ui.add_space(16.);
        write(ui, words, Line::new(14., 400., t.muted_foreground), 20.);
        if let Some(kept) = kept {
            ui.add_space(8.);
            write(ui, kept, Line::new(14., 400., t.muted_foreground), 20.);
        }
        ui.add_space(16. + 8.);
        let button = if signed {
            outlined_action(ui, "Log out")
        } else {
            renown_action(ui)
        };
        clicked = button.clicked();
    });
    (close.clicked(), clicked)
}

/// The same message in front of the window, for a drive that the person adds.
pub(super) struct NoAccess;
impl Card for NoAccess {
    fn show(&mut self, ctx: &Context, around: &mut Around) -> Next {
        let signed = around.data.account.signed_in();
        let t = Tokens::in_mode(ctx.theme() == Theme::Dark);
        let sheet = Sheet {
            margin: 32,
            behind: Some(t.primary.gamma_multiply(0.3)),
            lifted: true,
            ..Sheet::new(448.)
        };
        let id = Id::unique("workspace-dialog");
        let shown = sheet.show(ctx, id, |ui| no_access(ui, signed, None));
        let (close, clicked) = shown.inner;
        if clicked && signed {
            let logout = crate::account::Change::Logout;
            around.commands.send(Command::Account(logout));
        } else if clicked {
            let login = crate::account::Change::Browser;
            around.commands.send(Command::Account(login));
            return Next::Close;
        }
        // Connect leaves this message open for a click outside.
        let outside = shown.backdrop_response.clicked();
        if close || shown.should_close() && !outside {
            return Next::Close;
        }
        Next::Stay
    }
}
