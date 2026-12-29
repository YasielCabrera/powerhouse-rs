//! The page of a drive: the path to the open folder, then its folders and its
//! documents as tiles. The order, the sizes and the texts are those of
//! `generic-drive-explorer` in Connect.
use super::*;
use crate::{catalog::names, workspace::Folder};

const TILE: Vec2 = vec2(256., 48.);
const GAP: f32 = 8.;
const STEP: Vec2 = vec2(TILE.x + GAP, TILE.y + GAP);
/// The space between the sides of the page and its content.
const SIDE: f32 = 26.;
const PATH: f32 = 48.;
/// The width of a text field in a browser.
const FIELD: f32 = 187.;
const NOTHING: &str = "No documents or files";
const SHEET: char = '📄';

/// What the person does on the page. The session does not know it.
#[derive(Default)]
pub(super) struct Explorer {
    edit: Option<Edit>,
    clip: Option<Clip>,
}
/// A name that the person types in its place.
struct Edit {
    /// The folder or document with this name. None for a new folder.
    node: Option<String>,
    value: String,
    /// The field is not on the screen yet.
    fresh: bool,
    /// The last frame with the field.
    frame: u64,
    /// The new name is on its way, so the page shows it already.
    sent: bool,
}
/// The item of the last copy or cut with the keyboard.
#[derive(Clone)]
struct Clip {
    drive: Option<DocumentKey>,
    id: String,
    name: String,
    cut: bool,
}
/// The item that follows the pointer.
struct Dragged {
    id: String,
    name: String,
    parent: Option<String>,
    file: bool,
}
#[derive(Clone, Copy)]
enum Tile<'a> {
    Folder(&'a Folder),
    File(&'a Item),
}
impl Tile<'_> {
    fn id(&self) -> &str {
        match self {
            Self::Folder(folder) => &folder.id,
            Self::File(item) => &item.key.document_id,
        }
    }
    fn name(&self) -> &str {
        match self {
            Self::Folder(folder) => &folder.name,
            Self::File(item) => &item.title,
        }
    }
}
/// The tiles that the person can see, and one row more at each end so that the
/// keyboard finds the next one.
fn seen(
    ui: &Ui,
    origin: Pos2,
    count: usize,
    columns: usize,
) -> impl Iterator<Item = (usize, Rect)> + use<> {
    let clip = ui.clip_rect();
    let row = |y: f32| ((y - origin.y) / STEP.y).floor();
    let first = (row(clip.top()) - 1.).max(0.) as usize * columns;
    let last = (row(clip.bottom()) + 2.).max(0.) as usize * columns;
    (first.min(count)..last.min(count)).map(move |i| {
        let place = vec2((i % columns) as f32, (i / columns) as f32) * STEP;
        (i, Rect::from_min_size(origin + place, TILE))
    })
}
fn height(count: usize, columns: usize) -> f32 {
    count.div_ceil(columns) as f32 * STEP.y - GAP
}
/// How many tiles are next to each other in this space.
fn columns(room: f32) -> usize {
    ((room / STEP.x).floor() as usize).max(1)
}
/// The width that each name of the path can have, so that all of them fit.
/// Only the longest ones get shorter.
fn share(widths: &[f32], room: f32) -> f32 {
    let mut sorted = widths.to_vec();
    sorted.sort_by(f32::total_cmp);
    let mut room = room;
    for (i, width) in sorted.iter().enumerate() {
        let part = room / (sorted.len() - i) as f32;
        if *width > part {
            return part.max(24.);
        }
        room -= width;
    }
    f32::INFINITY
}
/// A text of the page. A screen reader finds it too.
fn words(ui: &mut Ui, at: Pos2, value: RichText) {
    let place = Rect::from_min_size(at, vec2(ui.max_rect().right() - at.x, 0.));
    ui.scope_builder(UiBuilder::new().max_rect(place), |ui| {
        ui.add(Label::new(value).selectable(false).extend());
    });
}
impl Shell {
    pub(super) fn drive(&mut self, ui: &mut Ui) {
        let data = self.data.clone();
        let place = (&data.prefs.drive, &data.prefs.folder);
        self.statuses.open(&data);
        ScrollArea::vertical()
            .id_salt(("drive", place))
            .auto_shrink([false, false])
            .show(ui, |ui| {
                scroll_with_item(ui);
                self.sections(ui, &data);
            });
        self.statuses.ask(ui.ctx(), &self.session);
        self.carry(ui);
        self.keep_hidden_name(ui, &data);
        self.keys(ui, &data);
    }
    fn sections(&mut self, ui: &mut Ui, data: &Snapshot) {
        let t = Tokens::of(ui);
        let top = ui.cursor().min;
        let page = Rect::from_min_size(top, vec2(ui.available_width(), 0.));
        self.path(ui, page.with_max_y(top.y + PATH), data);
        let left = page.left() + SIDE;
        let width = page.width() - 2. * SIDE;
        let title = |ui: &mut Ui, y: f32, value: &str| {
            let value = weighted(value, 16., 600., t.foreground).line_height(Some(24.));
            words(ui, pos2(left, y), value);
        };
        let nothing = |ui: &mut Ui, y: f32| {
            // This is no letter of Inter. Without it the text has no box for a
            // missing one until the fonts of the computer are there.
            let sheet = FontId::proportional(14.);
            let value = if ui.fonts_mut(|fonts| fonts.has_glyph(&sheet, SHEET)) {
                format!("{NOTHING} {SHEET}")
            } else {
                NOTHING.into()
            };
            let value = text(value, 14., t.muted_foreground).line_height(Some(20.));
            words(ui, pos2(left, y), value);
            20. + 32.
        };

        let mut y = top.y + PATH + 10.;
        title(ui, y, "Folders");
        y += 24. + 16.;
        let folders = &data.inside;
        if folders.is_empty() {
            y += nothing(ui, y);
        } else {
            let columns = columns(width + GAP);
            for (i, rect) in seen(ui, pos2(left, y), folders.len(), columns) {
                self.tile(ui, rect, Tile::Folder(&folders[i]));
            }
            y += height(folders.len(), columns);
        }
        y += 16.;

        title(ui, y + 4., "Documents and files");
        let button = Rect::from_min_size(pos2(left, y), vec2(width, 32.));
        let right = Layout::right_to_left(Align::Center);
        ui.scope_builder(UiBuilder::new().max_rect(button).layout(right), |ui| {
            if action(ui, icon::PLUS, "Create New Document").clicked() {
                self.open(Dialog::New { protect: false });
            }
        });
        y += 32. + 16.;
        let files = &data.visible;
        if files.is_empty() {
            y += nothing(ui, y);
        } else {
            // Connect counts these from the width of its window.
            let columns = columns(ui.ctx().content_rect().width() - 420.);
            for (i, rect) in seen(ui, pos2(left, y), files.len(), columns) {
                self.tile(ui, rect, Tile::File(&files[i]));
            }
            y += height(files.len(), columns);
        }
        // The parts above have moved the cursor already.
        ui.allocate_rect(page.with_max_y(y + 30.), Sense::hover());
    }

    /// The way back, the drive and each folder down to the open one.
    fn path(&mut self, ui: &mut Ui, rect: Rect, data: &Snapshot) {
        let t = Tokens::of(ui);
        let middle = rect.center().y;
        let mut x = rect.left() + 24.;
        let back = Rect::from_min_size(pos2(x, middle - 11.), vec2(22., 22.));
        let response = ui.interact(back, ui.scope_id().with("back"), Sense::click());
        response.widget_info(|| WidgetInfo::labeled(Role::Button, true, "Back to home"));
        let color = state(ui, &response).1(t.foreground);
        icon_at(ui, back.center(), icon::ARROW_LEFT, 14., color);
        focus(ui, &response, back, 6.);
        let response = hint(response, "Back to home");
        if response.on_hover_cursor(CursorIcon::PointingHand).clicked() {
            self.go(None, None);
        }
        x = back.right() + GAP;

        let mut open = data.drives.iter();
        let drive = open.find(|drive| Some(&drive.key) == data.prefs.drive.as_ref());
        let drive = drive.map_or("", |drive| drive.title.as_str());
        let folders = data
            .path
            .iter()
            .map(|folder| (Some(folder), folder.name.as_str()));
        let names: Vec<_> = std::iter::once((None, drive)).chain(folders).collect();
        let last = names.len() - 1;
        let line = |i| {
            let color = if i == last {
                t.foreground
            } else {
                t.muted_foreground
            };
            Line::new(16., 400., color)
        };
        let widths = names.iter().enumerate();
        let widths = widths.map(|(i, (_, name))| line(i).galley(ui, name).size().x);
        let widths: Vec<_> = widths.collect();
        let slash = Line::new(16., 400., t.muted_foreground).galley(ui, "/");
        let between = GAP + slash.size().x + GAP;
        // The button behind the names.
        let end = rect.right() - 24. - 109.;
        let width = share(&widths, end - x - between * names.len() as f32);
        for (i, (folder, name)) in names.into_iter().enumerate() {
            let line = Line { width, ..line(i) };
            let galley = line.galley(ui, name);
            let size = vec2(galley.size().x, 24.);
            let place = Rect::from_min_size(pos2(x, middle - 12.), size);
            let id = ui.scope_id().with(("path", i));
            let sense = if folder.is_some() {
                Sense::click_and_drag()
            } else {
                Sense::click()
            };
            let response = ui.interact(place, id, sense);
            response.widget_info(|| WidgetInfo::labeled(Role::Button, true, name));
            let target = folder.map(|folder| folder.id.as_str());
            let mut painter = ui.painter().clone();
            if self.receives(ui, &response, target, data) {
                painter.rect_filled(place, 0., over(t));
            }
            if let Some(folder) = folder {
                response.dnd_set_drag_payload(Dragged {
                    id: folder.id.clone(),
                    name: folder.name.clone(),
                    parent: folder.parent_folder.clone(),
                    file: false,
                });
                if held(ui).is_some_and(|dragged| dragged.id == folder.id) {
                    painter.multiply_opacity(0.6);
                }
            }
            let color = if response.hovered() {
                lit(line.color, t.hover)
            } else {
                line.color
            };
            let at = place.left_center() - vec2(0., galley.rect.center().y);
            painter.galley_with_override_text_color(at, galley, color);
            focus(ui, &response, place, 2.);
            if response.on_hover_cursor(CursorIcon::PointingHand).clicked() {
                self.go(data.prefs.drive.clone(), target.map(str::to_owned));
            }
            x = place.right() + GAP;
            let at = pos2(x, middle - slash.rect.center().y);
            ui.painter().galley(at, slash.clone(), t.muted_foreground);
            x += slash.size().x + GAP;
        }

        if self
            .explorer
            .edit
            .as_ref()
            .is_some_and(|edit| edit.node.is_none())
        {
            let place = Rect::from_min_size(pos2(x, middle - 12.), vec2(FIELD, 24.));
            if let Some(name) = self.explorer.field(ui, place, 400.) {
                self.send(Command::Folder(name));
            }
            return;
        }
        let galley = Line::new(16., 400., t.foreground).galley(ui, "Add new");
        let size = vec2(8. + 14. + 8. + galley.size().x + 8., 36.);
        let place = Rect::from_min_size(pos2(x + 4., middle - 18.), size);
        let response = ui.interact(place, ui.scope_id().with("add"), Sense::click());
        response.widget_info(|| WidgetInfo::labeled(Role::Button, true, "Add new"));
        let color = state(ui, &response).1;
        ui.painter().rect_filled(place, 6., color(t.background));
        let plus = place.left_center() + vec2(15., 0.);
        icon_at(ui, plus, icon::PLUS, 14., color(t.foreground));
        let at = place.left_center() + vec2(30., -galley.rect.center().y);
        ui.painter()
            .galley_with_override_text_color(at, galley, color(t.foreground));
        focus(ui, &response, place, 6.);
        if response.on_hover_cursor(CursorIcon::PointingHand).clicked() {
            self.explorer.edit(None, "New Folder");
        }
    }

    fn tile(&mut self, ui: &mut Ui, rect: Rect, tile: Tile) {
        let t = Tokens::of(ui);
        let id = ui.scope_id().with(("tile", tile.id()));
        let edit = self.explorer.edit.as_ref();
        let edit = edit.filter(|edit| edit.node.as_deref() == Some(tile.id()));
        let editing = edit.is_some_and(|edit| !edit.sent);
        let name = edit.map_or(tile.name(), |edit| &edit.value).to_owned();
        // A click in the field must not open the item.
        let sense = if editing {
            Sense::hover()
        } else {
            Sense::click_and_drag()
        };
        let response = ui.interact(rect, id, sense);
        let (dots, mut label) = match tile {
            Tile::Folder(_) => (rect.right() - 20., name.clone()),
            Tile::File(item) => (rect.right() - 14., format!("{name} {}", item.model)),
        };
        let status = match tile {
            Tile::File(item) if !editing => self.statuses.of(&item.key.document_id),
            _ => None,
        };
        let status = status.map(|status| status::look(t, status));
        if let Some((.., text)) = status {
            label += &format!(", {text}");
        }
        response.widget_info(|| WidgetInfo::labeled(Role::Button, true, &label));
        let dots = Rect::from_center_size(pos2(dots, rect.center().y), vec2(24., 24.));
        let more = (!editing).then(|| {
            let more = ui.interact(dots, id.with("more"), Sense::click());
            let label = format!("Actions for {name}");
            more.widget_info(|| WidgetInfo::labeled(Role::Button, true, &label));
            more
        });
        let held = held(ui);
        let more_seen = more.as_ref().is_some_and(|more| {
            Popup::is_id_open(ui.ctx(), Popup::default_response_id(more)) || more.has_focus()
        });
        // A menu is in front of all tiles.
        let below = Popup::is_any_open(ui.ctx());
        let hovered = response.contains_pointer() && held.is_none() && !below;
        if response.gained_focus() || more.as_ref().is_some_and(Response::gained_focus) {
            response.scroll_to_me(None);
        }

        if ui.is_rect_visible(rect) {
            let mut painter = ui.painter().clone();
            if held.as_ref().is_some_and(|dragged| dragged.id == tile.id()) {
                painter.multiply_opacity(0.6);
            }
            let color = |color| if hovered { lit(color, t.hover) } else { color };
            // CSS applies the filter to the tile and again to its texts.
            let ink = |value| color(color(value));
            let mut fill = color(t.muted);
            if let Tile::Folder(folder) = tile
                && self.receives(ui, &response, Some(&folder.id), &self.data)
            {
                fill = over(t);
            }
            painter.rect_filled(rect, 8., fill);
            let menu = !editing && (hovered || more_seen || response.has_focus());
            let less = if menu { 24. } else { 0. };
            let middle = rect.center().y;
            let write = |value: &str, line: Line, x: f32, y: f32| {
                let galley = line.galley(ui, value);
                painter.galley(pos2(x, y - galley.rect.center().y), galley, line.color);
            };
            match tile {
                Tile::Folder(_) => {
                    let center = pos2(rect.left() + 24., middle);
                    let font = FontId::proportional(24.);
                    let shape = icon::FOLDER_CLOSE;
                    painter.text(
                        center,
                        Align2::CENTER_CENTER,
                        shape,
                        font,
                        color(t.foreground),
                    );
                    if !editing {
                        let line = Line {
                            width: 196. - less,
                            ..Line::new(16., 500., ink(t.foreground))
                        };
                        write(&name, line, rect.left() + 52., middle);
                    }
                }
                Tile::File(item) => {
                    let center = pos2(rect.left() + 24., middle);
                    let paper = t.primary_foreground;
                    layers(&painter, center, icon::DEFAULT_FILE, 40., |part| {
                        color(part.unwrap_or(paper))
                    });
                    if let Some((shape, ink, _)) = status {
                        let center = rect.left_top() + vec2(34., 40.);
                        painter.circle_filled(center, 6., color(t.background));
                        let font = FontId::proportional(16.);
                        painter.text(center, Align2::CENTER_CENTER, shape, font, color(ink));
                    }
                    if !editing {
                        let line = |size, value| Line {
                            width: if menu { 184. } else { 200. },
                            ..Line::new(size, 500., ink(value))
                        };
                        let left = rect.left() + 46.;
                        write(&name, line(14., t.foreground), left, middle - 8.);
                        let line = line(12., t.muted_foreground);
                        write(&item.model, line, left, middle + 10.);
                    }
                }
            }
            if menu {
                let font = FontId::proportional(24.);
                let center = dots.center();
                let shape = icon::VERTICAL_DOTS;
                painter.text(
                    center,
                    Align2::CENTER_CENTER,
                    shape,
                    font,
                    color(t.foreground),
                );
            }
            focus(ui, &response, rect, 8.);
            if let Some(more) = &more {
                focus(ui, more, dots, 6.);
            }
        }
        if editing {
            let left = match tile {
                Tile::Folder(_) => 52.,
                Tile::File(_) => 58.,
            };
            let corner = rect.left_center() + vec2(left, -12.);
            let place = Rect::from_min_size(corner, vec2(FIELD, 24.));
            if let Some(name) = self.explorer.field(ui, place, 500.) {
                let id = tile.id().to_owned();
                self.send(Command::RenameNode { id, name });
            }
            return;
        }
        response.dnd_set_drag_payload(Dragged {
            id: tile.id().into(),
            name: name.clone(),
            parent: self.data.prefs.folder.clone(),
            file: matches!(tile, Tile::File(_)),
        });
        if let Some(more) = more {
            context_menu(&response, |ui| self.actions(ui, tile));
            let more = more.on_hover_cursor(CursorIcon::PointingHand);
            menu_below(&more, |ui| self.actions(ui, tile));
        }
        if response.has_focus() {
            self.tile_keys(ui, tile);
        }
        if response.on_hover_cursor(CursorIcon::PointingHand).clicked() {
            match tile {
                Tile::Folder(folder) => {
                    self.go(self.data.prefs.drive.clone(), Some(folder.id.clone()));
                }
                Tile::File(item) => self.send(Command::Select(item.key.clone())),
            }
        }
    }
    /// The menu of a folder or a document.
    fn actions(&mut self, ui: &mut Ui, tile: Tile) {
        let download = match tile {
            Tile::Folder(_) => "Download as zip",
            Tile::File(_) => "Download",
        };
        if menu_item(ui, Some(icon::DOWNLOAD_FILE), download).clicked() {
            self.send(match tile {
                Tile::Folder(folder) => Command::DownloadFolder {
                    id: folder.id.clone(),
                    name: folder.name.clone(),
                },
                Tile::File(item) => Command::Download(item.key.clone()),
            });
        }
        if menu_item(ui, Some(icon::FILES_EARMARK), "Duplicate").clicked() {
            self.duplicate(tile);
        }
        if menu_item(ui, Some(icon::PENCIL), "Rename").clicked() {
            self.explorer.edit(Some(tile.id()), tile.name());
        }
        if menu_danger(ui, Some(icon::TRASH), "Delete").clicked() {
            self.remove(tile);
        }
    }
    fn tile_keys(&mut self, ui: &Ui, tile: Tile) {
        let pressed = |modifiers, key| ui.input_mut(|i| i.consume_key(modifiers, key));
        if pressed(Modifiers::NONE, Key::F2) {
            self.explorer.edit(Some(tile.id()), tile.name());
        }
        if pressed(Modifiers::NONE, Key::Delete) || pressed(Modifiers::COMMAND, Key::Backspace) {
            self.remove(tile);
        }
        let copied = ui.input(|i| {
            let mut events = i.events.iter();
            events.find_map(|event| match event {
                Event::Copy => Some(false),
                Event::Cut => Some(true),
                _ => None,
            })
        });
        if let Some(cut) = copied {
            // The computer says nothing about a paste without a text.
            ui.ctx().copy_text(tile.name().into());
            self.explorer.clip = Some(Clip {
                drive: self.data.prefs.drive.clone(),
                id: tile.id().into(),
                name: tile.name().into(),
                cut,
            });
        }
    }
    /// egui does not tell that a field lost the focus when it is no longer
    /// drawn. The person went on, so this keeps the name.
    fn keep_hidden_name(&mut self, ui: &Ui, data: &Snapshot) {
        let frame = ui.ctx().cumulative_frame_nr();
        let hidden = |edit: &&mut Edit| !edit.sent && !edit.fresh && edit.frame != frame;
        let Some(edit) = self.explorer.edit.as_mut().filter(hidden) else {
            return;
        };
        let Some(id) = edit.node.clone().filter(|id| {
            let mut files = data.visible.iter().map(|item| &item.key.document_id);
            let mut folders = data.inside.iter().map(|folder| &folder.id);
            !edit.value.is_empty() && (files.any(|file| file == id) || folders.any(|f| f == id))
        }) else {
            self.explorer.edit = None;
            return;
        };
        edit.sent = true;
        let name = edit.value.clone();
        self.send(Command::RenameNode { id, name });
    }
    /// Paste into the open folder.
    fn keys(&mut self, ui: &Ui, data: &Snapshot) {
        if self.dialog.is_some() || ui.ctx().text_edit_focused() {
            return;
        }
        let pasted = |clip: &Clip| {
            ui.input(|i| {
                let mut events = i.events.iter();
                events.any(|event| matches!(event, Event::Paste(text) if *text == clip.name))
            })
        };
        let Some(clip) = self.explorer.clip.clone().filter(pasted) else {
            return;
        };
        if clip.cut {
            self.explorer.clip = None;
        }
        if clip.drive != data.prefs.drive || data.path.iter().any(|folder| folder.id == clip.id) {
            return;
        }
        let Clip { id, name, cut, .. } = clip;
        if cut {
            let folder = data.prefs.folder.clone();
            self.send(Command::Move { id, folder });
            return;
        }
        let folder = data.folders.iter().any(|folder| folder.id == id);
        let name = self.free(&name, folder);
        self.send(Command::Copy { id, name });
    }
    /// The name for a copy in the open folder.
    fn free(&self, name: &str, folder: bool) -> String {
        let data = &self.data;
        let folders = data.inside.iter().map(|folder| folder.name.as_str());
        let files = data.visible.iter().map(|item| item.title.as_str());
        if folder {
            names::copy(name, folders)
        } else {
            names::copy(name, files)
        }
    }
    fn duplicate(&mut self, tile: Tile) {
        let name = self.free(tile.name(), matches!(tile, Tile::Folder(_)));
        let id = tile.id().into();
        self.send(Command::Copy { id, name });
    }
    fn remove(&mut self, tile: Tile) {
        let documents = match tile {
            Tile::Folder(folder) => Some(count(&self.data.folders, &folder.id)),
            Tile::File(_) => None,
        };
        self.open(Dialog::Remove {
            id: tile.id().into(),
            name: tile.name().into(),
            documents,
        });
    }
    /// Whether the dragged item can go to this place, a folder or the drive.
    /// It goes there when the person lets it go.
    fn receives(
        &self,
        ui: &Ui,
        response: &Response,
        target: Option<&str>,
        data: &Snapshot,
    ) -> bool {
        let Some(dragged) = response.dnd_hover_payload::<Dragged>() else {
            return false;
        };
        let mut next = target;
        let mut inside = false;
        // Folders that two people moved at the same time can contain each other.
        for _ in 0..data.folders.len() {
            let Some(id) = next.filter(|_| !inside) else {
                break;
            };
            inside = id == dragged.id;
            let folder = data.folders.iter().find(|folder| folder.id == id);
            next = folder.and_then(|folder| folder.parent_folder.as_deref());
        }
        if inside || dragged.parent.as_deref() == target {
            return false;
        }
        if response.dnd_release_payload::<Dragged>().is_some() {
            self.send(Command::Move {
                id: dragged.id.clone(),
                folder: target.map(str::to_owned),
            });
        }
        ui.set_cursor_icon(CursorIcon::Copy);
        true
    }
    /// Draw the dragged item at the pointer.
    fn carry(&self, ui: &mut Ui) {
        let Some(dragged) = held(ui) else { return };
        let Some(at) = ui.input(|i| i.pointer.interact_pos()) else {
            return;
        };
        let t = Tokens::of(ui);
        let layer = LayerId::new(Order::Tooltip, Id::unique("dragged"));
        let mut painter = ui.ctx().layer_painter(layer);
        painter.set_opacity(0.6);
        let rect = Rect::from_min_size(at + vec2(8., 4.), TILE);
        painter.rect_filled(rect, 8., t.muted);
        let center = pos2(rect.left() + 24., rect.center().y);
        let left = if dragged.file {
            layers(&painter, center, icon::DEFAULT_FILE, 40., |part| {
                part.unwrap_or(t.primary_foreground)
            });
            46.
        } else {
            let font = FontId::proportional(24.);
            let shape = icon::FOLDER_CLOSE;
            painter.text(center, Align2::CENTER_CENTER, shape, font, t.foreground);
            52.
        };
        let line = Line {
            width: TILE.x - left - 8.,
            ..Line::new(14., 500., t.foreground)
        };
        let galley = line.galley(ui, &dragged.name);
        let at = rect.left_center() + vec2(left, -galley.rect.center().y);
        painter.galley(at, galley, t.foreground);
    }
}
impl Explorer {
    fn edit(&mut self, node: Option<&str>, value: &str) {
        self.edit = Some(Edit {
            node: node.map(str::to_owned),
            value: value.into(),
            fresh: true,
            frame: 0,
            sent: false,
        });
    }
    #[cfg(test)]
    pub fn is_idle(&self) -> bool {
        self.edit.is_none()
    }
    /// The session answered, or the person went to another place.
    pub fn settle(&mut self, moved: bool) {
        self.edit.take_if(|edit| edit.sent || moved);
    }
    /// The field for a name. The answer is the name that the person entered.
    fn field(&mut self, ui: &mut Ui, place: Rect, weight: f32) -> Option<String> {
        let t = Tokens::of(ui);
        let edit = self.edit.as_mut()?;
        let line = Line::new(16., weight, t.foreground);
        if edit.sent {
            let galley = line.galley(ui, &edit.value);
            let at = place.left_center() - vec2(0., galley.rect.center().y);
            ui.painter().galley(at, galley, t.foreground);
            return None;
        }
        let id = ui.scope_id().with("name");
        if edit.fresh {
            select_all(ui, id, &edit.value);
        }
        let before = edit.value.clone();
        let response = name_field(ui, id, place, &mut edit.value, line, Align::Min);
        response.widget_info(|| {
            let mut info = WidgetInfo::text_edit(true, &before, &before, "New Folder");
            info.label = Some("Name".into());
            info
        });
        edit.fresh = false;
        edit.frame = ui.ctx().cumulative_frame_nr();
        if !response.lost_focus() {
            return None;
        }
        if ui.input(|i| i.key_pressed(Key::Escape)) {
            self.edit = None;
            return None;
        }
        if edit.value.is_empty() {
            // Connect waits for a name too.
            response.request_focus();
            return None;
        }
        edit.sent = true;
        Some(edit.value.clone())
    }
}
/// The number of documents in this folder and in all folders below it.
fn count(folders: &[Arc<Folder>], id: &str) -> usize {
    let mut inside = BTreeMap::<_, Vec<_>>::new();
    for folder in folders {
        let above = folder.parent_folder.as_deref();
        inside.entry(above).or_default().push(folder);
    }
    let own = folders.iter().find(|folder| folder.id == id);
    let mut found = own.map_or(0, |folder| folder.files);
    let mut rest = vec![id];
    while let Some(id) = rest.pop() {
        for folder in inside.remove(&Some(id)).unwrap_or_default() {
            found += folder.files;
            rest.push(&folder.id);
        }
    }
    found
}
fn held(ui: &Ui) -> Option<Arc<Dragged>> {
    DragAndDrop::payload::<Dragged>(ui.ctx())
}
/// Scroll while the dragged item is near the upper or the lower side.
fn scroll_with_item(ui: &Ui) {
    let at = ui.input(|i| i.pointer.interact_pos());
    let Some(at) = at.filter(|_| held(ui).is_some()) else {
        return;
    };
    let page = ui.clip_rect();
    let into = |depth: f32| depth.clamp(0., STEP.y) / STEP.y;
    let part = into(page.top() + STEP.y - at.y) - into(at.y - page.bottom() + STEP.y);
    if part != 0. {
        // Ten rows in a second when the pointer is at the side itself.
        let time = ui.input(|i| i.stable_dt).min(0.1);
        let motion = style::ScrollAnimation::none();
        ui.scroll_with_delta_animation(vec2(0., part * 10. * STEP.y * time), motion);
        ui.request_repaint();
    }
}
/// The color of a place that takes the dragged item.
fn over(t: &Tokens) -> Color32 {
    t.background.lerp_to_gamma(t.info, 0.1)
}
