//! The line above an editor: `document-toolbar` of Connect with the same
//! parts, in the same order.
use super::*;
use crate::{web::Request, work::DOWNLOADING};

/// The space of a page around its editor, and the width of both. The
/// generated editors of Connect have them.
pub(super) const SPACE: f32 = 24.;
pub(super) const COLUMN: f32 = 896.;
pub(super) const TOOLBAR: f32 = 48.;
const BUTTON: f32 = 26.;
const GAP: f32 = 8.;
const SIDE: f32 = 17.;
/// The time between two windows that a package editor opens.
const PAUSE: Duration = Duration::from_secs(2);
/// The messages that a package editor can show at the same time.
const TOASTS: usize = 4;

/// The name of the document while the person changes it.
#[derive(Default)]
pub(super) struct Naming {
    value: String,
    fresh: bool,
}
enum Face<'a> {
    Icon(&'a str),
    Text(&'a str),
}
struct Part<'a> {
    name: &'a str,
    face: Face<'a>,
    enabled: bool,
}
impl Part<'_> {
    fn width(&self, ui: &Ui) -> f32 {
        match self.face {
            Face::Icon(_) => BUTTON,
            Face::Text(value) => label_of(ui, value).size().x + 18.,
        }
    }
}
fn label_of(ui: &Ui, value: &str) -> Arc<Galley> {
    Line::new(12., 400., Tokens::of(ui).foreground).galley(ui, value)
}
fn put(ui: &mut Ui, rect: Rect, part: &Part<'_>) -> Response {
    let t = Tokens::of(ui);
    let id = ui.scope_id().with(part.name);
    let add = |ui: &mut Ui| {
        let response = ui.interact(rect, id, Sense::click());
        response.widget_info(|| WidgetInfo::labeled(Role::Button, ui.is_enabled(), part.name));
        let (mut painter, color) = state(ui, &response);
        if !part.enabled {
            painter.set_opacity(t.disabled);
        }
        let edge = Stroke::new(1., color(t.border));
        painter.rect(rect, 8., color(t.background), edge, StrokeKind::Inside);
        let ink = color(t.foreground);
        match part.face {
            Face::Icon(glyph) => {
                let font = FontId::proportional(16.);
                painter.text(rect.center(), Align2::CENTER_CENTER, glyph, font, ink);
            }
            Face::Text(value) => {
                let galley = label_of(ui, value);
                let at = rect.center() - galley.rect.center().to_vec2();
                painter.galley_with_override_text_color(at, galley, ink);
            }
        }
        focus(ui, &response, rect, 8.);
        response
    };
    // The bar has its space already, so this child takes none.
    let mut place = ui.new_child(UiBuilder::new().id_salt(part.name).max_rect(rect));
    if !part.enabled {
        place.disable();
    }
    let response = add(&mut place);
    if part.enabled {
        response.on_hover_cursor(CursorIcon::PointingHand)
    } else {
        response
    }
}

impl Shell {
    pub(super) fn toolbar(&mut self, ui: &mut Ui, doc: &Document) {
        let t = Tokens::of(ui);
        let size = vec2(ui.available_width(), TOOLBAR);
        let (bar, response) = ui.allocate_exact_size(size, Sense::click());
        let edge = Stroke::new(1., t.border);
        ui.painter()
            .rect(bar, 12., t.background, edge, StrokeKind::Inside);
        let key = doc.key();
        context_menu(&response, |ui| {
            if self.data.sharing.is_some()
                && menu_item(ui, Some(icon::PEOPLE), "Manage access").clicked()
            {
                self.open(Dialog::Sharing(key.clone()));
            }
        });

        let icon = |name, glyph, enabled| Part {
            name,
            face: Face::Icon(glyph),
            enabled,
        };
        let word = |name, value| Part {
            name,
            face: Face::Text(value),
            enabled: true,
        };
        let first = [
            icon("Undo", icon::ARROW_COUTERCLOCKWISE, self.data.undo),
            icon("Redo", icon::ARROW_CLOCKWISE, self.data.redo),
            word("Download", "Download"),
        ];
        let mut last = vec![];
        if self.newer(doc).is_some() {
            last.push(word("Update document", "Update available"));
        }
        last.extend([
            icon("Open document revision history", icon::HISTORY, true),
            icon("Open link in Switchboard", icon::DRIVE, true),
            icon("Close document", icon::XMARK_LIGHT, true),
        ]);
        let width = |ui: &Ui, parts: &[Part<'_>]| {
            let widths = parts.iter().map(|part| part.width(ui));
            widths.sum::<f32>() + GAP * parts.len().saturating_sub(1) as f32
        };
        let inner = bar.shrink2(vec2(SIDE, 0.));
        let (left, right) = (width(ui, &first), width(ui, &last));
        let mut pressed = None;
        let mut group = |ui: &mut Ui, mut x: f32, parts: &[Part<'_>]| {
            for part in parts {
                let size = vec2(part.width(ui), BUTTON);
                let at = pos2(x, bar.center().y - BUTTON / 2.);
                let response = put(ui, Rect::from_min_size(at, size), part);
                if response.clicked() {
                    pressed = Some(part.name.to_owned());
                }
                if part.name == "Download" {
                    let id = Id::unique("export-control");
                    ui.data_mut(|d| d.insert_temp(id, response.rect.center()));
                }
                x += size.x + GAP;
            }
        };
        group(ui, inner.left(), &first);
        // A long name leaves the buttons their place.
        let room = Rangef::new(inner.left() + left + GAP, inner.right() - right - GAP);
        self.name(ui, bar, room, doc);
        group(ui, inner.right() - right, &last);

        let request = match pressed.as_deref() {
            Some("Undo") => Request::Undo("global".into()),
            Some("Redo") => Request::Redo("global".into()),
            Some("Download") => Request::Download(doc.header.id.clone()),
            Some("Update document") => Request::Upgrade,
            Some("Open document revision history") => Request::History,
            Some("Open link in Switchboard") => Request::Switchboard,
            Some("Close document") => Request::Close,
            _ => return,
        };
        self.serve(ui.ctx(), doc, request);
    }
    /// Do what the person asked for in a package editor.
    pub(super) fn answer(&mut self, ctx: &Context) {
        let data = self.data.clone();
        let mut pressed = false;
        for request in self.web.requests() {
            // One step for each frame, like the keys of the window. The next
            // one needs to know what is left to undo.
            if matches!(request, Request::Keys { .. }) && std::mem::replace(&mut pressed, true) {
                continue;
            }
            if let Some(doc) = &data.selected
                && self.allows(&request)
            {
                self.serve(ctx, doc, request);
            }
        }
    }
    /// A page can ask in a loop. These two open a window outside of the app.
    fn allows(&mut self, request: &Request) -> bool {
        let busy = match request {
            Request::Download(_) => self.jobs.iter().any(|(job, _)| job.name == DOWNLOADING),
            Request::Switchboard => false,
            Request::Toast { .. } => return self.told.len() < TOASTS,
            _ => return true,
        };
        let early = self.outside.is_some_and(|since| since.elapsed() < PAUSE);
        if busy || early {
            return false;
        }
        self.outside = Some(Instant::now());
        true
    }
    fn serve(&mut self, ctx: &Context, doc: &Document, request: Request) {
        let key = doc.key();
        match request {
            Request::Undo(scope) => self.send(Command::Undo(key, scope)),
            Request::Redo(scope) => self.send(Command::Redo(key, scope)),
            Request::Rename => self.send(Command::FollowName(key)),
            Request::Download(id) if id == doc.header.id => self.export(doc),
            Request::Download(_) => {
                let text = "The editor can download only the document that is open";
                self.told
                    .push((Notice::Warning, text.into(), Instant::now()));
            }
            Request::History => self.open_history(doc),
            Request::Switchboard => self.send(Command::Switchboard(key)),
            Request::Upgrade => self.start_upgrade(ctx, doc),
            Request::Close => self.close_document(),
            Request::Keys { redo } => self.step(redo),
            Request::Toast { text, error } => {
                let text = text.chars().take(500).collect();
                // It must not hide an error of the app.
                let notice = match error {
                    true => Notice::Warning,
                    false => Notice::Success,
                };
                self.told.push((notice, text, Instant::now()));
            }
        }
        ctx.request_repaint();
    }
    fn name(&mut self, ui: &mut Ui, bar: Rect, room: Rangef, doc: &Document) {
        let t = Tokens::of(ui);
        let name = &doc.header.name;
        let line = Line::new(14., 500., t.muted_foreground);
        let center = bar.center().y;
        let id = ui.scope_id().with("name");
        let Some(naming) = &mut self.naming else {
            let line = Line {
                width: room.span().max(24.),
                ..line
            };
            let galley = line.galley(ui, name);
            let at = pos2(room.center() - galley.size().x / 2., center);
            let rect = Rect::from_min_size(at - vec2(0., 10.), vec2(galley.size().x, 20.));
            let response = ui.interact(rect, id, Sense::click());
            response
                .widget_info(|| WidgetInfo::labeled(Role::Button, true, format!("Rename {name}")));
            let ink = state(ui, &response).1(t.muted_foreground);
            let at = at - vec2(0., galley.rect.center().y);
            ui.painter()
                .galley_with_override_text_color(at, galley, ink);
            focus(ui, &response, rect, 4.);
            let response = response
                .on_hover_cursor(CursorIcon::PointingHand)
                .on_hover_text("Click to edit");
            if response.clicked() {
                self.naming = Some(Naming {
                    value: name.clone(),
                    fresh: true,
                });
            }
            return;
        };
        let width = room.span().clamp(24., 240.);
        let place = Rect::from_center_size(pos2(room.center(), center), vec2(width, 20.));
        if naming.fresh {
            select_all(ui, id, &naming.value);
            naming.fresh = false;
        }
        let response = name_field(ui, id, place, &mut naming.value, line, Align::Center);
        response.widget_info(|| {
            let mut info = WidgetInfo::text_edit(true, name, name, "");
            info.label = Some("Document name".into());
            info
        });
        if !response.lost_focus() {
            return;
        }
        let value = naming.value.trim().to_owned();
        let cancel = ui.input(|i| i.key_pressed(Key::Escape));
        if !cancel && value.is_empty() {
            // Connect waits for a name too.
            response.request_focus();
            return;
        }
        self.naming = None;
        if !cancel && value != *name {
            self.send(Command::Rename(doc.key(), value));
        }
    }
    /// The version that this document can get.
    pub(super) fn newer(&self, doc: &Document) -> Option<u32> {
        let model = self.session.models.get(&doc.header.document_type)?;
        (model.version > doc.version()).then_some(model.version)
    }
    /// Go back to the place where the person opened the document.
    pub(super) fn close_document(&mut self) {
        self.leaves = self.opened_from.is_some();
        let Preferences { drive, folder, .. } = &self.data.prefs;
        self.go(drive.clone(), folder.clone());
    }
}
