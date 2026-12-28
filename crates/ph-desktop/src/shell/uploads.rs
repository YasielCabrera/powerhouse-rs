//! The files that go to the open drive: the place to drop them, their list and
//! the question about a document that is there already. The sizes and the texts
//! are those of `drop-zone`, `upload-file-list`, `upload-file-item` and
//! `replace-duplicate-modal` in Connect.
use super::*;
use crate::uploads::{Change, Stage, size};

const WIDTH: f32 = 358.;
/// The highest list. The rest scrolls.
const MOST: f32 = 404.;
const SPACE: f32 = 16.;
/// The width of the content of one file.
const INNER: f32 = 290.;

/// What the person does with the list. The session does not know it.
#[derive(Default)]
pub(super) struct List {
    collapsed: bool,
    /// The question about this file is open.
    asks: Option<u64>,
}
impl List {
    /// The list in the corner of the window. A web view gets shorter by it, so
    /// beside one it takes at most about a third of the window.
    fn place(&self, window: Rect, heights: &[f32], web: bool) -> Rect {
        let most = if web {
            window.height() / 3. - 74.
        } else {
            MOST
        };
        let room = (window.height() - 2. * SPACE - 74.).min(most);
        let body = match self.collapsed {
            true => 0.,
            false => SPACE + all(heights).min(room.clamp(0., MOST)),
        };
        let size = vec2(WIDTH, 24. + body + 34.);
        let corner = window.right_bottom() - vec2(SPACE, SPACE);
        Rect::from_min_max(corner - size, corner)
    }
    /// Whether the question about a file is in front of the page.
    pub(super) fn asks(&self) -> bool {
        self.asks.is_some()
    }
}
fn picture(model: Option<&str>) -> &'static icon::Layers {
    match model {
        Some("powerhouse/document-model") => icon::DOCUMENT_MODEL_MODULE,
        Some("powerhouse/app") => icon::APP_MODULE,
        Some("powerhouse/document-editor") => icon::EDITOR_MODULE,
        Some("powerhouse/subgraph") => icon::SUBGRAPH_MODULE,
        Some("powerhouse/package") => icon::PACKAGE_MODULE,
        _ => icon::POWERHOUSE_DOCUMENT_MODULE,
    }
}
fn reason(ui: &Ui, value: &str) -> Arc<Galley> {
    let color = Tokens::of(ui).muted_foreground;
    let mut job = text::LayoutJob::default();
    let mut format = Line::new(12., 400., color).format(12.);
    format.line_height = Some(18.);
    job.append(value, 0., format);
    job.wrap.max_width = INNER;
    ui.painter().layout_job(job)
}
fn height(ui: &Ui, upload: &Upload) -> f32 {
    let more = match &upload.stage {
        Stage::Running(_) => 4. + 8.,
        Stage::Failed(error) => 4. + reason(ui, error).size().y,
        _ => 0.,
    };
    76. + more
}
/// The height of the files, with the space between and around them.
fn all(heights: &[f32]) -> f32 {
    heights.iter().map(|height| height + SPACE).sum::<f32>() - SPACE + 16.
}
/// A small text that works as a button.
fn link(ui: &mut Ui, right: Pos2, id: Id, name: &str) -> bool {
    let color = Tokens::of(ui).info;
    let galley = Line::new(12., 400., color).galley(ui, name);
    let corner = right - vec2(galley.size().x, 0.);
    let place = Rect::from_min_size(corner, vec2(galley.size().x, 18.));
    let response = ui.interact(place, id, Sense::click());
    response.widget_info(|| WidgetInfo::labeled(Role::Button, true, name));
    let color = state(ui, &response).1(color);
    let at = place.left_center() - vec2(0., galley.rect.center().y);
    ui.painter()
        .galley_with_override_text_color(at, galley, color);
    focus(ui, &response, place, 2.);
    response.on_hover_cursor(CursorIcon::PointingHand).clicked()
}
fn glyph(ui: &mut Ui, center: Pos2, id: Id, shape: (&str, f32), name: &str) -> bool {
    let place = Rect::from_center_size(center, Vec2::splat(shape.1));
    let response = ui.interact(place, id, Sense::click());
    response.widget_info(|| WidgetInfo::labeled(Role::Button, true, name));
    let color = state(ui, &response).1(Tokens::of(ui).foreground);
    icon_at(ui, center, shape.0, shape.1, color);
    focus(ui, &response, place, 2.);
    response.on_hover_cursor(CursorIcon::PointingHand).clicked()
}
/// The dashes of a browser around a box with round corners.
fn dashes(painter: &Painter, rect: Rect, radius: f32, color: Color32) {
    let rect = rect.shrink(0.5);
    let mut line = vec![];
    let mut corner = |center: Pos2, start: f32| {
        line.extend((0..=8).map(|step| {
            let angle = start + step as f32 / 8. * std::f32::consts::FRAC_PI_2;
            center + radius * Vec2::angled(angle)
        }));
    };
    let inner = rect.shrink(radius);
    let quarter = std::f32::consts::FRAC_PI_2;
    corner(inner.right_bottom(), 0.);
    corner(inner.left_bottom(), quarter);
    corner(inner.left_top(), 2. * quarter);
    corner(inner.right_top(), 3. * quarter);
    line.extend(line.first().copied());
    painter.extend(Shape::dashed_line(&line, Stroke::new(1., color), 3., 2.));
}
impl Shell {
    /// The drive that gets the files of a drop.
    fn target(&self) -> Option<&DocumentKey> {
        let drive = self.data.prefs.drive.as_ref();
        drive.filter(|_| matches!(self.page(), Page::Drive | Page::Document))
    }
    pub(super) fn dropped(&mut self, paths: Vec<PathBuf>) {
        if paths.is_empty() {
            return;
        }
        if self.target().is_some() {
            self.send(Command::Upload(Change::Add(paths)));
        } else {
            self.import_dropped(paths);
        }
    }
    pub(super) fn uploads(&mut self, ctx: &Context) {
        let Some(drive) = self.target().cloned() else {
            self.list.asks = None;
            return;
        };
        let own = |upload: &&Arc<Upload>| upload.drive == drive;
        let uploads: Vec<_> = self.uploads.iter().filter(own).cloned().collect();
        if uploads.is_empty() {
            self.list.asks = None;
        } else {
            self.files(ctx, &drive, &uploads);
        }
        if ctx.input(|i| !i.raw.hovered_files.is_empty()) {
            zone(ctx);
        }
        self.exists(ctx, &uploads);
    }
    /// The part of the window above the list, for a web view. That covers
    /// everything that egui draws.
    pub(super) fn above_uploads(&self, ui: &Ui) -> Option<f32> {
        let drive = self.target()?;
        let own = self.uploads.iter().filter(|upload| upload.drive == *drive);
        let heights: Vec<_> = own.map(|upload| height(ui, upload)).collect();
        let place = self.list.place(ui.ctx().content_rect(), &heights, true);
        (!heights.is_empty()).then(|| place.top() - SPACE)
    }
    fn files(&mut self, ctx: &Context, drive: &DocumentKey, uploads: &[Arc<Upload>]) {
        let t = Tokens::in_mode(ctx.theme() == Theme::Dark);
        let window = ctx.content_rect();
        let web = self.web.rect.is_some();
        let area = Area::new(Id::unique("uploads")).order(Order::Foreground);
        let heights =
            |ui: &Ui| -> Vec<f32> { uploads.iter().map(|upload| height(ui, upload)).collect() };
        // The height is known before the list, so that it never jumps.
        let shown = area.fixed_pos(window.min).show(ctx, |ui| {
            let heights = heights(ui);
            let all = all(&heights);
            let rect = self.list.place(window, &heights, web);
            ui.allocate_rect(rect, Sense::click_and_drag());
            shadows(ui.painter(), rect, 6., CHARCOAL);
            let edge = Stroke::new(1., t.border);
            ui.painter()
                .rect(rect, 6., t.background, edge, StrokeKind::Inside);
            let mut change = self.head(ui, rect.shrink(17.), uploads.len(), drive);
            if self.list.collapsed {
                return change;
            }
            let top = rect.min + vec2(17., 17. + 24. + SPACE);
            let place = Rect::from_min_max(top, rect.max - vec2(17., 17.));
            let mut inside = ui.new_child(UiBuilder::new().max_rect(place));
            ScrollArea::vertical()
                .auto_shrink(false)
                .show(&mut inside, |ui| {
                    let (space, _) = ui.allocate_exact_size(vec2(324., all), Sense::hover());
                    let mut y = space.top() + 8.;
                    let seen = ui.clip_rect().y_range().expand(100.);
                    for (upload, height) in uploads.iter().zip(heights) {
                        let corner = pos2(space.left() + 8., y);
                        let card = Rect::from_min_size(corner, vec2(308., height));
                        if card.y_range().intersects(seen) {
                            change = self.file(ui, card, upload).or(change.take());
                        }
                        y += height + SPACE;
                    }
                });
            change
        });
        if let Some(change) = shown.inner {
            self.send(Command::Upload(change));
        }
    }
    fn head(
        &mut self,
        ui: &mut Ui,
        rect: Rect,
        count: usize,
        drive: &DocumentKey,
    ) -> Option<Change> {
        let t = Tokens::of(ui);
        let id = ui.scope_id();
        let end = if count == 1 { "" } else { "s" };
        let title = format!("Uploading {count} document{end}");
        let place = Rect::from_min_size(rect.min + vec2(0., 4.), vec2(276., 16.));
        let response = ui.interact(place, id.with("title"), Sense::click());
        let name = match self.list.collapsed {
            true => "Expand list",
            false => "Collapse list",
        };
        response
            .widget_info(|| WidgetInfo::labeled(Role::Button, true, format!("{title}, {name}")));
        let color = state(ui, &response).1(t.foreground);
        let galley = Line::new(14., 500., color).galley(ui, &title);
        let at = place.left_center() - vec2(0., galley.rect.center().y);
        ui.painter().galley(at, galley, color);
        focus(ui, &response, place, 2.);
        let mut toggle = response.on_hover_cursor(CursorIcon::PointingHand).clicked();

        let y = rect.top() + 10.;
        let (shape, name) = match self.list.collapsed {
            true => (icon::CARET_RIGHT, "Expand"),
            false => (icon::CARET_DOWN, "Collapse"),
        };
        let center = pos2(rect.right() - 40., y);
        toggle |= glyph(ui, center, id.with("toggle"), (shape, 16.), name);
        if toggle {
            self.list.collapsed ^= true;
        }
        let center = pos2(rect.right() - 8., y);
        glyph(
            ui,
            center,
            id.with("clear"),
            (icon::XMARK_LIGHT, 16.),
            "Close",
        )
        .then(|| Change::Clear(drive.clone()))
    }
    fn file(&mut self, ui: &mut Ui, card: Rect, upload: &Upload) -> Option<Change> {
        let t = Tokens::of(ui);
        let id = Id::unique(("upload", upload.id));
        shadows(ui.painter(), card, 6., SIDEBAR);
        let edge = Stroke::new(1., t.border);
        ui.painter()
            .rect(card, 6., t.background, edge, StrokeKind::Inside);
        let at = card.min + vec2(9., 9.);
        let write = |value: &str, y: f32, line: Line| {
            let galley = line.galley(ui, value);
            let at = at + vec2(36., y - galley.rect.center().y);
            ui.painter().galley(at, galley, line.color);
        };
        layers(
            ui.painter(),
            at + vec2(14., 19.),
            picture(upload.model.as_deref()),
            36.,
            |own| own.unwrap_or(t.foreground),
        );
        let name = Line {
            width: 228.,
            ..Line::new(12., 500., t.foreground)
        };
        write(&upload.name, 9., name);
        write(
            &size(upload.size),
            29.,
            Line::new(12., 500., t.muted_foreground),
        );

        let row = at.y + 40.;
        let (value, color) = match &upload.stage {
            Stage::Waiting => ("Waiting…", t.muted_foreground),
            Stage::Running(_) => ("Uploading...", t.foreground),
            Stage::Done(_) => ("Upload successful", t.success),
            Stage::Exists => ("Pending Resolution", t.destructive),
            Stage::Failed(_) => ("Upload failed", t.destructive),
        };
        let status = Rect::from_min_size(pos2(at.x, row), vec2(200., 18.));
        words(ui, status, value, color);
        let right = pos2(at.x + INNER, row);
        match &upload.stage {
            Stage::Waiting => (),
            Stage::Running(part) => {
                let line = Line::new(12., 500., t.foreground);
                let galley = line.galley(ui, &format!("{part}%"));
                let place = right + vec2(-galley.size().x, 9. - galley.rect.center().y);
                ui.painter().galley(place, galley, line.color);
                let bar = Rect::from_min_size(pos2(at.x, row + 22.), vec2(INNER, 8.));
                ui.painter().rect_filled(bar, 4., t.secondary);
                let width = INNER * f32::from(*part) / 100.;
                let full = Rect::from_min_size(bar.min, vec2(width, 8.));
                let painter = ui.painter().with_clip_rect(full.intersect(ui.clip_rect()));
                painter.rect_filled(bar, 4., t.info);
            }
            Stage::Done(key) => {
                if link(ui, right, id.with("open"), "Open Document") {
                    self.send(Command::Select(key.clone()));
                }
            }
            Stage::Exists => {
                if link(ui, right, id.with("resolve"), "Find resolution") {
                    self.list.asks = Some(upload.id);
                }
            }
            Stage::Failed(error) => {
                let place = Rect::from_min_size(pos2(at.x, row + 22.), vec2(INNER, 0.));
                let galley = reason(ui, error);
                ui.painter()
                    .galley(place.min, galley.clone(), t.muted_foreground);
                let place = place.with_max_y(place.top() + galley.size().y);
                let response = ui.interact(place, id.with("reason"), Sense::hover());
                response.widget_info(|| WidgetInfo::labeled(Role::Label, true, error));
            }
        }
        let name = match upload.stage {
            Stage::Waiting | Stage::Running(_) => format!("Cancel {}", upload.name),
            _ => format!("Close {}", upload.name),
        };
        let center = at + vec2(281., 10.);
        glyph(
            ui,
            center,
            id.with("close"),
            (icon::XMARK_LIGHT, 18.),
            &name,
        )
        .then_some(Change::Cancel(upload.id))
    }
    fn exists(&mut self, ctx: &Context, uploads: &[Arc<Upload>]) {
        let Some(id) = self.list.asks else { return };
        let mut open = uploads.iter();
        let upload = open.find(|upload| upload.id == id && upload.stage == Stage::Exists);
        let Some(upload) = upload else {
            self.list.asks = None;
            return;
        };
        let shown = modal(ctx, Id::unique("upload-exists"), 450., |ui| {
            ui.spacing_mut().item_spacing = Vec2::ZERO;
            let color = Tokens::of(ui).foreground;
            let left = ui.max_rect().left_top();
            modal_title(ui, "Document Already Exists");
            let close = left + vec2(390., 16.);
            let close = glyph(
                ui,
                close,
                ui.scope_id().with("x"),
                (icon::XMARK_LIGHT, 24.),
                "Close",
            );
            ui.add_space(8. + 24. + 16.);
            ui.vertical_centered(|ui| {
                ui.set_max_width(370.);
                // Connect also speaks of a replacement, but does not offer it.
                let question = format!(
                    "A document named \"{}\" already exists in this location. Would you like to create a copy?",
                    upload.name
                );
                ui.label(text(question, 16., color).line_height(Some(24.)));
            });
            ui.add_space(16. + 32.);
            let copy = modal_button(ui, true, "Create Copy").clicked();
            (close, copy)
        });
        let (close, copy) = shown.inner;
        if copy {
            self.send(Command::Upload(Change::Copy(id)));
        }
        if close || copy || shown.should_close() {
            self.list.asks = None;
        }
    }
}
/// A text in its place that a screen reader finds too.
fn words(ui: &mut Ui, place: Rect, value: &str, color: Color32) {
    let value = text(value, 12., color).line_height(Some(18.));
    ui.put(place, |ui: &mut Ui| {
        let left = Layout::left_to_right(Align::Center);
        ui.with_layout(left, |ui| ui.add(Label::new(value).selectable(false)))
            .inner
    });
}
/// What the window shows while files are above it.
fn zone(ctx: &Context) {
    let t = Tokens::in_mode(ctx.theme() == Theme::Dark);
    let window = ctx.content_rect();
    let layer = LayerId::new(Order::Tooltip, Id::unique("drop zone"));
    let painter = ctx.layer_painter(layer);
    painter.rect_filled(window, 0., t.primary.gamma_multiply(0.5));
    let place = Rect::from_center_size(window.center(), vec2(400., 130.));
    let outer = place.expand(24.);
    shadows(&painter, outer, 24., CHARCOAL);
    painter.rect_filled(outer, 24., t.background);
    dashes(&painter, place, 8., t.foreground);
    for (y, value) in [
        (35., "Drag your documents"),
        (55., "to drop them in the currently selected folder."),
    ] {
        let at = place.center_top() + vec2(0., y);
        let font = FontId::proportional(16.);
        painter.text(at, Align2::CENTER_CENTER, value, font, t.muted_foreground);
    }
    let center = place.center_top() + vec2(0., 49. + 72.);
    layers(&painter, center, icon::DOCUMENT_ICONS, 144., |own| {
        own.unwrap_or(t.foreground)
    });
}

#[cfg(test)]
mod tests {
    #[test]
    fn the_sizes_are_those_of_connect() {
        let sizes = [0, 2, 1023, 1024, 1106, 1_572_864, 5 << 30, 5 << 40].map(super::size);
        let own = [
            "0 Bytes",
            "2 Bytes",
            "1023 Bytes",
            "1 KB",
            "1.08 KB",
            "1.5 MB",
            "5 GB",
        ];
        assert_eq!(sizes[..7], own);
        assert_eq!(sizes[7], "5120 GB");
    }
}
