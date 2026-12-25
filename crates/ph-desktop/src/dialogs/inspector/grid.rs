//! The table of the pages of the inspector, with the buttons in its cells.
use super::*;

/// The colors of a button or of a small sign.
#[derive(Clone, Copy)]
pub(super) enum Paint {
    /// With an edge, as the page behind it.
    Plain,
    Muted,
    /// This color above a light tint of it.
    Tint(Color32),
    /// The same with an edge.
    Edge(Color32),
}
/// A button with a small icon. The text of a small one has 12 pixels.
pub(super) fn chip(
    ui: &mut Ui,
    glyph: Option<(&str, f32)>,
    name: &str,
    spoken: &str,
    paint: Paint,
    small: bool,
) -> Response {
    let more = More::default();
    more.chip(ui, glyph, name, spoken, paint, small)
}
/// What only some of the buttons have.
#[derive(Default)]
pub(super) struct More {
    /// The least width.
    pub least: f32,
    /// An arrow after the text.
    pub arrow: bool,
}
impl More {
    pub fn chip(
        self,
        ui: &mut Ui,
        glyph: Option<(&str, f32)>,
        name: &str,
        spoken: &str,
        paint: Paint,
        small: bool,
    ) -> Response {
        let t = Tokens::of(ui);
        let (fill, edge, color) = match paint {
            Paint::Plain => (t.background, Some(t.border), t.foreground),
            Paint::Muted => (t.muted, None, t.foreground),
            Paint::Tint(color) => (color.gamma_multiply(0.1), None, color),
            Paint::Edge(color) => (color.gamma_multiply(0.1), Some(color), color),
        };
        let (size, pad, line) = match small {
            true => (12., vec2(8., 4.), 16.),
            false => (14., vec2(12., 6.), 20.),
        };
        let galley = (!name.is_empty()).then(|| Line::new(size, 400., color).galley(ui, name));
        let words = galley.as_ref().map_or(0., |galley| galley.size().x.ceil());
        let gap = if galley.is_some() { 4. } else { 0. };
        let icon = glyph.map_or(0., |(_, size)| size + gap);
        let rim = if edge.is_some() { 1. } else { 0. };
        let after = if self.arrow { 4. + ARROW } else { 0. };
        let mut size = vec2(icon + words + after, line) + 2. * (pad + Vec2::splat(rim));
        let spare = (self.least - size.x).max(0.);
        size.x += spare;
        let (rect, response) = ui.allocate_exact_size(size, Sense::click());
        response.widget_info(|| WidgetInfo::labeled(Role::Button, ui.is_enabled(), spoken));
        if !ui.is_rect_visible(rect) {
            return response;
        }
        let (painter, shade) = state(ui, &response);
        let enabled = ui.is_enabled();
        // As one picture with less opacity: the text covers the color below it.
        let shade = |color| match enabled {
            true => shade(color),
            false => faded(t, shade(color)),
        };
        let edge = edge.map_or(Stroke::NONE, |edge| Stroke::new(1., shade(edge)));
        painter.rect(rect, 4., shade(fill), edge, StrokeKind::Inside);
        let mut left = rect.left() + pad.x + rim + spare / 2.;
        if let Some((glyph, size)) = glyph {
            let at = pos2(left + size / 2., rect.center().y);
            let font = FontId::proportional(size);
            painter.text(at, Align2::CENTER_CENTER, glyph, font, shade(color));
            left += size + gap;
        }
        if let Some(galley) = galley {
            let at = pos2(left, rect.center().y - galley.rect.center().y);
            painter.galley_with_override_text_color(at, galley, shade(color));
        }
        if self.arrow {
            let at = pos2(rect.right() - pad.x - rim - ARROW / 2., rect.center().y);
            icon_at(ui, at, icon::CARET_RIGHT, ARROW, shade(color));
        }
        focus(ui, &response, rect, 4.);
        response.on_hover_cursor(CursorIcon::PointingHand)
    }
}
const ARROW: f32 = 12.;

pub(super) struct Column<'a> {
    pub name: &'a str,
    /// The width, if there is enough space.
    pub width: f32,
    pub sorts: bool,
    /// A line is before it, if it is not the first one.
    pub line: bool,
}
impl<'a> Column<'a> {
    pub fn new(name: &'a str, width: f32) -> Self {
        Self {
            name,
            width,
            sorts: true,
            line: true,
        }
    }
    pub fn fixed(mut self) -> Self {
        self.sorts = false;
        self
    }
}
pub(super) struct Action {
    pub name: &'static str,
    /// The only sign of it.
    pub glyph: Option<&'static str>,
    pub paint: Paint,
    /// It opens another page.
    pub opens: bool,
}
pub(super) enum Cell {
    Text {
        shown: String,
        /// What a person reads when the pointer rests on it.
        whole: Option<String>,
        color: Option<Color32>,
        faint: bool,
    },
    /// Buttons for the thing with this name.
    Actions(Vec<Action>, String),
    Badge {
        name: String,
        paint: Paint,
        /// The badge of a connection.
        round: bool,
    },
}
impl Cell {
    pub fn text(shown: impl Into<String>) -> Self {
        Self::Text {
            shown: shown.into(),
            whole: None,
            color: None,
            faint: false,
        }
    }
    /// The first characters of an ID.
    pub fn id(id: &str) -> Self {
        Self::Text {
            shown: cut(id),
            whole: Some(id.to_owned()),
            color: None,
            faint: false,
        }
    }
    pub fn colored(shown: impl Into<String>, color: Color32) -> Self {
        Self::Text {
            shown: shown.into(),
            whole: None,
            color: Some(color),
            faint: false,
        }
    }
    pub fn null() -> Self {
        Self::Text {
            shown: "NULL".into(),
            whole: None,
            color: None,
            faint: true,
        }
    }
}
pub(super) enum Event {
    /// Another order of the rows.
    Sort,
    /// The button with this name in this row.
    Press(usize, &'static str),
}

const HEAD: f32 = 32.;
const PAD: f32 = 12.;
/// The space around an icon that is a button.
const TIGHT: f32 = 8.;
/// A wider cell ends with "…".
const WIDEST: f32 = 480.;

/// What a table remembers between two frames.
#[derive(Default)]
pub(super) struct Grid {
    /// The column of the order, and true for the largest value first.
    pub order: Option<(usize, bool)>,
    /// The width of each column and the height of a row, from the content.
    size: Option<(Vec<Width>, f32)>,
}
/// Of a column: the width of its content, and the one that it wants.
#[derive(Clone, Copy)]
struct Width {
    least: f32,
    wanted: f32,
}
/// The space that the columns get, as in a table of a browser.
fn share(widths: &[Width], across: f32) -> Vec<f32> {
    let least: f32 = widths.iter().map(|width| width.least).sum();
    let wanted: f32 = widths.iter().map(|width| width.wanted).sum();
    if across >= wanted {
        let factor = across / wanted;
        return widths.iter().map(|width| width.wanted * factor).collect();
    }
    let part = ((across - least) / (wanted - least)).clamp(0., 1.);
    let width = |width: &Width| width.least + (width.wanted - width.least) * part;
    widths.iter().map(width).collect()
}
impl Grid {
    /// The rows are other ones.
    pub fn changed(&mut self) {
        self.size = None;
    }
    pub fn sort<T>(&self, rows: &mut [T], order: impl Fn(&T, &T, usize) -> std::cmp::Ordering) {
        if let Some((column, down)) = self.order {
            rows.sort_by(|a, b| {
                let order = order(a, b, column);
                if down { order.reverse() } else { order }
            });
        }
    }
    fn measure(
        &mut self,
        ui: &Ui,
        columns: &[Column],
        rows: usize,
        row: &impl Fn(usize) -> Vec<Cell>,
    ) -> (Vec<Width>, f32) {
        if let Some(size) = &self.size {
            return size.clone();
        }
        let wide = |size: f32, value: &str| {
            let line = Line::new(size, 500., Color32::WHITE);
            line.galley(ui, value).size().x.ceil()
        };
        let head = |column: &Column| {
            let mark = if column.sorts { 16. } else { 0. };
            wide(12., column.name) + mark + 2. * PAD + 1.
        };
        let mut widths: Vec<f32> = columns.iter().map(head).collect();
        let mut height: f32 = HEAD;
        for i in 0..rows {
            for (width, cell) in widths.iter_mut().zip(row(i)) {
                let (content, high) = match &cell {
                    Cell::Text { shown, .. } => (wide(12., shown), 16.),
                    Cell::Badge { name, .. } => (wide(12., name) + 28., 20.),
                    Cell::Actions(actions, _) => {
                        let part = |action: &Action| match action.glyph {
                            Some(_) => 22. - 2. * (PAD - TIGHT),
                            None => {
                                let arrow = if action.opens { 4. + ARROW } else { 0. };
                                wide(12., action.name) + 16. + arrow
                            }
                        };
                        let gaps = 4. * actions.len().saturating_sub(1) as f32;
                        let signs = actions.iter().all(|action| action.glyph.is_some());
                        let high = if signs { 22. } else { 24. };
                        (actions.iter().map(part).sum::<f32>() + gaps, high)
                    }
                };
                *width = width.max((content + 2. * PAD + 1.).min(WIDEST));
                height = height.max(high + 16.);
            }
        }
        let both = |(least, column): (f32, &Column)| Width {
            least,
            wanted: column.width.max(least),
        };
        let widths = widths.into_iter().zip(columns).map(both).collect();
        self.size.insert((widths, height)).clone()
    }
    /// `room` is the most height that it takes. `row` has the cells of a row,
    /// and it gets only the rows in the window after the first frame.
    pub fn show(
        &mut self,
        ui: &mut Ui,
        columns: &[Column],
        rows: usize,
        nothing: &str,
        room: f32,
        row: impl Fn(usize) -> Vec<Cell>,
    ) -> Option<Event> {
        let t = Tokens::of(ui);
        let (widths, high) = self.measure(ui, columns, rows, &row);
        let across = ui.available_width() - 2.;
        let widths = share(&widths, across);
        let whole = vec2(
            widths.iter().sum(),
            HEAD + if rows == 0 { 84. } else { rows as f32 * high },
        );
        let height = (whole.y + 2.).min(room.max(HEAD + high));
        let size = vec2(ui.available_width(), height);
        let (frame, _) = ui.allocate_exact_size(size, Sense::hover());
        let mut event = None;
        let inside = frame.shrink(1.);
        let ui = &mut ui.new_child(UiBuilder::new().max_rect(inside));
        let list = ScrollArea::both().auto_shrink(false);
        list.show_viewport(ui, |ui, seen| {
            let (all, _) = ui.allocate_exact_size(whole, Sense::hover());
            let first = ((seen.top() / high).floor().max(0.) as usize).min(rows);
            let last = ((seen.bottom() / high).ceil().max(0.) as usize).min(rows);
            for i in first..last {
                let top = all.top() + HEAD + i as f32 * high;
                let place = Rect::from_min_size(pos2(all.left(), top), vec2(all.width(), high));
                let mut fill = if i % 2 == 0 { t.card } else { t.background };
                if ui.rect_contains_pointer(place) {
                    fill = lit(fill, t.hover);
                }
                ui.painter().rect_filled(place, 0., fill);
                let mut left = all.left();
                for (j, (cell, width)) in row(i).iter().zip(&widths).enumerate() {
                    let place = Rect::from_min_size(pos2(left, top), vec2(*width, high));
                    ui.push_id((i, j), |ui| {
                        if let Some(button) = cell.show(ui, place) {
                            event = Some(Event::Press(i, button));
                        }
                    });
                    left += width;
                }
            }
            if rows == 0 {
                let color = t.muted_foreground;
                let galley = Line::new(14., 400., color).galley(ui, nothing);
                let middle = pos2(ui.clip_rect().center().x, all.top() + HEAD + 42.);
                let at = middle - galley.rect.center().to_vec2();
                ui.painter().galley(at, galley, color);
            }
            // The names stay when the rows move.
            let top = ui.clip_rect().top().max(all.top());
            let head = Rect::from_min_size(pos2(all.left(), top), vec2(all.width(), HEAD));
            ui.painter().rect_filled(head, 0., t.muted);
            let bottom = ui.clip_rect().bottom().min(all.bottom());
            let mut left = all.left();
            for (i, (column, width)) in columns.iter().zip(&widths).enumerate() {
                let place = Rect::from_min_size(pos2(left, top), vec2(*width, HEAD));
                if self.head(ui, i, column, place) {
                    event = Some(Event::Sort);
                }
                if i > 0 && column.line {
                    let line = Stroke::new(1., t.border);
                    let bottom = if rows == 0 { head.bottom() } else { bottom };
                    ui.painter().vline(left + 0.5, top..=bottom, line);
                }
                left += width;
            }
        });
        // It hides the corners of the rows.
        let line = Stroke::new(1., t.border);
        ui.painter()
            .rect_stroke(inside.expand(1.), 8., line, StrokeKind::Inside);
        event
    }
    fn head(&mut self, ui: &mut Ui, i: usize, column: &Column, place: Rect) -> bool {
        let t = Tokens::of(ui);
        let order = self.order.filter(|(column, _)| *column == i);
        let mut color = t.foreground;
        let mut clicked = false;
        let mut hovered = false;
        if column.sorts {
            let response = ui.interact(place, ui.scope_id().with(("head", i)), Sense::click());
            let spoken = match order {
                Some((_, true)) => format!("{}, largest first", column.name),
                Some((_, false)) => format!("{}, smallest first", column.name),
                None => format!("Sort by {}", column.name),
            };
            response.widget_info(|| WidgetInfo::labeled(Role::Button, true, &spoken));
            let (painter, shade) = state(ui, &response);
            painter.rect_filled(place, 0., shade(t.muted));
            color = shade(color);
            hovered = response.hovered();
            focus(ui, &response, place.shrink(2.), 2.);
            clicked = response.on_hover_cursor(CursorIcon::PointingHand).clicked();
        }
        let line = Line {
            width: place.width() - 2. * PAD - 16.,
            ..Line::new(12., 500., color)
        };
        let galley = line.galley(ui, column.name);
        let middle = place.center().y;
        let at = pos2(place.left() + PAD, middle - galley.rect.center().y);
        let mark = pos2(at.x + galley.size().x + 4. + 6., middle);
        ui.painter().galley(at, galley, color);
        match order {
            Some((_, down)) => triangle(ui, mark, down, color),
            None if hovered => {
                icon_at(ui, mark, icon::CARET_SORT, 12., color.gamma_multiply(0.5));
            }
            None => (),
        }
        if clicked {
            self.order = Some((i, order.is_some_and(|(_, down)| !down)));
        }
        clicked
    }
}
/// `TriangleDown`, or the same upside down.
fn triangle(ui: &Ui, center: Pos2, down: bool, color: Color32) {
    if down {
        return icon_at(ui, center, icon::TRIANGLE_DOWN, 12., color);
    }
    let half = std::f32::consts::PI;
    turned(ui, center, icon::TRIANGLE_DOWN, 12., half, color);
}
/// An icon that is turned by `angle` around its center.
pub(super) fn turned(ui: &Ui, center: Pos2, glyph: &str, size: f32, angle: f32, color: Color32) {
    let font = FontId::proportional(size);
    let galley = ui.painter().layout_no_wrap(glyph.into(), font, color);
    let at = center - emath::Rot2::from_angle(angle) * galley.rect.center().to_vec2();
    let shape = epaint::TextShape::new(at, galley, color).with_angle(angle);
    ui.painter().add(shape);
}

impl Cell {
    /// The button that the person clicked.
    pub fn show(&self, ui: &mut Ui, place: Rect) -> Option<&'static str> {
        let t = Tokens::of(ui);
        let inside = place.shrink2(vec2(PAD, 0.));
        match self {
            Cell::Text {
                shown,
                whole,
                color,
                faint,
            } => {
                let color = match faint {
                    true => t.muted_foreground,
                    false => color.unwrap_or(t.foreground),
                };
                let line = Line {
                    width: inside.width(),
                    ..Line::new(12., 400., color)
                };
                let galley = line.galley(ui, shown);
                let response = ui.interact(place, ui.scope_id().with("text"), Sense::hover());
                let all = whole.as_ref().unwrap_or(shown);
                response.widget_info(|| WidgetInfo::labeled(Role::Label, true, all));
                let cut = whole.as_ref().is_some_and(|all| all != shown) || galley.elided;
                let at = pos2(inside.left(), inside.center().y - galley.rect.center().y);
                ui.painter().galley(at, galley, color);
                if cut {
                    hint(response, all);
                }
                None
            }
            Cell::Badge { name, paint, round } => {
                let (fill, color) = match paint {
                    Paint::Plain | Paint::Muted => (t.muted, t.foreground),
                    Paint::Tint(color) | Paint::Edge(color) => (color.gamma_multiply(0.1), *color),
                };
                let (weight, pad, radius) = match round {
                    true => (500., 8., 10.),
                    false => (400., 6., 4.),
                };
                let galley = Line::new(12., weight, color).galley(ui, name);
                let size = vec2(galley.size().x + 2. * pad, 20.);
                let rect = Rect::from_min_size(inside.left_center() - vec2(0., 10.), size);
                ui.painter().rect_filled(rect, radius, fill);
                let at = rect.center() - galley.rect.center().to_vec2();
                ui.painter().galley(at, galley, color);
                None
            }
            Cell::Actions(actions, of) => {
                let layout = Layout::left_to_right(Align::Center);
                let inside = match actions.first().is_some_and(|it| it.glyph.is_some()) {
                    true => place.shrink2(vec2(TIGHT, 0.)),
                    false => inside,
                };
                let mut row = ui.new_child(UiBuilder::new().max_rect(inside).layout(layout));
                row.spacing_mut().item_spacing.x = 4.;
                let mut pressed = None;
                for action in actions {
                    let spoken = format!("{} {of}", action.name);
                    let response = match action.glyph {
                        Some(glyph) => mark(&mut row, glyph, &spoken, action.name),
                        None => {
                            let more = More {
                                arrow: action.opens,
                                ..More::default()
                            };
                            more.chip(&mut row, None, action.name, &spoken, action.paint, true)
                        }
                    };
                    if response.clicked() {
                        pressed = Some(action.name);
                    }
                }
                pressed
            }
        }
    }
}
/// The small icon that copies a row or removes a filter.
pub(super) fn mark(ui: &mut Ui, glyph: &str, spoken: &str, about: &str) -> Response {
    let (rect, response) = ui.allocate_exact_size(Vec2::splat(22.), Sense::click());
    response.widget_info(|| WidgetInfo::labeled(Role::Button, ui.is_enabled(), spoken));
    let color = state(ui, &response).1(Tokens::of(ui).muted_foreground);
    icon_at(ui, rect.center(), glyph, 14., color);
    focus(ui, &response, rect, 4.);
    hint(response, about).on_hover_cursor(CursorIcon::PointingHand)
}

/// The list of a filter: `ConnectSelect` in its small size.
pub(super) fn pick<T: PartialEq + Clone>(
    ui: &mut Ui,
    salt: impl std::hash::Hash + std::fmt::Debug,
    label: &str,
    least: f32,
    value: &mut T,
    items: &[(T, &str)],
) -> bool {
    let t = Tokens::of(ui);
    let chosen = items.iter().find(|(item, _)| item == value);
    let name = chosen.map_or("", |(_, name)| name);
    let galley = Line::new(12., 400., t.foreground).galley(ui, name);
    let size = vec2((galley.size().x + 58.).max(least), 34.);
    let id = ui.make_persistent_id(salt);
    let (rect, _) = ui.allocate_exact_size(size, Sense::hover());
    let response = ui.interact(rect, id, Sense::click());
    let spoken = format!("{label}: {name}");
    response.widget_info(|| WidgetInfo::labeled(Role::ComboBox, true, &spoken));
    let edge = Stroke::new(1., t.border);
    ui.painter()
        .rect(rect, 4., t.background, edge, StrokeKind::Inside);
    let at = pos2(rect.left() + 17., rect.center().y - galley.rect.center().y);
    ui.painter().galley(at, galley, t.foreground);
    let arrow = pos2(rect.right() - 21., rect.center().y);
    icon_at(ui, arrow, icon::CHEVRON_RIGHT, 20., t.foreground);
    focus(ui, &response, rect, 4.);
    let mut changed = false;
    menu(&response.on_hover_cursor(CursorIcon::PointingHand), |ui| {
        ScrollArea::vertical().max_height(240.).show(ui, |ui| {
            for (item, name) in items {
                if menu_item(ui, None, name).clicked() && item != value {
                    *value = item.clone();
                    changed = true;
                }
            }
        });
    });
    changed
}
