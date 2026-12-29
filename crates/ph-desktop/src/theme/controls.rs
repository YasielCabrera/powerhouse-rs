//! The controls that the screens of Connect share. The names of the sizes
//! follow its design system, and one unit is one CSS pixel.
use super::{Look, MODAL, Shadow, TOOLTIP, Tokens, coords, text};
use crate::{
    egui::{
        self,
        text::{LayoutJob, TextFormat, TextWrapping},
        *,
    },
    icons as icon,
};
use std::sync::Arc;

/// The shadow of menus.
pub const LARGE: &[Shadow] = &[
    Shadow {
        offset: vec2(0., 10.),
        blur: 15.,
        spread: -3.,
        color: Color32::from_black_alpha(26),
    },
    Shadow {
        offset: vec2(0., 4.),
        blur: 6.,
        spread: -4.,
        color: Color32::from_black_alpha(26),
    },
];
/// The shadow of a card, `shadow-sm`.
pub(crate) const SMALL: &[Shadow] = &[
    Shadow {
        offset: vec2(0., 1.),
        blur: 3.,
        spread: 0.,
        color: Color32::from_black_alpha(26),
    },
    Shadow {
        offset: vec2(0., 1.),
        blur: 2.,
        spread: -1.,
        color: Color32::from_black_alpha(26),
    },
];
/// The shadow of a button that leads back. Connect has two more inside of it
/// that nobody can see on its color.
pub(crate) const BUTTON: &[Shadow] = &[Shadow {
    offset: vec2(0., 4.),
    blur: 8.,
    spread: -4.,
    color: Color32::from_black_alpha(26),
}];
/// The shadow of a card in front of a dark page, `shadow-2xl`.
const DEEP: &[Shadow] = &[Shadow {
    offset: vec2(0., 25.),
    blur: 50.,
    spread: -12.,
    color: Color32::from_black_alpha(64),
}];
/// The shadow of messages.
const RAISED: &[Shadow] = &[Shadow {
    offset: vec2(0., 4.),
    blur: 12.,
    spread: 0.,
    color: Color32::from_black_alpha(26),
}];

/// Draw the shadows of a box. Call this before the box itself.
pub fn shadows(painter: &Painter, rect: Rect, radius: f32, shadows: &[Shadow]) {
    painter.extend(shades(rect, radius, shadows));
}
fn shades(rect: Rect, radius: f32, shadows: &[Shadow]) -> Vec<egui::Shape> {
    // CSS puts the first one on top.
    let shadows = shadows.iter().rev();
    shadows
        .filter_map(|shadow| {
            let rect = rect.translate(shadow.offset).expand(shadow.spread);
            if !rect.is_positive() {
                return None;
            }
            if rect.size().min_elem() < 2. * shadow.blur {
                return Some(blurred(rect, shadow).into());
            }
            let corner = (radius + shadow.spread).max(0.);
            let shape = epaint::RectShape::filled(rect, corner, shadow.color);
            Some(shape.with_blur_width(shadow.blur * 1.75).into())
        })
        .collect()
}
/// egui can blur the edges of a box, but not a box that is as small as the
/// blur. This is the exact result of the browsers for a box without corners.
fn blurred(rect: Rect, shadow: &Shadow) -> Mesh {
    const STEPS: f32 = 20.;
    let outer = rect.expand(shadow.blur * 1.5);
    grid(outer, outer.size() / STEPS, |at| {
        let depth = covered(at, rect, shadow.blur / 2.);
        shadow.color.gamma_multiply(depth)
    })
}
/// How much of a blurred box is at this place, from 0 to 1.
pub(crate) fn covered(at: Pos2, rect: Rect, sigma: f32) -> f32 {
    let erf = |x: f32| {
        // Abramowitz and Stegun, 7.1.27.
        let v = x.abs();
        let v = 1. + v * (0.278393 + v * (0.230389 + v * (0.000972 + v * 0.078108)));
        (1. - v.powi(-4)).copysign(x)
    };
    let part = |at: f32, range: Rangef| {
        let side = |edge: f32| erf((edge - at) / (sigma * std::f32::consts::SQRT_2));
        (side(range.max) - side(range.min)) / 2.
    };
    part(at.x, rect.x_range()) * part(at.y, rect.y_range())
}
/// A box with a color for each corner of its cells. The graphics card draws
/// the colors between them.
pub(crate) fn grid(rect: Rect, cell: Vec2, color: impl Fn(Pos2) -> Color32) -> Mesh {
    let count = |length: f32, cell: f32| (length / cell - 0.01).ceil().max(1.) as u32;
    let columns = count(rect.width(), cell.x);
    let rows = count(rect.height(), cell.y);
    let way = |i: u32, count: u32, range: Rangef| egui::lerp(range, i as f32 / count as f32);
    let mut mesh = Mesh::default();
    mesh.reserve_vertices(((rows + 1) * (columns + 1)) as usize);
    mesh.reserve_triangles((2 * rows * columns) as usize);
    for row in 0..=rows {
        for column in 0..=columns {
            let at = pos2(
                way(column, columns, rect.x_range()),
                way(row, rows, rect.y_range()),
            );
            mesh.colored_vertex(at, color(at));
            if row > 0 && column > 0 {
                let last = row * (columns + 1) + column;
                let above = last - columns - 1;
                mesh.add_triangle(above - 1, above, last - 1);
                mesh.add_triangle(above, last - 1, last);
            }
        }
    }
    mesh
}

/// One line of text. An icon inside the text gets `icon` as its size and the
/// usual space before the next word.
#[derive(Clone, Copy)]
pub(crate) struct Line {
    pub size: f32,
    pub weight: f32,
    pub color: Color32,
    pub icon: f32,
    pub spacing: f32,
    pub width: f32,
}
impl Line {
    pub fn new(size: f32, weight: f32, color: Color32) -> Self {
        Self {
            size,
            weight,
            color,
            icon: size + 4.,
            spacing: 0.,
            width: f32::INFINITY,
        }
    }
    pub(crate) fn format(&self, size: f32) -> TextFormat {
        TextFormat {
            font_id: FontId::proportional(size),
            color: self.color,
            coords: coords(size, self.weight),
            extra_letter_spacing: self.spacing,
            valign: Align::Center,
            ..Default::default()
        }
    }
    pub fn galley(&self, ui: &Ui, value: &str) -> Arc<Galley> {
        let mut job = LayoutJob {
            wrap: TextWrapping::truncate_at_width(self.width),
            ..Default::default()
        };
        let is_icon = |c: char| ('\u{f0000}'..).contains(&c);
        let mut rest = value;
        let mut gap = 0;
        while let Some(first) = rest.chars().next() {
            let shape = is_icon(first);
            let end = rest.find(|c| is_icon(c) != shape).unwrap_or(rest.len());
            let (part, tail) = rest.split_at(end);
            if shape {
                rest = tail.trim_start();
                let after = job.text.chars().next_back();
                let space = after.is_some_and(|c| !is_icon(c) && !c.is_whitespace());
                job.append(part, if space { 8. } else { 0. }, self.format(self.icon));
                gap = 8;
            } else {
                let mut format = self.format(self.size);
                format.background_margin.left = gap;
                job.append(part, 0., format);
                rest = tail;
                gap = 0;
            }
        }
        ui.painter().layout_job(job)
    }
}

/// Change the brightness as the `brightness` filter of CSS does.
pub(crate) fn lit(color: Color32, factor: f32) -> Color32 {
    let [r, g, b, a] = color.to_srgba_unmultiplied();
    let scale = |v: u8| (f32::from(v) * factor).round().min(255.) as u8;
    Color32::from_rgba_unmultiplied(scale(r), scale(g), scale(b), a)
}
fn gray(color: Color32) -> Color32 {
    let [r, g, b, a] = color.to_srgba_unmultiplied();
    let value = 0.2126 * f32::from(r) + 0.7152 * f32::from(g) + 0.0722 * f32::from(b);
    let value = value.round() as u8;
    Color32::from_rgba_unmultiplied(value, value, value, a)
}
/// The colors of a control in its present state, and the painter for them. A
/// disabled control keeps its text above its own color, as in a browser, so
/// the painter does not fade both of them.
pub(crate) fn state(
    ui: &Ui,
    response: &Response,
) -> (Painter, impl Fn(Color32) -> Color32 + Copy + use<>) {
    let t = Tokens::of(ui);
    let enabled = ui.is_enabled();
    let factor = if response.is_pointer_button_down_on() {
        t.active
    } else if response.hovered() {
        t.hover
    } else {
        1.
    };
    let mut painter = ui.painter().clone();
    painter.set_opacity(1.);
    let color = move |color: Color32| {
        if enabled {
            lit(color, factor)
        } else {
            gray(color)
        }
    };
    (painter, color)
}
/// A color with the opacity of a disabled control.
pub(crate) fn faded(t: &Tokens, color: Color32) -> Color32 {
    t.background.lerp_to_gamma(color, t.disabled)
}
pub(crate) fn focus(ui: &Ui, response: &Response, rect: Rect, radius: f32) {
    if response.has_focus() {
        let line = Stroke::new(2., Tokens::of(ui).ring);
        ui.painter()
            .rect_stroke(rect, radius, line, StrokeKind::Outside);
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum Tone {
    Light,
    #[default]
    Dark,
    Red,
    Blue,
}
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum Size {
    Small,
    #[default]
    Medium,
}
struct Shape {
    padding: Vec2,
    min: Vec2,
    radius: f32,
    fill: Color32,
    border: Option<Color32>,
    /// Whether the control is half transparent when it is disabled.
    fades: bool,
}
/// A button without the fading that egui adds to a disabled one, because
/// Connect also takes the color from it.
fn press(ui: &mut Ui, shape: &Shape, line: Line, value: &str) -> Response {
    let galley = line.galley(ui, value);
    // The box of a line is higher than its letters.
    let height: f32 = match line.size as u32 {
        12 => 16.,
        14 => 20.,
        _ => 24.,
    };
    let size = vec2(
        galley.size().x.ceil(),
        height.max(galley.size().y.min(line.icon)),
    );
    let size = (size + shape.padding * 2.).max(shape.min);
    let (rect, response) = ui.allocate_exact_size(size, Sense::click());
    let name: String = value.chars().filter(|c| *c < '\u{f0000}').collect();
    response.widget_info(|| WidgetInfo::labeled(Role::Button, ui.is_enabled(), name.trim()));
    if ui.is_rect_visible(rect) {
        let t = Tokens::of(ui);
        let (painter, color) = state(ui, &response);
        let color = |value| {
            if shape.fades && !ui.is_enabled() {
                faded(t, color(value))
            } else {
                color(value)
            }
        };
        let border = shape
            .border
            .map_or(Stroke::NONE, |value| Stroke::new(1., color(value)));
        let fill = color(shape.fill);
        painter.rect(rect, shape.radius, fill, border, StrokeKind::Inside);
        let line = Line {
            color: color(line.color),
            ..line
        };
        let galley = line.galley(ui, value);
        let at = rect.center() - galley.rect.center().to_vec2();
        painter.galley(at, galley, line.color);
        focus(ui, &response, rect, shape.radius);
    }
    response.on_hover_cursor(CursorIcon::PointingHand)
}

/// The button of Powerhouse apps. An icon can be a part of the text.
pub fn button(ui: &mut Ui, tone: Tone, size: Size, value: impl AsRef<str>) -> Response {
    let t = Tokens::of(ui);
    let (fill, color) = match tone {
        Tone::Light => (t.secondary, t.foreground),
        Tone::Dark => (t.primary, t.primary_foreground),
        Tone::Red => (t.destructive, t.destructive_foreground),
        Tone::Blue => (t.info, t.info_foreground),
    };
    let (padding, radius, line) = match size {
        Size::Small => (vec2(8., 6.), 6., Line::new(12., 500., color)),
        Size::Medium => (
            vec2(24., 12.),
            12.,
            Line {
                spacing: 0.4,
                ..Line::new(16., 600., color)
            },
        ),
    };
    let shape = Shape {
        padding,
        min: Vec2::ZERO,
        radius,
        fill,
        border: None,
        // Connect gives these two only the gray.
        fades: matches!(tone, Tone::Light | Tone::Dark),
    };
    press(ui, &shape, line, value.as_ref())
}
/// The blue button of a page with an icon, such as the one for a new document.
pub(crate) fn action(ui: &mut Ui, glyph: &str, name: &str) -> Response {
    let t = Tokens::of(ui);
    let shape = Shape {
        padding: vec2(8., 8.),
        min: Vec2::ZERO,
        radius: 6.,
        fill: t.info,
        border: None,
        fades: false,
    };
    let line = Line {
        icon: 14.,
        ..Line::new(12., 500., t.info_foreground)
    };
    press(ui, &shape, line, &format!("{glyph} {name}"))
}
/// The buttons below a dialog. They share its width.
pub fn modal_button(ui: &mut Ui, confirm: bool, value: impl AsRef<str>) -> Response {
    let t = Tokens::of(ui);
    let (fill, color) = if confirm {
        (t.primary, t.primary_foreground)
    } else {
        (t.muted, t.muted_foreground)
    };
    let shape = Shape {
        padding: vec2(24., 12.),
        min: vec2(ui.available_width().max(142.), 48.),
        radius: 12.,
        fill,
        border: None,
        fades: true,
    };
    press(ui, &shape, Line::new(16., 600., color), value.as_ref())
}
fn compact(
    ui: &mut Ui,
    fill: Color32,
    color: Color32,
    border: Option<Color32>,
    value: &str,
) -> Response {
    let shape = Shape {
        padding: vec2(12., 6.),
        min: vec2(0., 32.),
        radius: 6.,
        fill,
        border,
        fades: true,
    };
    let line = Line {
        icon: 16.,
        ..Line::new(14., 500., color)
    };
    press(ui, &shape, line, value)
}
/// Where to wrap a text in this width. egui counts the space at the end of a
/// line, and a browser does not.
pub(crate) fn wrap_at(size: f32, width: f32) -> f32 {
    width + size * 0.28
}
/// Bold letters of one width. The font has only thin ones, so this draws them
/// twice.
pub(crate) fn bold(ui: &Ui, at: Pos2, galley: Arc<Galley>, color: Color32) {
    let more = vec2(galley.job.sections[0].format.font_id.size * 0.05, 0.);
    ui.painter().galley(at, Arc::clone(&galley), color);
    ui.painter().galley(at + more, galley, color);
}
pub(crate) fn bold_mono(ui: &mut Ui, value: &str, size: f32, line: f32, color: Color32) {
    let font = FontId::monospace(size);
    let mut job = LayoutJob::simple(value.into(), font, color, ui.available_width());
    job.sections[0].format.line_height = Some(line);
    let galley = ui.painter().layout_job(job);
    let (rect, response) = ui.allocate_exact_size(galley.size(), Sense::hover());
    response.widget_info(|| WidgetInfo::labeled(Role::Label, true, value));
    bold(ui, rect.min, galley, color);
}
/// The dark button of a card, which is lower than the one of a dialog.
pub(crate) fn compact_button(ui: &mut Ui, value: &str) -> Response {
    let t = Tokens::of(ui);
    let shape = Shape {
        padding: vec2(12., 6.),
        min: Vec2::ZERO,
        radius: 12.,
        fill: t.primary,
        border: None,
        fades: true,
    };
    let line = Line {
        spacing: 0.4,
        ..Line::new(16., 500., t.primary_foreground)
    };
    press(ui, &shape, line, value)
}
/// The button in a line at the top of a page.
pub(crate) fn small_button(ui: &mut Ui, value: &str) -> Response {
    let t = Tokens::of(ui);
    let shape = Shape {
        padding: vec2(12., 4.),
        min: Vec2::ZERO,
        radius: 4.,
        fill: t.primary,
        border: None,
        fades: true,
    };
    press(
        ui,
        &shape,
        Line::new(14., 500., t.primary_foreground),
        value,
    )
}
/// A button that has the color of its line.
pub(crate) fn outlined_button(ui: &mut Ui, value: &str, color: Color32) -> Response {
    let t = Tokens::of(ui);
    let shape = Shape {
        padding: vec2(13., 5.),
        min: Vec2::ZERO,
        radius: 6.,
        fill: t.background,
        border: Some(color),
        fades: true,
    };
    press(ui, &shape, Line::new(14., 400., color), value)
}
/// A button on a card with an edge, for example of the message about a drive
/// without permission.
pub(crate) fn outlined_action(ui: &mut Ui, value: &str) -> Response {
    let t = Tokens::of(ui);
    let shape = Shape {
        padding: vec2(25., 11.),
        min: Vec2::ZERO,
        radius: 8.,
        fill: t.card,
        border: Some(t.border),
        fades: true,
    };
    let slot = ui.painter().add(egui::Shape::Noop);
    let response = press(ui, &shape, Line::new(14., 600., t.foreground), value);
    let shadow = shades(response.rect, shape.radius, SMALL);
    ui.painter().set(slot, egui::Shape::Vec(shadow));
    response
}
/// The same button with the logo of Renown as its last word.
pub(crate) fn renown_action(ui: &mut Ui) -> Response {
    const LOGO: f32 = 58.;
    let t = Tokens::of(ui);
    let words = Line::new(14., 600., t.foreground).galley(ui, "Log in with");
    let width = words.size().x.ceil() + 8. + LOGO;
    let (rect, response) = ui.allocate_exact_size(vec2(width + 50., 42.), Sense::click());
    let name = "Log in with Renown";
    response.widget_info(|| WidgetInfo::labeled(Role::Button, true, name));
    let (painter, color) = state(ui, &response);
    painter.extend(shades(rect, 8., SMALL));
    let edge = Stroke::new(1., color(t.border));
    painter.rect(rect, 8., color(t.card), edge, StrokeKind::Inside);
    let text = color(t.foreground);
    let left = rect.left_center() + vec2(25., 0.);
    let at = left - vec2(0., words.rect.center().y);
    painter.galley_with_override_text_color(at, words, text);
    // Connect also has it a bit higher than the words.
    let logo = rect.right_center() - vec2(25. + LOGO / 2., 3.);
    icon_at(ui, logo, icon::RENOWN, LOGO, text);
    focus(ui, &response, rect, 8.);
    response.on_hover_cursor(CursorIcon::PointingHand)
}
/// A small button with an edge in the color of the theme.
pub(crate) fn edge_button(ui: &mut Ui, value: &str, color: Color32) -> Response {
    let t = Tokens::of(ui);
    let shape = Shape {
        padding: vec2(13., 5.),
        min: Vec2::ZERO,
        radius: 6.,
        fill: Color32::TRANSPARENT,
        border: Some(t.border),
        fades: true,
    };
    let line = Line {
        icon: 16.,
        ..Line::new(14., 500., color)
    };
    press(ui, &shape, line, value)
}
/// One paragraph.
pub(crate) fn write(ui: &mut Ui, value: impl Into<String>, line: Line, height: f32) {
    let value = super::weighted(value, line.size, line.weight, line.color);
    ui.add(Label::new(value.line_height(Some(height))).wrap());
}
/// A line of the kind "Version: 1.0".
pub(crate) fn fact(ui: &mut Ui, size: f32, weight: f32, name: &str, value: &str) {
    let color = Tokens::of(ui).foreground;
    let height = Some(size + if size > 12. { 6. } else { 4. });
    ui.horizontal_wrapped(|ui| {
        ui.spacing_mut().item_spacing.x = 4.;
        ui.label(super::weighted(name, size, weight, color).line_height(height));
        ui.label(super::text(value, size, color).line_height(height));
    });
}
/// The buttons in the list of missing models.
pub(crate) fn round_button(ui: &mut Ui, value: &str, dark: bool) -> Response {
    let t = Tokens::of(ui);
    let shape = Shape {
        padding: if dark { vec2(12., 4.) } else { vec2(17., 9.) },
        min: vec2(0., if dark { 32. } else { 38. }),
        radius: 12.,
        fill: if dark { t.primary } else { t.background },
        border: (!dark).then_some(t.border),
        fades: true,
    };
    let color = if dark {
        t.primary_foreground
    } else {
        t.foreground
    };
    press(ui, &shape, Line::new(14., 600., color), value)
}
/// The two buttons of a dialog that has them as narrow as their texts.
pub(crate) fn low_buttons(ui: &mut Ui, cancel: &str, confirm: &str) -> Option<bool> {
    let t = Tokens::of(ui);
    let shape = |fill| Shape {
        padding: vec2(24., 6.),
        min: Vec2::ZERO,
        radius: 8.,
        fill,
        border: None,
        fades: true,
    };
    let mut answer = None;
    ui.horizontal(|ui| {
        let line = Line::new(14., 600., t.muted_foreground);
        if press(ui, &shape(t.muted), line, cancel).clicked() {
            answer = Some(false);
        }
        ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
            let line = Line::new(14., 600., t.primary_foreground);
            if press(ui, &shape(t.primary), line, confirm).clicked() {
                answer = Some(true);
            }
        });
    });
    answer
}
/// The button of a form that is as wide as the form. A low one has less space
/// around its text.
pub(crate) fn wide_button(ui: &mut Ui, tone: Tone, low: bool, value: &str) -> Response {
    let t = Tokens::of(ui);
    let (fill, color) = match tone {
        Tone::Light => (t.secondary, t.foreground),
        Tone::Dark => (t.primary, t.primary_foreground),
        Tone::Red => (t.destructive, t.destructive_foreground),
        Tone::Blue => (t.info, t.info_foreground),
    };
    let (padding, radius, line) = if low {
        (vec2(8., 8.), 6., Line::new(16., 500., color))
    } else {
        let line = Line {
            spacing: 0.4,
            ..Line::new(16., 600., color)
        };
        (vec2(24., 12.), 12., line)
    };
    let shape = Shape {
        padding,
        min: vec2(ui.available_width(), 0.),
        radius,
        fill,
        border: None,
        fades: matches!(tone, Tone::Light | Tone::Dark),
    };
    press(ui, &shape, line, value)
}
/// A part of a form that the person opens with a click on its title.
pub(crate) fn disclosure(ui: &mut Ui, title: &str, open: &mut bool, add: impl FnOnce(&mut Ui)) {
    let color = Tokens::of(ui).muted_foreground;
    disclosure_in(ui, title, Line::new(16., 600., color), open, add);
}
pub(crate) fn disclosure_in(
    ui: &mut Ui,
    title: &str,
    line: Line,
    open: &mut bool,
    add: impl FnOnce(&mut Ui),
) {
    let size = vec2(ui.available_width(), 24.);
    let (rect, response) = ui.allocate_exact_size(size, Sense::click());
    if response.clicked() {
        *open = !*open;
    }
    response.widget_info(|| WidgetInfo::selected(Role::Button, true, *open, title));
    let color = line.color;
    let galley = line.galley(ui, title);
    let middle = rect.top() + (line.size + 8.) / 2.;
    let at = pos2(rect.left(), middle - galley.rect.center().y);
    ui.painter().galley(at, galley, color);
    let glyph = if *open {
        icon::CHEVRON_DOWN
    } else {
        icon::CHEVRON_RIGHT
    };
    let arrow = pos2(rect.right() - 8., rect.top() + 8.);
    icon_at(ui, arrow, glyph, 16., color);
    focus(ui, &response, rect, 4.);
    response.on_hover_cursor(CursorIcon::PointingHand);
    if *open {
        add(ui);
    }
}
/// The main action of a screen.
pub fn primary(ui: &mut Ui, value: impl AsRef<str>) -> Response {
    let t = Tokens::of(ui);
    compact(ui, t.primary, t.primary_foreground, None, value.as_ref())
}
/// Another action of a screen.
pub fn secondary(ui: &mut Ui, value: impl AsRef<str>) -> Response {
    let t = Tokens::of(ui);
    compact(
        ui,
        t.background,
        t.foreground,
        Some(t.border),
        value.as_ref(),
    )
}
/// An action without a frame, such as a place in a path or a status.
pub fn quiet(ui: &mut Ui, value: impl AsRef<str>, color: Color32) -> Response {
    let t = Tokens::of(ui);
    let line = Line {
        icon: 16.,
        ..Line::new(14., 500., color)
    };
    let room = ui.available_width() - 16.;
    let line = Line {
        width: room.max(24.),
        ..line
    };
    let galley = line.galley(ui, value.as_ref());
    let size = vec2(galley.size().x + 16., 28.);
    let (rect, response) = ui.allocate_exact_size(size, Sense::click());
    let name: String = value
        .as_ref()
        .chars()
        .filter(|c| *c < '\u{f0000}')
        .collect();
    response.widget_info(|| WidgetInfo::labeled(Role::Button, ui.is_enabled(), name.trim()));
    if ui.is_rect_visible(rect) {
        if response.hovered() {
            ui.painter().rect_filled(rect, 6., t.accent);
        }
        let at = rect.left_center() + vec2(8., -galley.rect.center().y);
        ui.painter().galley(at, galley, color);
        focus(ui, &response, rect, 6.);
    }
    response.on_hover_cursor(CursorIcon::PointingHand)
}
/// An action that removes something.
pub fn destructive(ui: &mut Ui, value: impl AsRef<str>) -> Response {
    let t = Tokens::of(ui);
    compact(
        ui,
        t.destructive,
        t.destructive_foreground,
        None,
        value.as_ref(),
    )
}
/// A button with only an icon. `hint` is its name and its tooltip.
pub fn tool(ui: &mut Ui, glyph: &str, name: &str) -> Response {
    icon_button(ui, glyph, name, Tokens::of(ui).muted_foreground)
}
pub(crate) fn icon_button(ui: &mut Ui, glyph: &str, name: &str, color: Color32) -> Response {
    let t = Tokens::of(ui);
    let (rect, response) = ui.allocate_exact_size(vec2(28., 28.), Sense::click());
    response.widget_info(|| WidgetInfo::labeled(Role::Button, ui.is_enabled(), name));
    if ui.is_rect_visible(rect) {
        if response.hovered() && ui.is_enabled() {
            ui.painter().rect_filled(rect, 6., t.accent);
        }
        let color = state(ui, &response).1(color);
        icon_at(ui, rect.center(), glyph, 16., color);
        focus(ui, &response, rect, 6.);
    }
    hint(response, name).on_hover_cursor(CursorIcon::PointingHand)
}
/// Draw an icon in a square with this size.
pub(crate) fn icon_at(ui: &Ui, center: Pos2, glyph: &str, size: f32, color: Color32) {
    let font = FontId::proportional(size);
    ui.painter()
        .text(center, Align2::CENTER_CENTER, glyph, font, color);
}
/// Draw an icon with more colors. `color` gets the own color of each part.
pub(crate) fn layers(
    painter: &Painter,
    center: Pos2,
    icon: &icon::Layers,
    size: f32,
    color: impl Fn(Option<Color32>) -> Color32,
) {
    for (own, glyph) in icon {
        let own = own.map(|[r, g, b]| Color32::from_rgb(r, g, b));
        let font = FontId::proportional(size);
        painter.text(center, Align2::CENTER_CENTER, glyph, font, color(own));
    }
}
/// A small word or number about something, such as a count.
pub fn pill(ui: &mut Ui, value: &str) {
    let t = Tokens::of(ui);
    Frame::new()
        .fill(t.accent)
        .inner_margin(Margin::symmetric(8, 3))
        .corner_radius(6)
        .show(ui, |ui| ui.label(text(value, 12., t.accent_foreground)));
}

/// A field for one line of text.
#[must_use = "call show"]
pub struct Field<'a> {
    value: &'a mut String,
    hint: &'a str,
    icon: Option<&'a str>,
    error: Option<&'a str>,
    password: bool,
    limit: usize,
    width: f32,
    radius: f32,
}
impl<'a> Field<'a> {
    pub fn new(value: &'a mut String) -> Self {
        Self {
            value,
            hint: "",
            icon: None,
            error: None,
            password: false,
            limit: usize::MAX,
            width: f32::INFINITY,
            radius: 6.,
        }
    }
    /// What the empty field shows.
    pub fn hint(mut self, hint: &'a str) -> Self {
        self.hint = hint;
        self
    }
    pub fn icon(mut self, icon: &'a str) -> Self {
        self.icon = Some(icon);
        self
    }
    /// Why the value is wrong, below the field.
    pub fn error(mut self, error: Option<&'a str>) -> Self {
        self.error = error;
        self
    }
    pub fn password(mut self) -> Self {
        self.password = true;
        self
    }
    /// The most characters that a person can type.
    pub fn limit(mut self, limit: usize) -> Self {
        self.limit = limit;
        self
    }
    /// Do not use all the space that there is.
    pub fn width(mut self, width: f32) -> Self {
        self.width = width;
        self
    }
    /// The field of a dialog.
    pub fn show(self, ui: &mut Ui) -> Response {
        let hint = Tokens::of(ui).foreground.gamma_multiply(0.5);
        self.sized(ui, 16., 600., vec2(12., 12.), 24., hint)
    }
    /// The smaller field of forms and lists.
    pub fn small(self, ui: &mut Ui) -> Response {
        let hint = Tokens::of(ui).muted_foreground;
        self.sized(ui, 14., 400., vec2(12., 7.), 20., hint)
    }
    /// The low field of the inspector. A tiny one is in a line of a filter.
    pub(crate) fn low(mut self, ui: &mut Ui, tiny: bool) -> Response {
        self.radius = 4.;
        let hint = Tokens::of(ui).foreground.gamma_multiply(0.5);
        let (size, pad, line) = match tiny {
            true => (12., vec2(8., 4.), 16.),
            false => (14., vec2(12., 6.), 20.),
        };
        self.sized(ui, size, 400., pad, line, hint)
    }
    fn sized(
        self,
        ui: &mut Ui,
        size: f32,
        weight: f32,
        pad: Vec2,
        line: f32,
        hint: Color32,
    ) -> Response {
        let t = Tokens::of(ui);
        let fade = if ui.is_enabled() { 1. } else { t.disabled };
        let border = if self.error.is_some() {
            t.destructive
        } else {
            t.border
        };
        let width = ui.available_width().min(self.width);
        let size_of = vec2(width, line + pad.y * 2. + 2.);
        let (rect, frame) = ui.allocate_exact_size(size_of, Sense::CLICK);
        let edge = Stroke::new(1., border.gamma_multiply(fade));
        let fill = t.background.gamma_multiply(fade);
        ui.painter()
            .rect(rect, self.radius, fill, edge, StrokeKind::Inside);
        let mut inner = rect.shrink2(pad + vec2(1., 1.));
        if let Some(glyph) = self.icon {
            let low = size < 16.;
            let (left, icon, color, text) = match low {
                true => (rect.left() + 9., 14., t.muted_foreground, rect.left() + 29.),
                false => (inner.left(), line, t.foreground, inner.left() + line + 8.),
            };
            let at = pos2(left + icon / 2., inner.center().y);
            icon_at(ui, at, glyph, icon, color.gamma_multiply(fade));
            inner.min.x = text;
        }
        let mut layouter = |ui: &Ui, value: &dyn TextBuffer, _: f32| {
            let mut format = Line::new(size, weight, t.foreground).format(size);
            format.valign = Align::BOTTOM;
            ui.painter()
                .layout_job(LayoutJob::single_section(value.as_str().into(), format))
        };
        let mut edit = TextEdit::singleline(self.value)
            .password(self.password)
            .char_limit(self.limit)
            .frame(Frame::NONE)
            .margin(Margin::ZERO)
            .font(FontId::proportional(size))
            .hint_text(super::weighted(self.hint, size, weight, hint))
            .align(Align2::LEFT_CENTER)
            .desired_width(inner.width());
        if !self.password {
            edit = edit.layouter(&mut layouter);
        }
        let place = UiBuilder::new().max_rect(inner);
        let mut place = ui.new_child(place);
        place.spacing_mut().interact_size.y = line;
        // The field draws its hint in this color, not in the one of the text.
        place.visuals_mut().weak_text_color = Some(hint);
        let response = place.add(edit);
        // The edge and the icon belong to the field too.
        if frame.on_hover_cursor(CursorIcon::Text).clicked() {
            response.request_focus();
        }
        if response.has_focus() && self.error.is_none() {
            let line = Stroke::new(1., t.ring);
            ui.painter()
                .rect_stroke(rect, self.radius, line, StrokeKind::Inside);
        }
        if let Some(error) = self.error {
            ui.add_space(4.);
            ui.label(text(error, 12., t.destructive).line_height(Some(16.)));
        }
        response
    }
}

/// A field without a frame, for a name in its place on the page.
pub(crate) fn name_field(
    ui: &mut Ui,
    id: Id,
    place: Rect,
    value: &mut String,
    line: Line,
    align: Align,
) -> Response {
    let mut layouter = |ui: &Ui, value: &dyn TextBuffer, _: f32| {
        let mut format = line.format(line.size);
        format.valign = Align::BOTTOM;
        ui.painter()
            .layout_job(LayoutJob::single_section(value.as_str().into(), format))
    };
    let edit = TextEdit::singleline(value)
        .id(id)
        .frame(Frame::NONE)
        .margin(Margin::ZERO)
        .font(FontId::proportional(line.size))
        .align(Align2([align, Align::Center]))
        .desired_width(place.width())
        .layouter(&mut layouter);
    let mut room = ui.new_child(UiBuilder::new().max_rect(place));
    room.spacing_mut().interact_size.y = place.height();
    room.add(edit)
}

/// Give a new field the focus and select its whole value.
pub(crate) fn select_all(ui: &Ui, id: Id, value: &str) {
    // A field without the focus drops its selection.
    ui.memory_mut(|memory| memory.request_focus(id));
    let mut state = TextEdit::load_state(ui.ctx(), id).unwrap_or_default();
    let end = text::CCursor::new(value.chars().count());
    let all = text::CCursorRange::two(text::CCursor::new(0), end);
    state.cursor.set_char_range(Some(all));
    state.store(ui.ctx(), id);
}

/// The search field above a list.
pub fn search(ui: &mut Ui, value: &mut String, hint: &str) -> Response {
    Field::new(value).icon(icon::SEARCH).hint(hint).small(ui)
}

/// A list of which a person selects one. It opens below its own first line.
pub fn select<T: PartialEq + Clone>(
    ui: &mut Ui,
    salt: impl std::hash::Hash + std::fmt::Debug,
    value: &mut T,
    items: &[(T, String)],
) -> Response {
    select_or(ui, salt, value, items, "Choose…")
}
/// The same list with a text for the time without a choice.
pub(crate) fn select_or<T: PartialEq + Clone>(
    ui: &mut Ui,
    salt: impl std::hash::Hash + std::fmt::Debug,
    value: &mut T,
    items: &[(T, String)],
    nothing: &str,
) -> Response {
    let choice = |(value, name): &(T, String)| Choice::new(value.clone(), name);
    let items: Vec<_> = items.iter().map(choice).collect();
    choose(ui, salt, value, &items, nothing)
}
/// The lower list of a page. It opens in front of what is below it.
pub(crate) fn select_small<T: PartialEq + Clone>(
    ui: &mut Ui,
    salt: impl std::hash::Hash + std::fmt::Debug,
    label: &str,
    value: &mut T,
    items: &[(T, String)],
) -> bool {
    let t = Tokens::of(ui);
    let chosen = items.iter().find(|(item, _)| item == value);
    let name = chosen.map_or("", |(_, name)| name);
    let line = Line {
        width: ui.available_width() - 58.,
        ..Line::new(14., 400., t.foreground)
    };
    let galley = line.galley(ui, name);
    let size = vec2((galley.size().x + 50.).max(144.), 36.);
    let id = ui.make_persistent_id(salt);
    let (rect, _) = ui.allocate_exact_size(size, Sense::hover());
    let response = ui.interact(rect, id, Sense::click());
    let spoken = format!("{label}: {name}");
    response.widget_info(|| WidgetInfo::labeled(Role::ComboBox, true, &spoken));
    let edge = Stroke::new(1., t.border);
    ui.painter()
        .rect(rect, 6., t.background, edge, StrokeKind::Inside);
    let at = pos2(rect.left() + 13., rect.center().y - galley.rect.center().y);
    ui.painter().galley(at, galley, t.foreground);
    let arrow = pos2(rect.right() - 21., rect.center().y);
    icon_at(ui, arrow, icon::CHEVRON_DOWN, 16., t.foreground);
    focus(ui, &response, rect, 6.);
    let mut changed = false;
    menu(&response.on_hover_cursor(CursorIcon::PointingHand), |ui| {
        for (item, name) in items {
            if menu_item(ui, None, name).clicked() && item != value {
                *value = item.clone();
                changed = true;
            }
        }
    });
    changed
}
/// The list of a dialog, as the combobox of Connect.
pub(crate) fn combobox<T: PartialEq + Clone>(
    ui: &mut Ui,
    salt: impl std::hash::Hash + std::fmt::Debug,
    label: &str,
    value: &mut T,
    items: &[Choice<T>],
) {
    let t = Tokens::of(ui);
    let id = ui.make_persistent_id(salt);
    let size = vec2(ui.available_width(), 38.);
    let (rect, _) = ui.allocate_exact_size(size, Sense::hover());
    let response = ui.interact(rect, id, Sense::click());
    let edge = Stroke::new(1., t.secondary);
    ui.painter()
        .rect(rect, 6., t.background, edge, StrokeKind::Inside);
    let row = |ui: &Ui, rect: Rect, item: &Choice<T>, right: f32| {
        let mut left = rect.left() + 11.;
        if let Some((glyph, size)) = item.icon {
            let center = pos2(left + size / 2., rect.center().y);
            icon_at(ui, center, glyph, size, t.foreground);
            left += size + 8.;
        }
        let line = Line {
            width: rect.right() - right - left,
            ..Line::new(12., 500., t.foreground)
        };
        let galley = line.galley(ui, &item.name);
        let at = pos2(left, rect.center().y - galley.rect.center().y);
        ui.painter().galley(at, galley, t.foreground);
    };
    let chosen = items.iter().find(|item| item.value == *value);
    let name = chosen.map_or("", |item| &item.name);
    let spoken = format!("{label}: {name}");
    response.widget_info(|| WidgetInfo::labeled(Role::ComboBox, ui.is_enabled(), &spoken));
    if let Some(item) = chosen {
        row(ui, rect, item, 40.);
    }
    let line = rect.shrink2(vec2(33., 9.));
    ui.painter().vline(line.right(), line.y_range(), edge);
    let arrow = pos2(rect.right() - 17., rect.center().y);
    icon_at(ui, arrow, icon::CHEVRON_DOWN, 16., t.foreground);
    focus(ui, &response, rect, 6.);
    let list = |ui: &mut Ui| {
        ScrollArea::vertical().max_height(200.).show(ui, |ui| {
            for item in items {
                let size = vec2(rect.width() - 2., 36.);
                let (place, response) = ui.allocate_exact_size(size, Sense::click());
                let name = &item.name;
                response.widget_info(|| WidgetInfo::labeled(Role::MenuItem, true, name));
                if response.hovered() || response.has_focus() || item.value == *value {
                    ui.painter().rect_filled(place, 4., t.accent);
                }
                row(ui, place, item, 12.);
                if response.clicked() {
                    *value = item.value.clone();
                }
            }
        });
    };
    menu(&response.on_hover_cursor(CursorIcon::PointingHand), list);
}
/// An entry of a list with more than a name.
pub(crate) struct Choice<T> {
    pub value: T,
    pub name: String,
    /// A second line.
    pub about: String,
    /// An icon with its size.
    pub icon: Option<(&'static str, f32)>,
    pub enabled: bool,
}
impl<T> Choice<T> {
    pub fn new(value: T, name: impl Into<String>) -> Self {
        Self {
            value,
            name: name.into(),
            about: String::new(),
            icon: None,
            enabled: true,
        }
    }
    fn height(&self) -> f32 {
        if self.about.is_empty() { 48. } else { 64. }
    }
}
pub(crate) fn choose<T: PartialEq + Clone>(
    ui: &mut Ui,
    salt: impl std::hash::Hash + std::fmt::Debug,
    value: &mut T,
    items: &[Choice<T>],
    nothing: &str,
) -> Response {
    let t = Tokens::of(ui);
    let id = ui.make_persistent_id(salt);
    let mut open = ui.data(|d| d.get_temp::<bool>(id).unwrap_or_default());
    let chosen = items.iter().position(|item| item.value == *value);
    let others: Vec<usize> = (0..items.len()).filter(|i| Some(*i) != chosen).collect();
    // The list scrolls when it is too long for the window.
    let shown = if open { others.len().min(5) } else { 0 };
    let first = chosen.map_or(48., |i| items[i].height());
    let shown: f32 = others[..shown].iter().map(|i| items[*i].height()).sum();
    let width = ui.available_width();
    let size = vec2(width, first + shown + 2.);
    let (rect, _) = ui.allocate_exact_size(size, Sense::hover());
    let edge = Stroke::new(1., t.border);
    ui.painter()
        .rect(rect, 6., t.background, edge, StrokeKind::Inside);
    let inner = rect.shrink(1.);
    let row = |ui: &mut Ui, rect: Rect, salt: usize, item: Option<&Choice<T>>| {
        let name = item.map_or(nothing, |item| &item.name);
        let first = salt == usize::MAX;
        let enabled = first || item.is_some_and(|item| item.enabled);
        let sense = if enabled {
            Sense::click()
        } else {
            Sense::hover()
        };
        let response = ui.interact(rect, id.with(salt), sense);
        let active = enabled && ui.is_enabled();
        response.widget_info(|| WidgetInfo::labeled(Role::ComboBox, active, name));
        if response.hovered() && !first && enabled {
            ui.painter().rect_filled(rect, 6., t.muted);
        }
        let color = if enabled || first {
            t.foreground
        } else {
            t.muted_foreground
        };
        let mut left = rect.left() + 12.;
        if let Some((glyph, size)) = item.and_then(|item| item.icon) {
            let center = pos2(left + size / 2., rect.center().y);
            icon_at(ui, center, glyph, size, color);
            left += size + 8.;
        }
        let line = Line {
            width: rect.right() - 40. - left,
            icon: 24.,
            ..Line::new(16., 400., color)
        };
        let galley = line.galley(ui, name);
        let about = item.map_or("", |item| &item.about);
        let middle = rect.center().y - if about.is_empty() { 0. } else { 8. };
        let at = pos2(left, middle - galley.rect.center().y);
        ui.painter().galley(at, galley, color);
        if !about.is_empty() {
            let line = Line {
                width: line.width,
                ..Line::new(12., 400., t.foreground)
            };
            let galley = line.galley(ui, about);
            let at = pos2(left, rect.center().y + 12. - galley.rect.center().y);
            ui.painter().galley(at, galley, t.foreground);
        }
        focus(ui, &response, rect, 6.);
        if enabled {
            response.on_hover_cursor(CursorIcon::PointingHand)
        } else {
            response.on_hover_cursor(CursorIcon::NotAllowed)
        }
    };
    let top = Rect::from_min_size(inner.min, vec2(inner.width(), first));
    let mut response = row(ui, top, usize::MAX, chosen.map(|i| &items[i]));
    let arrow = pos2(top.right() - 24., top.center().y);
    let glyph = if open {
        icon::CHEVRON_DOWN
    } else {
        icon::CHEVRON_RIGHT
    };
    icon_at(ui, arrow, glyph, 24., t.foreground);
    let was = open;
    open ^= response.clicked();
    if was {
        let mut list = inner;
        list.min.y = top.bottom();
        ui.scope_builder(UiBuilder::new().max_rect(list), |ui| {
            ui.spacing_mut().item_spacing.y = 0.;
            ScrollArea::vertical().id_salt(id).show(ui, |ui| {
                for i in &others {
                    let item = &items[*i];
                    let size = vec2(ui.available_width(), item.height());
                    let (rect, _) = ui.allocate_exact_size(size, Sense::hover());
                    if row(ui, rect, *i, Some(item)).clicked() {
                        *value = item.value.clone();
                        response.mark_changed();
                        open = false;
                    }
                }
            });
        });
        let pressed = ui.input(|i| i.pointer.any_pressed().then(|| i.pointer.interact_pos()));
        let outside = |at: Option<Pos2>| at.is_some_and(|at| !rect.contains(at));
        // The dialog around the list must not see the key.
        let escape = ui.input_mut(|i| i.consume_key(Modifiers::NONE, Key::Escape));
        if escape || pressed.is_some_and(outside) {
            open = false;
        }
    }
    ui.data_mut(|d| d.insert_temp(id, open));
    response
}

/// A switch for something that has an effect at once.
pub fn toggle(ui: &mut Ui, on: &mut bool, name: &str) -> Response {
    let t = Tokens::of(ui);
    let (rect, mut response) = ui.allocate_exact_size(vec2(44., 24.), Sense::click());
    if response.clicked() {
        *on = !*on;
        response.mark_changed();
    }
    response.widget_info(|| WidgetInfo::selected(Role::Switch, ui.is_enabled(), *on, name));
    if ui.is_rect_visible(rect) {
        let way = ui.ctx().animate_bool_with_time(response.id, *on, 0.15);
        let fade = if ui.is_enabled() { 1. } else { t.disabled };
        let fill = if *on { t.info } else { t.muted_foreground };
        ui.painter()
            .rect_filled(rect, 12., fill.gamma_multiply(fade));
        let thumb = pos2(rect.left() + 12. + 20. * way, rect.center().y);
        ui.painter().circle_filled(thumb, 10., t.background);
        focus(ui, &response, rect, 12.);
    }
    response.on_hover_cursor(CursorIcon::PointingHand)
}

/// A box that a person checks, and its text.
pub fn checkbox(ui: &mut Ui, on: &mut bool, name: &str) -> Response {
    let t = Tokens::of(ui);
    let line = Line::new(14., 500., t.foreground);
    let galley = line.galley(ui, name);
    let size = vec2(24. + galley.size().x, 22.);
    let (rect, mut response) = ui.allocate_exact_size(size, Sense::click());
    if response.clicked() {
        *on = !*on;
        response.mark_changed();
    }
    response.widget_info(|| WidgetInfo::selected(Role::CheckBox, ui.is_enabled(), *on, name));
    if ui.is_rect_visible(rect) {
        let (painter, color) = state(ui, &response);
        let left = pos2(rect.left() + 8., rect.center().y);
        let square = Rect::from_center_size(left, vec2(16., 16.));
        let mut line = color(t.foreground);
        if !ui.is_enabled() {
            line = faded(t, line);
        }
        if *on {
            painter.rect_filled(square, 4., line);
            let font = FontId::proportional(9.);
            let check = icon::CHECKBOX;
            painter.text(left, Align2::CENTER_CENTER, check, font, t.background);
        } else {
            let edge = Stroke::new(1., line);
            painter.rect(square, 4., t.background, edge, StrokeKind::Inside);
        }
        // The text of a disabled box stays as it is.
        let at = pos2(rect.left() + 24., rect.center().y - galley.rect.center().y);
        painter.galley(at, galley, t.foreground);
        focus(ui, &response, rect, 4.);
    }
    response.on_hover_cursor(CursorIcon::PointingHand)
}

/// A row of tabs with the same width. True if the person selected another one.
pub fn tabs<T: PartialEq + Copy>(ui: &mut Ui, value: &mut T, items: &[(T, &str)]) -> bool {
    let t = Tokens::of(ui);
    let size = vec2(ui.available_width(), 46.);
    let (rect, _) = ui.allocate_exact_size(size, Sense::hover());
    let row = rect.shrink(4.);
    let count = items.len().max(1) as f32;
    let width = (row.width() - 8. * (count - 1.)) / count;
    let mut changed = false;
    for (i, (item, name)) in items.iter().enumerate() {
        let left = row.left() + i as f32 * (width + 8.);
        let rect = Rect::from_min_size(pos2(left, row.top()), vec2(width, row.height()));
        let response = ui.interact(rect, ui.scope_id().with(("tab", i)), Sense::click());
        let active = item == value;
        response.widget_info(|| WidgetInfo::selected(Role::Tab, ui.is_enabled(), active, *name));
        let fill = if active { t.accent } else { t.background };
        let edge = Stroke::new(1., t.border);
        ui.painter().rect(rect, 8., fill, edge, StrokeKind::Inside);
        let line = Line {
            width: width - 16.,
            ..Line::new(14., 600., t.foreground)
        };
        let galley = line.galley(ui, name);
        let at = rect.center() - galley.rect.center().to_vec2();
        ui.painter().galley(at, galley, t.foreground);
        focus(ui, &response, rect, 8.);
        if response.clicked() && !active {
            *value = *item;
            changed = true;
        }
        response.on_hover_cursor(CursorIcon::PointingHand);
    }
    changed
}

/// The place of a short text about a control. It opens while the pointer
/// rests on the control. It also opens when the keyboard comes to it, and it
/// closes when the person uses the control.
pub(crate) fn tooltip(response: &Response) -> Tooltip<'_> {
    let mut tip = Tooltip::for_enabled(response);
    let id = response.id.with("used");
    // The context answers these questions only outside of `data_mut`.
    let (clicked, focused) = (response.clicked(), response.has_focus());
    let used = response.ctx.data_mut(|data| {
        if clicked {
            data.insert_temp(id, true);
        } else if !focused {
            data.remove_temp::<bool>(id);
        }
        data.get_temp::<bool>(id).is_some()
    });
    if focused && !used {
        tip.popup = tip.popup.open(true);
    }
    tip
}
/// Show a short text about a control while the pointer rests on it.
pub fn hint(response: Response, value: impl Into<String>) -> Response {
    if !response.hovered() && !response.has_focus() {
        return response;
    }
    let dark = response.ctx.theme() == Theme::Dark;
    let t = Tokens::in_mode(dark);
    let mut tip = tooltip(&response);
    tip.popup = tip.popup.align(RectAlign::TOP).gap(5.).frame(Frame::NONE);
    tip.show(|ui| tip_body(ui, t, &value.into()));
    response
}
#[doc(hidden)]
pub fn tip_body(ui: &mut Ui, t: &Tokens, value: &str) {
    raised(ui, t.popover, Some(t.border), 8., TOOLTIP, |ui| {
        Frame::new().inner_margin(9).show(ui, |ui| {
            let line = Line::new(12., 400., t.popover_foreground);
            let galley = line.galley(ui, value);
            let (rect, _) = ui.allocate_exact_size(vec2(galley.size().x, 16.), Sense::hover());
            let at = rect.center() - galley.rect.center().to_vec2();
            ui.painter().galley(at, galley, t.popover_foreground);
        });
    });
}
/// A box above the rest of the window. It knows its size only after its
/// content, so the shadows get their place first.
pub(crate) fn raised<R>(
    ui: &mut Ui,
    fill: Color32,
    border: Option<Color32>,
    radius: f32,
    below: &[Shadow],
    add: impl FnOnce(&mut Ui) -> R,
) -> R {
    let slot = ui.painter().add(egui::Shape::Noop);
    let inner = ui.scope(add);
    let rect = inner.response.rect;
    let mut shapes = shades(rect, radius, below);
    let edge = border.map_or(Stroke::NONE, |color| Stroke::new(1., color));
    shapes.push(epaint::RectShape::new(rect, radius, fill, edge, StrokeKind::Inside).into());
    ui.painter().set(slot, egui::Shape::Vec(shapes));
    inner.inner
}

/// Open a menu below this control when the person clicks it.
pub fn menu(response: &Response, add: impl FnOnce(&mut Ui)) {
    Popup::menu(response)
        .frame(Frame::NONE)
        .gap(4.)
        .show(|ui| menu_body(ui, add));
}
/// The same menu directly below the middle of its control.
pub(crate) fn menu_below(response: &Response, add: impl FnOnce(&mut Ui)) {
    Popup::menu(response)
        .frame(Frame::NONE)
        .align(RectAlign::BOTTOM)
        .gap(0.)
        .show(|ui| menu_body(ui, add));
}
/// Open a menu at the pointer after a click with the other mouse button.
pub fn context_menu(response: &Response, add: impl FnOnce(&mut Ui)) {
    Popup::context_menu(response)
        .frame(Frame::NONE)
        .show(|ui| menu_body(ui, add));
}
#[doc(hidden)]
pub fn menu_body(ui: &mut Ui, add: impl FnOnce(&mut Ui)) {
    let t = Tokens::of(ui);
    raised(ui, t.popover, Some(t.border), 16., LARGE, |ui| {
        Frame::new()
            .inner_margin(Margin::symmetric(1, 5))
            .show(ui, |ui| {
                ui.spacing_mut().item_spacing.y = 0.;
                add(ui);
            });
    });
}
/// One entry of a menu. A click on it closes the menu.
pub fn menu_item(ui: &mut Ui, glyph: Option<&str>, name: &str) -> Response {
    let color = Tokens::of(ui).muted_foreground;
    entry(ui, glyph, name, color, 16.)
}
/// An entry that removes something.
pub fn menu_danger(ui: &mut Ui, glyph: Option<&str>, name: &str) -> Response {
    let color = Tokens::of(ui).destructive;
    entry(ui, glyph, name, color, 16.)
}
/// An entry with the large icon of the package menu.
pub(crate) fn menu_large(ui: &mut Ui, glyph: &str, name: &str, color: Color32) -> Response {
    entry(ui, Some(glyph), name, color, 24.)
}
fn entry(ui: &mut Ui, glyph: Option<&str>, name: &str, color: Color32, icon: f32) -> Response {
    let t = Tokens::of(ui);
    let line = Line {
        icon,
        ..Line::new(14., 500., color)
    };
    let value = glyph.map_or_else(|| name.to_owned(), |glyph| format!("{glyph} {name}"));
    let galley = line.galley(ui, &value);
    // All entries react in the width of the longest one.
    let id = ui.scope_id().with("width");
    let known = ui.data(|d| d.get_temp::<f32>(id).unwrap_or_default());
    let wanted = known.max(galley.size().x + 40.);
    if wanted > known {
        ui.data_mut(|d| d.insert_temp(id, wanted));
        ui.ctx().request_discard("a menu got wider");
    }
    let (rect, response) =
        ui.allocate_exact_size(vec2(wanted, icon.max(20.) + 16.), Sense::click());
    response.widget_info(|| WidgetInfo::labeled(Role::MenuItem, ui.is_enabled(), name));
    let color = if response.hovered() || response.has_focus() {
        ui.painter().rect_filled(rect, 0., lit(t.popover, t.hover));
        lit(color, t.hover)
    } else {
        color
    };
    let at = rect.left_center() + vec2(20., -galley.rect.center().y);
    ui.painter()
        .galley_with_override_text_color(at, galley, color);
    if response.clicked() {
        ui.close();
    }
    response.on_hover_cursor(CursorIcon::PointingHand)
}

/// The box of a dialog in front of the window.
#[derive(Clone, Copy)]
pub(crate) struct Sheet {
    /// With the margin.
    pub width: f32,
    pub margin: i8,
    pub radius: f32,
    /// How much of the window is above it. In the middle without this.
    pub above: Option<f32>,
    pub behind: Option<Color32>,
    /// It lies above a dark backdrop and has a line around it.
    pub lifted: bool,
}
impl Sheet {
    pub fn new(width: f32) -> Self {
        Self {
            width,
            margin: 24,
            radius: 24.,
            above: None,
            behind: None,
            lifted: false,
        }
    }
    /// The space that the content can have before it has to scroll.
    pub fn room(&self, ctx: &Context) -> f32 {
        let height = ctx.content_rect().height();
        let above = self.above.map_or(16., |part| part * height);
        (height - above - 16. - 2. * f32::from(self.margin)).max(120.)
    }
    pub fn show<R>(
        self,
        ctx: &Context,
        id: Id,
        add: impl FnOnce(&mut Ui) -> R,
    ) -> ModalResponse<R> {
        let t = Tokens::in_mode(ctx.theme() == Theme::Dark);
        let window = ctx.content_rect().size();
        let mut area = Modal::default_area(id);
        if let Some(part) = self.above {
            area = area.anchor(Align2::CENTER_TOP, vec2(0., part * window.y));
        }
        let behind = t.background.gamma_multiply(0.5);
        Modal::new(id)
            .area(area)
            .frame(Frame::NONE)
            .backdrop_color(self.behind.unwrap_or(behind))
            .show(ctx, |ui| self.body(ui, add))
    }
    /// The box alone, for a page.
    pub fn body<R>(self, ui: &mut Ui, add: impl FnOnce(&mut Ui) -> R) -> R {
        let t = Tokens::of(ui);
        let window = ui.ctx().content_rect().width();
        let width = self.width.min((window - 32.).max(200.));
        let (shadow, edge) = match (self.lifted, ui.ctx().theme()) {
            (false, _) => (t.modal, None),
            (true, Theme::Dark) => (DEEP, Some(Color32::from_white_alpha(26))),
            (true, Theme::Light) => (DEEP, Some(Color32::from_black_alpha(13))),
        };
        raised(ui, t.background, edge, self.radius, shadow, |ui| {
            let frame = Frame::new().inner_margin(self.margin);
            let inner = frame.show(ui, |ui| {
                ui.set_width(width - 2. * f32::from(self.margin));
                add(ui)
            });
            inner.inner
        })
    }
}
/// A dialog in front of the window. `width` includes its margin.
pub fn modal<R>(
    ctx: &Context,
    id: Id,
    width: f32,
    add: impl FnOnce(&mut Ui) -> R,
) -> ModalResponse<R> {
    Sheet::new(width).show(ctx, id, add)
}
/// The title of a dialog.
pub fn modal_title(ui: &mut Ui, value: &str) {
    let t = Tokens::of(ui);
    let line = Line {
        width: ui.available_width(),
        ..Line::new(24., 700., t.foreground)
    };
    let galley = line.galley(ui, value);
    let (rect, _) = ui.allocate_exact_size(vec2(galley.size().x, 32.), Sense::hover());
    let at = rect.left_center() - vec2(0., galley.rect.center().y);
    ui.painter().galley(at, galley, t.foreground);
}
/// The two buttons below a dialog. The answer is true for the second one and
/// false for the first one.
pub fn modal_buttons(ui: &mut Ui, cancel: &str, confirm: &str, valid: bool) -> Option<bool> {
    let mut answer = None;
    let gap = ui.spacing().item_spacing.x;
    ui.spacing_mut().item_spacing.x = 12.;
    ui.columns(2, |columns| {
        if modal_button(&mut columns[0], false, cancel).clicked() {
            answer = Some(false);
        }
        columns[1].add_enabled_ui(valid, |ui| {
            if modal_button(ui, true, confirm).clicked() {
                answer = Some(true);
            }
        });
    });
    ui.spacing_mut().item_spacing.x = gap;
    answer
}

/// What a message in the corner is about.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Notice {
    /// A message without an icon.
    Plain,
    Success,
    Warning,
    Deleted,
    /// Something that still runs. To close the message cancels it.
    Working,
}
/// The space between a message and the bottom of the window.
const BELOW_TOAST: f32 = 36.;
/// The part of the window above a message, for a web view. That covers
/// everything that egui draws. None until the message has its size.
pub(crate) fn above_toast(ctx: &Context, id: Id) -> Option<f32> {
    let toast = ctx.memory(|memory| memory.area_rect(id))?;
    Some(ctx.content_rect().bottom() - BELOW_TOAST - toast.height() - 10.)
}
/// A message in the corner of the window. True if the person closes it.
pub fn toast(ctx: &Context, id: Id, notice: Notice, value: &str) -> bool {
    corner(ctx, id, |ui| toast_body(ui, notice, value))
}
/// The place for messages, one below the other.
pub(crate) fn corner<R>(ctx: &Context, id: Id, add: impl FnOnce(&mut Ui) -> R) -> R {
    let area = Area::new(id)
        .order(Order::Foreground)
        .anchor(Align2::RIGHT_BOTTOM, vec2(-20., -BELOW_TOAST));
    area.show(ctx, add).inner
}
#[doc(hidden)]
pub fn toast_body(ui: &mut Ui, notice: Notice, value: &str) -> bool {
    message(ui, notice, value, None) == Some(false)
}
/// A message, and below it something that the person can do. The answer is
/// true for that and false if the person closes the message.
pub(crate) fn message(
    ui: &mut Ui,
    notice: Notice,
    value: &str,
    link: Option<&str>,
) -> Option<bool> {
    let t = Tokens::of(ui);
    let (glyph, color) = match notice {
        Notice::Plain => ("", t.foreground),
        Notice::Success => (icon::CHECK_CIRCLE_FILL, t.success),
        Notice::Warning => (icon::WARNING_FILL, t.warning),
        Notice::Deleted => (icon::TRASH_FILL, t.destructive),
        Notice::Working => (icon::SYNCING, t.info),
    };
    let close_name = match notice {
        Notice::Working => "Cancel",
        _ => "Close",
    };
    // Connect has the same message in both themes.
    raised(ui, super::WHITE, None, 6., RAISED, |ui| {
        let ink = Color32::from_rgb(117, 117, 117);
        let mut job = LayoutJob::default();
        let mut format = Line::new(14., 600., ink).format(14.);
        format.line_height = Some(21.);
        if link.is_some() {
            format.coords = coords(14., 500.);
        }
        job.append(value, 0., format);
        let left = if glyph.is_empty() { 14. } else { 44. };
        job.wrap.max_width = wrap_at(14., 280. - left);
        let galley = ui.painter().layout_job(job);
        let below = if link.is_some() { 21. } else { 0. };
        let size = vec2(312., (galley.size().y + below + 28.).max(64.));
        let (rect, _) = ui.allocate_exact_size(size, Sense::hover());
        let middle = rect.center().y;
        icon_at(ui, pos2(rect.left() + 24., middle), glyph, 20., color);
        let at = pos2(
            rect.left() + left,
            middle - below / 2. - galley.rect.center().y,
        );
        let bottom = at.y + galley.rect.bottom();
        ui.painter().galley(at, galley, ink);
        let mut answer = None;
        if let Some(link) = link {
            let mut line = Line::new(14., 600., ink);
            line.width = 236.;
            let mut format = line.format(14.);
            format.underline = Stroke::new(1., ink);
            let job = LayoutJob::single_section(link.into(), format);
            let galley = ui.painter().layout_job(job);
            let place = Rect::from_min_size(pos2(at.x, bottom), vec2(galley.size().x, 21.));
            let response = ui.interact(place, ui.scope_id().with("link"), Sense::click());
            response.widget_info(|| WidgetInfo::labeled(Role::Button, true, link));
            let at = place.left_center() - vec2(0., galley.rect.center().y);
            ui.painter().galley(at, galley, ink);
            focus(ui, &response, place, 2.);
            if response.on_hover_cursor(CursorIcon::PointingHand).clicked() {
                answer = Some(true);
            }
        }
        let close = Rect::from_center_size(pos2(rect.right() - 16., middle), vec2(16., 16.));
        let response = ui.interact(close, ui.scope_id().with("close"), Sense::click());
        response.widget_info(|| WidgetInfo::labeled(Role::Button, true, close_name));
        let color = state(ui, &response).1(t.muted_foreground);
        icon_at(ui, close.center(), icon::XMARK_LIGHT, 16., color);
        if response.on_hover_cursor(CursorIcon::PointingHand).clicked() {
            answer = Some(false);
        }
        answer
    })
}

/// The three themes of Connect side by side.
pub fn theme_switch(ui: &mut Ui, look: &mut Look) -> bool {
    let t = Tokens::of(ui);
    let mut changed = false;
    let size = vec2(3. * 24. + 2. * 2., 24.);
    let layout = Layout::left_to_right(Align::Center);
    ui.allocate_ui_with_layout(size, layout, |ui| {
        ui.spacing_mut().item_spacing.x = 2.;
        for (item, glyph, name) in [
            (Look::Light, icon::LUCIDE_SUN, "Light"),
            (Look::Dark, icon::LUCIDE_MOON, "Dark"),
            (Look::System, icon::LUCIDE_MONITOR, "System"),
        ] {
            let (rect, response) = ui.allocate_exact_size(vec2(24., 24.), Sense::click());
            let active = *look == item;
            response.widget_info(|| {
                WidgetInfo::selected(Role::RadioButton, ui.is_enabled(), active, name)
            });
            if active {
                ui.painter().rect_filled(rect, 6., t.background);
            }
            let color = if active {
                t.foreground
            } else {
                t.muted_foreground
            };
            icon_at(ui, rect.center(), glyph, 16., color);
            focus(ui, &response, rect, 6.);
            if hint(response, name).clicked() && !active {
                *look = item;
                changed = true;
            }
        }
    });
    changed
}

/// The height of a `row`.
pub(crate) const ROW: f32 = 36.;
/// One entry of a list in a sidebar.
pub fn row(ui: &mut Ui, glyph: &str, name: &str, active: bool) -> Response {
    let t = Tokens::of(ui);
    let (rect, r) = ui.allocate_exact_size(vec2(ui.available_width(), ROW), Sense::click());
    r.widget_info(|| WidgetInfo::selected(Role::Button, ui.is_enabled(), active, name));
    if ui.is_rect_visible(rect) {
        if active || r.hovered() {
            ui.painter().rect_filled(rect, 6., t.accent);
        }
        icon_at(
            ui,
            rect.left_center() + vec2(18., 0.),
            glyph,
            16.,
            t.foreground,
        );
        let line = Line {
            width: rect.width() - 42.,
            ..Line::new(14., 500., t.foreground)
        };
        let galley = line.galley(ui, name);
        let at = rect.left_center() + vec2(34., -galley.rect.center().y);
        ui.painter().galley(at, galley, t.foreground);
        focus(ui, &r, rect, 6.);
    }
    r.on_hover_cursor(CursorIcon::PointingHand)
}

const _: () = assert!(!MODAL.is_empty() && !TOOLTIP.is_empty());

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn escape_closes_an_open_list_and_not_the_dialog_around_it() {
        let ctx = Context::default();
        super::super::configure(&ctx);
        let items = [(1, "One".to_owned()), (2, "Two".to_owned())];
        let mut value = 1;
        let mut frame = |events: Vec<Event>| {
            let mut seen = None;
            let input = RawInput {
                screen_rect: Some(Rect::from_min_size(Pos2::ZERO, vec2(800., 600.))),
                events,
                ..Default::default()
            };
            let mut output = ctx.run_ui(input, |ui| {
                let shown = modal(ui.ctx(), Id::unique("dialog"), 400., |ui| {
                    select(ui, "list", &mut value, &items);
                    ui.min_rect()
                });
                seen = Some((shown.inner, shown.should_close()));
            });
            output.textures_delta.clear();
            seen.unwrap()
        };
        let escape = || {
            vec![Event::Key {
                key: Key::Escape,
                physical_key: None,
                pressed: true,
                repeat: false,
                modifiers: Modifiers::NONE,
            }]
        };
        frame(vec![]);
        let (closed, _) = frame(vec![]);
        let click = |pressed| Event::PointerButton {
            pos: closed.center(),
            button: PointerButton::Primary,
            pressed,
            modifiers: Modifiers::NONE,
        };
        frame(vec![Event::PointerMoved(closed.center()), click(true)]);
        frame(vec![click(false)]);
        let height = |rect: Rect| rect.height();
        assert_eq!(height(frame(vec![]).0), height(closed) + 48.);
        assert!(!frame(escape()).1);
        assert_eq!(height(frame(vec![]).0), height(closed));
        assert!(frame(escape()).1);
    }
}
