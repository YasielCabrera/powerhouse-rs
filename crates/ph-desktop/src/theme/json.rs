//! The two views of JSON in Connect. A view has a list of its lines and adds
//! only the ones in the window, because a state can have thousands of them.
use super::{Tokens, focus, icon_at};
use crate::{egui::*, icons as icon};
use serde_json::Value;
use std::{
    cell::Cell,
    collections::BTreeSet,
    ops::Range,
    sync::Arc,
    time::{Duration, Instant},
};

/// How long the button of a copied value is green.
const COPIED: Duration = Duration::from_secs(3);

/// How a view looks.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Face {
    /// `document-state-viewer` of Connect.
    State,
    /// `formatted-json-viewer`, which shows the parts of an operation.
    Code,
}
#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Text,
    Integer,
    Float,
    Bool,
    Null,
}
#[derive(Clone, Copy, PartialEq)]
enum Part {
    /// The first line of a list or an object.
    Open {
        list: bool,
        folded: bool,
        empty: bool,
    },
    Close {
        list: bool,
    },
    Value(Kind),
}
struct Row {
    part: Part,
    depth: u16,
    /// Where the value is in the document, as in a JSON pointer.
    path: String,
    /// The name, or the place in a list.
    name: Option<String>,
    listed: bool,
    value: String,
    comma: bool,
    top: f32,
    height: f32,
    width: f32,
    /// The size is an estimate until the row comes into the window.
    rough: bool,
}

/// What a person opened and closed in one view.
#[derive(Default)]
pub(crate) struct Tree {
    /// The parts that are not in the state that the view starts with.
    turned: BTreeSet<String>,
    rows: Vec<Row>,
    height: f32,
    width: f32,
    /// The value that the lines show, and the room that they have.
    made: Option<u64>,
    placed: Option<u32>,
    /// The names that come before the others.
    first: &'static [&'static str],
}
/// The size of the arrow of a state, which makes its line higher.
const ARROW: f32 = 14. * 1.2;
/// Longer texts are cut before the window shows them.
const LONGEST: usize = 10_000;
/// The lines that give a view its first size.
const FIRST: usize = 100;
/// The code view cuts a text here until the person clicks it.
const SHORT: usize = 30;

impl Face {
    fn font(self) -> f32 {
        match self {
            Self::State => 14.,
            Self::Code => 13.,
        }
    }
    fn line(self) -> f32 {
        match self {
            Self::State => 16.8,
            Self::Code => 18.2,
        }
    }
    /// Where the later lines of a value start.
    fn start(self, row: &Row, left: f32) -> f32 {
        match self {
            Self::State => self.indent(row.depth),
            Self::Code => left,
        }
    }
    /// Each level of a state has the same space at its right.
    fn room(self, row: &Row, room: f32) -> f32 {
        match self {
            Self::State => room - self.indent(row.depth),
            Self::Code => room,
        }
    }
    fn indent(self, depth: u16) -> f32 {
        match self {
            Self::State => 10. * f32::from(depth + 1),
            Self::Code => 22. * f32::from(depth),
        }
    }
}
struct Colors {
    name: Color32,
    mark: Color32,
    text: Color32,
    integer: Color32,
    float: Color32,
    yes: Color32,
    null: Color32,
    line: Color32,
}
fn colors(ui: &Ui, face: Face) -> Colors {
    let t = Tokens::of(ui);
    let rgb = |v: u32| Color32::from_rgb((v >> 16) as u8, (v >> 8) as u8, v as u8);
    if face == Face::State {
        return Colors {
            name: t.muted_foreground,
            mark: t.foreground,
            text: t.muted_foreground,
            integer: rgb(0x0b75f5),
            float: rgb(0x0b75f5),
            yes: rgb(0x469038),
            null: rgb(0xdf113a),
            line: Color32::TRANSPARENT,
        };
    }
    let dark = ui.visuals().dark_mode;
    let of = |light, night| rgb(if dark { night } else { light });
    Colors {
        name: of(0x002b36, 0x0184a6),
        mark: of(0x236a7c, 0x1896b6),
        text: rgb(0xcb4b16),
        integer: rgb(0x268bd2),
        float: rgb(0x859900),
        yes: rgb(0x2aa198),
        null: rgb(0xd33682),
        line: of(0xebebeb, 0x323232),
    }
}
fn font(size: f32) -> FontId {
    FontId::monospace(size)
}

impl Tree {
    /// Forget what the person opened and closed.
    pub fn reset(&mut self) {
        *self = Self::in_order(self.first);
    }
    pub fn in_order(first: &'static [&'static str]) -> Self {
        Self {
            first,
            ..Self::default()
        }
    }
    /// Make the lines again if the value is another one. `stamp` is different
    /// for each value. Lists and objects below `open` levels start closed.
    fn follow(&mut self, ui: &Ui, face: Face, stamp: u64, value: &Value, open: u16, room: f32) {
        if self.made != Some(stamp) {
            self.made = Some(stamp);
            self.placed = None;
            self.rows.clear();
            let mut path = String::new();
            self.add(face, value, None, false, 0, open, &mut path, false);
        }
        if self.placed != Some(room.to_bits()) {
            self.placed = Some(room.to_bits());
            self.estimate(ui, face, room);
            let first = self.rows.len().min(FIRST);
            self.measure(ui, face, 0..first, room);
            self.stack();
        }
    }
    /// Give each line a size without a layout of its text.
    fn estimate(&mut self, ui: &Ui, face: Face, room: f32) {
        let cell = ui.fonts_mut(|f| f.glyph_width(&font(face.font()), 'm'));
        for row in &mut self.rows {
            row.height = face.line();
            if face == Face::State && arrow(row) {
                row.height = ARROW * 1.2;
            }
            let left = face.indent(row.depth) + before(face, row, cell);
            let room = face.room(row, room);
            let chars = row.value.chars().count() + 2 + usize::from(row.comma);
            row.width = left + chars as f32 * cell;
            let ends = row.value.matches('\n').count();
            row.rough = matches!(row.part, Part::Value(_))
                && (row.width > room || ends > 0 || !row.value.is_ascii());
            if row.rough {
                let start = face.start(row, left);
                let line = (room - start).max(4. * face.font());
                let lines = ((row.width - start) / line).ceil().max(1.);
                row.height *= lines + ends as f32;
                row.width = row.width.min(room);
            }
        }
    }
    /// Lay out the texts of these lines. True if one of them has another size.
    fn measure(&mut self, ui: &Ui, face: Face, lines: Range<usize>, room: f32) -> bool {
        let cell = ui.fonts_mut(|f| f.glyph_width(&font(face.font()), 'm'));
        let mut changed = false;
        for i in lines {
            let row = &self.rows[i];
            if !row.rough {
                continue;
            }
            let left = face.indent(row.depth) + before(face, row, cell);
            let galley = self.value(ui, face, row, left, face.room(row, room));
            let height = face.line() * galley.rows.len().max(1) as f32;
            let width = face.start(row, left) + galley.size().x;
            let row = &mut self.rows[i];
            changed |= height != row.height || width != row.width;
            (row.height, row.width, row.rough) = (height, width, false);
        }
        changed
    }
    /// Put the lines below each other.
    fn stack(&mut self) {
        (self.width, self.height) = (0., 0.);
        for row in &mut self.rows {
            row.top = self.height;
            self.height += row.height;
            self.width = self.width.max(row.width);
        }
    }
    /// The lines between these two heights.
    fn between(&self, top: f32, bottom: f32) -> Range<usize> {
        let first = self.rows.partition_point(|row| row.top <= top);
        let last = self.rows.partition_point(|row| row.top <= bottom);
        first.saturating_sub(1).min(last)..last
    }
    #[expect(clippy::too_many_arguments)]
    fn add(
        &mut self,
        face: Face,
        value: &Value,
        name: Option<&str>,
        listed: bool,
        depth: u16,
        open: u16,
        path: &mut String,
        comma: bool,
    ) {
        let mut row = |part, value: String| {
            self.rows.push(Row {
                name: name.map(str::to_owned),
                listed,
                value,
                ..Row::new(part, depth, path, comma)
            });
        };
        let list = value.is_array();
        let count = match value {
            Value::Null => return row(Part::Value(Kind::Null), "null".into()),
            Value::Bool(yes) => return row(Part::Value(Kind::Bool), yes.to_string()),
            Value::Number(n) => {
                let kind = if n.is_f64() {
                    Kind::Float
                } else {
                    Kind::Integer
                };
                return row(Part::Value(kind), n.to_string());
            }
            Value::String(text) => {
                let turned = self.turned.contains(path.as_str());
                let limit = match face {
                    Face::Code if !turned => SHORT,
                    _ => LONGEST,
                };
                let end = text.char_indices().nth(limit).map(|(end, _)| end);
                let text = match end {
                    Some(end) => format!("{}...", &text[..end]),
                    None => text.clone(),
                };
                return row(Part::Value(Kind::Text), text);
            }
            Value::Array(items) => items.len(),
            Value::Object(fields) => fields.len(),
        };
        let folded = (depth >= open) != self.turned.contains(path.as_str());
        let empty = count == 0;
        let part = Part::Open {
            list,
            folded,
            empty,
        };
        row(part, String::new());
        if folded || (empty && face == Face::State) {
            return;
        }
        let length = path.len();
        let first = self.first;
        let mut child = |name: &str, value: &Value, last: bool, path: &mut String| {
            path.push('/');
            path.push_str(&name.replace('~', "~0").replace('/', "~1"));
            self.add(face, value, Some(name), list, depth + 1, open, path, !last);
            path.truncate(length);
        };
        match value {
            Value::Array(items) => {
                for (i, item) in items.iter().enumerate() {
                    child(&i.to_string(), item, i + 1 == count, path);
                }
            }
            Value::Object(fields) => {
                let mut fields: Vec<_> = fields.iter().collect();
                if !first.is_empty() {
                    let place = |name: &str| first.iter().position(|first| *first == name);
                    fields.sort_by_key(|(name, _)| place(name).unwrap_or(usize::MAX));
                }
                for (i, (name, item)) in fields.into_iter().enumerate() {
                    child(name, item, i + 1 == count, path);
                }
            }
            _ => (),
        }
        let end = Row::new(Part::Close { list }, depth, path, comma);
        self.rows.push(end);
    }
    /// The text of a value that comes after `left`. In a state the next lines
    /// start below the name.
    fn value(&self, ui: &Ui, face: Face, row: &Row, left: f32, room: f32) -> Arc<Galley> {
        let start = face.start(row, left);
        let least = 4. * face.font();
        // The comma stays on the line of the last word.
        let comma = match face {
            Face::State if row.comma => face.font() * 0.61,
            _ => 0.,
        };
        let width = (room - start - comma).max(least);
        let c = colors(ui, face);
        let quoted = matches!(row.part, Part::Value(Kind::Text));
        let color = match row.part {
            Part::Value(Kind::Text) => c.text,
            Part::Value(Kind::Integer) => c.integer,
            Part::Value(Kind::Float) => c.float,
            Part::Value(Kind::Bool) => c.yes,
            Part::Value(Kind::Null) => c.null,
            _ => c.mark,
        };
        let text = if quoted {
            format!("\"{}\"", row.value)
        } else {
            row.value.clone()
        };
        let mut job = text::LayoutJob::simple(text, font(face.font()), color, width);
        job.sections[0].leading_space = left - start;
        job.sections[0].format.line_height = Some(face.line());
        job.break_on_newline = true;
        ui.painter().layout_job(job)
    }
    /// The size of the whole view.
    pub fn size(
        &mut self,
        ui: &Ui,
        face: Face,
        stamp: u64,
        value: &Value,
        open: u16,
        room: f32,
    ) -> Vec2 {
        self.follow(ui, face, stamp, value, open, room);
        vec2(self.width, self.height)
    }
    /// Show the lines in the window. True if the size can be another one now.
    /// `room` is where the lines wrap.
    pub fn show(
        &mut self,
        ui: &mut Ui,
        face: Face,
        stamp: u64,
        value: &Value,
        open: u16,
        room: f32,
    ) -> bool {
        self.follow(ui, face, stamp, value, open, room);
        let seen = ui.clip_rect().translate(-ui.cursor().min.to_vec2());
        let mut changed = false;
        // A line that is lower than its estimate makes room for more lines.
        while self.measure(ui, face, self.between(seen.top(), seen.bottom()), room) {
            self.stack();
            changed = true;
        }
        if changed {
            ui.ctx().request_repaint();
        }
        let size = vec2(ui.available_width(), self.height);
        let (whole, _) = ui.allocate_exact_size(size, Sense::hover());
        // The lines have their own places and take no more room.
        let ui = &mut ui.new_child(UiBuilder::new().max_rect(whole));
        let seen = ui.clip_rect().translate(-whole.min.to_vec2());
        let mut turned = None;
        for i in self.between(seen.top(), seen.bottom()) {
            let row = &self.rows[i];
            let at = pos2(whole.left(), whole.top() + row.top);
            let rect = Rect::from_min_size(at, vec2(whole.width(), row.height));
            if ui
                .push_id(("json", i), |ui| self.row(ui, face, row, rect, value))
                .inner
            {
                turned = Some(row.path.clone());
            }
        }
        if let Some(path) = turned {
            if !self.turned.remove(&path) {
                self.turned.insert(path);
            }
            self.made = None;
            ui.ctx().request_repaint();
            return true;
        }
        changed
    }
    fn row(&self, ui: &mut Ui, face: Face, row: &Row, rect: Rect, whole: &Value) -> bool {
        let c = colors(ui, face);
        let size = face.font();
        let cell = ui.fonts_mut(|f| f.glyph_width(&font(size), 'm'));
        let left = rect.left() + face.indent(row.depth);
        let middle = Cell::new(rect.top() + face.line() / 2.);
        if face == Face::State && arrow(row) {
            // The letters stand on the same line as the higher arrow.
            middle.set(middle.get() + (ARROW - size) * 0.95);
        }
        if face == Face::Code {
            // One line for each list or object around this one.
            let levels = row.depth;
            for level in 0..levels {
                let x = rect.left() + 22. * f32::from(level) + 6.5;
                ui.painter()
                    .vline(x, rect.y_range(), Stroke::new(1., c.line));
            }
        }
        let label = row.text();
        let id = ui.scope_id().with(&row.path).with(row.top.to_bits());
        let folds = matches!(row.part, Part::Open { .. });
        let cut = face == Face::Code && self.cut(row);
        let sense = if folds || cut {
            Sense::click()
        } else {
            Sense::hover()
        };
        let response = ui.interact(rect, id, sense);
        response.widget_info(|| match row.part {
            Part::Open { folded, .. } => {
                let act = if folded { "expand" } else { "collapse" };
                WidgetInfo::labeled(Role::Button, true, format!("{act} JSON {label}"))
            }
            _ => WidgetInfo::labeled(Role::Label, true, &label),
        });
        focus(ui, &response, rect, 2.);
        let mut x = left;
        let put = |ui: &Ui, x: &mut f32, value: &str, color: Color32, bold: bool| {
            let small = value == "..." && face == Face::State;
            let side = if small { size * 0.8 } else { size };
            let galley = ui.painter().layout_no_wrap(value.into(), font(side), color);
            let mut at = pos2(*x, middle.get() - galley.rect.center().y);
            if small {
                at.y += (size - side) * 0.35;
            }
            *x += galley.size().x;
            if bold && !small {
                super::controls::bold(ui, at, galley, color);
            } else {
                ui.painter().galley(at, galley, color);
            }
        };
        match row.part {
            Part::Open {
                list,
                folded,
                empty,
            } => {
                let (first, last) = if list { ("[", "]") } else { ("{", "}") };
                if face == Face::State && arrow(row) {
                    triangle(ui, pos2(x + cell * 0.6, middle.get()), folded, c.name);
                    x += cell * 1.2 + 5.;
                } else if face == Face::Code {
                    let glyph = if folded {
                        icon::CARET_RIGHT
                    } else {
                        icon::CARET_DOWN
                    };
                    let side = if folded { 12. } else { 9. };
                    let step = if row.depth > 0 {
                        x -= 2.6;
                        15.6
                    } else {
                        13.
                    };
                    let shift = if folded { 9. } else { 6.5 };
                    icon_at(ui, pos2(x + shift, middle.get()), glyph, side, c.name);
                    x += step;
                }
                self.name(ui, face, row, &c, &mut x, &put);
                let bold = face == Face::State;
                put(ui, &mut x, first, c.mark, bold);
                if folded {
                    let dots = if face == Face::Code { c.text } else { c.mark };
                    put(ui, &mut x, "...", dots, false);
                    if bold {
                        x += 5.;
                    }
                }
                if folded || (empty && face == Face::State) {
                    put(ui, &mut x, last, c.mark, bold);
                }
            }
            Part::Close { list } => {
                if face == Face::Code {
                    x += 4.;
                }
                let bold = face == Face::State;
                put(ui, &mut x, if list { "]" } else { "}" }, c.mark, bold);
            }
            Part::Value(_) => {
                self.name(ui, face, row, &c, &mut x, &put);
                let inner = x - rect.left();
                let galley = self.value(ui, face, row, inner, face.room(row, rect.width()));
                let at = pos2(rect.left() + face.start(row, inner), rect.top());
                if let Some(last) = galley.rows.last() {
                    let end = last.rect_without_leading_space();
                    x = at.x + end.right();
                    middle.set(at.y + end.center().y);
                }
                ui.painter().galley(at, galley, c.text);
            }
        }
        let comma = face == Face::State
            && row.comma
            && !matches!(
                row.part,
                Part::Open {
                    folded: false,
                    empty: false,
                    ..
                }
            );
        if comma {
            put(ui, &mut x, ",", c.mark, true);
        }
        // The value itself is worth more than the text of its line.
        let over = ui.rect_contains_pointer(rect) || response.has_focus();
        if face == Face::Code && over && !matches!(row.part, Part::Close { .. }) {
            let place = Rect::from_center_size(
                pos2((x + 8.).min(rect.right() - 6.), middle.get()),
                vec2(16., 16.),
            );
            let copy = ui.interact(place, id.with("copy"), Sense::click());
            copy.widget_info(|| WidgetInfo::labeled(Role::Button, true, format!("Copy {label}")));
            let copied = ui.data(|data| data.get_temp::<Instant>(copy.id));
            let rest = copied.and_then(|copied| COPIED.checked_sub(copied.elapsed()));
            let color = if let Some(rest) = rest {
                ui.ctx().request_repaint_after(rest);
                Tokens::of(ui).success
            } else {
                Tokens::of(ui).foreground
            };
            icon_at(ui, place.center(), icon::FILES_EARMARK, 16., color);
            focus(ui, &copy, place, 2.);
            let copy = copy.on_hover_cursor(CursorIcon::PointingHand);
            if copy.clicked() {
                let text = match whole.pointer(&row.path) {
                    Some(Value::String(text)) => text.clone(),
                    Some(value) => serde_json::to_string_pretty(value).unwrap_or_default(),
                    None => row.value.clone(),
                };
                ui.ctx().copy_text(text);
                ui.data_mut(|data| data.insert_temp(copy.id, Instant::now()));
                return false;
            }
        }
        if folds || cut {
            return response.on_hover_cursor(CursorIcon::PointingHand).clicked();
        }
        false
    }
    fn cut(&self, row: &Row) -> bool {
        matches!(row.part, Part::Value(Kind::Text))
            && (row.value.chars().count() > SHORT || self.turned.contains(&row.path))
    }
    fn name(
        &self,
        ui: &Ui,
        face: Face,
        row: &Row,
        c: &Colors,
        x: &mut f32,
        put: &impl Fn(&Ui, &mut f32, &str, Color32, bool),
    ) {
        let Some(name) = &row.name else { return };
        match face {
            Face::State if row.listed => {}
            Face::State => {
                put(ui, x, &format!("{name}:"), c.name, true);
                *x += 5.;
            }
            Face::Code => {
                if row.listed {
                    put(ui, x, name, c.integer, false);
                } else {
                    put(ui, x, &format!("\"{name}\""), c.name, false);
                }
                put(ui, x, ":", c.name, false);
                *x += 2.;
            }
        }
    }
}
impl Row {
    fn new(part: Part, depth: u16, path: &str, comma: bool) -> Self {
        Self {
            part,
            depth,
            path: path.to_owned(),
            name: None,
            listed: false,
            value: String::new(),
            comma,
            top: 0.,
            height: 0.,
            width: 0.,
            rough: false,
        }
    }
    /// What a screen reader says for the line.
    fn text(&self) -> String {
        let value = match self.part {
            Part::Open { list, .. } if self.name.is_none() => {
                if list { "list" } else { "object" }.to_owned()
            }
            Part::Open { .. } => String::new(),
            Part::Close { list } => if list { "]" } else { "}" }.to_owned(),
            Part::Value(_) => self.value.clone(),
        };
        match &self.name {
            Some(name) if value.is_empty() => name.clone(),
            Some(name) => format!("{name}: {value}"),
            None => value,
        }
    }
}
/// An empty part of a state cannot open, so it has no arrow.
fn arrow(row: &Row) -> bool {
    matches!(row.part, Part::Open { empty: false, .. })
}
fn triangle(ui: &Ui, center: Pos2, right: bool, color: Color32) {
    let points = if right {
        [vec2(-3., -4.), vec2(4., 0.), vec2(-3., 4.)]
    } else {
        [vec2(-4., -3.), vec2(4., -3.), vec2(0., 4.)]
    };
    let points = points.map(|point| center + point).to_vec();
    ui.painter()
        .add(Shape::convex_polygon(points, color, Stroke::NONE));
}
/// The width before the value of a line.
fn before(face: Face, row: &Row, cell: f32) -> f32 {
    let arrow = match row.part {
        Part::Open { folded: true, .. } => 15. + 3. * cell,
        Part::Open { .. } => 15.,
        _ => 0.,
    };
    let name = row.name.as_ref().map_or(0., |name| {
        let chars = name.chars().count() as f32;
        match face {
            Face::State if row.listed => 0.,
            Face::State => (chars + 1.) * cell + 5.,
            Face::Code if row.listed => (chars + 1.) * cell + 2.,
            Face::Code => (chars + 3.) * cell + 2.,
        }
    });
    arrow + name
}
#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn draw(tree: &mut Tree, face: Face, value: &Value) -> usize {
        let ctx = Context::default();
        super::super::configure(&ctx);
        ctx.enable_accesskit();
        let input = RawInput {
            screen_rect: Some(Rect::from_min_size(Pos2::ZERO, vec2(600., 400.))),
            ..Default::default()
        };
        let mut output = ctx.run_ui(input, |ui| {
            ScrollArea::vertical().show(ui, |ui| {
                let room = ui.available_width();
                tree.show(ui, face, 1, value, 9, room)
            });
        });
        output.textures_delta.clear();
        let update = output.platform_output.accesskit_update.unwrap();
        let named = |node: &accesskit::Node| node.label().is_some() || node.value().is_some();
        update.nodes.iter().filter(|(_, node)| named(node)).count()
    }

    #[test]
    fn a_large_state_adds_only_the_lines_in_the_window() {
        let tasks: Vec<_> = (0..2_000)
            .map(|i| json!({"id": i, "title": format!("Task {i}"), "done": false}))
            .collect();
        let state = json!({ "tasks": tasks });
        for face in [Face::State, Face::Code] {
            let mut tree = Tree::default();
            let shown = draw(&mut tree, face, &state);
            assert_eq!(tree.rows.len(), 5 * 2_000 + 4);
            assert!((15..=40).contains(&shown), "{shown}");
        }
    }
    #[test]
    fn a_line_is_as_high_as_its_text() {
        let mut tree = Tree::default();
        let state = json!({"goal": "a ".repeat(200), "poem": "one\ntwo\nthree", "words": []});
        draw(&mut tree, Face::State, &state);
        let height = |i: usize| (tree.rows[i + 1].top - tree.rows[i].top) / 16.8;
        assert_eq!(height(0).round(), 1.);
        assert!(height(1).round() > 3., "{}", height(1));
        assert_eq!(height(2).round(), 3.);
        // The empty list has one line and no end.
        assert_eq!(tree.rows.len(), 5);
        // The other view cuts a text until the person clicks it.
        let mut tree = Tree::default();
        draw(&mut tree, Face::Code, &state);
        assert_eq!(tree.rows[1].value.chars().count(), SHORT + 3);
        tree.turned.insert("/goal".into());
        tree.made = None;
        draw(&mut tree, Face::Code, &state);
        assert_eq!(tree.rows[1].value.len(), 400);
    }
    /// The layout of a text costs much more than its line.
    #[test]
    fn only_the_texts_in_the_window_get_a_layout() {
        let notes: Vec<_> = (0..5000).map(|i| format!("{i} é ").repeat(60)).collect();
        let state = json!({ "notes": notes });
        let mut tree = Tree::default();
        draw(&mut tree, Face::State, &state);
        let known = |tree: &Tree| tree.rows.iter().filter(|row| !row.rough).count();
        assert!(known(&tree) <= FIRST + 4, "{}", known(&tree));
        for pair in tree.rows.windows(2) {
            assert_eq!(pair[0].top + pair[0].height, pair[1].top);
        }
        // The estimate is near to the real size.
        let sizes = [&tree.rows[50], &tree.rows[4000]].map(|row| row.height);
        assert!((sizes[0] - sizes[1]).abs() < 3. * 16.8, "{sizes:?}");
    }
}
