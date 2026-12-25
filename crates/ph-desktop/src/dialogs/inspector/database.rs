//! `db-explorer/`: the tables of the store, and one page of the rows of the
//! table that the person selects.
use super::*;
use ph_store_sqlite::explore::{Clause, Explorer, Selection, Table, Test, Values};
use std::{
    collections::BTreeSet,
    f32::consts::FRAC_PI_2,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::Mutex;

/// The rows of a page, as in Connect.
const ROWS: u32 = 25;
/// The most bytes that "Copy All" puts into the clipboard.
const COPY: usize = 32 << 20;
/// A person who types a filter starts one search, not one for each letter.
const TYPING: Duration = Duration::from_millis(200);

/// The connection of the page. It opens with the first read.
#[derive(Clone)]
struct File {
    path: PathBuf,
    open: Arc<Mutex<Option<Explorer>>>,
}
impl File {
    async fn read<T>(
        &self,
        work: impl AsyncFnOnce(&mut Explorer) -> ph_store::Result<T>,
    ) -> anyhow::Result<T> {
        let mut open = self.open.lock().await;
        let explorer = match &mut *open {
            Some(explorer) => explorer,
            none => none.insert(Explorer::open(&self.path).await?),
        };
        Ok(work(explorer).await?)
    }
}
struct Rows {
    values: Vec<Values>,
    total: u64,
}
/// All rows, or the one with this place on the page.
type Copied = Option<usize>;

pub(super) struct Database {
    file: File,
    tables: Load<Vec<Arc<Table>>>,
    /// The parts of the tree that show what is in them.
    closed: bool,
    open: BTreeSet<String>,
    table: Option<Arc<Table>>,
    selection: Selection,
    offset: u64,
    rows: Load<Rows>,
    grid: Grid,
    filters: bool,
    copying: Option<(Copied, Load<Option<String>>)>,
    copied: Option<(Copied, Instant)>,
    problem: Option<String>,
}
impl Database {
    pub fn new(path: PathBuf) -> Self {
        Self {
            file: File {
                path,
                open: Default::default(),
            },
            tables: Default::default(),
            closed: false,
            open: Default::default(),
            table: None,
            selection: Default::default(),
            offset: 0,
            rows: Default::default(),
            grid: Default::default(),
            filters: false,
            copying: None,
            copied: None,
            problem: None,
        }
    }
    fn list(&mut self, ctx: &Context, around: &Around) {
        let file = self.file.clone();
        self.tables.start(ctx, around, async move {
            let tables = file.read(async |store| store.tables().await).await?;
            Ok(tables.into_iter().map(Arc::new).collect())
        });
    }
    /// Read the page. It counts the rows only if `known` has no number.
    fn read(&mut self, ctx: &Context, around: &Around, known: Option<u64>, wait: Duration) {
        let Some(table) = self.table.clone() else {
            return;
        };
        self.problem = None;
        let (file, selection, offset) = (self.file.clone(), self.selection.clone(), self.offset);
        self.rows.start(ctx, around, async move {
            tokio::time::sleep(wait).await;
            let read = async |store: &mut Explorer| {
                let total = match known {
                    Some(total) => total,
                    None => store.count(&table, &selection).await?,
                };
                let values = store.rows(&table, &selection, offset, ROWS).await?;
                Ok(Rows { values, total })
            };
            file.read(read).await
        });
    }
    fn choose(&mut self, ctx: &Context, around: &Around, table: Arc<Table>) {
        // The newest operation first, as in the table "Operation" of Connect.
        let newest = table.name == "ph_store_events";
        self.selection = Selection {
            clauses: vec![],
            sort: newest.then(|| ("ordinal".into(), true)),
        };
        let place = |(name, down): &(String, bool)| {
            let place = table.columns.iter().position(|c| c.name == *name)?;
            Some((place + 1, *down))
        };
        self.grid.order = self.selection.sort.as_ref().and_then(place);
        self.table = Some(table);
        self.offset = 0;
        self.rows = Load::default();
        self.copying = None;
        self.read(ctx, around, None, Duration::ZERO);
    }
    fn copy(&mut self, ctx: &Context, around: &Around, which: Copied) {
        let (Some(table), Some(rows)) = (self.table.clone(), self.rows.value()) else {
            return;
        };
        let (file, selection) = (self.file.clone(), self.selection.clone());
        let row = which.and_then(|row| rows.values.get(row)).cloned();
        let mut work = Load::default();
        work.start(ctx, around, async move {
            let read = async |store: &mut Explorer| match &row {
                Some(row) => store.row(&table, row).await,
                None => store.csv(&table, &selection, COPY).await.map(Some),
            };
            file.read(read).await
        });
        self.problem = None;
        self.copying = Some((which, work));
    }
    fn take(&mut self, ctx: &Context) {
        if self.rows.arrived() {
            self.grid.changed();
        }
        if let Some((which, mut work)) = self.copying.take() {
            if !work.arrived() {
                self.copying = Some((which, work));
            } else {
                match work.shown {
                    Some(Ok(Some(text))) => {
                        ctx.copy_text(text);
                        self.copied = Some((which, Instant::now()));
                    }
                    Some(Err(error)) => self.problem = Some(error),
                    _ => self.problem = Some("The store does not have this row any more".into()),
                }
            }
        }
        const SEEN: Duration = Duration::from_secs(1);
        if let Some((_, since)) = self.copied {
            match SEEN.checked_sub(since.elapsed()) {
                Some(rest) => ctx.request_repaint_after(rest),
                None => self.copied = None,
            }
        }
    }

    fn tree(&mut self, ui: &mut Ui, around: &Around) {
        let ctx = ui.ctx().clone();
        let loading = self.tables.loading() || self.rows.loading();
        let tables = self.tables.value().cloned().unwrap_or_default();
        let folder = if self.closed {
            icon::FOLDER_CLOSE
        } else {
            icon::FOLDER_OPEN
        };
        let root = Branch {
            name: "reactor",
            glyph: folder,
            depth: 0.,
            open: !self.closed && !tables.is_empty(),
            chosen: false,
        };
        let response = root.show(ui);
        let place = Rect::from_center_size(
            pos2(response.rect.right() - 17., response.rect.center().y),
            Vec2::splat(18.),
        );
        let reload = ui.interact(place, ui.scope_id().with("reload"), Sense::click());
        reload.widget_info(|| WidgetInfo::labeled(Role::Button, !loading, "Reload the tables"));
        let color = state(ui, &reload).1(Tokens::of(ui).muted_foreground);
        icon_at(ui, place.center(), icon::RELOAD, 14., color);
        focus(ui, &reload, place, 2.);
        if reload.on_hover_cursor(CursorIcon::PointingHand).clicked() {
            if !loading {
                self.list(&ctx, around);
                self.read(&ctx, around, None, Duration::ZERO);
            }
        } else if response.clicked() {
            self.closed = !self.closed;
        }
        if self.closed {
            return;
        }
        for table in tables {
            let open = self.open.contains(&table.name);
            let chosen = self.table.as_ref().is_some_and(|t| t.name == table.name);
            let branch = Branch {
                name: &table.name,
                glyph: icon::TREE_VIEW_SLASH,
                depth: 1.,
                open,
                chosen,
            };
            let response = branch.show(ui);
            if response.clicked() {
                if !self.open.remove(&table.name) {
                    self.open.insert(table.name.clone());
                }
                let arrow = response.rect.left() + 4. + 16. + 16.;
                let at = response.interact_pointer_pos();
                if !chosen && at.is_none_or(|at| at.x > arrow) {
                    self.choose(&ctx, around, table.clone());
                }
            }
            if open {
                for column in &table.columns {
                    leaf(ui, &column.name, &column.kind);
                }
            }
        }
    }
    fn table(&mut self, ui: &mut Ui, around: &Around) {
        let color = Tokens::of(ui).muted_foreground;
        let small = Line::new(14., 400., color);
        let ctx = ui.ctx().clone();
        let Some(table) = self.table.clone() else {
            if let Some(error) = self.tables.error() {
                return failure(ui, error);
            }
            return write(ui, "Select a table to view data", small, 20.);
        };
        let total = self.rows.value().map(|rows| rows.total);
        if total.is_none() && self.rows.loading() {
            return write(ui, "Loading...", small, 20.);
        }
        if self.filter(ui, &table) {
            self.offset = 0;
            self.read(&ctx, around, None, TYPING);
        }
        ui.add_space(8.);
        self.pages(ui, around, total);
        ui.add_space(8.);
        if let Some(error) = self.rows.error().or(self.problem.as_deref()) {
            failure(ui, error);
            ui.add_space(8.);
        }
        let Some(rows) = self.rows.value() else {
            return;
        };
        let mut columns = vec![Column::new("", 48.).fixed()];
        columns.extend(table.columns.iter().map(|c| Column::new(&c.name, 0.)));
        columns[1].line = false;
        if self.rows.loading() {
            ui.multiply_opacity(0.5);
        }
        let done = self.copied.and_then(|(row, _)| row);
        let cells = |i: usize| {
            let row = &rows.values[i];
            let copy = Action {
                name: "Copy row",
                glyph: Some(if done == Some(i) {
                    icon::CHECK
                } else {
                    icon::COPY
                }),
                paint: Paint::Plain,
                opens: false,
            };
            let mut cells = vec![Cell::Actions(vec![copy], (i + 1).to_string())];
            cells.extend(row.iter().map(|value| match value {
                Some(value) => Cell::text(value.replace('\n', " ")),
                None => Cell::null(),
            }));
            cells
        };
        let room = ui.available_height();
        let count = rows.values.len();
        match self.grid.show(ui, &columns, count, "No data", room, cells) {
            Some(Event::Sort) => {
                let name = |(i, down): (usize, bool)| (table.columns[i - 1].name.clone(), down);
                self.selection.sort = self.grid.order.map(name);
                self.offset = 0;
                self.read(&ctx, around, total, Duration::ZERO);
            }
            Some(Event::Press(row, _)) => self.copy(&ctx, around, Some(row)),
            None => (),
        }
    }
    /// The number of the rows, and the way to the other pages.
    fn pages(&mut self, ui: &mut Ui, around: &Around, total: Option<u64>) {
        let t = Tokens::of(ui);
        let ctx = ui.ctx().clone();
        let all = total.unwrap_or_default();
        let step = u64::from(ROWS);
        let size = vec2(ui.available_width(), 26.);
        let (rect, _) = ui.allocate_exact_size(size, Sense::hover());
        let place = |layout| UiBuilder::new().max_rect(rect).layout(layout);
        let left = &mut ui.new_child(place(Layout::left_to_right(Align::Center)));
        left.spacing_mut().item_spacing.x = 8.;
        let first = if all == 0 { 0 } else { self.offset + 1 };
        let last = (self.offset + step).min(all);
        let words = match (self.rows.loading(), total) {
            (false, Some(_)) => {
                let [first, last, all] = [first, last, all].map(number);
                format!("Showing {first}-{last} of {all}")
            }
            (true, _) => "Loading...".into(),
            (false, None) => String::new(),
        };
        write(left, words, Line::new(14., 400., t.foreground), 20.);
        if all > 0 {
            let done = self.copied.is_some_and(|(row, _)| row.is_none());
            let running = matches!(self.copying, Some((None, _)));
            let (glyph, name) = match (running, done) {
                (true, _) => (icon::COPY, "Copying..."),
                (_, true) => (icon::CHECK, "Copied!"),
                _ => (icon::COPY, "Copy All"),
            };
            let free = !self.rows.loading() && !running && !done;
            let button = left.add_enabled_ui(free, |ui| {
                grid::chip(ui, Some((glyph, 14.)), name, name, Paint::Plain, true)
            });
            if button.inner.clicked() {
                self.copy(&ctx, around, None);
            }
        }
        if all <= step {
            return;
        }
        let here = self.offset / step;
        let end = all.div_ceil(step) - 1;
        let mut go = None;
        let right = &mut ui.new_child(place(Layout::right_to_left(Align::Center)));
        right.spacing_mut().item_spacing.x = 4.;
        let mut button = |ui: &mut Ui, glyph, name: &str, spoken: &str, page: u64, on| {
            let show = |ui: &mut Ui| {
                let glyph = Option::map(glyph, |glyph| (glyph, 14.));
                grid::chip(ui, glyph, name, spoken, Paint::Plain, true)
            };
            if ui.add_enabled_ui(on, show).inner.clicked() {
                go = Some(page);
            }
        };
        let more = |ui: &mut Ui| {
            ui.add_space(4.);
            write(ui, "...", Line::new(12., 400., t.muted_foreground), 16.);
            ui.add_space(4.);
        };
        button(right, None, "Last", "Last", end, here < end);
        let next = Some(icon::CHEVRON_RIGHT);
        button(right, next, "", "Next page", here + 1, here < end);
        let first = here.saturating_sub(1).min(end.saturating_sub(2));
        let last = (first + 2).min(end);
        if last < end {
            more(right);
        }
        for page in (first..=last).rev() {
            let name = (page + 1).to_string();
            let spoken = format!("Page {name}");
            if numbered(right, &name, &spoken, page == here).clicked() {
                go = Some(page);
            }
        }
        let mut button = |ui: &mut Ui, glyph, name: &str, spoken: &str, page: u64| {
            let show = |ui: &mut Ui| {
                let glyph = Option::map(glyph, |glyph| (glyph, 14.));
                grid::chip(ui, glyph, name, spoken, Paint::Plain, true)
            };
            if ui.add_enabled_ui(here > 0, show).inner.clicked() {
                go = Some(page);
            }
        };
        if first > 0 {
            more(right);
        }
        let before = here.saturating_sub(1);
        button(right, Some(icon::CHEVRON_LEFT), "", "Previous page", before);
        button(right, None, "First", "First", 0);
        if let Some(page) = go {
            self.offset = page * step;
            self.read(&ctx, around, total, Duration::ZERO);
        }
    }
    /// `filter-bar.tsx`. True if the filter is another one.
    fn filter(&mut self, ui: &mut Ui, table: &Table) -> bool {
        let t = Tokens::of(ui);
        let frame = Frame::new()
            .fill(t.background)
            .stroke(Stroke::new(1., t.border))
            .corner_radius(8)
            .inner_margin(8);
        let clauses = &mut self.selection.clauses;
        let before = clauses.clone();
        frame.show(ui, |ui| {
            let size = vec2(ui.available_width(), 26.);
            let (rect, _) = ui.allocate_exact_size(size, Sense::hover());
            let line = Line::new(12., 400., t.foreground);
            let words = line.galley(ui, "Filters");
            let count = (!clauses.is_empty())
                .then(|| Line::new(12., 400., t.info).galley(ui, &clauses.len().to_string()));
            let badge = count.as_ref().map_or(0., |count| count.size().x + 16.);
            let size = vec2(16. + words.size().x + badge, 20.);
            let place = Rect::from_min_size(rect.left_center() - vec2(0., 10.), size);
            let toggle = ui.interact(place, ui.scope_id().with("filters"), Sense::click());
            toggle.widget_info(|| WidgetInfo::labeled(Role::Button, true, "Filters"));
            let glyph = if self.filters {
                icon::CHEVRON_LEFT
            } else {
                icon::CHEVRON_DOWN
            };
            let middle = place.center().y;
            icon_at(
                ui,
                pos2(place.left() + 6., middle),
                glyph,
                12.,
                t.foreground,
            );
            let at = pos2(place.left() + 16., middle - words.rect.center().y);
            let end = at.x + words.size().x + 4.;
            ui.painter().galley(at, words, t.foreground);
            if let Some(count) = count {
                let size = vec2(count.size().x + 12., 20.);
                let rect = Rect::from_min_size(pos2(end, middle - 10.), size);
                ui.painter()
                    .rect_filled(rect, 4., t.info.gamma_multiply(0.1));
                let at = rect.center() - count.rect.center().to_vec2();
                ui.painter().galley(at, count, t.info);
            }
            focus(ui, &toggle, place, 2.);
            if toggle.on_hover_cursor(CursorIcon::PointingHand).clicked() {
                self.filters = !self.filters;
            }
            let layout = Layout::right_to_left(Align::Center);
            let right = &mut ui.new_child(UiBuilder::new().max_rect(rect).layout(layout));
            let add = Some((icon::PLUS, 12.));
            let name = "Add Filter";
            if grid::chip(right, add, name, name, Paint::Plain, true).clicked() {
                clauses.push(Clause {
                    column: table.columns[0].name.clone(),
                    test: Test::Equal,
                    value: String::new(),
                    or: false,
                });
                self.filters = true;
            }
            if !self.filters {
                return;
            }
            let mut gone = None;
            for (i, clause) in clauses.iter_mut().enumerate() {
                ui.add_space(8.);
                ui.push_id(i, |ui| {
                    ui.horizontal(|ui| {
                        ui.spacing_mut().item_spacing.x = 8.;
                        if line_of(ui, table, i, clause) {
                            gone = Some(i);
                        }
                    })
                });
            }
            if let Some(i) = gone {
                clauses.remove(i);
            }
        });
        before != *clauses
    }
}
/// One condition of the filter. True if the person removes it.
fn line_of(ui: &mut Ui, table: &Table, i: usize, clause: &mut Clause) -> bool {
    if i > 0 {
        let items = [(false, "AND"), (true, "OR")];
        grid::pick(ui, "or", "Connector", 80., &mut clause.or, &items);
    }
    let columns = table.columns.iter();
    let items: Vec<_> = columns.map(|c| (c.name.clone(), c.name.as_str())).collect();
    if grid::pick(ui, "column", "Column", 150., &mut clause.column, &items) {
        clause.value.clear();
    }
    let mut columns = table.columns.iter();
    let text = columns.any(|c| c.name == clause.column && c.is_text());
    let tests = Test::ALL.into_iter();
    let tests = tests.filter(|test| text || *test != Test::Like);
    let items: Vec<_> = tests.map(|test| (test, test.sql())).collect();
    if !items.iter().any(|(test, _)| *test == clause.test) {
        clause.test = Test::Equal;
    }
    grid::pick(ui, "test", "Operator", 100., &mut clause.test, &items);
    if clause.test.has_value() {
        let field = Field::new(&mut clause.value).width(162.).low(ui, true);
        field.widget_info(|| WidgetInfo::labeled(Role::TextInput, true, "Value"));
    } else {
        clause.value.clear();
    }
    grid::mark(ui, icon::XMARK, "Remove filter", "Remove filter").clicked()
}
/// A page with its number.
fn numbered(ui: &mut Ui, name: &str, spoken: &str, here: bool) -> Response {
    let paint = match here {
        true => Paint::Edge(Tokens::of(ui).info),
        false => Paint::Plain,
    };
    let more = grid::More {
        least: 32.,
        ..Default::default()
    };
    more.chip(ui, None, name, spoken, paint, true)
}
/// `toLocaleString`.
fn number(value: u64) -> String {
    let digits = value.to_string();
    let mut text = String::new();
    for (i, digit) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            text.push(',');
        }
        text.push(digit);
    }
    text
}

/// A row of the tree with an arrow.
struct Branch<'a> {
    name: &'a str,
    glyph: &'a str,
    depth: f32,
    open: bool,
    chosen: bool,
}
impl Branch<'_> {
    fn show(self, ui: &mut Ui) -> Response {
        let t = Tokens::of(ui);
        let size = vec2(ui.available_width(), 28.);
        let (rect, response) = ui.allocate_exact_size(size, Sense::click());
        response.widget_info(|| WidgetInfo::labeled(Role::Button, true, self.name));
        let (painter, shade) = state(ui, &response);
        if self.chosen {
            painter.rect_filled(rect, 0., t.info.gamma_multiply(0.1));
        }
        let middle = rect.center().y;
        let mut left = rect.left() + 4. + 16. * self.depth;
        let color = shade(t.muted_foreground);
        let angle = if self.open { FRAC_PI_2 } else { 0. };
        let arrow = pos2(left + 8., middle);
        grid::turned(ui, arrow, icon::CARET_RIGHT, 12., angle, color);
        left += 20.;
        icon_at(ui, pos2(left + 8., middle), self.glyph, 16., color);
        left += 20.;
        let end = rect.right() - 8. - if self.chosen { 12. } else { 0. };
        let line = Line {
            width: end - left,
            ..Line::new(14., 400., shade(t.foreground))
        };
        let galley = line.galley(ui, self.name);
        let at = pos2(left, middle - galley.rect.center().y);
        painter.galley(at, galley, t.foreground);
        if self.chosen {
            painter.circle_filled(pos2(rect.right() - 12., middle), 4., t.info);
        }
        focus(ui, &response, rect.shrink(2.), 2.);
        response.on_hover_cursor(CursorIcon::PointingHand)
    }
}
/// A column in the tree.
fn leaf(ui: &mut Ui, name: &str, kind: &str) {
    let t = Tokens::of(ui);
    let size = vec2(ui.available_width(), 20.);
    let (rect, response) = ui.allocate_exact_size(size, Sense::hover());
    let label = match kind.char_indices().nth(10) {
        Some((end, _)) => format!("({}…)", &kind[..end]),
        None => format!("({kind})"),
    };
    let spoken = format!("{name} {label}");
    response.widget_info(|| WidgetInfo::labeled(Role::Label, true, &spoken));
    let line = Line::new(12., 400., t.muted_foreground);
    let label = line.galley(ui, &label);
    let right = rect.right() - 8. - label.size().x;
    let left = rect.left() + 36. + 20.;
    let line = Line {
        width: right - 4. - left,
        ..line
    };
    for (at, galley) in [(right, label), (left, line.galley(ui, name))] {
        let at = pos2(at, rect.center().y - galley.rect.center().y);
        ui.painter().galley(at, galley, t.muted_foreground);
    }
}

impl Page for Database {
    fn show(&mut self, ui: &mut Ui, around: &mut Around) -> Option<Viewer> {
        let ctx = ui.ctx().clone();
        if self.tables.shown.is_none() && !self.tables.loading() {
            self.list(&ctx, around);
        }
        self.tables.arrived();
        self.take(&ctx);
        let whole = ui.available_rect_before_wrap();
        let (mut side, mut main) = whole.split_left_right_at_x(whole.left() + 256.);
        let line = Stroke::new(1., Tokens::of(ui).border);
        ui.painter().vline(side.right() - 0.5, side.y_range(), line);
        side.min.y += 16.;
        side.max.x -= 1.;
        let tree = &mut ui.new_child(UiBuilder::new().max_rect(side).id_salt("tree"));
        ScrollArea::vertical()
            .auto_shrink(false)
            .show(tree, |ui| self.tree(ui, around));
        main = main.shrink(16.);
        let rows = &mut ui.new_child(UiBuilder::new().max_rect(main).id_salt("rows"));
        self.table(rows, around);
        None
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn numbers_have_groups() {
        let numbers = [0, 25, 1_000, 12_345, 1_234_567].map(super::number);
        assert_eq!(numbers, ["0", "25", "1,000", "12,345", "1,234,567"]);
    }
}
