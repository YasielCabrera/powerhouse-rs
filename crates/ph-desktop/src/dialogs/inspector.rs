//! `inspector-modal/`: the local database and the state of the sync. Only the
//! page in front has a state, and it ends with the page: a closed inspector
//! reads nothing and keeps nothing.
use super::{parts::*, *};
use crate::{
    online::Pending,
    theme::json::{Face, Tree},
};
use grid::{Action, Cell, Column, Event, Grid, Paint};
use serde_json::Value;

mod database;
mod grid;
mod integrity;
mod queue;
mod remotes;

#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum Tab {
    #[default]
    Database,
    Remotes,
    Queue,
    Integrity,
}
/// A page of the inspector. It can show an object in front of all pages.
trait Page {
    fn show(&mut self, ui: &mut Ui, around: &mut Around) -> Option<Viewer>;
}

#[derive(Default)]
pub(super) struct Inspector {
    tab: Tab,
    page: Option<Box<dyn Page>>,
    /// The account of the page. Another one has another store.
    of: Option<PathBuf>,
    viewer: Option<Viewer>,
}
impl Card for Inspector {
    fn show(&mut self, ctx: &Context, around: &mut Around) -> Next {
        let database = around.online.database.clone();
        if self.of != database {
            self.of.clone_from(&database);
            self.page = None;
            self.viewer = None;
        }
        let window = ctx.content_rect().size();
        let sheet = Sheet {
            margin: 0,
            radius: 16.,
            ..Sheet::new((window.x * 0.9).min(1400.))
        };
        let shown = sheet.show(ctx, Id::unique("inspector"), |ui| {
            ui.spacing_mut().item_spacing = Vec2::ZERO;
            let size = vec2(ui.available_width(), window.y * 0.9);
            let (whole, _) = ui.allocate_exact_size(size, Sense::hover());
            let place = Rect::from_min_size(whole.right_top() + vec2(-36., 12.), Vec2::splat(24.));
            let close = close(ui, place);
            let mut inside = whole.shrink(12.);
            inside.min.y += 24.;
            let ui = &mut ui.new_child(UiBuilder::new().max_rect(inside));
            let names = [
                (Tab::Database, "Database"),
                (Tab::Remotes, "Remotes"),
                (Tab::Queue, "Queue"),
                (Tab::Integrity, "Integrity"),
            ];
            if tabs(ui, &mut self.tab, &names) {
                self.page = None;
            }
            ui.add_space(20.);
            let tab = self.tab;
            let page = self.page.get_or_insert_with(|| match (tab, database) {
                (Tab::Database, Some(path)) => Box::new(database::Database::new(path)),
                (Tab::Database, None) => Box::new(NotHere),
                (Tab::Remotes, _) => Box::<remotes::Remotes>::default(),
                (Tab::Queue, _) => Box::<queue::Queue>::default(),
                (Tab::Integrity, _) => Box::<integrity::Integrity>::default(),
            });
            let place = ui.available_rect_before_wrap();
            let ui = &mut ui.new_child(UiBuilder::new().max_rect(place).id_salt(tab as u8));
            if let Some(viewer) = page.show(ui, around) {
                self.viewer = Some(viewer);
            }
            close.clicked()
        });
        if let Some(viewer) = &mut self.viewer {
            if viewer.show(ctx) {
                self.viewer = None;
            }
            return Next::Stay;
        }
        if shown.inner || shown.should_close() {
            return Next::Close;
        }
        Next::Stay
    }
}
fn close(ui: &Ui, place: Rect) -> Response {
    let close = ui.interact(place, ui.scope_id().with("close"), Sense::click());
    close.widget_info(|| WidgetInfo::labeled(Role::Button, true, "Close"));
    let color = state(ui, &close).1(Tokens::of(ui).muted_foreground);
    icon_at(ui, place.center(), icon::XMARK_LIGHT, 24., color);
    focus(ui, &close, place, 6.);
    close.on_hover_cursor(CursorIcon::PointingHand)
}

/// `InspectorUnavailable`.
struct NotHere;
impl Page for NotHere {
    fn show(&mut self, ui: &mut Ui, _: &mut Around) -> Option<Viewer> {
        let color = Tokens::of(ui).muted_foreground;
        let above = (ui.available_height() - 68.) / 2.;
        ui.add_space(above.max(0.));
        ui.vertical_centered(|ui| {
            let words = "The explorer reads a database file of this app. This profile keeps its documents in another store.";
            write(ui, "Not available here", Line::new(14., 600., color), 20.);
            ui.add_space(8.);
            ui.set_max_width(448.);
            write(ui, words, Line::new(14., 400., color), 20.);
        });
        None
    }
}

/// `object-inspector-modal.tsx`.
struct Viewer {
    title: &'static str,
    value: Value,
    tree: Tree,
}
impl Viewer {
    fn new(title: &'static str, value: Value) -> Self {
        Self {
            title,
            value,
            tree: Tree::default(),
        }
    }
    /// True if the person closes it.
    fn show(&mut self, ctx: &Context) -> bool {
        let window = ctx.content_rect().size();
        let sheet = Sheet {
            margin: 0,
            radius: 16.,
            ..Sheet::new((window.x * 0.8).min(900.))
        };
        let shown = sheet.show(ctx, Id::unique("inspected-object"), |ui| {
            ui.spacing_mut().item_spacing = Vec2::ZERO;
            let t = Tokens::of(ui);
            let size = vec2(ui.available_width(), window.y * 0.8);
            let (whole, _) = ui.allocate_exact_size(size, Sense::hover());
            let (mut head, mut body) = whole.split_top_bottom_at_y(whole.top() + 53.);
            let below = Stroke::new(1., t.border);
            ui.painter()
                .hline(head.x_range(), head.bottom() - 0.5, below);
            head = head.shrink2(vec2(16., 12.));
            let galley = Line::new(18., 600., t.foreground).galley(ui, self.title);
            let at = head.left_center() - vec2(0., galley.rect.center().y);
            ui.painter().galley(at, galley, t.foreground);
            let place =
                Rect::from_center_size(head.right_center() - vec2(12., 0.), Vec2::splat(24.));
            let close = close(ui, place);
            body = body.shrink(16.);
            let ui = &mut ui.new_child(UiBuilder::new().max_rect(body));
            ScrollArea::vertical().auto_shrink(false).show(ui, |ui| {
                let room = ui.available_width();
                self.tree
                    .show(ui, Face::State, 0, &self.value, u16::MAX, room);
            });
            close.clicked()
        });
        shown.inner || shown.should_close()
    }
}

/// A result that a page reads. The page keeps the last one while it waits for
/// the next one.
struct Load<T> {
    shown: Option<Result<T, String>>,
    next: Option<Pending<anyhow::Result<T>>>,
}
impl<T> Default for Load<T> {
    fn default() -> Self {
        Self {
            shown: None,
            next: None,
        }
    }
}
impl<T: Send + 'static> Load<T> {
    /// Read it now. This ends the read that still runs.
    fn start(
        &mut self,
        ctx: &Context,
        around: &Around,
        work: impl Future<Output = anyhow::Result<T>> + Send + 'static,
    ) {
        self.next = Some(Pending::new(around.executor, ctx, work));
    }
    fn loading(&self) -> bool {
        self.next.is_some()
    }
    /// True in the frame in which a result arrives.
    fn arrived(&mut self) -> bool {
        let Some(end) = self.next.as_mut().and_then(Pending::take) else {
            return false;
        };
        self.next = None;
        self.shown = Some(end.map_err(|error| format!("{error:#}")));
        true
    }
    fn value(&self) -> Option<&T> {
        self.shown.as_ref()?.as_ref().ok()
    }
    fn error(&self) -> Option<&str> {
        self.shown.as_ref()?.as_ref().err().map(String::as_str)
    }
}
/// Work that goes on when the person closes the inspector.
fn detached<T: Send + 'static>(
    around: &Around,
    work: impl Future<Output = anyhow::Result<T>> + Send + 'static,
) -> impl Future<Output = anyhow::Result<T>> + Send + 'static {
    let task = around.executor.spawn(work);
    async move { task.await? }
}

/// The first line of a page: its name, and its buttons from right to left.
fn title(ui: &mut Ui, name: &str, buttons: impl FnOnce(&mut Ui)) {
    heading(ui, name, 34., buttons);
}
fn heading(ui: &mut Ui, name: &str, high: f32, buttons: impl FnOnce(&mut Ui)) {
    let size = vec2(ui.available_width(), high);
    let (rect, _) = ui.allocate_exact_size(size, Sense::hover());
    let color = Tokens::of(ui).foreground;
    let line = Line {
        width: rect.width(),
        ..Line::new(18., 600., color)
    };
    let galley = line.galley(ui, name);
    let at = rect.left_center() - vec2(0., galley.rect.center().y);
    ui.painter().galley(at, galley, color);
    let layout = Layout::right_to_left(Align::Center);
    let ui = &mut ui.new_child(UiBuilder::new().max_rect(rect).layout(layout));
    ui.spacing_mut().item_spacing.x = 8.;
    buttons(ui);
}
/// A button of a page with an icon.
fn button(ui: &mut Ui, glyph: Option<(&str, f32)>, name: &str, paint: Paint) -> Response {
    grid::chip(ui, glyph, name, name, paint, false)
}
fn refresh(ui: &mut Ui, loading: bool) -> bool {
    let button = |ui: &mut Ui| button(ui, Some((icon::RELOAD, 14.)), "Refresh", Paint::Plain);
    ui.add_enabled_ui(!loading, button).inner.clicked()
}
/// Why a page has no data, or why an action did not work.
fn failure(ui: &mut Ui, error: &str) {
    let color = Tokens::of(ui).destructive;
    let frame = Frame::new()
        .fill(color.gamma_multiply(0.1))
        .stroke(Stroke::new(1., color))
        .corner_radius(4)
        .inner_margin(Margin::symmetric(11, 5));
    frame.show(ui, |ui| {
        ui.set_width(ui.available_width());
        write(ui, error, Line::new(12., 400., color), 16.);
    });
}
/// `truncateId`.
fn cut(id: &str) -> String {
    match id.char_indices().nth(12) {
        Some((end, _)) => format!("{}...", &id[..end]),
        None => id.to_owned(),
    }
}
/// The time of this computer. None for 0.
fn moment(milliseconds: i64) -> Option<chrono::DateTime<chrono::Local>> {
    let time = chrono::DateTime::from_timestamp_millis(milliseconds);
    time.filter(|_| milliseconds > 0).map(Into::into)
}
