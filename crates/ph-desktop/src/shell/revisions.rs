//! The history of a document as a page of its own: `revision-history` of
//! Connect. The window has only the operations of the page that it shows. A
//! task reads them, checks their signatures and makes their texts.
use super::*;
use crate::theme::json::{Face, Tree};
use anyhow::Result;
use chrono::{DateTime, Utc};
use ph_sdk::{
    GLOBAL,
    reactor::{Operation, View},
};
use serde_json::json;
use std::{
    ops::Range,
    sync::{
        atomic::{AtomicUsize, Ordering::Relaxed},
        mpsc,
    },
};

/// The operations of one page.
pub(crate) const PAGE: usize = 100;
/// The operations that one read gets on the way to a page that is not known.
const STEP: usize = 1000;
/// The parts of the details, as Connect has them. A map here sorts its names.
const ORDER: &[&str] = &[
    "revisionNumber",
    "eventId",
    "stateHash",
    "signerAddress",
    "hash",
    "prevStateHash",
    "signatureBytes",
    "isVerified",
    "reason",
];
const SPACE: f32 = 24.;
const HEADER: f32 = 34.;
const COLUMN: f32 = 1018.;
const GAP: f32 = 8.;
/// A row with less room shows its badges below the rest.
const NARROW: f32 = 640.;

/// Where the pages of a scope start. A page that starts at 40 has the
/// operations before index 40.
#[derive(Clone, Debug)]
struct Pages {
    starts: Vec<Option<u32>>,
    complete: bool,
}
impl Default for Pages {
    fn default() -> Self {
        Self {
            starts: vec![None],
            complete: false,
        }
    }
}
impl Pages {
    fn add(&mut self, below: Option<u32>) {
        match below {
            Some(below) => self.starts.push(Some(below)),
            None => self.complete = true,
        }
    }
    /// How many pages there are. Operations that others replaced can make the
    /// true number smaller, and the last page tells it.
    fn count(&self, length: u32) -> usize {
        if self.complete {
            return self.starts.len();
        }
        let last = self.starts.last().copied().flatten().unwrap_or(length);
        self.starts.len() - 1 + (last as usize).div_ceil(PAGE).max(1)
    }
}
struct Read {
    page: usize,
    pages: Pages,
    rows: Vec<Row>,
}
enum Row {
    Day(String),
    Revision(Box<Revision>),
    Skip(String),
}
struct Revision {
    number: u32,
    kind: String,
    about: Value,
    input: Value,
    address: Option<String>,
    time: String,
    times: Value,
    signatures: Vec<Value>,
    verified: usize,
    error: Option<String>,
}
/// A read that ends with its page.
struct Task {
    work: tokio::task::JoinHandle<()>,
    result: mpsc::Receiver<Result<Read>>,
    loaded: Arc<AtomicUsize>,
    since: Instant,
}
impl Drop for Task {
    fn drop(&mut self) {
        self.work.abort();
    }
}
/// The JSON that covers a part of a row.
struct Details {
    of: Id,
    trigger: Rect,
    value: Value,
    open: u16,
    tree: Tree,
    /// It stays without the pointer.
    keyboard: bool,
}

pub(super) struct Revisions {
    pub(super) key: DocumentKey,
    opened: Instant,
    /// The time until the first rows were there.
    pub(super) took: Option<Duration>,
    scope: String,
    /// The length of the scope when the rows were read.
    length: u32,
    pages: Pages,
    page: usize,
    /// The page that the person asked for last. A failed read keeps it.
    wanted: usize,
    rows: Vec<Row>,
    task: Option<Task>,
    error: Option<String>,
    details: Option<Details>,
}

fn scopes(doc: &Document) -> Vec<String> {
    let known = |scope: &&str| doc.state.get(*scope).is_some();
    let usual = [ph_sdk::DOCUMENT, GLOBAL, "local"];
    let usual = usual.iter().copied().filter(known).map(str::to_owned);
    let all: BTreeSet<_> = doc.revisions.keys().cloned().chain(usual).collect();
    all.into_iter().collect()
}

impl Revisions {
    fn new(doc: &Document) -> Self {
        let scopes = scopes(doc);
        let global = scopes.iter().any(|scope| scope == GLOBAL);
        let scope = if global {
            GLOBAL.into()
        } else {
            scopes.into_iter().next().unwrap_or_else(|| GLOBAL.into())
        };
        Self {
            key: doc.key(),
            opened: Instant::now(),
            took: None,
            scope,
            length: 0,
            pages: Pages::default(),
            page: 0,
            wanted: 0,
            rows: vec![],
            task: None,
            error: None,
            details: None,
        }
    }
    /// Read this page. The rows of the page before it stay until then.
    fn go(&mut self, session: &Session, ctx: &Context, page: usize) {
        let (sender, result) = mpsc::channel();
        let loaded = Arc::new(AtomicUsize::new(0));
        let view = session.client.read();
        let (key, scope, pages) = (self.key.clone(), self.scope.clone(), self.pages.clone());
        let (count, ctx) = (loaded.clone(), ctx.clone());
        let work = session.executor.spawn(async move {
            let read = read(&view, &key, &scope, pages, page, &count).await;
            let _ = sender.send(read);
            ctx.request_repaint();
        });
        self.error = None;
        self.wanted = page;
        self.task = Some(Task {
            work,
            result,
            loaded,
            since: Instant::now(),
        });
    }
    fn follow(&mut self, session: &Session, ctx: &Context, doc: &Document) {
        let length = doc.revisions.get(&self.scope).copied().unwrap_or_default();
        // New operations move all pages. A read that runs ends first, because
        // a document can get operations all the time.
        if length != self.length && self.task.is_none() {
            self.length = length;
            self.pages = Pages::default();
            self.go(session, ctx, self.wanted);
        }
        let Some(task) = &self.task else { return };
        let read = match task.result.try_recv() {
            Ok(read) => read,
            Err(mpsc::TryRecvError::Empty) => return,
            Err(_) => Err(anyhow::anyhow!("the read stopped")),
        };
        self.task = None;
        match read {
            Ok(read) => {
                self.took.get_or_insert(self.opened.elapsed());
                self.page = read.page;
                self.wanted = read.page;
                self.pages = read.pages;
                self.rows = read.rows;
                self.details = None;
            }
            Err(error) => self.error = Some(format!("{error:#}")),
        }
        if length != self.length {
            ctx.request_repaint();
        }
    }
    /// The page that is shown, and how many there are.
    #[cfg(test)]
    pub(super) fn at(&self) -> (usize, usize) {
        (self.page, self.pages.count(self.length))
    }
    #[cfg(test)]
    pub(super) fn open(&self) -> bool {
        self.details.is_some()
    }
    fn select(&mut self, scope: String) {
        self.scope = scope;
        self.length = 0;
        self.pages = Pages::default();
        self.page = 0;
        self.wanted = 0;
        self.rows.clear();
        self.task = None;
        self.error = None;
        self.details = None;
    }
}
/// Find the page and read it.
async fn read(
    view: &View,
    key: &DocumentKey,
    scope: &str,
    mut pages: Pages,
    page: usize,
    loaded: &AtomicUsize,
) -> Result<Read> {
    while pages.starts.len() <= page && !pages.complete {
        let start = pages.starts.last().copied().flatten();
        let found = view.scope_operations(key, scope, start, STEP).await?;
        loaded.fetch_add(found.items.len(), Relaxed);
        let mut chunks = found.items.chunks(PAGE).peekable();
        while let Some(chunk) = chunks.next() {
            if chunks.peek().is_none() {
                break;
            }
            let last = chunk.last();
            pages.add(last.map(|op| op.index.saturating_sub(op.skip)));
        }
        pages.add(found.below);
    }
    let page = page.min(pages.starts.len() - 1);
    let start = pages.starts[page];
    let found = view.scope_operations(key, scope, start, PAGE).await?;
    if page + 1 == pages.starts.len() && !pages.complete {
        pages.add(found.below);
    }
    let rows = rows_of(key, found.items);
    Ok(Read { page, pages, rows })
}
fn rows_of(key: &DocumentKey, operations: Vec<Operation>) -> Vec<Row> {
    let mut rows = vec![];
    let mut days = BTreeSet::new();
    for op in operations {
        let time = DateTime::parse_from_rfc3339(&op.timestamp_utc_ms);
        let time = time.map(|time| time.with_timezone(&Utc));
        let format = |to: &str| match &time {
            Ok(time) => time.format(to).to_string(),
            Err(_) => op.timestamp_utc_ms.clone(),
        };
        let day = format("%b %d, %Y");
        if days.insert(day.clone()) {
            rows.push(Row::Day(format!("Changes on {day}")));
        }
        let (index, skip) = (op.index, op.skip);
        rows.push(Row::Revision(Box::new(Revision {
            time: format("committed at %H:%M UTC"),
            times: json!({
                "timestampFormatted": format("%a, %d %b %Y %H:%M:%S UTC"),
                "timestampUtcMs": op.timestamp_utc_ms,
            }),
            ..revision(key, op)
        })));
        if skip > 0 {
            let first = i64::from(index);
            rows.push(Row::Skip(match skip {
                1 => format!("[Skipped Revision {first}]"),
                n => format!("[Skipped Revision {first} - {}]", first + 1 - i64::from(n)),
            }));
        }
    }
    rows
}
fn revision(key: &DocumentKey, op: Operation) -> Revision {
    let signer = op.action.context.as_ref().map(|context| &context["signer"]);
    let address = signer.and_then(|signer| signer["user"]["address"].as_str());
    let address = address.filter(|address| !address.is_empty());
    let (signatures, verified) = signatures(key, &op.action);
    Revision {
        // Connect counts from 1, but the text of a skip counts from 0.
        number: op.index + 1,
        about: json!({
            "revisionNumber": op.index + 1,
            "eventId": op.id,
            "stateHash": op.hash,
        }),
        address: address.map(str::to_owned),
        time: String::new(),
        times: Value::Null,
        signatures,
        verified,
        error: op.error.or(op.denied_reason),
        kind: op.action.kind,
        input: op.action.input,
    }
}
/// The details of each signature, and how many of them are right. A client
/// that signs an action again adds a signature to the list.
fn signatures(key: &DocumentKey, action: &ph_sdk::Action) -> (Vec<Value>, usize) {
    let all = action.context.as_ref();
    let all = all.and_then(|context| context["signer"]["signatures"].as_array());
    let all = all.cloned().unwrap_or_default();
    let mut verified = 0;
    let mut details = vec![];
    for (i, signature) in all.iter().enumerate() {
        let parts: Vec<&str> = match signature {
            Value::String(line) => line.split(", ").collect(),
            Value::Array(parts) => parts.iter().filter_map(Value::as_str).collect(),
            _ => vec![],
        };
        // This one gives the signer its right. It does not sign the action.
        if parts.first() == Some(&"dlg1") {
            continue;
        }
        let mut signed = action.clone();
        if let Some(context) = &mut signed.context {
            context["signer"]["signatures"] = json!(all[..=i]);
        }
        let checked = ph_signing::verify_for(&key.document_id, &key.branch, &signed);
        let part = |i: usize| parts.get(i).copied();
        let mut detail = json!({
            "signerAddress": part(1),
            "hash": part(2),
            "prevStateHash": part(3),
            "signatureBytes": part(4),
            "isVerified": checked.is_ok(),
        });
        match checked {
            Ok(()) => verified += 1,
            Err(error) => detail["reason"] = error.reason.into(),
        }
        details.push(detail);
    }
    (details, verified)
}
fn short(address: &str) -> String {
    let chars: Vec<char> = address.chars().collect();
    match chars.len() {
        0..=12 => address.into(),
        n => chars[..7]
            .iter()
            .chain(&['.'; 3])
            .chain(&chars[n - 5..])
            .collect(),
    }
}
impl Row {
    fn height(&self, narrow: bool) -> f32 {
        match self {
            Self::Day(_) => 32.,
            Self::Revision(_) if narrow => 46. + 2. * 30.,
            Self::Revision(_) => 46.,
            Self::Skip(_) => 34.,
        }
    }
}
/// The rows in this part of the list, and the space above the first one.
pub(super) fn visible(heights: &[f32], gap: f32, seen: Rangef) -> (Range<usize>, f32) {
    let mut y = 0.;
    let mut found: Option<(Range<usize>, f32)> = None;
    for (i, height) in heights.iter().enumerate() {
        if y + height >= seen.min && y <= seen.max {
            let (range, _) = found.get_or_insert((i..i, y));
            range.end = i + 1;
        }
        y += height + gap;
    }
    found.unwrap_or((0..0, 0.))
}
/// The numbers next to the current page.
fn numbers(page: usize, pages: usize) -> Range<usize> {
    let first = page.saturating_sub(1).min(pages.saturating_sub(3));
    first..(first + 3).min(pages)
}

/// A part of a row that has more to tell.
struct Trigger {
    rect: Rect,
    name: String,
    open: u16,
}
impl Shell {
    pub(super) fn open_history(&mut self, doc: &Document) {
        self.history = Some(Revisions::new(doc));
        self.naming = None;
    }
    pub(super) fn revisions(&mut self, ui: &mut Ui, doc: &Document) {
        let Some(mut history) = self.history.take() else {
            return;
        };
        history.follow(&self.session, ui.ctx(), doc);
        let free = self.dialog.is_none() && !ui.ctx().egui_wants_keyboard_input();
        let mut stays = true;
        if free && ui.input(|i| i.key_pressed(Key::Escape)) {
            // The first one closes the details.
            if history.details.take().is_none() {
                stays = false;
            }
        }
        ScrollArea::vertical()
            .id_salt(("revisions", &history.key))
            .auto_shrink([false, false])
            .show(ui, |ui| {
                ui.spacing_mut().item_spacing = Vec2::ZERO;
                let room = ui.available_width();
                let page = ui.available_rect_before_wrap();
                let place = Rect::from_min_size(
                    page.min + vec2(SPACE, SPACE),
                    vec2((room - 2. * SPACE).max(1.), f32::INFINITY),
                );
                let inner = ui.scope_builder(UiBuilder::new().max_rect(place), |ui| {
                    ui.set_width(place.width());
                    stays &= self.history_header(ui, &mut history, doc);
                    self.history_body(ui, &mut history);
                });
                let end = vec2(1., inner.response.rect.height() + 2. * SPACE);
                ui.allocate_rect(Rect::from_min_size(page.min, end), Sense::hover());
            });
        details(ui, &mut history);
        if stays {
            self.history = Some(history);
        }
    }
    /// The line above the history. False if the person leaves it.
    fn history_header(&mut self, ui: &mut Ui, history: &mut Revisions, doc: &Document) -> bool {
        let t = Tokens::of(ui);
        let line = Line::new(12., 400., t.foreground);
        let room = ui.available_width();
        let copied = |shell: &mut Self, what: &str| {
            let told = format!("Copied document {what} to clipboard");
            shell.told.push((Notice::Success, told, Instant::now()));
        };
        let word = |value: &str| line.galley(ui, value).size().x;
        let id = &doc.header.id;
        let scopes = scopes(doc);
        let names: Vec<_> = scopes.iter().map(|scope| scope_name(scope)).collect();
        let branch = format!("BRANCH {}", doc.header.branch);
        let select = 12. + word(&scope_name(&history.scope)) + 5. + 24. + 10.;
        let copy = 32.;
        let branch_width = 4. + 24. + 4. + word(&branch) + 8.;
        let fixed = copy + branch_width + select + 3. * GAP;
        let wanted = 4. + 24. + 4. + word(&format!("DOC ID {id}")) + 8.;
        let title = word(&doc.header.name);
        let below = room < 32. + 12. + title.min(120.) + 2. * GAP + fixed + wanted;

        let (top, _) = ui.allocate_exact_size(vec2(room, HEADER), Sense::hover());
        let back = Rect::from_min_size(top.min + vec2(0., 1.), vec2(32., 32.));
        let response = ui.interact(back, ui.scope_id().with("back"), Sense::click());
        response.widget_info(|| WidgetInfo::labeled(Role::Button, true, "Close revision history"));
        shadows(ui.painter(), back, 8., BUTTON);
        let color = state(ui, &response).1;
        ui.painter().rect_filled(back, 8., color(t.background));
        if ui.visuals().dark_mode {
            // Its shadow has a light edge at the top, which only this theme shows.
            let light = Color32::from_white_alpha(64);
            ui.painter().rect_filled(back, 8., light);
            let below = back.translate(vec2(0., 2.));
            let inside = ui.painter().with_clip_rect(back);
            inside.rect_filled(below, 8., color(t.background));
        }
        icon_at(
            ui,
            back.center(),
            icon::VARIANT_ARROW_LEFT,
            24.,
            color(t.foreground),
        );
        focus(ui, &response, back, 8.);
        let leave = response.on_hover_cursor(CursorIcon::PointingHand).clicked();
        let mut row = top;
        if below {
            ui.add_space(8.);
            row = ui.allocate_exact_size(vec2(room, HEADER), Sense::hover()).0;
        }
        let id_width = wanted.min((room - fixed).max(60.));
        let right = if below {
            0.
        } else {
            id_width + fixed + 2. * GAP
        };
        let title = Line {
            width: (room - 44. - right).max(24.),
            ..line
        };
        let title = title.galley(ui, &doc.header.name);
        let at = pos2(top.left() + 44., top.center().y - title.rect.center().y);
        ui.painter().galley(at, title, t.foreground);

        let mut x = if below {
            row.left()
        } else {
            row.right() - id_width - fixed
        };
        let mut place = |width: f32, height: f32| {
            let at = pos2(x, row.center().y - height / 2.);
            x += width + GAP;
            Rect::from_min_size(at, vec2(width, height))
        };
        let part = |ui: &mut Ui, rect: Rect, name: &str, glyph: &str, value: &str| {
            let response = ui.interact(rect, ui.scope_id().with(name), Sense::click());
            response.widget_info(|| WidgetInfo::labeled(Role::Button, true, name));
            let color = state(ui, &response).1(t.foreground);
            let side = if value.is_empty() { 0. } else { 4. };
            let center = pos2(rect.left() + 4. + 12., rect.center().y);
            icon_at(ui, center, glyph, 24., color);
            let line = Line {
                width: rect.width() - 32. - side,
                color,
                ..line
            };
            let galley = line.galley(ui, value);
            let at = pos2(rect.left() + 32., rect.center().y - galley.rect.center().y);
            ui.painter().galley(at, galley, color);
            focus(ui, &response, rect, 6.);
            response.on_hover_cursor(CursorIcon::PointingHand)
        };
        let name = format!("DOC ID {id}");
        let rect = place(id_width, 32.);
        if part(ui, rect, "Copy document ID", icon::LINK, &name).clicked() {
            ui.ctx().copy_text(id.clone());
            copied(self, "ID");
        }
        let rect = place(copy, 32.);
        if part(ui, rect, "Copy document state", icon::CURLY_BRACKETS, "").clicked() {
            let state = serde_json::to_string_pretty(&doc.state).unwrap_or_default();
            ui.ctx().copy_text(state);
            copied(self, "state");
        }
        // Connect has a button without an effect here.
        let rect = place(branch_width, 32.);
        let response = ui.interact(rect, ui.scope_id().with("branch"), Sense::hover());
        response.widget_info(|| WidgetInfo::labeled(Role::Label, true, &branch));
        let center = pos2(rect.left() + 16., rect.center().y);
        icon_at(ui, center, icon::BRANCH, 24., t.foreground);
        let galley = line.galley(ui, &branch);
        let at = pos2(rect.left() + 32., rect.center().y - galley.rect.center().y);
        ui.painter().galley(at, galley, t.foreground);
        let rect = place(select, 34.);
        if let Some(i) = scope_select(ui, rect, &scope_name(&history.scope), &names)
            && scopes[i] != history.scope
        {
            history.select(scopes[i].clone());
            ui.ctx().request_repaint();
        }
        !leave
    }
    fn history_body(&mut self, ui: &mut Ui, history: &mut Revisions) {
        let t = Tokens::of(ui);
        let pages = history.pages.count(history.length);
        let several = pages > 1;
        let mut wanted = None;
        if several {
            wanted = pagination(ui, "top", history.page, pages);
        } else {
            ui.add_space(48.);
        }
        ui.add_space(16.);
        let inner = ui.available_width() - 32.;
        let column = inner.min(COLUMN);
        let left = ui.cursor().left() + 16. + (inner - column) / 2.;
        ui.add_space(16.);
        if let Some(error) = &history.error {
            let error = format!("Could not load the rest of the history: {error}");
            ui.horizontal(|ui| {
                ui.add_space(left - ui.cursor().left());
                ui.set_width(column);
                ui.add(Label::new(text(error, 12., t.destructive)).wrap());
            });
            ui.add_space(8.);
            // Connect has no way to try it again on the page.
            ui.horizontal(|ui| {
                ui.add_space(left - ui.cursor().left());
                if secondary(ui, "Try again").clicked() {
                    wanted = Some(history.wanted);
                }
            });
            ui.add_space(8.);
        }
        let slow = history.task.as_ref().filter(|task| {
            let wait = Duration::from_millis(250);
            let waited = task.since.elapsed();
            if waited < wait {
                ui.ctx().request_repaint_after(wait - waited);
            }
            waited >= wait
        });
        if let Some(task) = slow {
            ui.add_space(160.);
            let loaded = task.loaded.load(Relaxed);
            ui.vertical_centered(|ui| {
                let title = text("Loading operations…", 16., t.foreground);
                ui.label(title.line_height(Some(24.)));
                ui.add_space(160.);
                if loaded > 0 {
                    muted(ui, format!("{loaded} loaded so far"));
                    ui.ctx().request_repaint_after(Duration::from_millis(100));
                }
            });
        } else if history.rows.is_empty() {
            if history.task.is_none() && history.error.is_none() {
                ui.add_space(160.);
                ui.vertical_centered(|ui| {
                    let nothing = "This document has no recorded operations yet.";
                    ui.label(text(nothing, 16., t.foreground).line_height(Some(24.)));
                });
                ui.add_space(160.);
            }
        } else {
            let place =
                Rect::from_min_size(pos2(left, ui.cursor().top()), vec2(column, f32::INFINITY));
            ui.scope_builder(UiBuilder::new().max_rect(place), |ui| {
                self.timeline_rows(ui, history);
            });
        }
        ui.add_space(16.);
        if several {
            wanted = pagination(ui, "bottom", history.page, pages).or(wanted);
        }
        if let Some(page) = wanted {
            history.go(&self.session, ui.ctx(), page);
        }
    }
    fn timeline_rows(&mut self, ui: &mut Ui, history: &mut Revisions) {
        let t = Tokens::of(ui);
        let avatar = self.assets.get(ui.ctx(), Asset::Avatar).id();
        let narrow = ui.available_width() < NARROW;
        let heights = history.rows.iter().map(|row| row.height(narrow));
        let heights: Vec<f32> = heights.collect();
        let whole = heights.iter().sum::<f32>() + GAP * (heights.len() - 1) as f32;
        let high = ui.ctx().content_rect().height() * 0.7;
        ScrollArea::vertical()
            .id_salt(("timeline", &history.scope, history.page))
            .max_height(high.max(200.))
            .auto_shrink([false, true])
            .show(ui, |ui| {
                let size = vec2(ui.available_width(), whole);
                let (list, _) = ui.allocate_exact_size(size, Sense::hover());
                if !ui.visuals().dark_mode {
                    let line = Stroke::new(1., t.border);
                    ui.painter().vline(list.left() + 8.5, list.y_range(), line);
                }
                // The line takes one pixel from the rows.
                let start = if ui.visuals().dark_mode { 24. } else { 25. };
                // The rows have their own places and take no more room.
                let ui = &mut ui.new_child(UiBuilder::new().max_rect(list));
                let seen = ui.clip_rect().translate(-list.min.to_vec2()).y_range();
                let (rows, above) = visible(&heights, GAP, seen);
                let mut top = list.top() + above;
                for i in rows {
                    let rect = Rect::from_min_max(
                        pos2(list.left() + start, top),
                        pos2(list.right(), top + heights[i]),
                    );
                    top += heights[i] + GAP;
                    let at = (&history.scope, history.page, i);
                    let opened = ui.push_id(at, |ui| match &history.rows[i] {
                        Row::Day(name) => {
                            day(ui, rect, name);
                            None
                        }
                        Row::Skip(name) => {
                            skip(ui, rect, name);
                            None
                        }
                        Row::Revision(it) => {
                            row(ui, rect, it, avatar, narrow, history.details.as_ref())
                        }
                    });
                    if let Some(change) = opened.inner {
                        history.details = change;
                    }
                }
            });
    }
}
fn scope_name(scope: &str) -> String {
    let mut chars = scope.chars();
    let first = chars.next().map(|c| c.to_uppercase().to_string());
    format!("{}{} Scope", first.unwrap_or_default(), chars.as_str())
}
/// The list of the scopes. Connect shows it over the page.
fn scope_select(ui: &mut Ui, rect: Rect, name: &str, names: &[String]) -> Option<usize> {
    let t = Tokens::of(ui);
    let response = ui.interact(rect, ui.scope_id().with("scopes"), Sense::click());
    response.widget_info(|| WidgetInfo::labeled(Role::ComboBox, true, format!("Scope: {name}")));
    let edge = Stroke::new(1., t.border);
    ui.painter()
        .rect(rect, 6., t.background, edge, StrokeKind::Inside);
    let line = Line::new(12., 400., t.muted_foreground);
    let write = |ui: &Ui, rect: Rect, name: &str| {
        let galley = line.galley(ui, name);
        let at = pos2(rect.left() + 13., rect.center().y - galley.rect.center().y);
        ui.painter().galley(at, galley, t.muted_foreground);
    };
    write(ui, rect, name);
    let open = Popup::is_id_open(ui.ctx(), Popup::default_response_id(&response));
    let arrow = if open {
        icon::CHEVRON_DOWN
    } else {
        icon::CHEVRON_RIGHT
    };
    let at = pos2(rect.right() - 22., rect.center().y);
    // Connect gives it 24 px, but the row has no room for them.
    icon_at(ui, at, arrow, 19.5, t.muted_foreground);
    focus(ui, &response, rect, 6.);
    let mut chosen = None;
    Popup::menu(&response)
        .frame(Frame::NONE)
        .gap(-1.)
        .show(|ui| {
            raised(ui, t.background, None, 6., &[], |ui| {
                ui.spacing_mut().item_spacing = Vec2::ZERO;
                for (i, other) in names.iter().enumerate().filter(|(_, other)| *other != name) {
                    let width = line.galley(ui, other).size().x + 25.;
                    let size = vec2(width.max(rect.width()), 32.);
                    let (place, item) = ui.allocate_exact_size(size, Sense::click());
                    item.widget_info(|| WidgetInfo::labeled(Role::MenuItem, true, other));
                    if item.hovered() || item.has_focus() {
                        ui.painter().rect_filled(place, 0., t.muted);
                    }
                    write(ui, place, other);
                    if item.on_hover_cursor(CursorIcon::PointingHand).clicked() {
                        chosen = Some(i);
                        ui.close();
                    }
                }
            });
        });
    response.on_hover_cursor(CursorIcon::PointingHand);
    chosen
}
/// The buttons for the pages. The answer is the page that the person wants.
fn pagination(ui: &mut Ui, salt: &str, page: usize, pages: usize) -> Option<usize> {
    let t = Tokens::of(ui);
    let mut wanted = None;
    let mut button = |ui: &mut Ui, face: &str, name: &str, to: Option<usize>, active: bool| {
        let line = Line {
            icon: 16.,
            ..Line::new(12., 500., t.foreground)
        };
        let galley = line.galley(ui, face);
        let width = (galley.size().x + 24.).max(32.);
        let (rect, response) = ui.allocate_exact_size(vec2(width, 32.), Sense::click());
        response.widget_info(|| WidgetInfo::selected(Role::Button, ui.is_enabled(), active, name));
        let (mut painter, color) = state(ui, &response);
        if to.is_none() && !active {
            painter.set_opacity(t.disabled);
        }
        if active {
            let edge = Stroke::new(1., t.border);
            painter.rect_stroke(rect, 6., edge, StrokeKind::Inside);
        }
        let at = rect.center() - galley.rect.center().to_vec2();
        painter.galley_with_override_text_color(at, galley, color(t.foreground));
        focus(ui, &response, rect, 6.);
        if response.on_hover_cursor(CursorIcon::PointingHand).clicked() && to.is_some() {
            wanted = to;
        }
    };
    ui.push_id(salt, |ui| {
        ui.add_space(16.);
        ui.with_layout(Layout::right_to_left(Align::Min), |ui| {
            ui.set_height(32.);
            ui.spacing_mut().item_spacing.x = 4.;
            let next = (page + 1 < pages).then_some(page + 1);
            // The task finds the true end.
            let last = next.map(|_| usize::MAX);
            let shown = numbers(page, pages);
            ui.add_enabled_ui(last.is_some(), |ui| {
                button(ui, "Last Page", "Last page", last, false);
                let face = format!("Next{}", icon::CHEVRON_RIGHT);
                button(ui, &face, "Next page", next, false);
            });
            if shown.end < pages {
                dots(ui);
            }
            for i in shown.clone().rev() {
                let number = (i + 1).to_string();
                let to = (i != page).then_some(i);
                button(ui, &number, &format!("Page {number}"), to, i == page);
            }
            if shown.start > 0 {
                dots(ui);
            }
            let before = page.checked_sub(1);
            ui.add_enabled_ui(before.is_some(), |ui| {
                let face = format!("{} Previous", icon::CHEVRON_LEFT);
                button(ui, &face, "Previous page", before, false);
                button(ui, "First Page", "First page", before.map(|_| 0), false);
            });
        });
    });
    wanted
}
fn dots(ui: &mut Ui) {
    let t = Tokens::of(ui);
    let galley = Line::new(12., 400., t.foreground).galley(ui, "...");
    let size = vec2(galley.size().x + 16., 32.);
    let (rect, _) = ui.allocate_exact_size(size, Sense::hover());
    let at = rect.center() - galley.rect.center().to_vec2();
    ui.painter().galley(at, galley, t.foreground);
}
fn day(ui: &mut Ui, rect: Rect, name: &str) {
    let t = Tokens::of(ui);
    let rect = rect.with_min_x(rect.left() - 24.);
    ui.painter().rect_filled(rect, 0., t.background);
    let ring = rect.left_center() + vec2(8., 0.);
    icon_at(ui, ring, icon::RING, 16., t.foreground);
    let galley = Line::new(12., 400., t.foreground).galley(ui, name);
    let at = rect.left_center() + vec2(20., -galley.rect.center().y);
    ui.painter().galley(at, galley, t.foreground);
    let response = ui.interact(rect, ui.scope_id().with("day"), Sense::hover());
    response.widget_info(|| WidgetInfo::labeled(Role::Label, true, name));
}
fn skip(ui: &mut Ui, rect: Rect, name: &str) {
    let t = Tokens::of(ui);
    let galley = Line::new(12., 400., t.foreground).galley(ui, name);
    let half = galley.size().x / 2.;
    let center = rect.center();
    let line = Stroke::new(1., t.muted);
    let (left, right) = (center.x - half - 12., center.x + half + 12.);
    ui.painter()
        .hline(Rangef::new(rect.left(), left), center.y, line);
    ui.painter()
        .hline(Rangef::new(right, rect.right()), center.y, line);
    let at = center - galley.rect.center().to_vec2();
    ui.painter().galley(at, galley, t.foreground);
    let response = ui.interact(rect, ui.scope_id().with("skip"), Sense::hover());
    response.widget_info(|| WidgetInfo::labeled(Role::Label, true, name));
}
/// One operation. The answer is the change of the details, if there is one.
fn row(
    ui: &mut Ui,
    rect: Rect,
    it: &Revision,
    avatar: TextureId,
    narrow: bool,
    open: Option<&Details>,
) -> Option<Option<Details>> {
    let t = Tokens::of(ui);
    let edge = Stroke::new(1., t.border);
    // Connect reserves two more pixels than its box needs.
    let rect = rect.with_max_y(rect.bottom() - 2.);
    ui.painter()
        .rect(rect, 12., t.background, edge, StrokeKind::Inside);
    let mut change = None;
    let mut trigger = |ui: &mut Ui, at: Trigger, value: &dyn Fn() -> Value| {
        let id = ui.scope_id().with(&at.name);
        let response = ui.interact(at.rect, id, Sense::click());
        response.widget_info(|| WidgetInfo::labeled(Role::Button, true, &at.name));
        focus(ui, &response, at.rect, 6.);
        let this = open.filter(|open| open.of == id);
        // A key or a screen reader. The pointer opens them without a click.
        let pressed = response.clicked() && !response.clicked_by(PointerButton::Primary);
        if pressed {
            response.request_focus();
        }
        if pressed && this.is_some_and(|this| this.keyboard) {
            change = Some(None);
        } else if pressed || (response.hovered() && this.is_none()) {
            change = Some(Some(Details {
                of: id,
                trigger: at.rect,
                value: value(),
                open: at.open,
                tree: Tree::in_order(ORDER),
                keyboard: pressed,
            }));
        }
        response.on_hover_cursor(CursorIcon::PointingHand);
    };
    let inner = rect.shrink2(vec2(17., 0.));
    let line = Line::new(12., 400., t.foreground);
    let first = rect.top() + 22.;
    // A narrow row has three lines: what, who and when, and the result.
    let (middle, second) = match narrow {
        true => (first + 30., first + 60.),
        false => (first, first),
    };

    // The badges at the right.
    let (words, color, glyph) = match &it.error {
        Some(error) => (format!("Error: {error}"), t.destructive, icon::EXCLAMATION),
        None => ("No errors".to_owned(), t.success, icon::CHECK),
    };
    let badge = Line {
        color,
        // Connect cuts it at 144 px, with its margins and the icon.
        width: if it.error.is_some() { 144. - 34. } else { 200. },
        ..line
    };
    let galley = badge.galley(ui, &words);
    let width = galley.size().x + 34.;
    let mut right = if narrow {
        inner.left() + width
    } else {
        inner.right()
    };
    let place = Rect::from_min_max(pos2(right - width, second - 13.), pos2(right, second + 13.));
    ui.painter()
        .rect(place, 8., t.background, edge, StrokeKind::Inside);
    icon_at(ui, pos2(place.left() + 17., second), glyph, 16., color);
    let at = pos2(place.left() + 25., second - galley.rect.center().y);
    ui.painter().galley(at, galley, color);
    if let Some(error) = &it.error {
        let at = Trigger {
            rect: place,
            name: words,
            open: 9,
        };
        trigger(ui, at, &|| json!([error]));
    } else {
        let response = ui.interact(place, ui.scope_id().with("result"), Sense::hover());
        response.widget_info(|| WidgetInfo::labeled(Role::Label, true, &words));
    }
    right -= width + 4.;
    let mut left_end = right;
    if !it.signatures.is_empty() {
        let all = it.signatures.len();
        let noun = if all == 1 { "signature" } else { "signatures" };
        let words = format!("{}/{all} {noun} verified", it.verified);
        let color = match it.verified {
            0 => t.destructive,
            n if n == all => t.success,
            _ => t.warning,
        };
        let galley = Line { color, ..line }.galley(ui, &words);
        let width = galley.size().x + 38.;
        let left = if narrow {
            place.right() + 4.
        } else {
            right - width
        };
        let place = Rect::from_min_size(pos2(left, second - 13.), vec2(width, 26.));
        ui.painter()
            .rect(place, 8., t.background, edge, StrokeKind::Inside);
        let at = pos2(place.left() + 9., second - galley.rect.center().y);
        ui.painter().galley(at, galley, color);
        let info = pos2(place.right() - 17., second);
        icon_at(ui, info, icon::INFO_SQUARE, 16., t.foreground);
        let at = Trigger {
            rect: place,
            name: words,
            open: 1,
        };
        trigger(ui, at, &|| json!(it.signatures));
        left_end = left - 8.;
    }
    let end = if narrow { inner.right() } else { left_end };

    // What happened, at the left.
    let mut x = inner.left();
    let word = |ui: &Ui, x: f32, y: f32, value: &str, line: Line| {
        let galley = line.galley(ui, value);
        let width = galley.size().x;
        let at = pos2(x, y - galley.rect.center().y);
        ui.painter().galley(at, galley, line.color);
        width
    };
    let width = word(ui, x, first, &format!("Revision {}.", it.number), line) + 22.;
    let dots = pos2(x + width - 7., first);
    icon_at(ui, dots, icon::ELLIPSIS, 14., t.foreground);
    let at = Trigger {
        rect: Rect::from_min_size(pos2(x, first - 8.), vec2(width, 16.)),
        name: format!("Details of revision {}", it.number),
        open: 9,
    };
    trigger(ui, at, &|| it.about.clone());
    x += width + 8.;
    let kind = Line {
        width: (end - x - 24.).clamp(24., 320.),
        ..line
    };
    let width = word(ui, x, first, &it.kind, kind) + 24.;
    icon_at(
        ui,
        pos2(x + width - 8., first),
        icon::BRACES,
        16.,
        t.foreground,
    );
    let at = Trigger {
        rect: Rect::from_min_size(pos2(x, first - 8.), vec2(width, 16.)),
        name: format!("Input of {}", it.kind),
        open: 9,
    };
    trigger(ui, at, &|| it.input.clone());
    x += width + 8.;
    if narrow {
        x = inner.left();
    }
    if let Some(address) = &it.address {
        let value = short(address);
        let line = Line {
            color: t.muted_foreground,
            ..line
        };
        let galley = line.galley(ui, &value);
        let size = vec2(galley.size().x + 26., 24.);
        let place = Rect::from_min_size(pos2(x, middle - 12.), size);
        if place.right() <= end {
            ui.painter().rect_filled(place, 8., t.muted);
            let picture = Rect::from_center_size(pos2(x + 11., middle), vec2(14., 14.));
            let uv = Rect::from_min_max(Pos2::ZERO, pos2(1., 1.));
            ui.painter().image(avatar, picture, uv, Color32::WHITE);
            let at = pos2(x + 22., middle - galley.rect.center().y);
            ui.painter().galley(at, galley, line.color);
            let at = Trigger {
                rect: place,
                name: format!("Address {value}"),
                open: 9,
            };
            trigger(ui, at, &|| json!({ "address": address }));
            x += size.x + 8.;
        }
    }
    let width = line.galley(ui, &it.time).size().x;
    if x + width <= end {
        // Connect has it 1.5 px below the others.
        word(ui, x, middle + 1.5, &it.time, line);
        let at = Trigger {
            rect: Rect::from_min_size(pos2(x, middle - 12.), vec2(width, 24.)),
            name: it.time.clone(),
            open: 9,
        };
        trigger(ui, at, &|| it.times.clone());
    }
    change
}
/// `code-popover` of Connect: it covers the end of what it is about, and it
/// closes when the pointer leaves it.
fn details(ui: &mut Ui, history: &mut Revisions) {
    let Some(open) = &mut history.details else {
        return;
    };
    let ctx = ui.ctx().clone();
    let window = ctx.content_rect().shrink(24.);
    let t = Tokens::of(ui);
    let mut most = window.size() - vec2(18., 18.);
    most.y = most.y.max(60.);
    let stamp = open.of.value();
    let mut measure = ui.new_child(UiBuilder::new().max_rect(Rect::from_min_size(
        window.min,
        vec2(most.x.min(620.), most.y),
    )));
    measure.set_invisible();
    let Details { tree, value, .. } = open;
    let room = most.x.min(620.);
    let size = tree.size(&measure, Face::Code, stamp, value, open.open, room);
    // The view makes its lines for the most room, and the box is not wider
    // than they are.
    let shown = vec2(size.x.min(room), size.y.min(most.y));
    let outer = shown + vec2(18., 18.);
    let left = (open.trigger.center().x - outer.x / 2.)
        .min(window.right() - outer.x)
        .max(window.left());
    let under = open.trigger.bottom() - 28.;
    let top = if under + outer.y <= window.bottom() {
        under
    } else {
        (open.trigger.top() + 28. - outer.y).max(window.top())
    };
    let place = Rect::from_min_size(pos2(left, top), outer);
    let area = Area::new(Id::unique("revision-details"))
        .order(Order::Foreground)
        .constrain(false)
        .fixed_pos(place.min);
    area.show(&ctx, |ui| {
        raised(ui, t.popover, Some(t.border), 8., TOOLTIP, |ui| {
            Frame::new().inner_margin(9).show(ui, |ui| {
                ui.set_width(shown.x);
                ScrollArea::vertical()
                    .max_height(shown.y)
                    .auto_shrink([false, true])
                    .show(ui, |ui| {
                        tree.show(ui, Face::Code, stamp, value, open.open, room)
                    });
            });
        });
    });
    let leaves = if open.keyboard {
        ctx.memory(|memory| memory.focused()).is_none()
    } else {
        let at = ctx.input(|i| i.pointer.latest_pos());
        !at.is_some_and(|at| place.contains(at) || open.trigger.contains(at))
    };
    if leaves {
        history.details = None;
        ctx.request_repaint();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::watched::Watched;
    use crate::workspace::Workspace;
    use ph_runtime::{Builder, Config};
    use ph_sdk::Action;

    async fn history(operations: usize) -> Result<(Arc<Watched>, Workspace, DocumentKey)> {
        let store = Watched::new(Arc::new(ph_store::MemoryStore::default()));
        let builder = Builder::new(Config::in_memory()).store(store.clone());
        let mut ws = Workspace::open(builder.open().await?).await?;
        crate::measure::fill_history(&mut ws, operations).await?;
        let key = ws.prefs.selected.clone().unwrap();
        Ok((store, ws, key))
    }
    async fn page(ws: &Workspace, key: &DocumentKey, pages: &Pages, page: usize) -> Result<Read> {
        let view = ws.runtime.client.read();
        read(
            &view,
            key,
            GLOBAL,
            pages.clone(),
            page,
            &AtomicUsize::new(0),
        )
        .await
    }
    fn numbers_of(read: &Read) -> Vec<u32> {
        let rows = read.rows.iter();
        let revisions = rows.filter_map(|row| match row {
            Row::Revision(it) => Some(it.number),
            _ => None,
        });
        revisions.collect()
    }

    /// The first page of a long history costs as much as the one of a short
    /// history, and so does each other page that has a known place.
    #[tokio::test]
    async fn a_page_reads_the_same_in_a_history_of_20_000_operations() -> Result<()> {
        let mut costs = vec![];
        for operations in [500, 20_000] {
            let (store, ws, key) = history(operations).await?;
            store.take();
            let first = page(&ws, &key, &Pages::default(), 0).await?;
            costs.push(store.take().read);
            let last = u32::try_from(operations)?;
            let all: Vec<u32> = (0..100).map(|i| last - i).collect();
            assert_eq!(numbers_of(&first), all);
            assert_eq!(first.pages.count(last), operations / PAGE);
            let second = page(&ws, &key, &first.pages, 1).await?;
            costs.push(store.take().read);
            assert_eq!(numbers_of(&second)[0], last - 100);
            // The way to the oldest page keeps only the starts.
            let end = page(&ws, &key, &second.pages, usize::MAX).await?;
            assert_eq!(end.page, operations / PAGE - 1);
            assert_eq!(numbers_of(&end).last(), Some(&1));
            store.take();
            let middle = page(&ws, &key, &end.pages, end.page / 2).await?;
            costs.push(store.take().read);
            assert_eq!(middle.rows.len(), PAGE + 1);
            ws.close().await?;
        }
        assert_eq!(costs[..3], costs[3..]);
        assert!(costs.iter().all(|cost| *cost < 2 * PAGE), "{costs:?}");
        Ok(())
    }

    #[tokio::test]
    async fn a_row_tells_who_signed_it_and_what_went_wrong() -> Result<()> {
        let (_, ws, key) = history(1).await?;
        let client = &ws.runtime.client;
        let missing = Action::new("COMPLETE_TASK", json!({"id": "none"}));
        client
            .execute(&key, vec![missing])
            .await?
            .readable()
            .await?;
        client.undo(&key, GLOBAL).await?;
        let read = page(&ws, &key, &Pages::default(), 0).await?;
        let Row::Day(day) = &read.rows[0] else {
            panic!("no day");
        };
        assert!(day.starts_with("Changes on "));
        let rows: Vec<_> = read.rows.iter().collect();
        let failed = rows.iter().find_map(|row| match row {
            Row::Revision(it) if it.kind == "COMPLETE_TASK" => Some(it),
            _ => None,
        });
        let failed = failed.unwrap();
        assert!(failed.error.is_some());
        assert_eq!((failed.verified, failed.signatures.len()), (1, 1));
        let detail = &failed.signatures[0];
        let did = detail["signerAddress"].as_str().unwrap();
        assert!(did.starts_with("did:key:z"), "{detail}");
        assert!(detail["hash"].as_str().unwrap().starts_with("v2:"));
        // Another input does not have this signature.
        let view = client.read();
        let found = view.scope_operations(&key, GLOBAL, None, 10).await?;
        let mut action = found.items.last().unwrap().action.clone();
        action.input = json!({"goal": "Another one"});
        let (details, verified) = signatures(&key, &action);
        assert_eq!(verified, 0);
        assert_eq!(details[0]["isVerified"], false);
        assert!(details[0]["reason"].is_string());
        ws.close().await
    }

    #[test]
    fn a_skip_names_the_revisions_that_connect_names() -> Result<()> {
        let key = DocumentKey::new("document", "main");
        let op = |index, skip| {
            serde_json::from_value::<Operation>(json!({
                "id": format!("{index}"), "index": index, "skip": skip, "hash": "",
                "timestampUtcMs": "2026-01-02T03:04:05.000Z",
                "action": {"id": "a", "type": "SET_GOAL", "scope": "global", "input": {},
                    "timestampUtcMs": "2026-01-02T03:04:05.000Z"},
            }))
        };
        let rows = rows_of(&key, vec![op(9, 3)?, op(5, 1)?, op(3, 0)?]);
        let texts: Vec<_> = rows
            .iter()
            .filter_map(|row| match row {
                Row::Day(text) | Row::Skip(text) => Some(text.as_str()),
                Row::Revision(_) => None,
            })
            .collect();
        let expected = [
            "Changes on Jan 02, 2026",
            "[Skipped Revision 9 - 7]",
            "[Skipped Revision 5]",
        ];
        assert_eq!(texts, expected);
        let Row::Revision(it) = &rows[1] else {
            panic!("no revision");
        };
        assert_eq!(it.time, "committed at 03:04 UTC");
        assert_eq!(
            it.times["timestampFormatted"],
            "Fri, 02 Jan 2026 03:04:05 UTC"
        );
        assert_eq!(it.address, None);
        Ok(())
    }

    #[test]
    fn the_list_adds_only_the_rows_in_the_window() {
        let heights = [10.; 1000];
        let seen = |from, to| visible(&heights, 0., Rangef::new(from, to));
        assert_eq!(seen(0., 25.), (0..3, 0.));
        assert_eq!(seen(5005., 5025.), (500..503, 5000.));
        assert_eq!(seen(20_000., 20_100.), (0..0, 0.));
        assert_eq!(visible(&heights, 8., Rangef::new(100., 110.)), (5..7, 90.));
        assert_eq!(visible(&[], 0., Rangef::new(0., 25.)), (0..0, 0.));
    }

    #[test]
    fn three_numbers_are_next_to_the_page() {
        assert_eq!(numbers(0, 200), 0..3);
        assert_eq!(numbers(1, 200), 0..3);
        assert_eq!(numbers(100, 200), 99..102);
        assert_eq!(numbers(199, 200), 197..200);
        assert_eq!(numbers(1, 2), 0..2);
    }
}
