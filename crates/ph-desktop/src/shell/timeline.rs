//! `document-timeline` of Connect: the hours in which a document changed.
//! Connect has no data for it. Here a task counts the operations of each hour,
//! and the window keeps only these numbers.
use super::*;
use crate::theme::TOOLTIP;
use anyhow::Result;
use chrono::{DateTime, Timelike, Utc};
use ph_sdk::{GLOBAL, reactor::Operation};
use std::sync::mpsc;

const HEIGHT: f32 = 36.;
const STRIP: f32 = 25.;
const ITEM: f32 = 6.;

/// The changes of one hour.
#[derive(Clone, Debug, PartialEq)]
struct Hour {
    start: DateTime<Utc>,
    additions: usize,
    /// The operations that this hour took back.
    deletions: usize,
    /// The newest operation of the hour.
    last: u32,
}
type Answer<T> = (tokio::task::JoinHandle<()>, mpsc::Receiver<Result<T>>);

#[derive(Default)]
pub(super) struct Timeline {
    of: Option<DocumentKey>,
    /// The length of the global scope that the hours count.
    counted: Option<u32>,
    /// The start of the last count and the time that it took.
    began: Option<Instant>,
    took: Duration,
    /// None is a time without changes.
    hours: Vec<Option<Hour>>,
    counting: Option<Answer<Vec<Hour>>>,
    chosen: Option<Hour>,
    reading: Option<Answer<Option<Document>>>,
    past: Option<Result<Document, String>>,
}
fn stop<T>(answer: &mut Option<Answer<T>>) {
    if let Some((task, _)) = answer.take() {
        task.abort();
    }
}
fn end<T>(answer: &mut Option<Answer<T>>) -> Option<Result<T>> {
    let result = match answer.as_ref()?.1.try_recv() {
        Ok(result) => result,
        Err(mpsc::TryRecvError::Empty) => return None,
        Err(_) => Err(anyhow::anyhow!("the read stopped")),
    };
    *answer = None;
    Some(result)
}
impl Drop for Timeline {
    fn drop(&mut self) {
        stop(&mut self.counting);
        stop(&mut self.reading);
    }
}
fn start<T: Send + 'static>(
    session: &Session,
    ctx: &Context,
    work: impl Future<Output = Result<T>> + Send + 'static,
) -> Answer<T> {
    let (sender, result) = mpsc::channel();
    let ctx = ctx.clone();
    let task = session.executor.spawn(async move {
        let _ = sender.send(work.await);
        ctx.request_repaint();
    });
    (task, result)
}

const RETRACT: &str = "RETRACT";

/// The operations that a newer RETRACT names, with the place of its hour. A
/// redo takes back the RETRACT of an undo.
type Named = BTreeMap<String, usize>;

/// Add an older operation. The hours are in the order from the newest one.
fn count(hours: &mut Vec<Hour>, named: &mut Named, op: &Operation) {
    let time = ph_wire::parse_millis(&op.timestamp_utc_ms).ok();
    let Some(time) = time.and_then(DateTime::<Utc>::from_timestamp_millis) else {
        return;
    };
    let hour = time.with_minute(0).and_then(|time| time.with_second(0));
    let Some(start) = hour.and_then(|time| time.with_nanosecond(0)) else {
        return;
    };
    // The operations of another person can have an older time.
    if hours.last().is_none_or(|hour| hour.start != start) {
        hours.push(Hour {
            start,
            additions: 0,
            deletions: 0,
            last: op.index,
        });
    }
    let retracts = op.action.kind == RETRACT;
    let place = hours.len() - 1;
    let redo = named.remove(&op.action.id).filter(|_| retracts);
    if let Some(hour) = redo.and_then(|redo| hours.get_mut(redo)) {
        hour.deletions -= 1;
        hour.additions += 1;
    }
    let hour = &mut hours[place];
    hour.additions += usize::from(!retracts);
    hour.deletions += usize::from(retracts) + op.skip as usize;
    if let Some(target) = op.action.input["target"].as_str().filter(|_| retracts) {
        named.insert(target.into(), place);
    }
}
/// The hours from the oldest one, with a mark for a time without changes.
fn with_gaps(hours: Vec<Hour>) -> Vec<Option<Hour>> {
    let mut items: Vec<Option<Hour>> = vec![];
    for hour in hours.into_iter().rev() {
        let before = items.last().and_then(Option::as_ref);
        let next =
            before.is_none_or(|before| hour.start - before.start <= chrono::TimeDelta::hours(1));
        if !next {
            items.push(None);
        }
        items.push(Some(hour));
    }
    items.push(None);
    items
}
/// Connect has five heights for a bar.
fn bar(changes: usize) -> f32 {
    match changes {
        0 => 1.,
        1 => 3.,
        2..=3 => 6.,
        4..=9 => 9.,
        _ => 12.,
    }
}

impl Timeline {
    /// The state that the person wants to see instead of the present one.
    pub fn past(&self) -> Option<Result<&Document, &str>> {
        self.chosen.as_ref()?;
        let past = self.past.as_ref();
        Some(past.map_or(Err("Loading the state…"), |past| match past {
            Ok(past) => Ok(past),
            Err(error) => Err(error),
        }))
    }
    fn follow(&mut self, session: &Session, ctx: &Context, doc: &Document) {
        let length = doc.revisions.get(GLOBAL).copied().unwrap_or_default();
        let key = doc.key();
        if self.of.as_ref() != Some(&key) {
            *self = Self::default();
            self.of = Some(key.clone());
        }
        if self.counting.is_none() && self.counted != Some(length) && self.rested(ctx) {
            self.counted = Some(length);
            self.began = Some(Instant::now());
            let view = session.client.read();
            self.counting = Some(start(session, ctx, async move {
                let mut hours = vec![];
                let mut named = Named::new();
                let mut below = None;
                loop {
                    let page = view.scope_operations(&key, GLOBAL, below, 1000).await?;
                    for op in &page.items {
                        count(&mut hours, &mut named, op);
                    }
                    below = page.below;
                    if below.is_none() {
                        return Ok(hours);
                    }
                }
            }));
        }
        if let Some(hours) = end(&mut self.counting) {
            self.took = self.began.map_or(Duration::ZERO, |began| began.elapsed());
            match hours {
                Ok(hours) => {
                    self.hours = with_gaps(hours);
                    self.choose_again(session, ctx);
                }
                Err(error) => tracing::warn!("cannot count the changes: {error:#}"),
            }
            if self.counted != Some(length) {
                ctx.request_repaint();
            }
        }
        if let Some(past) = end(&mut self.reading) {
            let missing = || "This state is not available".to_owned();
            self.past = Some(match past {
                Ok(past) => past.ok_or_else(missing),
                Err(error) => Err(format!("{error:#}")),
            });
        }
    }
    /// Whether it can count again. A count reads the whole history, so a
    /// document that changes all the time gets the most of the time for itself.
    fn rested(&self, ctx: &Context) -> bool {
        let Some(began) = self.began else { return true };
        let wait = (self.took * 10).saturating_sub(began.elapsed());
        if !wait.is_zero() {
            ctx.request_repaint_after(wait);
        }
        wait.is_zero()
    }
    /// The chosen hour can have other operations now.
    fn choose_again(&mut self, session: &Session, ctx: &Context) {
        let Some(chosen) = &self.chosen else { return };
        let mut hours = self.hours.iter().flatten();
        if hours.clone().any(|hour| hour == chosen) {
            return;
        }
        let next = hours.rfind(|hour| hour.start == chosen.start).cloned();
        // The state from before stays on the page until the read ends.
        let past = self.past.take().filter(|_| next.is_some());
        self.choose(session, ctx, next);
        self.past = past;
    }
    fn choose(&mut self, session: &Session, ctx: &Context, hour: Option<Hour>) {
        stop(&mut self.reading);
        self.past = None;
        self.chosen = hour;
        let (Some(hour), Some(key)) = (&self.chosen, &self.of) else {
            return;
        };
        let (view, key, index) = (session.client.read(), key.clone(), hour.last);
        self.reading = Some(start(session, ctx, async move {
            view.document_after(&key, GLOBAL, index).await
        }));
    }
    pub fn show(&mut self, ui: &mut Ui, session: &Session, doc: &Document) {
        self.follow(session, ui.ctx(), doc);
        let t = Tokens::of(ui);
        let chosen = self.hours.iter().position(|hour| {
            let hour = hour.as_ref();
            hour.is_some_and(|hour| self.chosen.as_ref() == Some(hour))
        });
        let mut press = None;
        let size = vec2(ui.available_width(), HEIGHT);
        let (whole, _) = ui.allocate_exact_size(size, Sense::hover());
        let strip = whole.with_min_y(whole.bottom() - STRIP);
        ui.painter().rect_filled(strip, 6., t.background);
        let inside = UiBuilder::new().max_rect(whole.shrink2(vec2(8., 0.)));
        ui.scope_builder(inside, |ui| {
            ScrollArea::horizontal()
                .id_salt(("timeline", &self.of))
                .scroll_bar_visibility(scroll_area::ScrollBarVisibility::AlwaysHidden)
                .stick_to_right(true)
                .auto_shrink([false, false])
                .show(ui, |ui| {
                    let width = ITEM * self.hours.len() as f32;
                    let size = vec2(width.max(ui.available_width()), HEIGHT);
                    let (list, _) = ui.allocate_exact_size(size, Sense::hover());
                    // A short list is at the right.
                    let list = list.with_min_x(list.right() - width);
                    let ui = &mut ui.new_child(UiBuilder::new().max_rect(list));
                    let seen = ui.clip_rect().translate(vec2(-list.left(), 0.));
                    let place = |x: f32| (x / ITEM).max(0.) as usize;
                    let last = (place(seen.right()) + 1).min(self.hours.len());
                    let first = place(seen.left()).min(last);
                    for (i, hour) in self.hours.iter().enumerate().take(last).skip(first) {
                        let left = list.left() + ITEM * i as f32;
                        let rect = Rect::from_min_size(pos2(left, strip.top()), vec2(ITEM, STRIP));
                        if chosen.is_some_and(|chosen| i >= chosen) {
                            let shade = t.info.gamma_multiply(0.1);
                            ui.painter().rect_filled(rect, 0., shade);
                        }
                        let clicked =
                            ui.push_id(i, |ui| item(ui, rect, hour.as_ref(), chosen == Some(i)));
                        if clicked.inner {
                            press = hour.clone();
                        }
                    }
                });
        });
        if press.is_some() {
            // A second click goes back to the present state.
            let next = press.filter(|hour| self.chosen.as_ref() != Some(hour));
            self.choose(session, ui.ctx(), next);
        }
    }
}
fn item(ui: &mut Ui, rect: Rect, hour: Option<&Hour>, chosen: bool) -> bool {
    let t = Tokens::of(ui);
    let center = rect.center();
    let Some(hour) = hour else {
        ui.painter().circle_filled(center, 1.5, t.muted_foreground);
        return false;
    };
    let line = |height: f32, up: bool, color: Color32| {
        let edge = if up { -height } else { height };
        let bar = Rect::from_two_pos(center - vec2(1., 0.), center + vec2(1., edge));
        ui.painter().rect_filled(bar, 1., color);
    };
    line(bar(hour.additions), true, t.success);
    line(bar(hour.deletions), false, t.destructive);
    if chosen {
        let blue = Color32::from_rgb(0x4e, 0xa9, 0xff);
        let top = pos2(center.x, rect.top() - 6.);
        icon_at(ui, top, icon::TIMELINE_CARET, 10., blue);
    }
    let response = ui.interact(rect, ui.scope_id().with("hour"), Sense::click());
    let time = hour.start.format("%H:%M, %d, %B").to_string();
    let changes = [
        time.clone(),
        format!("{} additions +", hour.additions),
        format!("{} deletions -", hour.deletions),
    ];
    response.widget_info(|| WidgetInfo::selected(Role::Button, true, chosen, changes.join(", ")));
    focus(ui, &response, rect, 2.);
    if response.hovered() || response.has_focus() {
        let mut tip = Tooltip::for_enabled(&response);
        tip.popup = tip
            .popup
            .align(RectAlign::BOTTOM)
            .gap(5.)
            .frame(Frame::NONE);
        tip.show(|ui| {
            raised(ui, t.primary, None, 6., TOOLTIP, |ui| {
                let frame = Frame::new().inner_margin(Margin::symmetric(12, 8));
                frame.show(ui, |ui| {
                    ui.spacing_mut().item_spacing.y = 0.;
                    let colors = [t.primary_foreground, t.success, t.destructive];
                    for (change, color) in changes.iter().zip(colors) {
                        ui.label(text(change, 12., color).line_height(Some(16.)));
                    }
                });
            });
        });
    }
    response.on_hover_cursor(CursorIcon::PointingHand).clicked()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn the_hours_count_what_came_and_what_went() -> Result<()> {
        let op = |index: u32, skip: u32, kind: &str, time: &str| {
            let target = index.saturating_sub(1).to_string();
            serde_json::from_value::<Operation>(json!({
                "id": format!("{index}"), "index": index, "skip": skip, "hash": "",
                "timestampUtcMs": format!("2026-01-02T{time}:00.000Z"),
                "action": {"id": format!("{index}"), "type": kind, "scope": "global",
                    "input": {"target": target},
                    "timestampUtcMs": "2026-01-02T03:04:05.000Z"},
            }))
        };
        let mut hours = vec![];
        let mut named = Named::new();
        for op in [
            op(7, 0, RETRACT, "09:40")?,
            op(6, 0, RETRACT, "09:30")?,
            op(5, 2, "SET_GOAL", "09:10")?,
            op(2, 0, "ADD_TASK", "04:59")?,
            op(1, 0, "ADD_TASK", "03:01")?,
            op(0, 0, "ADD_TASK", "03:00")?,
        ] {
            count(&mut hours, &mut named, &op);
        }
        let items = with_gaps(hours);
        let items = items.iter().map(|hour| {
            let hour = hour.as_ref()?;
            Some((hour.start.hour(), hour.additions, hour.deletions, hour.last))
        });
        let expected = [
            Some((3, 2, 0, 1)),
            Some((4, 1, 0, 2)),
            None,
            Some((9, 2, 3, 7)),
            None,
        ];
        assert_eq!(items.collect::<Vec<_>>(), expected);
        Ok(())
    }
}
