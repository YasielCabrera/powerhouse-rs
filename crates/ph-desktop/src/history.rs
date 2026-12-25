//! The history of the open document, with the newest operation first. The
//! window has one page of it, and reads an older page when the person gets to
//! the end of the list.
use crate::{Session, egui::*, icons as icon, theme::*, workspace::Snapshot};
use ph_sdk::{
    DocumentKey,
    reactor::{Older, Operation, Recent},
};
use std::{ops::Range, sync::mpsc};

/// How many operations one read gives.
pub(crate) const PAGE: usize = 50;

#[derive(Default)]
pub(crate) struct History {
    document: Option<DocumentKey>,
    /// How many operations the document has stored, with the replaced ones.
    stored: u64,
    rows: Vec<Operation>,
    older: Option<Older>,
    /// The page that a task reads now.
    next: Option<mpsc::Receiver<anyhow::Result<Recent>>>,
    error: Option<String>,
}
impl History {
    /// Show the history of this snapshot. The older pages stay if all that is
    /// new came after them.
    pub fn follow(&mut self, data: &Snapshot) {
        let document = data.selected.as_ref().map(|doc| doc.key());
        let stored = data.selected.as_ref().map_or(0, stored);
        let newest = &data.operations;
        if document == self.document {
            let new = usize::try_from(stored.saturating_sub(self.stored)).unwrap_or(usize::MAX);
            let known = newest.get(new..).unwrap_or_default();
            let same = |(a, b): (&Operation, &Operation)| {
                a.id == b.id && a.index == b.index && a.action.scope == b.action.scope
            };
            if stored >= self.stored
                && !known.is_empty()
                && known.len() <= self.rows.len()
                && known.iter().zip(&self.rows).all(same)
            {
                self.rows.splice(..0, newest[..new].iter().cloned());
                self.stored = stored;
                return;
            }
        }
        *self = Self {
            document,
            stored,
            rows: newest.clone(),
            older: data.older.clone(),
            ..Default::default()
        };
    }
    fn read_older(&mut self, session: &Session, ctx: &Context) {
        if let Some(next) = &self.next {
            let Ok(page) = next.try_recv() else { return };
            self.next = None;
            match page {
                Ok(page) => {
                    self.rows.extend(page.items);
                    self.older = page.older;
                }
                Err(error) => self.error = Some(error.to_string()),
            }
            return;
        }
        let (Some(key), Some(older)) = (&self.document, &self.older) else {
            return;
        };
        if self.error.is_some() {
            return;
        }
        let (sender, page) = mpsc::channel();
        self.next = Some(page);
        let view = session.client.read();
        let (key, older, ctx) = (key.clone(), older.clone(), ctx.clone());
        session.executor.spawn(async move {
            let page = view.recent_operations(&key, Some(&older), PAGE).await;
            let _ = sender.send(page);
            ctx.request_repaint();
        });
    }
    /// The list in its own scroll area.
    pub fn show(&mut self, ui: &mut Ui, session: &Session, data: &Snapshot) {
        let t = Tokens::of(ui);
        ui.horizontal(|ui| {
            ui.label(weighted("Activity", 16., 600., t.foreground));
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                let more = if self.older.is_some() { "+" } else { "" };
                pill(ui, &format!("{}{more}", self.rows.len()));
            });
        });
        ui.add_space(9.);
        let mut end = false;
        // The page around it can be a scroll area without an end.
        let height = ui.clip_rect().bottom() - ui.cursor().top();
        ScrollArea::vertical()
            .id_salt(("history", &self.document))
            .max_height(height.max(200.))
            .auto_shrink([false, false])
            .show(ui, |ui| {
                ui.spacing_mut().item_spacing.y = 0.;
                let heights: Vec<f32> = self.rows.iter().map(row_height).collect();
                let top = ui.cursor().top();
                let seen = ui.clip_rect().translate(vec2(0., -top)).y_range();
                let (rows, above, below) = visible(&heights, seen);
                ui.add_space(above);
                for op in &self.rows[rows] {
                    operation(ui, op);
                }
                ui.add_space(below);
                // Read the next page before the person sees the end.
                end = below < 600.;
                if self.older.is_some() && self.error.is_none() {
                    muted(ui, "Loading older operations…");
                }
                if let Some(error) = &self.error {
                    ui.label(text(error, 12., t.destructive));
                    if secondary(ui, "Try again").clicked() {
                        self.error = None;
                    }
                }
                divider(ui);
                ui.add_space(8.);
                if let Some(doc) = &data.selected {
                    label(ui, "Document ID");
                    let copy = format!("{} {}", terse(&doc.header.id), icon::COPY);
                    let copy = quiet(ui, copy, t.foreground).on_hover_text(&doc.header.id);
                    if copy.clicked() {
                        ui.ctx().copy_text(doc.header.id.clone());
                    }
                }
            });
        if end || self.next.is_some() {
            self.read_older(session, ui.ctx());
        }
    }
}
fn stored(doc: &ph_sdk::Document) -> u64 {
    doc.revisions
        .values()
        .map(|length| u64::from(*length))
        .sum()
}
/// The rows in this part of the list, and the space above and below them.
fn visible(heights: &[f32], seen: Rangef) -> (Range<usize>, f32, f32) {
    let mut y = 0.;
    let (mut first, mut last) = (heights.len(), 0);
    let (mut above, mut end) = (0., 0.);
    for (i, height) in heights.iter().enumerate() {
        if y + height >= seen.min && y <= seen.max {
            if first == heights.len() {
                (first, above) = (i, y);
            }
            (last, end) = (i + 1, y + height);
        }
        y += height;
    }
    if last == 0 {
        // The person sees only the space below the list.
        return (0..0, y, 0.);
    }
    (first..last, above, y - end)
}
/// What the operation is about, if its input says it.
fn subject(op: &Operation) -> Option<&str> {
    let input = &op.action.input;
    input.get("title").or_else(|| input.get("label"))?.as_str()
}
fn reason(op: &Operation) -> Option<&String> {
    op.error.as_ref().or(op.denied_reason.as_ref())
}
const TITLE: f32 = 20.;
const LINE: f32 = 18.;
const GAP: f32 = 12.;
/// Each row has a fixed height, so that the list can leave out the others.
fn row_height(op: &Operation) -> f32 {
    let lines = 1 + usize::from(subject(op).is_some()) + usize::from(reason(op).is_some());
    TITLE + lines as f32 * LINE + GAP
}
fn operation(ui: &mut Ui, op: &Operation) {
    let t = Tokens::of(ui);
    let kind = op.action.kind.replace('_', " ").to_lowercase();
    let mut chars = kind.chars();
    let title = chars
        .next()
        .map(|c| c.to_uppercase().collect::<String>() + chars.as_str())
        .unwrap_or_default();
    let color = if reason(op).is_some() {
        t.destructive
    } else if op.action.scope == "document" {
        t.muted_foreground
    } else {
        t.foreground
    };
    let (rect, _) =
        ui.allocate_exact_size(vec2(ui.available_width(), row_height(op)), Sense::hover());
    let glyph = if op.error.is_some() {
        icon::ERROR
    } else {
        icon::RING
    };
    icon_at(ui, rect.min + vec2(8., TITLE / 2.), glyph, 16., color);
    let mut line = Rect::from_min_size(rect.min + vec2(24., 0.), vec2(rect.width() - 24., TITLE));
    let mut put = |ui: &mut Ui, value: RichText, sense: Sense, next: f32| {
        let layout = Layout::left_to_right(Align::Center);
        let place = UiBuilder::new().max_rect(line).layout(layout);
        line = Rect::from_min_size(line.left_bottom(), vec2(line.width(), next));
        let label = Label::new(value).truncate().sense(sense);
        ui.scope_builder(place, |ui| ui.add(label)).inner
    };
    ui.push_id((&op.action.scope, op.index), |ui| {
        let title = put(ui, text(title, 14., t.foreground), Sense::click(), LINE);
        if title.clicked() {
            let copy = serde_json::to_string_pretty(op).unwrap_or_default();
            ui.ctx().copy_text(copy);
        }
        title.on_hover_text("Copy signed operation");
        if let Some(subject) = subject(op) {
            let value = text(subject, 12., t.muted_foreground);
            put(ui, value, Sense::hover(), LINE);
        }
        if let Some(reason) = reason(op) {
            let value = text(reason, 12., t.destructive);
            put(ui, value, Sense::hover(), LINE).on_hover_text(reason);
        }
        let place = format!("{}  ·  {}", op.action.scope, date(&op.timestamp_utc_ms));
        let value = text(place, 12., t.muted_foreground);
        put(ui, value, Sense::hover(), LINE);
    });
}

#[cfg(test)]
#[path = "../../ph-store/tests/common/watched.rs"]
mod watched;

#[cfg(test)]
mod tests {
    use super::{watched::Watched, *};
    use crate::workspace::{Command, Workspace};
    use anyhow::Result;
    use ph_runtime::{Builder, Config};
    use ph_sdk::{Action, Filter};
    use serde_json::json;

    fn goals(count: usize) -> Vec<Action> {
        let goal = |i| Action::new("SET_GOAL", json!({"goal": format!("Goal {i}")}));
        (0..count).map(goal).collect()
    }
    async fn open(store: std::sync::Arc<Watched>) -> Result<(Workspace, DocumentKey)> {
        let builder = Builder::new(Config::in_memory()).store(store);
        let mut ws = Workspace::open(builder.open().await?).await?;
        ws.demo().await?;
        let key = ws.prefs.selected.clone().unwrap();
        Ok((ws, key))
    }
    async fn edit(ws: &mut Workspace, key: &DocumentKey, count: usize) -> Result<()> {
        ws.apply(Command::Execute(key.clone(), goals(count))).await
    }

    /// Each edit makes a snapshot, so its cost must depend neither on the size
    /// of the workspace nor on the length of the history.
    #[tokio::test]
    async fn a_snapshot_after_an_edit_reads_the_same_in_a_large_workspace() -> Result<()> {
        let mut costs = vec![];
        for (documents, operations) in [(100, 120), (400, 120), (100, 2_000)] {
            let store = Watched::new(std::sync::Arc::new(ph_store::MemoryStore::default()));
            let (mut ws, key) = open(store.clone()).await?;
            let mut left = operations;
            while left > 0 {
                let next = left.min(100);
                edit(&mut ws, &key, next).await?;
                left -= next;
            }
            let client = ws.runtime.client.clone();
            let have = client.read().find(&Filter::default()).await?.len();
            for i in have..documents {
                let name = format!("Document {i}");
                client.create_named(ph_examples::LEDGER, &name).await?;
            }
            let mut events = ws.runtime.reactor().subscribe();
            let mut catalog = ws.catalog().await?;
            edit(&mut ws, &key, 1).await?;
            catalog.receive(&mut events);
            store.take();
            catalog.refresh(&client.read()).await?;
            let data = ws.show(&catalog).await?;
            assert_eq!(data.documents.len(), documents);
            assert_eq!(data.operations.len(), PAGE);
            assert_eq!(data.operations[0].action.input["goal"], "Goal 0");
            costs.push(store.take().read);
            ws.close().await?;
        }
        assert_eq!(costs, [costs[0]; 3]);
        assert!(costs[0] < 200, "{costs:?}");
        Ok(())
    }

    #[tokio::test]
    async fn the_oldest_operation_can_be_reached_while_new_ones_arrive() -> Result<()> {
        let store = Watched::new(std::sync::Arc::new(ph_store::MemoryStore::default()));
        let (mut ws, key) = open(store).await?;
        edit(&mut ws, &key, 100).await?;
        edit(&mut ws, &key, 30).await?;
        let mut history = History::default();
        history.follow(&ws.snapshot().await?);
        assert_eq!(history.rows.len(), PAGE);
        while let Some(older) = history.older.take() {
            let view = ws.runtime.client.read();
            let page = view.recent_operations(&key, Some(&older), PAGE).await?;
            history.rows.extend(page.items);
            history.older = page.older;
            edit(&mut ws, &key, 1).await?;
            history.follow(&ws.snapshot().await?);
        }
        assert_eq!(history.rows.last().unwrap().action.kind, "CREATE_DOCUMENT");
        let all = ws.runtime.client.read();
        let all = all.operations(&key, &Default::default()).await?;
        assert_eq!(history.rows.len(), all.len());
        // An exchange can put an operation between the others. Then the pages
        // start again.
        let mut data = ws.snapshot().await?;
        data.operations.swap(3, 4);
        history.follow(&data);
        assert_eq!(history.rows.len(), PAGE);
        assert!(history.older.is_some());
        ws.close().await
    }

    #[test]
    fn the_list_adds_only_the_rows_in_the_window() {
        let heights = [10.; 1000];
        assert_eq!(visible(&heights, Rangef::new(0., 25.)), (0..3, 0., 9970.));
        assert_eq!(
            visible(&heights, Rangef::new(5005., 5025.)),
            (500..503, 5000., 4970.)
        );
        assert_eq!(
            visible(&heights, Rangef::new(20_000., 20_100.)),
            (0..0, 10_000., 0.)
        );
        assert_eq!(visible(&[], Rangef::new(0., 25.)), (0..0, 0., 0.));
    }
}
