//! `remotes-inspector/`: the peers of this store, and what waits for them.
use super::*;
use ph_sync::{Channel, DeadLetter, Health, Hold, Remedy, Repair, Role as Side, SyncManager};
use ph_wire::Manifest;

/// A line of the list, without the documents of the channel.
struct Remote {
    role: Side,
    id: String,
    name: String,
    collection: String,
    filter: String,
    peer: String,
    exchanged: bool,
}
impl From<Channel> for Remote {
    fn from(ch: Channel) -> Self {
        let filter = &ch.filter;
        let mut parts = vec![];
        if !filter.branch.is_empty() {
            parts.push(format!("branch:{}", filter.branch));
        }
        for (values, name) in [(&filter.document_id, "doc"), (&filter.scope, "scope")] {
            if !values.is_empty() {
                parts.push(format!("{} {name}(s)", values.len()));
            }
        }
        if parts.is_empty() {
            parts.push("-".into());
        }
        Self {
            filter: parts.join(", "),
            peer: announced(&ch).0,
            exchanged: ch.last_exchange_at.is_some(),
            role: ch.role,
            id: ch.id,
            name: ch.name,
            collection: ch.collection_id,
        }
    }
}
/// What the peer said about itself, and whether that is all it ever says.
fn announced(ch: &Channel) -> (String, Option<&Manifest>) {
    match &ch.peer {
        Some(peer) => {
            let revision: String = peer.revision.chars().take(8).collect();
            (format!("Announced, revision {revision}"), Some(peer))
        }
        None if ch.last_exchange_at.is_none() => ("Not yet heard (baseline)".into(), None),
        None => ("Silent (baseline)".into(), None),
    }
}
/// What the page shows of one channel.
struct Opened {
    /// The name, the versions here and of the peer, and whether the peer keeps
    /// new documents at an older version. None for a feature.
    protocols: Vec<(String, String, String, Option<bool>)>,
    holds: Vec<Hold>,
    letters: Vec<(DeadLetter, Remedy)>,
    /// Acknowledged and received, and the ones that wait.
    inbox: (u64, u64, usize),
    outbox: (u64, u64, usize),
}
impl Opened {
    async fn new(sync: &SyncManager, ch: Channel) -> anyhow::Result<Self> {
        let basis = sync.agreement_basis();
        let (_, peer) = announced(&ch);
        let theirs = match peer {
            Some(peer) => serde_json::json!(peer),
            None => basis["legacy"].clone(),
        };
        let versions = |value: &Value| {
            let list = value.as_array().into_iter().flatten();
            let list: Vec<_> = list.map(Value::to_string).collect();
            match list.is_empty() {
                true => "none".into(),
                false => list.join(", "),
            }
        };
        let mut protocols = vec![];
        for (part, more) in [("protocols", ""), ("features", " (feature)")] {
            for (name, local) in basis["local"][part].as_object().into_iter().flatten() {
                let peer = &theirs[part][name];
                let wanted = &basis["wanted"][name];
                let limits = !wanted.is_null()
                    && !peer.as_array().is_some_and(|known| known.contains(wanted));
                protocols.push((
                    format!("{name}{more}"),
                    versions(local),
                    versions(peer),
                    more.is_empty().then_some(limits),
                ));
            }
        }
        let info = ch.info();
        let done = info.progress;
        Ok(Self {
            protocols,
            inbox: (done.processed, done.seen, info.staged),
            outbox: (done.acknowledged, done.emitted, info.pending),
            letters: ch
                .dead_letters
                .iter()
                .map(|letter| (letter.clone(), ch.remedy(letter)))
                .collect(),
            holds: sync.holds_of(&ch).await?,
        })
    }
}

#[derive(Default)]
pub(super) struct Remotes {
    list: Load<Vec<Remote>>,
    grid: Grid,
    /// The servers of the app. The list is another one when they change.
    servers: Vec<String>,
    channel: Option<ChannelPage>,
}
/// The page of one channel.
struct ChannelPage {
    role: Side,
    id: String,
    name: String,
    peer: String,
    exchanged: bool,
    data: Load<Opened>,
    held: Grid,
    letters: Grid,
    folded: bool,
    /// Discard the letter with this ID after a question. True if operations
    /// that wait here go with it.
    asked: Option<(String, bool)>,
    repair: Load<()>,
}
impl Remotes {
    fn read(&mut self, ctx: &Context, around: &Around) {
        let sync = around.online.sync.clone();
        self.list.start(ctx, around, async move {
            let channels = sync.states().await?;
            Ok(channels.into_iter().map(Remote::from).collect())
        });
    }
    fn table(&mut self, ui: &mut Ui, around: &Around) {
        let t = Tokens::of(ui);
        let ctx = ui.ctx().clone();
        let mut again = false;
        title(ui, "Remotes Inspector", |ui| {
            again = refresh(ui, self.list.loading());
        });
        if again {
            self.read(&ctx, around);
        }
        ui.add_space(8.);
        if let Some(error) = self.list.error() {
            return failure(ui, error);
        }
        let sync = &around.online.sync;
        let mut remotes: Vec<&Remote> = self.list.value().into_iter().flatten().collect();
        self.grid.sort(&mut remotes, |a, b, column| match column {
            0 => a.id.cmp(&b.id),
            1 => a.name.cmp(&b.name),
            3 => a.collection.cmp(&b.collection),
            _ => a.filter.cmp(&b.filter),
        });
        let columns = [
            Column::new("ID", 120.),
            Column::new("Name", 150.),
            Column::new("Status", 120.).fixed(),
            Column::new("Collection ID", 200.),
            Column::new("Filter", 200.),
            Column::new("Peer", 160.).fixed(),
            Column::new("Channel", 100.).fixed(),
            Column::new("Actions", 100.).fixed(),
        ];
        let row = |i: usize| {
            let remote = remotes[i];
            let action = |name, paint| Action {
                name,
                glyph: None,
                paint,
                opens: name == "View",
            };
            // The peer of a channel that this app serves asks for the changes.
            let actions = match remote.role {
                Side::Request => vec![
                    action("Pull", Paint::Muted),
                    action("Remove", Paint::Tint(t.destructive)),
                ],
                Side::Serve => vec![],
            };
            let of = remote.name.clone();
            let health = sync.health(&remote.id);
            vec![
                Cell::id(&remote.id),
                Cell::text(&remote.name),
                badge(t, remote.role, remote.exchanged, health.as_ref()),
                Cell::text(&remote.collection),
                Cell::text(&remote.filter),
                Cell::text(&remote.peer),
                Cell::Actions(vec![action("View", Paint::Tint(t.info))], of.clone()),
                Cell::Actions(actions, of),
            ]
        };
        let nothing = match self.list.value() {
            Some(_) => "No remotes configured",
            None => "Loading...",
        };
        let room = ui.available_height() - 28.;
        let count = remotes.len();
        let event = self.grid.show(ui, &columns, count, nothing, room, row);
        ui.add_space(8.);
        let words = format!("Showing {count} remote(s)");
        write(ui, words, Line::new(14., 400., t.foreground), 20.);
        if let Some(Event::Press(row, button)) = event {
            let remote = remotes[row];
            match button {
                "View" => self.channel = Some(ChannelPage::new(remote)),
                "Pull" => drop(around.commands.send(Command::Sync)),
                _ => drop(around.commands.send(Command::Disconnect(remote.id.clone()))),
            }
        }
    }
}
/// `ConnectionStateBadge`.
fn badge(t: &Tokens, role: Side, exchanged: bool, health: Option<&Health>) -> Cell {
    let state = ph_inspector::connection(role, exchanged, health);
    let paint = match state {
        "connected" => Paint::Tint(t.success),
        "connecting" => Paint::Tint(t.info),
        "reconnecting" => Paint::Tint(t.warning),
        "error" => Paint::Tint(t.destructive),
        _ => Paint::Muted,
    };
    let failures = health.map_or(0, |health| health.failures);
    let name = match failures {
        0 => state.into(),
        n => format!("{state} ({n})"),
    };
    Cell::Badge {
        name,
        paint,
        round: true,
    }
}

impl ChannelPage {
    fn new(remote: &Remote) -> Self {
        Self {
            role: remote.role,
            id: remote.id.clone(),
            name: remote.name.clone(),
            peer: remote.peer.clone(),
            exchanged: remote.exchanged,
            data: Load::default(),
            held: Grid::default(),
            letters: Grid::default(),
            folded: false,
            asked: None,
            repair: Load::default(),
        }
    }
    fn read(&mut self, ctx: &Context, around: &Around) {
        let (sync, role, id) = (around.online.sync.clone(), self.role, self.id.clone());
        self.data.start(ctx, around, async move {
            let channel = sync.load(role, &id).await?;
            Opened::new(&sync, channel).await
        });
    }
    fn repair(&mut self, ctx: &Context, around: &Around, job: String, retry: bool) {
        let (sync, role, id) = (around.online.sync.clone(), self.role, self.id.clone());
        let work = async move {
            let action = match retry {
                true => Repair::Retry(&job),
                false => Repair::ClearDiagnostic(&job),
            };
            sync.repair(role, &id, action).await.map(drop)
        };
        let work = detached(around, work);
        self.repair.shown = None;
        self.repair.start(ctx, around, work);
    }
    /// The answers are whether the person goes back, and an object to show.
    fn show(&mut self, ui: &mut Ui, around: &Around) -> (bool, Option<Viewer>) {
        let ctx = ui.ctx().clone();
        if self.repair.arrived() || self.data.shown.is_none() && !self.data.loading() {
            self.read(&ctx, around);
        }
        if self.data.arrived() {
            self.held.changed();
            self.letters.changed();
        }
        if let Some((job, waits)) = self.asked.take() {
            let question = Confirmation {
                title: "Discard dead letter?",
                body: match waits {
                    true => {
                        "The app drops the waiting operations of this document and goes on after them. You cannot undo this."
                    }
                    false => {
                        "The app removes only this report. Your documents do not change. It comes back if the problem stays."
                    }
                },
                cancel: "Cancel",
                confirm: "Discard",
                nested: false,
            };
            match question.show(&ctx, |_| (true, false)) {
                Some(true) => self.repair(&ctx, around, job, false),
                Some(false) => (),
                None => self.asked = Some((job, waits)),
            }
        }
        let list = ScrollArea::vertical().auto_shrink(false);
        list.show(ui, |ui| self.content(ui, around)).inner
    }
    fn content(&mut self, ui: &mut Ui, around: &Around) -> (bool, Option<Viewer>) {
        let t = Tokens::of(ui);
        let ctx = ui.ctx().clone();
        if let Some(data) = self.data.value() {
            agreement(ui, &self.peer, data, &mut self.held);
            ui.add_space(8.);
        }
        let mut again = false;
        let size = vec2(ui.available_width(), 34.);
        let (rect, _) = ui.allocate_exact_size(size, Sense::hover());
        let place = |layout| UiBuilder::new().max_rect(rect).layout(layout);
        let left = &mut ui.new_child(place(Layout::left_to_right(Align::Center)));
        left.spacing_mut().item_spacing.x = 8.;
        let glyph = Some((icon::CHEVRON_LEFT, 14.));
        let back = button(left, glyph, "Back", Paint::Plain).clicked();
        let name = Line {
            width: (rect.width() - 220.).max(80.),
            ..Line::new(18., 600., t.foreground)
        };
        write(left, format!("Channel: {}", self.name), name, 28.);
        let right = &mut ui.new_child(place(Layout::right_to_left(Align::Center)));
        again |= refresh(right, self.data.loading());
        if again {
            self.repair.shown = None;
            self.read(&ctx, around);
        }
        ui.add_space(12.);
        let health = around.online.sync.health(&self.id);
        let words = |ui: &mut Ui, value: String| {
            write(ui, value, Line::new(14., 400., t.foreground), 20.);
        };
        section(ui, "Connection State", |ui| {
            let state = badge(t, self.role, self.exchanged, health.as_ref());
            let health = health.unwrap_or_default();
            let time = |at: Option<i64>| {
                let at = at.and_then(moment);
                at.map_or("-".into(), |at| at.format("%X").to_string())
            };
            ui.horizontal_wrapped(|ui| {
                ui.spacing_mut().item_spacing = vec2(16., 8.);
                ui.horizontal(|ui| {
                    ui.spacing_mut().item_spacing.x = 8.;
                    words(ui, "State:".into());
                    let Cell::Badge { name, paint, .. } = &state else {
                        return;
                    };
                    sign(ui, name, *paint);
                });
                words(
                    ui,
                    format!("Last success: {}", time(health.last_success_at)),
                );
                words(
                    ui,
                    format!("Last failure: {}", time(health.last_failure_at)),
                );
                words(ui, format!("Failures: {}", health.failures));
                ui.horizontal(|ui| {
                    ui.spacing_mut().item_spacing.x = 4.;
                    words(ui, "Push:".into());
                    let blocked = health.push_failures > 0;
                    let (value, color) = match blocked {
                        true => ("Blocked", t.destructive),
                        false => ("OK", t.success),
                    };
                    write(ui, value, Line::new(14., 400., color), 20.);
                    if blocked {
                        let value = format!("({} failures)", health.push_failures);
                        write(ui, value, Line::new(14., 400., color), 20.);
                    }
                });
            });
            if let Some(error) = &health.last_error {
                ui.add_space(8.);
                write(ui, error, Line::new(12., 400., t.destructive), 16.);
            }
        });
        ui.add_space(12.);
        let Some(data) = self.data.value() else {
            match self.data.error() {
                Some(error) => failure(ui, error),
                None => {
                    let line = Line::new(14., 400., t.muted_foreground);
                    write(ui, "Loading...", line, 20.);
                }
            }
            return (back, None);
        };
        section(ui, "Mailbox Processing", |ui| {
            let boxes = [
                ("Inbox:", "We ack'd (theirs)", "Received", data.inbox),
                ("Outbox:", "They ack'd (ours)", "Sent", data.outbox),
            ];
            for (i, (name, done, all, counts)) in boxes.into_iter().enumerate() {
                if i > 0 {
                    ui.add_space(12.);
                }
                // As high as the buttons of Connect in this line.
                ui.spacing_mut().interact_size.y = 34.;
                ui.horizontal(|ui| {
                    ui.spacing_mut().item_spacing.x = 12.;
                    words(ui, name.into());
                    let (acknowledged, last, waiting) = counts;
                    let counts =
                        format!("{done}: {acknowledged} | {all}: {last} | Waiting: {waiting}");
                    let color = t.muted_foreground;
                    let counts = RichText::new(counts).monospace().size(14.).color(color);
                    ui.label(counts);
                });
            }
        });
        ui.add_space(12.);

        let count = data.letters.len();
        let size = vec2(ui.available_width(), 24.);
        let (rect, _) = ui.allocate_exact_size(size, Sense::hover());
        let place = |layout| UiBuilder::new().max_rect(rect).layout(layout);
        let left = &mut ui.new_child(place(Layout::left_to_right(Align::Center)));
        let arrow = if self.folded {
            icon::CHEVRON_RIGHT
        } else {
            icon::CHEVRON_DOWN
        };
        let ending = if count == 1 { "" } else { "s" };
        let name = format!("{arrow} Dead Letter ({count} item{ending})");
        let line = Line {
            icon: 14.,
            ..Line::new(14., 500., t.foreground)
        };
        let galley = line.galley(left, &name);
        let (words_place, fold) = left.allocate_exact_size(galley.size(), Sense::click());
        fold.widget_info(|| WidgetInfo::labeled(Role::Button, true, "Dead Letter"));
        left.painter().galley(words_place.min, galley, t.foreground);
        focus(left, &fold, words_place, 2.);
        if fold.on_hover_cursor(CursorIcon::PointingHand).clicked() {
            self.folded = !self.folded;
        }
        if count > 0 {
            let right = &mut ui.new_child(place(Layout::right_to_left(Align::Center)));
            let (glyph, name) = (Some((icon::COPY, 12.)), "Copy All");
            if grid::chip(right, glyph, name, name, Paint::Muted, true).clicked() {
                let letters: Vec<_> = data.letters.iter().map(|(letter, _)| letter).collect();
                let text = serde_json::to_string_pretty(&letters);
                ctx.copy_text(text.unwrap_or_default());
            }
        }
        if self.folded {
            return (back, None);
        }
        ui.add_space(8.);
        if let Some(error) = self.repair.error() {
            failure(ui, &reason(error));
            ui.add_space(8.);
        }
        let mut letters: Vec<&(DeadLetter, Remedy)> = data.letters.iter().collect();
        self.letters
            .sort(&mut letters, |(a, _), (b, _), column| match column {
                1 => a.document_id.cmp(&b.document_id),
                2 => a.branch.cmp(&b.branch),
                3 => a.scopes.cmp(&b.scopes),
                _ => a.error.cmp(&b.error),
            });
        let columns = [
            Column::new("", 60.).fixed(),
            Column::new("Document ID", 150.),
            Column::new("Branch", 100.),
            Column::new("Scopes", 100.),
            Column::new("Error", 200.),
            Column::new("Actions", 100.).fixed(),
        ];
        let row = |i: usize| {
            let (letter, remedy) = letters[i];
            let action = |name, paint| Action {
                name,
                glyph: None,
                paint,
                opens: false,
            };
            let of = format!("letter {}", i + 1);
            let again = action("Try again", Paint::Muted);
            let discard = action("Discard", Paint::Tint(t.destructive));
            let actions = match remedy {
                Remedy::Apply => vec![again, discard],
                // Nothing waits here, so there is nothing to discard.
                Remedy::Send => vec![again],
                Remedy::Report => vec![discard],
            };
            vec![
                Cell::Actions(vec![action("View", Paint::Tint(t.info))], of.clone()),
                Cell::id(&letter.document_id),
                Cell::text(&letter.branch),
                Cell::text(letter.scopes.join(", ")),
                Cell::colored(&letter.error, t.destructive),
                Cell::Actions(actions, of),
            ]
        };
        let busy = self.repair.loading();
        let event = ui
            .add_enabled_ui(!busy, |ui| {
                let nothing = "No operations";
                self.letters.show(ui, &columns, count, nothing, LONG, row)
            })
            .inner;
        let Some(Event::Press(i, button)) = event else {
            return (back, None);
        };
        let (letter, remedy) = letters[i];
        let job = letter.job_id.clone();
        match button {
            "View" => {
                let letter = serde_json::to_value(letter).unwrap_or_default();
                return (back, Some(Viewer::new("Sync Operation", letter)));
            }
            "Try again" => self.repair(&ctx, around, job, true),
            _ => self.asked = Some((job, *remedy == Remedy::Apply)),
        }
        (back, None)
    }
}
/// A long table scrolls in its own box.
const LONG: f32 = 360.;

/// The refusal of a repair in words for a person.
fn reason(error: &str) -> String {
    let known = error.split_once("DeadLetterRetryError: ");
    match known {
        Some((_, reason)) => format!("The app still cannot apply the operations: {reason}"),
        None => error.to_owned(),
    }
}
fn section(ui: &mut Ui, name: &str, add: impl FnOnce(&mut Ui)) {
    let t = Tokens::of(ui);
    let frame = Frame::new()
        .fill(t.background)
        .stroke(Stroke::new(1., t.border))
        .corner_radius(4)
        .inner_margin(16);
    frame.show(ui, |ui| {
        ui.set_width(ui.available_width());
        write(ui, name, Line::new(14., 600., t.foreground), 20.);
        ui.add_space(12.);
        ui.spacing_mut().interact_size.y = 20.;
        add(ui);
    });
}
/// A badge outside of a table.
fn sign(ui: &mut Ui, name: &str, paint: Paint) {
    let galley = Line::new(12., 500., Color32::WHITE).galley(ui, name);
    let size = vec2(galley.size().x + 16., 20.);
    let (rect, _) = ui.allocate_exact_size(size, Sense::hover());
    let cell = Cell::Badge {
        name: name.into(),
        paint,
        round: true,
    };
    cell.show(ui, rect.translate(vec2(-12., 0.)));
}
/// `peer-agreement-panel.tsx`.
fn agreement(ui: &mut Ui, peer: &str, data: &Opened, held: &mut Grid) {
    let t = Tokens::of(ui);
    let frame = Frame::new()
        .stroke(Stroke::new(1., t.border))
        .corner_radius(8)
        .inner_margin(12);
    frame.show(ui, |ui| {
        ui.set_width(ui.available_width());
        let size = vec2(ui.available_width(), 20.);
        let (rect, _) = ui.allocate_exact_size(size, Sense::hover());
        let head = Line::new(14., 600., t.foreground).galley(ui, "Peer agreement");
        let about = Line::new(12., 400., t.muted_foreground).galley(ui, peer);
        let right = rect.right() - about.size().x;
        for (left, galley) in [(rect.left(), head), (right, about)] {
            let at = pos2(left, rect.center().y - galley.rect.center().y);
            ui.painter().galley(at, galley, t.foreground);
        }
        ui.add_space(8.);
        let names = ["Protocol", "Local", "Peer", "Limits new documents"];
        let rows = data.protocols.iter().map(|(name, local, peer, limits)| {
            let (limits, color) = match limits {
                Some(true) => ("Yes", Some(t.warning)),
                Some(false) => ("No", None),
                None => ("-", None),
            };
            let cells = [name, local, peer, limits].map(str::to_owned);
            (cells, color)
        });
        plain(ui, names, rows);
        ui.add_space(8.);
        let words = format!("Held documents ({})", data.holds.len());
        write(ui, words, Line::new(12., 600., t.foreground), 16.);
        ui.add_space(8.);
        if data.holds.is_empty() {
            let line = Line::new(12., 400., t.muted_foreground);
            return write(ui, "No documents held", line, 16.);
        }
        let columns = [
            Column::new("Document", 0.).fixed(),
            Column::new("Branch", 0.).fixed(),
            Column::new("Requires", 0.).fixed(),
            Column::new("Peer runs", 0.).fixed(),
            Column::new("Held since", 0.).fixed(),
        ];
        let row = |i: usize| {
            let hold = &data.holds[i];
            let reason = &hold.reason;
            let runs: Vec<_> = reason.peer_supports.iter().map(u32::to_string).collect();
            let runs = match runs.is_empty() {
                true => "none".into(),
                false => runs.join(", "),
            };
            let since = hold.held_at_utc_ms.parse().ok().and_then(moment);
            let since = since.map(|at| at.format("%x, %X").to_string());
            vec![
                Cell::text(&hold.document_id),
                Cell::text(&hold.branch),
                Cell::text(format!("{} {}", reason.protocol, reason.version)),
                Cell::text(runs),
                Cell::text(since.unwrap_or_else(|| hold.held_at_utc_ms.clone())),
            ]
        };
        held.show(ui, &columns, data.holds.len(), "", LONG, row);
    });
}
/// A short table without an edge. The last value of a row can have a color.
fn plain<const N: usize>(
    ui: &mut Ui,
    names: [&str; N],
    rows: impl Iterator<Item = ([String; N], Option<Color32>)>,
) {
    let t = Tokens::of(ui);
    let mut line = |cells: [&str; N], weight, fill, last: Option<Color32>| {
        let size = vec2(ui.available_width(), 28.);
        let (rect, _) = ui.allocate_exact_size(size, Sense::hover());
        ui.painter().rect_filled(rect, 0., fill);
        let width = rect.width() / N as f32;
        for (i, value) in cells.into_iter().enumerate() {
            let color = last.filter(|_| i + 1 == N).unwrap_or(t.foreground);
            let line = Line {
                width: width - 24.,
                ..Line::new(12., weight, color)
            };
            let galley = line.galley(ui, value);
            let left = rect.left() + i as f32 * width + 12.;
            let at = pos2(left, rect.center().y - galley.rect.center().y);
            ui.painter().galley(at, galley, color);
        }
    };
    line(names, 500., t.muted, None);
    for (i, (cells, color)) in rows.enumerate() {
        let fill = if i % 2 == 0 { t.card } else { t.background };
        line(cells.each_ref().map(String::as_str), 400., fill, color);
    }
}

impl Page for Remotes {
    fn show(&mut self, ui: &mut Ui, around: &mut Around) -> Option<Viewer> {
        let peers = around.data.prefs.peers.iter();
        if !peers.clone().map(|peer| &peer.id).eq(&self.servers) {
            self.servers = peers.map(|peer| peer.id.clone()).collect();
            self.list = Load::default();
        }
        if self.list.shown.is_none() && !self.list.loading() {
            self.read(&ui.ctx().clone(), around);
        }
        if self.list.arrived() {
            self.grid.changed();
        }
        let Some(channel) = &mut self.channel else {
            self.table(ui, around);
            return None;
        };
        let (back, viewer) = channel.show(ui, around);
        if back {
            self.channel = None;
        }
        viewer
    }
}
