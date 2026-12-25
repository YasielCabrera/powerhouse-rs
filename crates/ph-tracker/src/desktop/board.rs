use super::{Window, *};
use std::collections::BTreeSet;

pub(super) const STAGES: [Stage; 3] = [Stage::Planned, Stage::Active, Stage::Done];
pub(super) const PRIORITIES: [Priority; 3] = [Priority::Low, Priority::Normal, Priority::High];
impl Stage {
    pub(crate) fn caption(self) -> &'static str {
        match self {
            Self::Planned => "To do",
            Self::Active => "In progress",
            Self::Done => "Done",
        }
    }
    fn mark(self, t: &Tokens) -> (&'static str, Color32) {
        match self {
            Self::Planned => (icon::RING, t.muted_foreground),
            Self::Active => (icon::CLOCK, Color32::from_rgb(173, 106, 19)),
            Self::Done => (icon::CHECK_CIRCLE, t.foreground),
        }
    }
}
impl Priority {
    pub(crate) fn caption(self) -> &'static str {
        match self {
            Self::Low => "Low",
            Self::Normal => "Normal",
            Self::High => "High",
        }
    }
}
fn short(s: &str, len: usize) -> String {
    let mut value = s.replace(['\n', '\r', '\t'], " ");
    if let Some((idx, _)) = value.char_indices().nth(len) {
        value.truncate(idx);
        value.push('…');
    }
    value
}

impl Window {
    pub(super) fn render(&mut self, ui: &mut Ui) {
        let t = Tokens::of(ui);
        self.targets = Default::default();
        let width = ui.available_width();
        let pad = if width < 900. { 16 } else { 32 };
        Panel::top("app")
            .exact_size(61.)
            .resizable(false)
            .frame(
                Frame::new()
                    .fill(t.background)
                    .inner_margin(Margin::symmetric(pad, 14)),
            )
            .show(ui, |ui| self.header(ui));
        CentralPanel::default()
            .frame(
                Frame::new()
                    .fill(t.background)
                    .inner_margin(Margin::symmetric(pad, 22)),
            )
            .show(ui, |ui| {
                if let Some(err) = self.notice.as_ref().or(self.channels.message()).cloned() {
                    ui.horizontal_wrapped(|ui| {
                        if tool(ui, icon::XMARK_LIGHT, "Dismiss").clicked() {
                            self.notice = None;
                            self.channels.dismissed = true;
                        }
                        ui.label(text(err, 14., t.destructive));
                    });
                }
                let Some(board) = self.board() else {
                    ui.heading("No project selected");
                    if primary(ui, "Create project").clicked() {
                        self.dialog = Some(Dialog::create());
                    }
                    return;
                };
                self.controls(ui, &board, width);
                ui.add_space(13.);
                let matches = |card: &&Card| {
                    card.matches(&self.search)
                        && self.owner.as_ref().is_none_or(|name| name == &card.owner)
                        && self.priority.is_none_or(|p| p == card.priority)
                };
                let visible: Vec<_> = board.cards.iter().filter(matches).collect();
                let filtered = visible.len() != board.cards.len();
                ui.spacing_mut().item_spacing.x = if width < 900. { 9. } else { 17. };
                ui.columns(3, |columns| {
                    for (stage, col) in STAGES.into_iter().zip(columns) {
                        let cards = visible
                            .iter()
                            .copied()
                            .filter(|c| c.stage == stage)
                            .collect::<Vec<_>>();
                        self.lane(col, stage, &cards, filtered);
                    }
                });
                if let Some(payload) = DragAndDrop::payload::<String>(ui.ctx())
                    && let Some(pos) = ui.ctx().pointer_latest_pos()
                    && let Some(card) = board.cards.iter().find(|c| c.id == *payload)
                {
                    let draw = ui
                        .ctx()
                        .layer_painter(LayerId::new(Order::Tooltip, Id::unique("drag-card")));
                    let rect = Rect::from_min_size(pos + vec2(12., 10.), vec2(208., 38.));
                    draw.rect_filled(rect, 8, t.foreground);
                    draw.with_clip_rect(rect.shrink(4.)).text(
                        rect.left_center() + vec2(10., 0.),
                        Align2::LEFT_CENTER,
                        short(&card.title, 24),
                        FontId::proportional(14.),
                        t.background,
                    );
                }
            });
    }
    fn header(&mut self, ui: &mut Ui) {
        let t = Tokens::of(ui);
        ui.horizontal_centered(|ui| {
            let (logo, _) = ui.allocate_exact_size(vec2(30., 30.), Sense::hover());
            ui.painter().rect_filled(logo, 8, t.foreground);
            for (i, h) in [12., 19., 9.].into_iter().enumerate() {
                ui.painter().rect_filled(
                    Rect::from_min_size(
                        logo.left_top() + vec2(6.5 + i as f32 * 6.5, 6.),
                        vec2(4., h),
                    ),
                    2,
                    t.background,
                );
            }
            ui.label(weighted("Project tracker", 16., 600., t.foreground));
            ui.add_space(4.);
            ui.label(text("/", 17., t.muted_foreground));
            ui.menu_button(
                text(
                    format!("Projects  {}", icon::CHEVRON_DOWN),
                    14.,
                    t.muted_foreground,
                ),
                |ui| {
                    ui.set_min_width(222.);
                    for item in self.data.visible.iter().filter(|i| i.model == TYPE) {
                        let here = self.key().as_ref() == Some(&item.key);
                        if ui.selectable_label(here, short(&item.title, 32)).clicked() {
                            self.send(Command::Select(item.key.clone()));
                            self.reset_filters();
                            ui.close();
                            break;
                        }
                    }
                    ui.separator();
                    if ui.button(format!("{}  New project", icon::PLUS)).clicked() {
                        self.dialog = Some(Dialog::create());
                        ui.close();
                    }
                },
            );
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                let prefs = &self.data.prefs;
                let (glyph, word, color) = if prefs.offline {
                    (icon::CLOUD_SLASH, "Offline", t.muted_foreground)
                } else if !self.channels.failed.is_empty() || self.data.holds > 0 {
                    (icon::ERROR, "Needs attention", t.destructive)
                } else if prefs.peers.is_empty() {
                    (icon::CHECK_CIRCLE, "On this device", t.foreground)
                } else if self.syncing {
                    (icon::SYNCING, "Syncing", t.muted_foreground)
                } else {
                    (icon::SYNCED, "Connected", t.foreground)
                };
                ui.menu_button(
                    text(
                        format!("{glyph}  {word}  {}", icon::CHEVRON_DOWN),
                        14.,
                        color,
                    ),
                    |ui| {
                        ui.set_min_width(210.);
                        if prefs.peers.is_empty() {
                            label(ui, "Local workspace");
                        } else {
                            for p in &prefs.peers {
                                ui.label(short(&p.url, 50));
                            }
                        }
                        if self.data.holds > 0 {
                            ui.label(text(
                                format!("{} unresolved sync issues", self.data.holds),
                                14.,
                                t.destructive,
                            ));
                        }
                        ui.separator();
                        if ui
                            .add_enabled(
                                !prefs.offline && !prefs.peers.is_empty() && !self.syncing,
                                Button::new("Sync now"),
                            )
                            .clicked()
                        {
                            self.send(Command::Sync);
                            ui.close();
                        }
                        let mut offline = prefs.offline;
                        if ui.checkbox(&mut offline, "Work offline").changed() {
                            self.send(Command::Offline(offline));
                            ui.close();
                        }
                    },
                );
                ui.separator();
                if let Some(key) = self.key() {
                    ui.add_enabled_ui(self.data.redo, |ui| {
                        if tool(ui, icon::REDO_ARROW, "Redo").clicked() {
                            self.send(Command::Redo(key.clone(), "global".into()));
                        }
                    });
                    ui.add_enabled_ui(self.data.undo, |ui| {
                        if tool(ui, icon::UNDO_ARROW, "Undo").clicked() {
                            self.send(Command::Undo(key, "global".into()));
                        }
                    });
                }
            });
        });
    }
    pub(super) fn reset_filters(&mut self) {
        self.owner = None;
        self.priority = None;
        self.search.clear();
    }
    fn controls(&mut self, ui: &mut Ui, board: &Board, width: f32) {
        let t = Tokens::of(ui);
        let total = board.cards.len();
        let done = board
            .cards
            .iter()
            .filter(|c| c.stage == Stage::Done)
            .count();
        let compact = width < 920.;
        let title = self
            .data
            .selected
            .as_ref()
            .map(|d| d.header.name.clone())
            .unwrap_or_default();
        ui.horizontal(|ui| {
            let max = if compact {
                ui.available_width() - 183.
            } else {
                ui.available_width() - 490.
            };
            let galley = lines(
                ui,
                &title,
                max.max(60.),
                if compact { 23. } else { 28. },
                t.foreground,
                1,
            );
            let (area, hover) = ui.allocate_exact_size(vec2(galley.size().x, 36.), Sense::hover());
            ui.painter().galley(
                area.left_center() - vec2(0., galley.size().y / 2.),
                galley,
                t.foreground,
            );
            hover.on_hover_text(&title);
            if tool(ui, icon::PENCIL, "Rename project").clicked() {
                self.dialog = Some(Dialog::rename(title));
            }
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                let new = primary(ui, format!("{}  New card", icon::PLUS));
                self.targets.new = Some(new.rect.center());
                if new.clicked() {
                    self.dialog = Some(Dialog::new_card(Stage::Planned));
                }
                if !compact {
                    self.filters(ui, board);
                }
            });
        });
        ui.horizontal(|ui| {
            let (track, _) = ui.allocate_exact_size(vec2(102., 6.), Sense::hover());
            ui.painter().rect_filled(track, 3, t.border);
            if done > 0 {
                ui.painter().rect_filled(
                    Rect::from_min_size(
                        track.min,
                        vec2(track.width() * done as f32 / total as f32, 6.),
                    ),
                    3,
                    t.foreground,
                );
            }
            ui.label(text(
                format!("{done} of {total} done"),
                13.,
                t.muted_foreground,
            ));
            if compact {
                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                    self.filters(ui, board)
                });
            }
        });
    }
    fn filters(&mut self, ui: &mut Ui, board: &Board) {
        let t = Tokens::of(ui);
        let count = usize::from(self.owner.is_some()) + usize::from(self.priority.is_some());
        let title = if count == 0 {
            "Filter".into()
        } else {
            format!("Filter ({count})")
        };
        ui.menu_button(
            text(format!("{}  {title}", icon::SETTINGS), 14., t.foreground),
            |ui| {
                ui.set_min_width(170.);
                label(ui, "Priority");
                for p in PRIORITIES {
                    if ui
                        .selectable_label(self.priority == Some(p), p.caption())
                        .clicked()
                    {
                        self.priority = (self.priority != Some(p)).then_some(p);
                    }
                }
                ui.separator();
                label(ui, "Owner");
                ScrollArea::vertical().max_height(155.).show(ui, |ui| {
                    for name in board
                        .cards
                        .iter()
                        .map(|c| &c.owner)
                        .collect::<BTreeSet<_>>()
                    {
                        let selected = self.owner.as_ref() == Some(name);
                        let display = if name.is_empty() {
                            "Unassigned".to_owned()
                        } else {
                            short(name, 24)
                        };
                        if ui.selectable_label(selected, display).clicked() {
                            self.owner = (!selected).then(|| name.clone());
                        }
                    }
                });
                ui.separator();
                if ui.button("Clear filters").clicked() {
                    self.reset_filters();
                    ui.close();
                }
            },
        );
        if !self.search.is_empty() && tool(ui, icon::XMARK_LIGHT, "Clear search").clicked() {
            self.search.clear();
        }
        Field::new(&mut self.search)
            .icon(icon::SEARCH)
            .hint("Search cards")
            .width(190.)
            .small(ui);
    }
}

impl Window {
    fn lane(&mut self, ui: &mut Ui, stage: Stage, cards: &[&Card], filtered: bool) {
        let t = Tokens::of(ui);
        let slot = ui.available_rect_before_wrap();
        let compact = slot.width() < 285.;
        let gap = if compact { 8 } else { 12 };
        let frame = Frame::new()
            .fill(t.muted)
            .corner_radius(13)
            .inner_margin(gap)
            .show(ui, |ui| {
                ui.set_min_size(slot.shrink(gap as f32).size());
                ui.horizontal(|ui| {
                    let (glyph, color) = stage.mark(t);
                    ui.label(text(glyph, 20., color));
                    ui.label(weighted(stage.caption(), 15., 600., t.foreground));
                    Frame::new()
                        .fill(t.accent)
                        .corner_radius(10)
                        .inner_margin(Margin::symmetric(7, 2))
                        .show(ui, |ui| {
                            ui.label(text(cards.len().to_string(), 12., t.muted_foreground));
                        });
                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                        if tool(ui, icon::PLUS, "Add card").clicked() {
                            self.dialog = Some(Dialog::new_card(stage));
                        }
                    });
                });
                ui.add_space(5.);
                if stage == Stage::Active {
                    self.targets.drop = Some(ui.available_rect_before_wrap().center());
                }
                ScrollArea::vertical()
                    .id_salt(stage.caption())
                    .auto_shrink([false, false])
                    .show(ui, |ui| {
                        ui.spacing_mut().item_spacing.y = 10.;
                        if cards.is_empty() {
                            ui.add_space(40.);
                            ui.vertical_centered(|ui| {
                                let word = if filtered {
                                    "No matches"
                                } else {
                                    "Drop a card here"
                                };
                                ui.label(text(word, 14., t.muted_foreground));
                                if !filtered
                                    && secondary(ui, format!("{}  Add card", icon::PLUS)).clicked()
                                {
                                    self.dialog = Some(Dialog::new_card(stage));
                                }
                            });
                        }
                        for card in cards {
                            let response = draw_card(ui, card, compact);
                            if card.title == journey::TITLE {
                                self.targets.created = Some(response.rect.center());
                            }
                            if response.clicked() {
                                self.dialog = Some(Dialog::edit((*card).clone()));
                            }
                            response.dnd_set_drag_payload(card.id.clone());
                            if let Some(id) = response.dnd_hover_payload::<String>()
                                && *id != card.id
                            {
                                let pos = response.rect.left_top() - vec2(0., 4.);
                                ui.painter().hline(
                                    response.rect.x_range(),
                                    pos.y,
                                    Stroke::new(3., t.foreground),
                                );
                            }
                            if let Some(id) = response.dnd_release_payload::<String>()
                                && *id != card.id
                            {
                                self.move_card(&id, stage, Some(&card.id));
                            }
                        }
                    });
            });
        if frame.response.dnd_hover_payload::<String>().is_some() {
            ui.painter().rect_stroke(
                frame.response.rect,
                13,
                Stroke::new(1.5, t.foreground),
                StrokeKind::Inside,
            );
        }
        if let Some(id) = frame.response.dnd_release_payload::<String>() {
            self.move_card(&id, stage, None);
        }
    }
    fn move_card(&self, id: &str, stage: Stage, before: Option<&str>) {
        let input = json!({"id":id,"stage":stage,"before":before});
        if let Some(key) = self.key() {
            self.send(Command::Execute(key, vec![Action::new("MOVE_CARD", input)]));
        }
    }
}
fn colors(t: &Tokens, name: &str) -> (Color32, Color32) {
    let pair = match name {
        "Design" | "Lena Ortiz" => ([240, 234, 253], [100, 66, 162]),
        "Writing" | "Noah Park" => ([253, 237, 221], [144, 69, 17]),
        "Product" | "Mia Chen" => ([227, 240, 253], [38, 98, 160]),
        "Platform" | "Kai Morgan" => ([220, 243, 235], [20, 110, 80]),
        _ => return (t.accent, t.foreground),
    };
    let tint = |[r, g, b]: [u8; 3]| Color32::from_rgb(r, g, b);
    (tint(pair.0), tint(pair.1))
}
fn lines(ui: &Ui, txt: &str, width: f32, size: f32, color: Color32, max: usize) -> Arc<Galley> {
    let mut job =
        egui_text::LayoutJob::simple(txt.to_owned(), FontId::proportional(size), color, width);
    job.wrap.max_rows = max;
    job.wrap.break_anywhere = max == 1;
    ui.painter().layout_job(job)
}
use ph_desktop::egui::text as egui_text;
fn draw_card(ui: &mut Ui, card: &Card, compact: bool) -> Response {
    let t = Tokens::of(ui);
    let padding = if compact { 12. } else { 17. };
    let width = ui.available_width();
    let inner = width - padding * 2.;
    let title = lines(
        ui,
        &card.title,
        inner,
        if compact { 15. } else { 17. },
        t.foreground,
        2,
    );
    let notes =
        (!card.notes.is_empty()).then(|| lines(ui, &card.notes, inner, 14., t.muted_foreground, 2));
    let h = padding * 2.
        + 21.
        + 10.
        + title.size().y
        + notes.as_ref().map_or(0., |p| 5. + p.size().y)
        + 17.
        + 24.;
    let (rect, response) = ui.allocate_exact_size(vec2(width, h), Sense::click_and_drag());
    if !ui.is_rect_visible(rect) {
        return response;
    }
    let draw = ui.painter();
    let border = if response.hovered() {
        t.muted_foreground
    } else {
        t.border
    };
    draw.rect_filled(
        rect.translate(vec2(0., 1.)),
        10,
        Color32::from_black_alpha(9),
    );
    draw.rect(
        rect,
        10,
        t.background,
        Stroke::new(1., border),
        StrokeKind::Inside,
    );
    let body = rect.shrink(padding);
    let (bg, fg) = colors(t, &card.area);
    let area = if card.area.is_empty() {
        "General"
    } else {
        &card.area
    };
    let tag = lines(ui, area, (inner - 48.).max(16.), 12., fg, 1);
    draw.rect_filled(
        Rect::from_min_size(body.min, vec2(tag.size().x + 16., 21.)),
        6,
        bg,
    );
    draw.galley(body.min + vec2(8., (21. - tag.size().y) * 0.5), tag, fg);
    let (level, ink) = match card.priority {
        Priority::High => (3, Color32::from_rgb(195, 80, 49)),
        Priority::Normal => (2, Color32::from_rgb(186, 132, 45)),
        Priority::Low => (1, t.muted_foreground),
    };
    for idx in 0..3 {
        let bar = vec2(3.5, 5. + idx as f32 * 4.);
        draw.rect_filled(
            Rect::from_min_size(
                body.right_top() + vec2(-15. + idx as f32 * 6., 16. - bar.y),
                bar,
            ),
            1,
            if idx < level { ink } else { t.border },
        );
    }
    let y = body.top() + 31.;
    let note_y = y + title.size().y + 5.;
    draw.galley(pos2(body.left(), y), title, t.foreground);
    if let Some(notes) = notes {
        draw.galley(pos2(body.left(), note_y), notes, t.muted_foreground);
    }
    let owner = if card.owner.is_empty() {
        "Unassigned"
    } else {
        &card.owner
    };
    let initials = card
        .owner
        .split_whitespace()
        .filter_map(|s| s.chars().next())
        .take(2)
        .collect::<String>()
        .to_uppercase();
    let center = body.left_bottom() + vec2(12., -12.);
    let (bg, fg) = colors(t, owner);
    draw.circle_filled(center, 12., bg);
    draw.text(
        center,
        Align2::CENTER_CENTER,
        if initials.is_empty() {
            "–"
        } else {
            &initials
        },
        FontId::proportional(10.5),
        fg,
    );
    let name = lines(ui, owner, inner - 36., 13., t.muted_foreground, 1);
    draw.galley(
        center + vec2(20., -name.size().y * 0.5),
        name,
        t.muted_foreground,
    );
    if response.dragged() {
        draw.rect_filled(rect, 10, t.background.gamma_multiply(0.57));
    }
    response
        .on_hover_cursor(CursorIcon::Grab)
        .on_hover_text(format!(
            "{} priority · Click to edit or drag to move",
            card.priority.caption()
        ))
}
