use super::board::{PRIORITIES, STAGES};
use super::{Window, *};

pub(super) struct Dialog {
    mode: Mode,
    focus: bool,
    confirm: bool,
    /// The change on its way. The dialog closes when it worked.
    sent: Option<ph_desktop::Ticket>,
    /// Why the last change did not work.
    problem: Option<String>,
}
enum Mode {
    Project(String, bool),
    Card { old: Option<Card>, draft: Box<Card> },
}
impl Dialog {
    fn open(mode: Mode) -> Self {
        Self {
            mode,
            focus: true,
            confirm: false,
            sent: None,
            problem: None,
        }
    }
    pub(super) fn create() -> Self {
        Self::open(Mode::Project(String::new(), true))
    }
    pub(super) fn rename(name: String) -> Self {
        Self::open(Mode::Project(name, false))
    }
    pub(super) fn edit(card: Card) -> Self {
        Self::open(Mode::Card {
            old: Some(card.clone()),
            draft: Box::new(card),
        })
    }
    pub(super) fn new_card(stage: Stage) -> Self {
        let draft = Card {
            id: Uuid::new_v4().to_string(),
            title: String::new(),
            notes: String::new(),
            owner: String::new(),
            area: String::new(),
            priority: Priority::Normal,
            stage,
        };
        Self::open(Mode::Card {
            old: None,
            draft: Box::new(draft),
        })
    }
}
fn field(ui: &mut Ui, title: &str, value: &mut String, max: usize) -> Response {
    label(ui, title);
    Field::new(value).limit(max).small(ui)
}
fn choice<T: PartialEq + Clone>(
    ui: &mut Ui,
    title: &str,
    value: &mut T,
    items: [T; 3],
    caption: fn(T) -> &'static str,
) {
    label(ui, title);
    let items = items.map(|item| (item.clone(), caption(item).to_owned()));
    select(ui, title, value, &items);
}
fn change(card: &Card, old: Option<&Card>) -> Vec<Action> {
    let Some(old) = old else {
        return vec![Action::new("ADD_CARD", json!({"card":card}))];
    };
    let mut ops = Vec::new();
    let mut before = old.clone();
    before.stage = card.stage;
    if before != *card {
        let mut input = json!(card);
        input.as_object_mut().unwrap().remove("stage");
        ops.push(Action::new("CHANGE_DETAILS", input));
    }
    if old.stage != card.stage {
        ops.push(Action::new(
            "MOVE_CARD",
            json!({"id":card.id,"stage":card.stage,"before":null}),
        ));
    }
    ops
}

impl Window {
    pub(super) fn modal(&mut self, ctx: &Context) {
        let Some(mut dialog) = self.dialog.take() else {
            return;
        };
        let answer = dialog.sent.as_mut().and_then(ph_desktop::Ticket::answer);
        if let Some(answer) = answer {
            dialog.sent = None;
            if answer.is_ok() {
                return;
            }
            dialog.confirm = false;
            dialog.problem = answer.err();
        }
        let waits = dialog.sent.is_some();
        let mut close = false;
        let modal = theme::modal(ctx, Id::unique("editor"), 464., |ui| {
            let t = Tokens::of(ui);
            let (title, action) = match &dialog.mode {
                Mode::Project(_, true) => ("New project", "Create project"),
                Mode::Project(_, false) => ("Rename project", "Rename"),
                Mode::Card { old: None, .. } => ("New card", "Add card"),
                Mode::Card { .. } => ("Edit card", "Save changes"),
            };
            ui.horizontal(|ui| {
                modal_title(ui, title);
                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                    if tool(ui, icon::XMARK_LIGHT, "Close").clicked() {
                        close = true;
                    }
                });
            });
            ui.add_space(6.);
            let mut stale = false;
            let (focus, enabled) = match &mut dialog.mode {
                Mode::Project(name, _) => {
                    let focus = field(ui, "Project name", name, 120);
                    (focus, !name.trim().is_empty())
                }
                Mode::Card { old, draft } => {
                    let focus = field(ui, "Title", &mut draft.title, 120);
                    ui.columns(2, |cols| {
                        field(&mut cols[0], "Area", &mut draft.area, 32);
                        field(&mut cols[1], "Owner", &mut draft.owner, 64);
                    });
                    ui.columns(2, |cols| {
                        choice(
                            &mut cols[0],
                            "Stage",
                            &mut draft.stage,
                            STAGES,
                            Stage::caption,
                        );
                        choice(
                            &mut cols[1],
                            "Priority",
                            &mut draft.priority,
                            PRIORITIES,
                            Priority::caption,
                        );
                    });
                    label(ui, "Notes");
                    ui.add(
                        TextEdit::multiline(&mut draft.notes)
                            .desired_rows(3)
                            .char_limit(4000)
                            .desired_width(f32::INFINITY)
                            .margin(8),
                    );
                    if let Some(prev) = old {
                        // The answer comes after the board with the change.
                        stale = !waits
                            && self
                                .board()
                                .as_ref()
                                .and_then(|b| b.cards.iter().find(|c| c.id == draft.id))
                                != Some(prev);
                        if stale {
                            ui.label(text("This card changed elsewhere. Reopen it to edit the latest version.",14.,t.destructive));
                        }
                    }
                    (focus, !stale && !draft.title.trim().is_empty())
                }
            };
            let enabled = enabled && !waits;
            if dialog.focus {
                focus.request_focus();
                dialog.focus = false;
            }
            self.targets.title = Some(focus.rect.center());
            self.targets.focused = focus.has_focus();
            let mut save = enabled && focus.lost_focus() && ui.input(|i| i.key_pressed(Key::Enter));
            if let Some(problem) = &dialog.problem {
                ui.label(text(problem, 14., t.destructive));
            }
            ui.add_space(7.);
            ui.horizontal(|ui| {
                if let Mode::Card { old: Some(old), .. } = &dialog.mode
                    && !stale
                {
                    let caption = if dialog.confirm {
                        "Confirm removal"
                    } else {
                        "Remove"
                    };
                    if quiet(ui, caption, t.destructive).clicked() && !waits {
                        if dialog.confirm {
                            let remove = Action::new("REMOVE_CARD", json!({"id":old.id}));
                            dialog.sent = self.actions(vec![remove]);
                        } else {
                            dialog.confirm = true;
                        }
                    }
                }
                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                    ui.add_enabled_ui(enabled, |ui| {
                        let response = primary(ui, action);
                        if enabled {
                            self.targets.save = Some(response.rect.center());
                        }
                        save |= response.clicked();
                    });
                    if secondary(ui, "Cancel").clicked() {
                        close = true;
                    }
                });
            });
            if save && !close {
                let commands = &self.session.commands;
                dialog.sent = match &mut dialog.mode {
                    Mode::Project(name, true) => Some(commands.ask(Command::New {
                        model: TYPE.into(),
                        name: name.trim().into(),
                    })),
                    Mode::Project(name, false) => self
                        .key()
                        .map(|key| commands.ask(Command::Rename(key, name.trim().into()))),
                    Mode::Card { old, draft } => {
                        draft.title = draft.title.trim().into();
                        draft.area = draft.area.trim().into();
                        draft.owner = draft.owner.trim().into();
                        self.actions(change(draft, old.as_ref()))
                    }
                };
                if matches!(
                    dialog.mode,
                    Mode::Project(_, true) | Mode::Card { old: None, .. }
                ) {
                    self.reset_filters();
                }
                // A card without a change needs no answer.
                close = dialog.sent.is_none();
            }
        });
        if !close && !modal.should_close() {
            self.dialog = Some(dialog);
        }
    }
}

#[cfg(all(test, feature = "server"))]
mod tests {
    use super::*;
    use anyhow::{Context as _, Result};
    use std::time::{Duration, Instant};

    /// Draw a frame, with a click if there is a place for it.
    fn frame(window: &mut Window, ctx: &Context, click: Option<Pos2>) {
        let button = |pressed| {
            click.map(|pos| Event::PointerButton {
                pos,
                button: PointerButton::Primary,
                pressed,
                modifiers: Modifiers::NONE,
            })
        };
        for button in [button(true), button(false)] {
            let moved = click.map(Event::PointerMoved);
            let input = RawInput {
                screen_rect: Some(Rect::from_min_size(Pos2::ZERO, vec2(1200., 800.))),
                events: moved.into_iter().chain(button).collect(),
                ..Default::default()
            };
            window.poll();
            let mut output = ctx.run_ui(input, |ui| window.modal(ui.ctx()));
            output.textures_delta.clear();
        }
    }
    fn until(window: &mut Window, ctx: &Context, is: impl Fn(&Window) -> bool) -> Result<()> {
        let end = Instant::now() + Duration::from_secs(20);
        while !is(window) {
            anyhow::ensure!(Instant::now() < end, "no answer");
            std::thread::sleep(Duration::from_millis(5));
            frame(window, ctx, None);
        }
        Ok(())
    }
    fn draft(window: &mut Window) -> Option<&mut Card> {
        match &mut window.dialog.as_mut()?.mode {
            Mode::Card { draft, .. } => Some(draft),
            Mode::Project(..) => None,
        }
    }

    #[test]
    fn a_dialog_keeps_its_values_after_a_refused_edit() -> Result<()> {
        let runtime = tokio::runtime::Runtime::new()?;
        let ctx = Context::default();
        theme::configure(&ctx);
        let session = runtime.block_on(async {
            let config = Config::in_memory();
            let builder = ph_desktop::runtime::Builder::new(config).model(crate::model()?)?;
            let mut ws = Workspace::open(builder.open().await?).await?;
            let (model, name) = (TYPE.into(), "Launch".into());
            ws.apply(Command::New { model, name }).await?;
            seed(&mut ws).await?;
            Session::headless(ws, ctx.clone()).await
        })?;
        let mut window = Window::new(session, None);
        let cards = window.board().context("no board")?.cards;
        // The board has a card with this ID, so the model refuses the new one.
        window.dialog = Some(Dialog::new_card(Stage::Planned));
        let card = draft(&mut window).context("no draft")?;
        card.title = "Write the guide".into();
        card.id.clone_from(&cards[0].id);
        for _ in 0..3 {
            frame(&mut window, &ctx, None);
        }
        let save = window.targets.save.context("no button")?;
        frame(&mut window, &ctx, Some(save));
        until(&mut window, &ctx, |window| {
            let dialog = window.dialog.as_ref();
            dialog.is_none_or(|dialog| dialog.problem.is_some())
        })?;
        let card = draft(&mut window).context("the dialog closed")?;
        assert_eq!(card.title, "Write the guide");
        card.id = Uuid::new_v4().to_string();
        frame(&mut window, &ctx, None);
        let save = window.targets.save.context("no button")?;
        frame(&mut window, &ctx, Some(save));
        until(&mut window, &ctx, |window| window.dialog.is_none())?;
        // The answer can come between the news of the board and the dialog.
        until(&mut window, &ctx, |window| {
            let board = window.board();
            board.is_some_and(|board| board.cards.len() > cards.len())
        })?;
        let titles = window.board().context("no board")?.cards;
        assert!(titles.iter().any(|card| card.title == "Write the guide"));
        assert_eq!(titles.len(), cards.len() + 1);
        Ok(())
    }
}
