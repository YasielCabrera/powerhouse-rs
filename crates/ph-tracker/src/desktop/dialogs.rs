use super::board::{PRIORITIES, STAGES};
use super::{Window, *};

pub(super) struct Dialog {
    mode: Mode,
    focus: bool,
    confirm: bool,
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
                        stale = self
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
            if dialog.focus {
                focus.request_focus();
                dialog.focus = false;
            }
            self.targets.title = Some(focus.rect.center());
            self.targets.focused = focus.has_focus();
            let mut save = enabled && focus.lost_focus() && ui.input(|i| i.key_pressed(Key::Enter));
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
                    if quiet(ui, caption, t.destructive).clicked() {
                        if dialog.confirm {
                            self.actions(vec![Action::new("REMOVE_CARD", json!({"id":old.id}))]);
                            close = true;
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
                match &mut dialog.mode {
                    Mode::Project(name, true) => {
                        self.reset_filters();
                        self.send(Command::New {
                            model: TYPE.into(),
                            name: name.trim().into(),
                        });
                    }
                    Mode::Project(name, false) => {
                        if let Some(key) = self.key() {
                            self.send(Command::Rename(key, name.trim().into()));
                        }
                    }
                    Mode::Card { old, draft } => {
                        draft.title = draft.title.trim().into();
                        draft.area = draft.area.trim().into();
                        draft.owner = draft.owner.trim().into();
                        if old.is_none() {
                            self.reset_filters();
                        }
                        self.actions(change(draft, old.as_ref()));
                    }
                }
                close = true;
            }
        });
        if !close && !modal.should_close() {
            self.dialog = Some(dialog);
        }
    }
}
