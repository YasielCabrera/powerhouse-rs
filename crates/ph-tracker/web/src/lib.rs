//! Project Tracker uses the same Rust model in the browser, the desktop and
//! Switchboard. The only optimistic state is the user's current draft.
mod board;
mod dialog;

use ph_tracker::{
    AddCard, Board, Card, ChangeDetails, MoveCard, Priority, RemoveCard, Stage, TYPE,
};
use ph_web::{Action, EditorProps};
use web_sys::{HtmlDialogElement, HtmlInputElement, HtmlSelectElement, HtmlTextAreaElement};
use yew::prelude::*;

const STAGES: [Stage; 3] = [Stage::Planned, Stage::Active, Stage::Done];

#[derive(Clone, PartialEq, Eq)]
enum Placement {
    Keep,
    End,
    Before(String),
}

#[derive(Clone)]
struct Draft {
    original: Option<Card>,
    card: Card,
    removing: bool,
    position: Placement,
}
impl Draft {
    fn new(stage: Stage, owner: &str) -> Self {
        Self {
            card: Card {
                id: uuid::Uuid::new_v4().to_string(),
                title: String::new(),
                notes: String::new(),
                owner: owner.into(),
                area: String::new(),
                stage,
                priority: Priority::Normal,
            },
            original: None,
            removing: false,
            position: Placement::Keep,
        }
    }
    fn edit(card: &Card) -> Self {
        Self {
            original: Some(card.clone()),
            card: card.clone(),
            removing: false,
            position: Placement::Keep,
        }
    }
    fn changed(&self, board: &Board) -> bool {
        self.original.as_ref().is_some_and(|original| {
            board.cards.iter().find(|c| c.id == original.id) != Some(original)
        })
    }
    fn valid(&self) -> bool {
        let c = &self.card;
        !c.title.trim().is_empty()
            && c.title.chars().count() <= 120
            && c.area.chars().count() <= 32
            && c.owner.chars().count() <= 64
            && c.notes.chars().count() <= 4000
    }
    fn actions(&self) -> Result<Vec<Action>, String> {
        let mut card = self.card.clone();
        let id = card.id.clone();
        if self.removing && self.original.is_some() {
            return Ok(vec![Action::new("REMOVE_CARD", &RemoveCard { id })?]);
        }
        if !self.valid() {
            return Err("Check the card title and field lengths.".into());
        }
        card.title = card.title.trim().to_owned();
        card.owner = card.owner.trim().to_owned();
        card.area = card.area.trim().to_owned();
        let Some(original) = &self.original else {
            return Ok(vec![Action::new("ADD_CARD", &AddCard { card })?]);
        };
        let mut actions = vec![];
        let stage = card.stage;
        card.stage = original.stage;
        if card != *original {
            actions.push(Action::new(
                "CHANGE_DETAILS",
                &ChangeDetails {
                    id: id.clone(),
                    title: card.title,
                    notes: card.notes,
                    area: card.area,
                    owner: card.owner,
                    priority: card.priority,
                },
            )?);
        }
        match &self.position {
            Placement::Keep if original.stage == stage => (),
            Placement::Before(before) => actions.push(move_card(id, stage, Some(before.clone()))?),
            _ => actions.push(move_card(id, stage, None)?),
        }
        Ok(actions)
    }
}

fn move_card(id: String, stage: Stage, before: Option<String>) -> Result<Action, String> {
    Action::new("MOVE_CARD", &MoveCard { id, stage, before })
}

enum Field {
    Title(String),
    Notes(String),
    Owner(String),
    Area(String),
    Priority(Priority),
    Stage(Stage),
    Position(Placement),
}
enum Msg {
    Query(String),
    Owner(String),
    High,
    Reset,
    Add(Stage),
    Edit(String),
    Cancel,
    Change(Field),
    Move(String, Stage, Option<String>),
    Remove(bool),
    Save,
    Written(Result<(), String>),
}

#[derive(Default)]
struct Tracker {
    query: String,
    owner: String,
    high: bool,
    draft: Option<Draft>,
    pending: bool,
    problem: Option<String>,
    dialog: NodeRef,
}

impl Tracker {
    fn send(&mut self, ctx: &Context<Self>, result: Result<Vec<Action>, String>) {
        match result {
            Ok(actions) if actions.is_empty() => self.draft = None,
            Ok(actions) => {
                self.pending = true;
                let sender = ctx.props().dispatch.clone();
                ctx.link().send_future(async move {
                    Msg::Written(sender.batch(&actions).await.map(|_| ()))
                });
            }
            Err(error) => self.problem = Some(error),
        }
    }
    fn matches(&self, card: &Card) -> bool {
        (!self.high || card.priority == Priority::High)
            && (self.owner.is_empty() || card.owner == self.owner)
            && card.matches(&self.query)
    }
}

impl Component for Tracker {
    type Message = Msg;
    type Properties = EditorProps;

    fn create(_: &Context<Self>) -> Self {
        Self::default()
    }

    fn update(&mut self, ctx: &Context<Self>, msg: Msg) -> bool {
        if self.pending && !matches!(msg, Msg::Written(_)) {
            return false;
        }
        self.problem = None;
        match msg {
            Msg::Query(q) => self.query = q,
            Msg::Owner(owner) => self.owner = owner,
            Msg::High => self.high = !self.high,
            Msg::Reset => {
                self.query.clear();
                self.owner.clear();
                self.high = false;
            }
            Msg::Add(stage) => {
                let mut draft = Draft::new(stage, &self.owner);
                if self.high {
                    draft.card.priority = Priority::High;
                }
                self.draft = Some(draft);
            }
            Msg::Edit(id) => {
                let Ok(board) = ctx.props().document.global::<Board>() else {
                    return false;
                };
                self.draft = board.cards.iter().find(|c| c.id == id).map(Draft::edit);
            }
            Msg::Cancel => self.draft = None,
            Msg::Change(field) => {
                let Some(draft) = &mut self.draft else {
                    return false;
                };
                let card = &mut draft.card;
                match field {
                    Field::Title(value) => card.title = value,
                    Field::Notes(value) => card.notes = value,
                    Field::Area(value) => card.area = value,
                    Field::Owner(value) => card.owner = value,
                    Field::Priority(value) => card.priority = value,
                    Field::Stage(value) => {
                        card.stage = value;
                        draft.position = Placement::Keep;
                    }
                    Field::Position(value) => draft.position = value,
                }
            }
            Msg::Move(id, stage, before) => {
                if before.as_ref() == Some(&id) {
                    return false;
                }
                self.send(ctx, move_card(id, stage, before).map(|action| vec![action]));
            }
            Msg::Remove(confirm) => {
                if let Some(draft) = &mut self.draft {
                    draft.removing = confirm;
                }
            }
            Msg::Save => {
                if let Some(draft) = &self.draft {
                    self.send(ctx, draft.actions());
                }
            }
            Msg::Written(result) => {
                self.pending = false;
                if let Err(error) = result {
                    self.problem = Some(error);
                } else {
                    self.draft = None;
                }
            }
        }
        true
    }
    fn rendered(&mut self, _: &Context<Self>, _: bool) {
        if let Some(dialog) = self.dialog.cast::<HtmlDialogElement>()
            && !dialog.open()
        {
            let _ = dialog.show_modal();
        }
    }
    fn view(&self, ctx: &Context<Self>) -> Html {
        let doc = &ctx.props().document;
        match doc.global::<Board>() {
            Err(error) => html! { <p role="alert">{error}</p> },
            Ok(board) => html! {
                <div class="ph-board" aria-busy={self.pending.to_string()}>
                    {self.board(ctx,&board)}
                    if let Some(draft)=&self.draft{
                        {self.dialog(ctx,&board,draft)}
                    }
                </div>
            },
        }
    }
}

ph_web::export_editors!((Tracker, TYPE, "project-tracker", "Project board"));
