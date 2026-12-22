use super::*;
use std::collections::BTreeSet;

pub(super) fn label(stage: Stage) -> &'static str {
    match stage {
        Stage::Planned => "Planned",
        Stage::Active => "Active",
        Stage::Done => "Done",
    }
}
fn color(stage: Stage) -> &'static str {
    match stage {
        Stage::Planned => "planned",
        Stage::Active => "active",
        Stage::Done => "done",
    }
}
fn initials(owner: &str) -> String {
    owner
        .split_whitespace()
        .filter_map(|name| name.chars().next())
        .take(2)
        .collect::<String>()
        .to_uppercase()
}

const TYPE_CARD: &str = "application/x-powerhouse-card";
fn dragged(event: DragEvent) {
    event.prevent_default();
    if let Some(transfer) = event.data_transfer() {
        transfer.set_drop_effect("move");
    }
}

impl Tracker {
    pub(super) fn board(&self, ctx: &Context<Self>, board: &Board) -> Html {
        let link = ctx.link();
        let completed = board
            .cards
            .iter()
            .filter(|c| c.stage == Stage::Done)
            .count();
        let owners = board
            .cards
            .iter()
            .map(|c| c.owner.clone())
            .chain([self.owner.clone()])
            .filter(|n| !n.is_empty())
            .collect::<BTreeSet<_>>();
        let filtering = self.high || !self.query.is_empty() || !self.owner.is_empty();
        html! {
            <>
              <header>
                <div>
                    <span class="ph-kicker">{"Project tracker"}</span>
                    <h2>{&ctx.props().document.header.name}</h2>
                </div>
                <button class="ph-primary" disabled={self.pending} onclick={link.callback(|_|Msg::Add(Stage::Planned))}>
                    <span aria-hidden="true">{"+"}</span>{"New card"}
                </button>
              </header>
              <div class="ph-bar">
                <input type="search" aria-label="Search cards" placeholder="Search cards…" value={self.query.clone()}
                    oninput={link.callback(|e:InputEvent|Msg::Query(e.target_unchecked_into::<HtmlInputElement>().value()))} />
                <select aria-label="Filter by owner" onchange={link.callback(|e:Event| Msg::Owner(e.target_unchecked_into::<HtmlSelectElement>().value()))}>
                    <option selected={self.owner.is_empty()} value="">{"All owners"}</option>
                    {for owners.into_iter().map(|owner|html!{<option selected={owner==self.owner} value={owner.clone()}>{&owner}</option>})}
                </select>
                <button class="ph-chip" aria-pressed={self.high.to_string()} onclick={link.callback(|_|Msg::High)}>{"High priority"}</button>
                if filtering {<button class="ph-text" onclick={link.callback(|_| Msg::Reset)}>{"Clear"}</button>}
                <span class="ph-progress" role="status">
                    {if self.pending {"Saving…".to_owned()}else{format!("{completed} of {} done",board.cards.len())}}
                    <progress aria-label="Completed cards" value={completed.to_string()} max={board.cards.len().max(1).to_string()} />
                </span>
              </div>
              if self.draft.is_none() && let Some(error)=&self.problem {
                  <p role="alert">{error}</p>
              }
              <div class="ph-lanes">
                {for STAGES.iter().map(|&stage|self.lane(ctx,board,stage,filtering))}
              </div>
            </>
        }
    }
    fn drop_here(
        &self,
        ctx: &Context<Self>,
        stage: Stage,
        before: Option<String>,
    ) -> Callback<DragEvent> {
        let doc = ctx.props().document.header.id.clone();
        let link = ctx.link().clone();
        Callback::from(move |e: DragEvent| {
            e.prevent_default();
            e.stop_propagation();
            if let Some(data) = e.data_transfer().and_then(|t| t.get_data(TYPE_CARD).ok())
                && let Some((origin, id)) = data.split_once('\n')
                && origin == doc
            {
                link.send_message(Msg::Move(id.into(), stage, before.clone()));
            }
        })
    }
    fn lane(&self, ctx: &Context<Self>, board: &Board, stage: Stage, filtering: bool) -> Html {
        let cards = board
            .cards
            .iter()
            .filter(|c| c.stage == stage && self.matches(c))
            .collect::<Vec<_>>();
        let name = label(stage);
        html! {
            <section class={color(stage)} aria-label={name} ondragover={dragged} ondrop={self.drop_here(ctx,stage,None)}>
                <h3><i/>{name}<span>{cards.len()}</span>
                    <button aria-label={format!("Add to {name}")} disabled={self.pending} onclick={ctx.link().callback(move |_|Msg::Add(stage))}>{"+"}</button>
                </h3>
                {for cards.iter().map(|card|self.tile(ctx,card))}
                if cards.is_empty(){
                    <p class="ph-empty">{if filtering {"No matching cards"}else{"Drop a card here"}}</p>
                }
            </section>
        }
    }
    fn tile(&self, ctx: &Context<Self>, card: &Card) -> Html {
        let id = card.id.clone();
        let data = format!("{}\n{}", ctx.props().document.header.id, card.id);
        let drag = move |e: DragEvent| {
            if let Some(transfer) = e.data_transfer() {
                transfer.set_effect_allowed("move");
                let _ = transfer.set_data(TYPE_CARD, &data);
            }
        };
        let (class, priority) = match card.priority {
            Priority::High => ("high", "High"),
            Priority::Normal => ("normal", "Normal"),
            Priority::Low => ("low", "Low"),
        };
        html! {
            <button class="ph-card" key={card.id.clone()} aria-label={format!("Edit {}",card.title)} disabled={self.pending}
                onclick={ctx.link().callback(move |_|Msg::Edit(id.clone()))} draggable="true" ondragstart={drag}
                ondragover={dragged} ondrop={self.drop_here(ctx,card.stage,Some(card.id.clone()))}>
                <span class="ph-meta">
                    <span class={classes!("ph-priority",class)}>{priority}</span>
                    if !card.area.is_empty(){ <span>{&card.area}</span> }
                </span>
                <strong>{&card.title}</strong>
                if !card.notes.is_empty(){<span class="ph-description">{&card.notes}</span>}
                <span class="ph-author">
                    if card.owner.is_empty() { {"Unassigned"} }
                    else {<span aria-hidden="true">{initials(&card.owner)}</span>{&card.owner}}
                </span>
            </button>
        }
    }
}
