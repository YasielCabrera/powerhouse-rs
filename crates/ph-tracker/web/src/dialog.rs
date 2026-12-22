use super::*;
use board::label;

impl Tracker {
    pub(super) fn dialog(&self, ctx: &Context<Self>, board: &Board, draft: &Draft) -> Html {
        let link = ctx.link();
        let card = &draft.card;
        let added = draft.original.is_none();
        let changed = draft.changed(board);
        let gone = changed && !board.cards.iter().any(|c| c.id == card.id);
        let id = card.id.clone();
        let peers = board
            .cards
            .iter()
            .filter(|c| c.stage == card.stage && c.id != card.id);
        let close = link.callback(|_| Msg::Cancel);
        let pending = self.pending;
        let submit = link.callback(|e: SubmitEvent| {
            e.prevent_default();
            Msg::Save
        });
        html! {
          <dialog ref={self.dialog.clone()} aria-labelledby="ph-card-heading"
            oncancel={link.callback(|e:Event|{e.prevent_default();Msg::Cancel})}>
            <form onsubmit={submit}>
              <h3 id="ph-card-heading">
                {match(added,draft.removing){ (true,_)=>"New card",(_,true)=>"Delete this card?",_=>"Edit card"}}
                <button disabled={pending} type="button" aria-label="Close" onclick={close.clone()}>{"×"}</button>
              </h3>
              if changed {
                <aside role="alert">
                  if gone {
                    {"This card was removed on another device. Copy any changes you need before closing."}
                  } else {
                    {"The card changed while you were editing."}
                    <button disabled={pending} class="ph-text" type="button" onclick={link.callback(move |_|Msg::Edit(id.clone()))}>
                      {"Reload card"}
                    </button>
                  }
                </aside>
              }
              if draft.removing {
                <p>{format!("“{}” will be removed from this board.",card.title)}</p>
              } else {
                <fieldset disabled={pending}>
                  <label class="ph-wide">{"Title"}
                    <input type="text" autofocus=true required=true value={card.title.clone()} placeholder="What needs to happen?"
                        oninput={link.callback(|e:InputEvent|Msg::Change(Field::Title(e.target_unchecked_into::<HtmlInputElement>().value())))}/>
                  </label>
                  <label>{"Owner"}
                    <input type="text" value={card.owner.clone()} placeholder="Unassigned"
                        oninput={link.callback(|e:InputEvent|Msg::Change(Field::Owner(e.target_unchecked_into::<HtmlInputElement>().value())))}/>
                  </label>
                  <label>{"Area"}
                    <input type="text" value={card.area.clone()} placeholder="e.g. Design"
                        oninput={link.callback(|e:InputEvent|Msg::Change(Field::Area(e.target_unchecked_into::<HtmlInputElement>().value())))}/>
                  </label>
                  <label>{"Priority"}
                    <select onchange={link.callback(|e:Event|Msg::Change(Field::Priority(match e.target_unchecked_into::<HtmlSelectElement>().value().as_str(){
                            "High"=>Priority::High,"Low"=>Priority::Low,_=>Priority::Normal
                        })))}>
                      {for [(Priority::High,"High"),(Priority::Normal,"Normal"),(Priority::Low,"Low")].into_iter()
                          .map(|(value,text)|html!{<option selected={card.priority==value}>{text}</option>})}
                    </select>
                  </label>
                  <label>{"Status"}
                    <select onchange={link.callback(|e:Event|Msg::Change(Field::Stage(match e.target_unchecked_into::<HtmlSelectElement>().value().as_str(){
                            "Planned"=>Stage::Planned,"Active"=>Stage::Active,_=>Stage::Done
                        })))}>
                      {for STAGES.iter().map(|&stage|html!{<option selected={card.stage==stage}>{label(stage)}</option>})}
                    </select>
                  </label>
                  if !added {
                    <label class="ph-wide">{"Position"}
                      <select onchange={link.callback(|e:Event|Msg::Change(Field::Position(match e.target_unchecked_into::<HtmlSelectElement>().value().as_str(){
                         "end"=>Placement::End, key if key.starts_with("before:")=>Placement::Before(key[7..].to_owned()),_=>Placement::Keep
                      })))}>
                        <option value="" selected={draft.position==Placement::Keep}>
                            {if draft.original.as_ref().is_some_and(|old| old.stage==card.stage){"Keep position"}else{"End of column"}}
                        </option>
                        {for peers.map(|peer|html!{<option selected={matches!(&draft.position,Placement::Before(id) if id==&peer.id)} value={format!("before:{}",peer.id)}>
                            {format!("Before {}",peer.title)}
                        </option>})}
                        if draft.original.as_ref().is_some_and(|old| old.stage==card.stage){
                            <option value="end" selected={draft.position==Placement::End}>{"End of column"}</option>
                        }
                      </select>
                    </label>
                  }
                  <label class="ph-wide">{"Notes"}
                    <textarea rows="4" value={card.notes.clone()} placeholder="Details, decisions or next steps"
                        oninput={link.callback(|e:InputEvent|Msg::Change(Field::Notes(e.target_unchecked_into::<HtmlTextAreaElement>().value())))}/>
                  </label>
                </fieldset>
                if !card.title.is_empty() && !draft.valid(){
                  <p role="alert">{"Enter a title. Limits are 120 characters for the title, 64 for the owner, 32 for the area and 4,000 for notes."}</p>
                }
              }
              if let Some(error)=&self.problem { <p role="alert">{error}</p> }
              <footer>
                if draft.removing {
                    <button type="button" disabled={pending} onclick={link.callback(|_|Msg::Remove(false))}>{"Keep card"}</button>
                    <button class="ph-danger" type="submit" disabled={pending || changed}>{"Confirm deletion"}</button>
                } else {
                    if !added {<button class="ph-delete" type="button" disabled={pending || changed} onclick={link.callback(|_| Msg::Remove(true))}>{"Delete"}</button>}
                    <button type="button" disabled={pending} onclick={close}>{"Cancel"}</button>
                    <button type="submit" class="ph-primary" disabled={pending || changed || !draft.valid()}>
                        {if pending {"Saving…"}else if added{"Add card"}else{"Save changes"}}
                    </button>
                }
              </footer>
            </form>
          </dialog>
        }
    }
}
