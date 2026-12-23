// An editor that does not know EditorContext. It counts how often it gets new
// properties, because such a component can replace its draft then.
use ph_web::EditorProps;
pub use team_notes::models::task::TYPE;
use yew::prelude::*;

pub const ID: &str = "team-notes-task";
pub const NAME: &str = "Task";

pub struct Editor(usize);

impl Component for Editor {
    type Message = ();
    type Properties = EditorProps;

    fn create(_: &Context<Self>) -> Self {
        Self(0)
    }
    fn changed(&mut self, _: &Context<Self>, _: &EditorProps) -> bool {
        self.0 += 1;
        true
    }
    fn view(&self, _: &Context<Self>) -> Html {
        html! { <p role="status">{format!("{} changes", self.0)}</p> }
    }
}
