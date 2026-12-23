// A drive app: it lists the documents of the drive, reads one and opens one.
use ph_web::{EditorProps, NodeKind};
use yew::{platform::spawn_local, prelude::*};

pub const TYPE: &str = ph_web::DRIVE;
pub const ID: &str = "team-home";
pub const NAME: &str = "Team home";

#[function_component]
pub fn Editor(props: &EditorProps) -> Html {
    let status = use_state(String::new);
    let Some(context) = props.context.clone() else {
        return html! { <p role="alert">{"The page gave no context"}</p> };
    };
    let page = context.state();
    let user = page.user.as_ref().map_or("Guest", |user| &user.address);
    let nodes = context.nodes();
    let nodes = nodes.as_ref().iter().flatten();
    let documents = nodes.filter(|node| node.kind == NodeKind::File).map(|node| {
        let open = {
            let (context, status, id) = (context.clone(), status.clone(), node.id.clone());
            move |_| {
                if let Err(error) = context.open(&id) {
                    status.set(format!("Failed: {error}"));
                }
            }
        };
        let read = {
            let (context, status, id) = (context.clone(), status.clone(), node.id.clone());
            move |_| {
                let (context, status, id) = (context.clone(), status.clone(), id.clone());
                spawn_local(async move {
                    status.set(match context.read(&id).await {
                        Ok(document) => document.state["global"].to_string(),
                        Err(error) => format!("Failed: {error}"),
                    });
                });
            }
        };
        html! {
            <li>
                <button onclick={open}>{format!("Open {}", node.name)}</button>
                <button onclick={read}>{format!("Read {}", node.name)}</button>
            </li>
        }
    });
    html! {
        <section>
            <h2>{"Team home of "}{page.drive.as_ref().map_or("", |drive| &drive.name)}</h2>
            <p>{format!("{user}, {:?} theme", page.theme)}</p>
            <ul>{for documents}</ul>
            <p role="status">{(*status).clone()}</p>
        </section>
    }
}
