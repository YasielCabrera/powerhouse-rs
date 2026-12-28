// A drive app: it lists the folders and documents of the drive, reads and opens
// a document, and changes the drive.
use ph_web::{EditorContext, EditorProps, NodeKind};
use std::rc::Rc;
use web_sys::HtmlInputElement;
use yew::{platform::spawn_local, prelude::*};

pub const TYPE: &str = ph_web::DRIVE;
pub const ID: &str = "team-home";
pub const NAME: &str = "Team home";

enum Change {
    AddFolder,
    AddNote,
    Rename(String),
    Move(String, Option<String>),
    Copy(String),
    Delete(String),
}

async fn apply(context: &EditorContext, change: &Change, name: &str) -> Result<String, String> {
    match change {
        Change::AddFolder => {
            let node = context.add_folder(name, None).await?;
            Ok(format!("Added {}", node.name))
        }
        Change::AddNote => {
            let node = context.create("team-notes/note", name, None).await?;
            Ok(format!("Added {}", node.name))
        }
        Change::Rename(id) => {
            context.rename(id, name).await?;
            Ok(format!("Renamed to {name}"))
        }
        Change::Move(id, folder) => {
            context.move_to(id, folder.as_deref()).await?;
            Ok("Moved".into())
        }
        Change::Copy(id) => {
            context.copy(id, None).await?;
            Ok("Copied".into())
        }
        Change::Delete(id) => {
            context.delete(id).await?;
            Ok("Deleted".into())
        }
    }
}

#[function_component]
pub fn Editor(props: &EditorProps) -> Html {
    let status = use_state(String::new);
    let name = use_node_ref();
    let Some(context) = props.context.clone() else {
        return html! { <p role="alert">{"The page gave no context"}</p> };
    };
    let page = context.state();
    let user = page.user.as_ref().map_or("Guest", |user| &user.address);
    let nodes = context.nodes();
    let nodes = nodes.as_deref().unwrap_or_default();
    let button = |label: String, change: Change| {
        let (context, status, name) = (context.clone(), status.clone(), name.clone());
        let change = Rc::new(change);
        let click = move |_| {
            let (context, status, change) = (context.clone(), status.clone(), change.clone());
            let name = name.cast::<HtmlInputElement>().unwrap().value();
            spawn_local(async move {
                let done = apply(&context, &change, &name).await;
                status.set(done.unwrap_or_else(|error| format!("Failed: {error}")));
            });
        };
        html! { <button onclick={click}>{label}</button> }
    };
    let folder = |id: &str| nodes.iter().find(|node| node.id == id);
    let first = nodes.iter().find(|node| node.kind == NodeKind::Folder);
    let places = nodes.iter().map(|node| {
        let (id, name) = (node.id.clone(), &node.name);
        let parent = node.parent_folder.as_deref().and_then(folder);
        let place = parent.map_or("the drive", |parent| &parent.name);
        // Into the first folder, and from a folder back to the drive.
        let target = first
            .filter(|_| parent.is_none())
            .map(|node| node.id.clone());
        html! {
            <li>
                <span>{format!("{name} in {place}")}</span>
                {button(format!("Rename {name}"), Change::Rename(id.clone()))}
                {button(format!("Move {name}"), Change::Move(id.clone(), target))}
                {button(format!("Copy {name}"), Change::Copy(id.clone()))}
                {button(format!("Delete {name}"), Change::Delete(id))}
            </li>
        }
    });
    let documents = nodes
        .iter()
        .filter(|node| node.kind == NodeKind::File)
        .map(|node| {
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
            <input ref={name.clone()} aria-label="Name of the change" />
            {button("Add folder".into(), Change::AddFolder)}
            {button("Add note".into(), Change::AddNote)}
            <ul>{for places}</ul>
            <p role="status">{(*status).clone()}</p>
        </section>
    }
}
