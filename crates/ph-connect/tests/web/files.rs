// An editor that uses the attachments of EditorContext.
use ph_web::{Action, EditorProps};
use team_notes::models::files::{AddFile, Files};
pub use team_notes::models::files::TYPE;
use web_sys::HtmlInputElement;
use yew::{platform::spawn_local, prelude::*};

pub const ID: &str = "team-notes-files";
pub const NAME: &str = "Files";

#[function_component]
pub fn Editor(props: &EditorProps) -> Html {
    let status = use_state(String::new);
    let Some(context) = props.context.clone() else {
        return html! { <p role="alert">{"The page gave no context"}</p> };
    };
    let page = context.state();
    let files = match props.document.global::<Files>() {
        Ok(files) => files,
        Err(error) => return html! { <p role="alert">{error}</p> },
    };
    let report = {
        let status = status.clone();
        move |result: Result<String, String>| {
            status.set(result.unwrap_or_else(|e| format!("Failed: {e}")))
        }
    };
    let onchange = {
        let (context, dispatch, report) =
            (context.clone(), props.dispatch.clone(), report.clone());
        move |event: Event| {
            let input: HtmlInputElement = event.target_unchecked_into();
            let Some(file) = input.files().and_then(|files| files.get(0)) else {
                return;
            };
            let (context, dispatch, report) = (context.clone(), dispatch.clone(), report.clone());
            spawn_local(async move {
                let added = async {
                    let name = file.name();
                    let attachment = context.upload(&name, &file).await?;
                    dispatch.send("ADD_FILE", &AddFile { name: name.clone(), attachment }).await?;
                    Ok(format!("Added {name}"))
                };
                report(added.await);
            });
        }
    };
    let row = |file: AddFile| {
        let save = {
            let (context, report) = (context.clone(), report.clone());
            let AddFile { name, attachment } = &file;
            let (name, attachment) = (name.clone(), attachment.clone());
            move |_| {
                let (context, report) = (context.clone(), report.clone());
                let (name, attachment) = (name.clone(), attachment.clone());
                spawn_local(async move {
                    let saved = context.save(&attachment, &name).await;
                    report(saved.map(|()| format!("Saved {name}")));
                });
            }
        };
        let measure = {
            let (context, report) = (context.clone(), report.clone());
            let attachment = file.attachment.clone();
            move |_| {
                let (context, report) = (context.clone(), report.clone());
                let attachment = attachment.clone();
                spawn_local(async move {
                    let content = context.download(&attachment).await;
                    report(content.map(|blob| format!("{} bytes", blob.size())));
                });
            }
        };
        html! {
            <li>
                {&file.name}
                <button onclick={save}>{"Save"}</button>
                <button onclick={measure}>{"Measure"}</button>
            </li>
        }
    };
    let ask = {
        let (context, report) = (context.clone(), report.clone());
        move |_| {
            let (context, report) = (context.clone(), report.clone());
            spawn_local(async move {
                let input = AddFile { name: "x".into(), attachment: "y".into() };
                let answer = async {
                    let action = Action::new("ADD_FILE", &input)?;
                    Ok(format!("Allowed: {:?}", context.allowed(&[action]).await?))
                };
                report(answer.await);
            });
        }
    };
    html! {
        <section>
            <h2>{&props.document.header.name}</h2>
            <label>
                {"Add a file"}
                <input type="file" disabled={!page.attachments || page.read_only}
                    {onchange} />
            </label>
            <button onclick={ask}>{"Ask for permission"}</button>
            <p role="status">{(*status).clone()}</p>
            <ul>{for files.entries.into_iter().map(row)}</ul>
        </section>
    }
}
