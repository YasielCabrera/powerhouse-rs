//! An edit that the model refuses must not lose what the person wrote.
use super::*;
use crate::{
    Config, Session, Update, Workspace,
    egui::accesskit::{Node, Role as Kind},
};
use anyhow::{Context as _, Result};
use ph_model::{DomainError, ModelBuilder, ModelType};
use serde::{Deserialize, Serialize};
use std::time::{Duration, Instant};

#[derive(Default, Serialize, Deserialize, ModelType)]
struct Note {
    text: String,
    pinned: bool,
}
#[derive(Serialize, Deserialize, ModelType)]
struct SetText {
    text: String,
}
const NOTE: &str = "test/note";
fn note() -> ph_model::Result<ph_model::Model> {
    ModelBuilder::new(NOTE, "Note", 1, Note::default())
        .global::<SetText>("content", "setText", |state, input, _| {
            if input.text.contains("no") {
                return Err(DomainError::new("REFUSED", "Refused"));
            }
            state.text = input.text;
            Ok(())
        })
        .error("setText", "Refused", "REFUSED")
        .build()
}
/// The editor that `ph-rs init` writes into a new project.
#[cfg(feature = "embedded")]
mod template {
    include!("../../../ph-cli/templates/editor.rs.in");
}

struct Bench {
    runtime: tokio::runtime::Runtime,
    ctx: Context,
    session: Session,
    document: Document,
    editor: Box<dyn Editor>,
    error: Option<String>,
}
impl Bench {
    fn open(model: &str, editor: Box<dyn Editor>) -> Result<Self> {
        let runtime = tokio::runtime::Runtime::new()?;
        let ctx = Context::default();
        crate::theme::configure(&ctx);
        ctx.enable_accesskit();
        let session = runtime.block_on(async {
            let builder = ph_runtime::Builder::new(Config::in_memory()).model(note()?)?;
            let mut ws = Workspace::open(builder.open().await?).await?;
            ws.apply(Command::New {
                model: model.into(),
                name: "Plan".into(),
            })
            .await?;
            Session::headless(ws, ctx.clone()).await
        })?;
        let document = session.initial.selected.clone().context("no document")?;
        Ok(Self {
            runtime,
            ctx,
            session,
            document,
            editor,
            error: None,
        })
    }
    /// The widgets of the next frame, from the top to the bottom.
    fn frame(&mut self, events: Vec<Event>) -> Vec<(accesskit::NodeId, Node)> {
        while let Ok(update) = self.session.updates.try_recv() {
            match update {
                Update::Snapshot(data) => {
                    if let Some(doc) = &data.selected {
                        self.document = doc.clone();
                    }
                }
                Update::Error(error) => self.error = Some(error),
                _ => (),
            }
        }
        let input = RawInput {
            screen_rect: Some(Rect::from_min_size(Pos2::ZERO, vec2(800., 600.))),
            events,
            focused: true,
            ..Default::default()
        };
        let model = &self.session.models[&self.document.header.document_type];
        let ctx = EditorContext {
            #[cfg(feature = "embedded")]
            graphql: &self.session.graphql,
            executor: &self.session.executor,
            document: &self.document,
            model,
            commands: &self.session.commands,
        };
        let editor = &mut self.editor;
        let mut output = self.ctx.run_ui(input, |ui| {
            CentralPanel::default().show(ui, |ui| editor.show(ui, &ctx));
        });
        output.textures_delta.clear();
        let mut nodes = output.platform_output.accesskit_update.unwrap().nodes;
        let top = |node: &Node| node.bounds().map_or(f64::MAX, |place| place.y0);
        // They come in any order.
        nodes.sort_by(|(_, a), (_, b)| top(a).total_cmp(&top(b)));
        nodes
    }
    fn click(&mut self, at: impl Fn(&Node) -> bool) -> Result<()> {
        let nodes = self.frame(vec![]);
        let found = nodes.iter().find(|(_, node)| at(node));
        let rect = found.context("no widget")?.1.bounds().context("no place")?;
        let pos = pos2(
            (rect.x0 + rect.x1) as f32 / 2.,
            (rect.y0 + rect.y1) as f32 / 2.,
        );
        for pressed in [true, false] {
            let button = Event::PointerButton {
                pos,
                button: PointerButton::Primary,
                pressed,
                modifiers: Modifiers::NONE,
            };
            self.frame(vec![Event::PointerMoved(pos), button]);
        }
        Ok(())
    }
    /// Put this text into the first field.
    fn write(&mut self, text: &str) -> Result<()> {
        self.click(is_field)?;
        self.frame(vec![Event::Key {
            key: Key::A,
            physical_key: None,
            pressed: true,
            repeat: false,
            modifiers: Modifiers::COMMAND,
        }]);
        self.frame(vec![Event::Text(text.into())]);
        Ok(())
    }
    /// What the first field has.
    fn field(&mut self) -> Option<String> {
        let nodes = self.frame(vec![]);
        let field = nodes.iter().find(|(_, node)| is_field(node))?;
        Some(field.1.value().unwrap_or_default().to_owned())
    }
    fn until(&mut self, what: &str, mut is: impl FnMut(&mut Self) -> bool) -> Result<()> {
        let end = Instant::now() + Duration::from_secs(20);
        while !is(self) {
            anyhow::ensure!(Instant::now() < end, "{what} did not happen");
            std::thread::sleep(Duration::from_millis(5));
        }
        // Each answer comes after its error and its snapshot.
        for _ in 0..5 {
            self.frame(vec![]);
            std::thread::sleep(Duration::from_millis(5));
        }
        Ok(())
    }
    fn refused(&mut self) -> Result<()> {
        self.until("the refusal", |bench| {
            bench.frame(vec![]);
            bench.error.is_some()
        })
    }
    /// Another person deletes the document while this one writes.
    fn delete(&self) -> Result<()> {
        let (client, key) = (&self.session.client, self.document.key());
        let delete = client.delete(&key, ph_sdk::Propagation::Orphan);
        self.runtime.block_on(delete).map(drop)
    }
}
fn is_field(node: &Node) -> bool {
    matches!(node.role(), Kind::TextInput | Kind::MultilineTextInput)
}
fn named(name: &str) -> impl Fn(&Node) -> bool {
    move |node| node.role() == Kind::Button && node.label().is_some_and(|l| l.ends_with(name))
}

#[cfg(feature = "embedded")]
#[test]
fn the_editor_of_a_new_project_keeps_a_refused_text() -> Result<()> {
    let mut bench = Bench::open(NOTE, Box::new(template::editor()))?;
    bench.write("no, not this")?;
    bench.click(named("Save note"))?;
    bench.refused()?;
    assert_eq!(bench.field().as_deref(), Some("no, not this"));
    assert_eq!(bench.document.state["global"]["text"], "");
    bench.write("Ready")?;
    bench.click(named("Save note"))?;
    bench.until("the edit", |bench| {
        bench.frame(vec![]);
        bench.document.state["global"]["text"] == "Ready"
    })?;
    // Without a draft the field follows the document.
    bench.document.state["global"]["text"] = json!("From another person");
    assert_eq!(bench.field().as_deref(), Some("From another person"));
    Ok(())
}

#[test]
fn a_native_editor_keeps_a_refused_text() -> Result<()> {
    let mut bench = Bench::open(ph_examples::SPRINT, Box::<SprintEditor>::default())?;
    bench.write("Write the guide")?;
    bench.click(named("Add"))?;
    bench.until("the task", |bench| bench.field().as_deref() == Some(""))?;
    assert_eq!(
        bench.document.state["global"]["tasks"][0]["title"],
        "Write the guide"
    );
    bench.click(named("Set a goal"))?;
    bench.click(is_field)?;
    bench.frame(vec![Event::Text("Ship it".into())]);
    bench.click(named("Save goal"))?;
    bench.until("the goal", |bench| bench.field().as_deref() == Some(""))?;
    assert_eq!(bench.document.state["global"]["goal"], "Ship it");
    bench.delete()?;
    bench.write("Read the guide")?;
    bench.click(named("Add"))?;
    bench.refused()?;
    assert_eq!(bench.field().as_deref(), Some("Read the guide"));

    let mut bench = Bench::open(ph_examples::LEDGER, Box::<LedgerEditor>::default())?;
    bench.delete()?;
    bench.write("Review")?;
    bench.click(named("Add entry"))?;
    bench.refused()?;
    assert_eq!(bench.field().as_deref(), Some("Review"));
    Ok(())
}

#[test]
fn a_draft_keeps_what_the_person_wrote_after_it_was_sent() {
    let (sender, receiver) = tokio::sync::oneshot::channel();
    let mut draft = Draft::new("first");
    draft.sent(Ticket::of(receiver));
    draft.text.push_str("second");
    assert!(!draft.settle() && draft.waits());
    sender.send(Ok(())).unwrap();
    assert!(draft.settle() && !draft.waits());
    assert_eq!(draft.text, "second");
}
