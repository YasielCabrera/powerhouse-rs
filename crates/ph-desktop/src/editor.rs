use crate::{Commands, ModelInfo, Ticket, egui::*, icons as icon, theme::*, workspace::Command};
use ph_sdk::{Action, Document};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use uuid::Uuid;

/// Implement this for a native editor. Widgets receive the current authorized
/// snapshot and can only dispatch commands through the client thread.
pub trait Editor: 'static {
    fn document_type(&self) -> &str;
    fn show(&mut self, ui: &mut Ui, ctx: &EditorContext<'_>);
}
pub struct EditorContext<'a> {
    #[cfg(feature = "embedded")]
    pub graphql: &'a crate::GraphClient,
    pub executor: &'a tokio::runtime::Handle,
    pub document: &'a Document,
    pub model: &'a ModelInfo,
    pub commands: &'a Commands,
}
impl EditorContext<'_> {
    /// Send an edit. The ticket tells whether the document took it. The window
    /// shows the reason if it did not. See [`Draft`] for a text field.
    pub fn dispatch(&self, action: Action) -> Ticket {
        let edit = Command::Execute(self.document.key(), vec![action]);
        self.commands.track(edit)
    }
    pub fn dispatch_input(&self, kind: &str, input: Value) -> Ticket {
        self.dispatch(Action::new(kind, input))
    }
    pub fn state(&self) -> &Value {
        &self.document.state["global"]
    }
}

/// The text of a field that becomes a part of the document. It stays in the
/// field until the document took it, so that a person can repair a text that the
/// model refuses.
#[derive(Default)]
pub struct Draft {
    pub text: String,
    sent: Option<(String, Ticket)>,
}
impl Draft {
    pub fn new(text: impl Into<String>) -> Self {
        Self {
            text: text.into(),
            sent: None,
        }
    }
    /// The text is on its way with this edit.
    pub fn sent(&mut self, ticket: Ticket) {
        self.sent = Some((self.text.clone(), ticket));
    }
    /// Whether an edit with this text has no answer yet.
    pub fn waits(&self) -> bool {
        self.sent.is_some()
    }
    /// Call this in each frame, before the field. It takes the text out of the
    /// field and tells `true` when the document has it. What the person wrote
    /// since then stays.
    pub fn settle(&mut self) -> bool {
        let Some((text, ticket)) = &mut self.sent else {
            return false;
        };
        let Some(answer) = ticket.answer() else {
            return false;
        };
        if answer.is_ok()
            && let Some(rest) = self.text.strip_prefix(text.as_str())
        {
            self.text = rest.to_owned();
        }
        self.sent = None;
        answer.is_ok()
    }
}

#[derive(Default)]
pub(crate) struct SprintEditor {
    task: Draft,
    goal: Option<Draft>,
    hide_completed: bool,
}
impl Editor for SprintEditor {
    fn document_type(&self) -> &str {
        ph_examples::SPRINT
    }
    fn show(&mut self, ui: &mut Ui, ctx: &EditorContext<'_>) {
        let t = Tokens::of(ui);
        let state = ctx.state();
        let goal = state["goal"].as_str().unwrap_or_default();
        ui.horizontal(|ui| {
            label(ui, "Sprint goal");
            if self.goal.is_none() && tool(ui, icon::PENCIL, "Edit goal").clicked() {
                self.goal = Some(Draft::new(goal));
            }
        });
        if self.goal.as_mut().is_some_and(Draft::settle) {
            self.goal = None;
        }
        if let Some(draft) = self.goal.as_mut() {
            let response = Field::new(&mut draft.text)
                .hint("What should this sprint achieve?")
                .small(ui);
            let enter = response.lost_focus() && ui.input(|i| i.key_pressed(Key::Enter));
            let mut submit = enter;
            let mut cancel = ui.input(|i| i.key_pressed(Key::Escape));
            ui.horizontal(|ui| {
                submit |= primary(ui, "Save goal").clicked();
                cancel |= secondary(ui, "Cancel").clicked();
            });
            if submit && !draft.waits() {
                let goal = json!({"goal":draft.text.trim()});
                draft.sent(ctx.dispatch_input("SET_GOAL", goal));
            }
            if cancel {
                self.goal = None;
            }
        } else if goal.is_empty() {
            if secondary(ui, format!("{}  Set a goal", icon::PLUS)).clicked() {
                self.goal = Some(Draft::default());
            }
        } else {
            ui.label(text(goal, 17., t.foreground));
        }
        ui.add_space(18.);
        let tasks = state["tasks"]
            .as_array()
            .map(Vec::as_slice)
            .unwrap_or_default();
        let done = tasks.iter().filter(|task| task["done"] == true).count();
        ui.horizontal(|ui| {
            ui.label(weighted("Checklist", 18., 600., t.foreground));
            ui.add_space(3.);
            pill(ui, &format!("{done} of {} done", tasks.len()));
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                if tool(
                    ui,
                    if self.hide_completed {
                        icon::RING
                    } else {
                        icon::CHECK_CIRCLE
                    },
                    "Toggle completed tasks",
                )
                .clicked()
                {
                    self.hide_completed = !self.hide_completed;
                }
            });
        });
        let ratio = done as f32 / tasks.len().max(1) as f32;
        let (rect, _) = ui.allocate_exact_size(vec2(ui.available_width(), 5.), Sense::hover());
        ui.painter().rect_filled(rect, 4, t.border);
        if ratio > 0. {
            ui.painter().rect_filled(
                Rect::from_min_size(rect.min, vec2(ratio * rect.width(), rect.height())),
                4,
                t.foreground,
            );
        }
        ui.add_space(10.);
        for task in tasks
            .iter()
            .filter(|t| !self.hide_completed || t["done"] != true)
        {
            let completed = task["done"] == true;
            let title = task["title"].as_str().unwrap_or("Task");
            ui.push_id(task["id"].as_str().unwrap_or(title), |ui| {
                ui.horizontal(|ui| {
                    ui.set_min_height(36.);
                    if completed {
                        ui.add_sized(
                            [26., 28.],
                            Label::new(text(icon::CHECK_CIRCLE, 23., t.foreground)),
                        )
                        .on_hover_text("Completed");
                        ui.label(text(title, 15., t.muted_foreground).strikethrough());
                    } else {
                        let done = ui
                            .add_sized(
                                [26., 28.],
                                Label::new(text(icon::RING, 23., t.muted_foreground))
                                    .sense(Sense::click()),
                            )
                            .on_hover_cursor(CursorIcon::PointingHand)
                            .on_hover_text(format!("Complete {title}"));
                        if done.clicked() {
                            ctx.dispatch_input("COMPLETE_TASK", json!({"id":task["id"]}));
                        }
                        ui.label(text(title, 15., t.foreground));
                    }
                });
                divider(ui);
            });
        }
        ui.add_space(6.);
        let mut add = false;
        self.task.settle();
        ui.horizontal(|ui| {
            let width = (ui.available_width() - 90.).max(56.);
            let field = Field::new(&mut self.task.text).hint("Add a task");
            let response = field.width(width).small(ui);
            ui.ctx()
                .data_mut(|d| d.insert_temp(Id::unique("task-field"), response.rect.center()));
            add |= response.lost_focus() && ui.input(|i| i.key_pressed(Key::Enter));
            ui.add_enabled_ui(!self.task.text.trim().is_empty(), |ui| {
                let b = primary(ui, format!("{}  Add", icon::PLUS));
                ui.ctx()
                    .data_mut(|d| d.insert_temp(Id::unique("task-add"), b.rect.center()));
                add |= b.clicked();
            });
            if add {
                response.request_focus();
            }
        });
        if add && !self.task.text.trim().is_empty() && !self.task.waits() {
            let task = json!({"id":Uuid::now_v7().to_string(),"title":self.task.text.trim()});
            self.task.sent(ctx.dispatch_input("ADD_TASK", task));
        }
    }
}
#[derive(Default)]
pub(crate) struct LedgerEditor {
    title: Draft,
    points: i32,
}
impl Editor for LedgerEditor {
    fn document_type(&self) -> &str {
        ph_examples::LEDGER
    }
    fn show(&mut self, ui: &mut Ui, ctx: &EditorContext<'_>) {
        let t = Tokens::of(ui);
        let s = ctx.state();
        label(ui, "Total points");
        ui.label(weighted(s["total"].to_string(), 32., 700., t.foreground));
        ui.add_space(14.);
        for item in s["entries"].as_array().into_iter().flatten() {
            ui.horizontal(|ui| {
                ui.label(text(
                    item["label"].as_str().unwrap_or_default(),
                    15.,
                    t.foreground,
                ));
                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                    if tool(ui, icon::XMARK_LIGHT, "Remove entry").clicked() {
                        ctx.dispatch_input("REMOVE_ENTRY", json!({"id":item["id"]}));
                    }
                    pill(ui, &format!("{} pts", item["points"]));
                });
            });
            divider(ui);
        }
        ui.add_space(10.);
        if self.title.settle() {
            self.points = 0;
        }
        ui.horizontal_wrapped(|ui| {
            let width = (ui.available_width() - 200.).max(85.);
            let field = Field::new(&mut self.title.text).hint("Entry label");
            field.width(width).small(ui);
            ui.add(
                DragValue::new(&mut self.points)
                    .range(0..=1_000_000)
                    .suffix(" pts"),
            );
            let ready = !self.title.text.trim().is_empty() && !self.title.waits();
            if primary(ui, "Add entry").clicked() && ready {
                let entry = json!({"id":Uuid::now_v7().to_string(),"label":self.title.text.trim(),"points":self.points});
                self.title.sent(ctx.dispatch_input("ADD_ENTRY", entry));
            }
        });
    }
}

pub(crate) struct FileEditor;
impl Editor for FileEditor {
    fn document_type(&self) -> &str {
        ph_examples::files::ID
    }
    fn show(&mut self, ui: &mut Ui, ctx: &EditorContext<'_>) {
        let t = Tokens::of(ui);
        if primary(ui, format!("{}  Attach file", icon::LINK)).clicked()
            && let Some(path) = rfd::FileDialog::new().pick_file()
        {
            ctx.commands.send(Command::Attach(ctx.document.key(), path));
        }
        ui.add_space(16.);
        for f in ctx.state()["entries"].as_array().into_iter().flatten() {
            let name = f["name"].as_str().unwrap_or("Attachment");
            let Some(reference) = f["attachment"].as_str() else {
                continue;
            };
            ui.horizontal(|ui| {
                ui.label(text(icon::FILE, 20., t.foreground));
                ui.label(text(name, 15., t.foreground));
                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                    if tool(ui, icon::DOWNLOAD_FILE, "Save a copy").clicked()
                        && let Some(path) = rfd::FileDialog::new()
                            .set_file_name(
                                std::path::Path::new(name)
                                    .file_name()
                                    .unwrap_or_default()
                                    .to_string_lossy(),
                            )
                            .save_file()
                    {
                        ctx.commands.send(Command::SaveAttachment(
                            ctx.document.key(),
                            reference.into(),
                            path,
                        ));
                    }
                    if tool(ui, icon::COPY, "Copy reference").clicked() {
                        ui.ctx().copy_text(reference.into());
                    }
                });
            });
            divider(ui);
        }
    }
}
#[derive(Default)]
pub(crate) struct Actions {
    selection: BTreeMap<String, String>,
    fields: BTreeMap<String, String>,
    pub error: Option<String>,
}
impl Actions {
    pub(crate) fn show(&mut self, ui: &mut Ui, ctx: &EditorContext<'_>) {
        let t = Tokens::of(ui);
        let spec = &ctx.model.specification;
        let ops = spec["modules"]
            .as_array()
            .into_iter()
            .flatten()
            .flat_map(|m| m["operations"].as_array().into_iter().flatten())
            .collect::<Vec<_>>();
        if ops.is_empty() {
            muted(ui, "This model has no editable operations.");
            return;
        }
        let selection = self
            .selection
            .entry(ctx.model.id.clone())
            .or_insert_with(|| ops[0]["actionType"].as_str().unwrap_or_default().into());
        let kinds = ops.iter().filter_map(|op| op["actionType"].as_str());
        let kinds: Vec<_> = kinds.map(|kind| (kind.into(), kind.into())).collect();
        select(ui, "operation", selection, &kinds);
        let Some(op) = ops.iter().find(|op| op["actionType"] == *selection) else {
            return;
        };
        let scope = op["scope"].as_str().unwrap_or("global");
        if let Some(desc) = op["description"].as_str() {
            muted(ui, desc)
        }
        ui.add_space(6.);
        let mut input = json!({});
        let mut reason = None;
        for field in op["input"]["fields"].as_array().into_iter().flatten() {
            let key = field["key"].as_str().unwrap_or_default();
            let ty = &field["type"];
            let required = ty["required"] == true;
            let name = ty["name"].as_str().unwrap_or("List");
            ui.horizontal(|ui| {
                label(ui, key);
                muted(ui, format!("{name}{}", if required { "!" } else { "" }));
            });
            let path = format!("{}:{selection}:{key}", ctx.document.header.id);
            let value = self.fields.entry(path).or_default();
            let is_text = ty["kind"] == "scalar"
                && !matches!(name, "Int" | "Float" | "Boolean" | "JSON" | "Json");
            let descriptor = spec["types"]
                .as_array()
                .into_iter()
                .flatten()
                .find(|t| t["name"] == name);
            let is_enum = descriptor.is_some_and(|e| e["kind"] == "enum");
            if name == "Boolean" || is_enum {
                let mut items = vec![];
                if !required {
                    items.push((String::new(), "Omit".to_owned()));
                }
                if name == "Boolean" {
                    items.extend(["true", "false"].map(|b| (b.into(), b.into())));
                } else if let Some(v) = descriptor {
                    let values = v["values"].as_array().into_iter().flatten();
                    let names = values.filter_map(|value| value["name"].as_str());
                    items.extend(names.map(|name| (name.into(), name.into())));
                }
                select(ui, key, value, &items);
            } else if is_text || matches!(name, "Int" | "Float") {
                ui.push_id(key, |ui| Field::new(value).small(ui));
            } else {
                let text = TextEdit::multiline(value)
                    .desired_rows(3)
                    .code_editor()
                    .hint_text("JSON");
                ui.add(
                    text.id_salt(key)
                        .desired_width(f32::INFINITY)
                        .margin(Margin::symmetric(12, 8)),
                );
            }
            if value.is_empty() && (!required || field.get("default").is_some()) {
                continue;
            }
            if is_text || is_enum {
                input[key] = json!(value);
            } else {
                match serde_json::from_str::<Value>(value) {
                    Ok(v) => input[key] = v,
                    Err(_) => reason = Some(format!("Enter a valid {name} for {key}")),
                }
            }
        }
        ui.add_space(7.);
        if primary(ui, "Run action").clicked() {
            if let Some(reason) = reason {
                self.error = Some(reason)
            } else {
                ctx.dispatch(Action::scoped(scope, selection, input));
                self.error = None;
            }
        }
        if let Some(reason) = &self.error {
            ui.label(text(reason, 13., t.destructive));
        }
    }
}

#[cfg(test)]
mod tests;
