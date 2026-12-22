use crate::{Commands, ModelInfo, egui::*, theme::*, workspace::Command};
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
    pub fn dispatch(&self, action: Action) {
        self.commands
            .send(Command::Execute(self.document.key(), vec![action]));
    }
    pub fn dispatch_input(&self, kind: &str, input: Value) {
        self.dispatch(Action::new(kind, input))
    }
    pub fn state(&self) -> &Value {
        &self.document.state["global"]
    }
}

#[derive(Default)]
pub(crate) struct SprintEditor {
    task: String,
    goal: Option<String>,
    hide_completed: bool,
}
impl Editor for SprintEditor {
    fn document_type(&self) -> &str {
        ph_examples::SPRINT
    }
    fn show(&mut self, ui: &mut Ui, ctx: &EditorContext<'_>) {
        let state = ctx.state();
        let goal = state["goal"].as_str().unwrap_or_default();
        ui.horizontal(|ui| {
            label(ui, "Sprint goal");
            if self.goal.is_none() && tool(ui, icon::PENCIL_SIMPLE, "Edit goal").clicked() {
                self.goal = Some(goal.to_string());
            }
        });
        if let Some(draft) = self.goal.as_mut() {
            let response = ui.add(
                TextEdit::singleline(draft)
                    .hint_text("What should this sprint achieve?")
                    .desired_width(f32::INFINITY)
                    .margin(Margin::symmetric(12, 10)),
            );
            let enter = response.lost_focus() && ui.input(|i| i.key_pressed(Key::Enter));
            let mut submit = enter;
            let mut cancel = ui.input(|i| i.key_pressed(Key::Escape));
            ui.horizontal(|ui| {
                submit |= primary(ui, "Save goal").clicked();
                cancel |= secondary(ui, "Cancel").clicked();
            });
            if submit {
                ctx.dispatch_input("SET_GOAL", json!({"goal":draft.trim()}));
            }
            if cancel || submit {
                self.goal = None;
            }
        } else if goal.is_empty() {
            if secondary(ui, format!("{}  Set a goal", icon::PLUS)).clicked() {
                self.goal = Some(String::new());
            }
        } else {
            ui.label(text(goal, 17., INK));
        }
        ui.add_space(18.);
        let tasks = state["tasks"]
            .as_array()
            .map(Vec::as_slice)
            .unwrap_or_default();
        let done = tasks.iter().filter(|task| task["done"] == true).count();
        ui.horizontal(|ui| {
            ui.label(text("Checklist", 19., INK).strong());
            ui.add_space(3.);
            pill(ui, &format!("{done} of {} done", tasks.len()));
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                if tool(
                    ui,
                    if self.hide_completed {
                        icon::EYE_SLASH
                    } else {
                        icon::EYE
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
        ui.painter().rect_filled(rect, 4, LINE);
        if ratio > 0. {
            ui.painter().rect_filled(
                Rect::from_min_size(rect.min, vec2(ratio * rect.width(), rect.height())),
                4,
                GREEN,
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
                        ui.add_sized([26., 28.], Label::new(text(icon::CHECK_CIRCLE, 23., GREEN)))
                            .on_hover_text("Completed");
                        ui.label(text(title, 15., MUTED).strikethrough());
                    } else {
                        let done = ui
                            .add_sized(
                                [26., 28.],
                                Label::new(text(icon::CIRCLE, 23., MUTED)).sense(Sense::click()),
                            )
                            .on_hover_cursor(CursorIcon::PointingHand)
                            .on_hover_text(format!("Complete {title}"));
                        if done.clicked() {
                            ctx.dispatch_input("COMPLETE_TASK", json!({"id":task["id"]}));
                        }
                        ui.label(text(title, 15., INK));
                    }
                });
                divider(ui);
            });
        }
        ui.add_space(6.);
        let mut add = false;
        ui.horizontal(|ui| {
            let width = (ui.available_width() - 94.).max(56.);
            let response = ui.add(
                TextEdit::singleline(&mut self.task)
                    .hint_text("Add a task")
                    .desired_width((width - 20.).max(40.))
                    .margin(Margin::symmetric(11, 9)),
            );
            ui.ctx()
                .data_mut(|d| d.insert_temp(Id::unique("task-field"), response.rect.center()));
            add |= response.lost_focus() && ui.input(|i| i.key_pressed(Key::Enter));
            ui.add_enabled_ui(!self.task.trim().is_empty(), |ui| {
                let b = primary(ui, format!("{}  Add", icon::PLUS));
                ui.ctx()
                    .data_mut(|d| d.insert_temp(Id::unique("task-add"), b.rect.center()));
                add |= b.clicked();
            });
            if add {
                response.request_focus();
            }
        });
        if add && !self.task.trim().is_empty() {
            ctx.dispatch_input(
                "ADD_TASK",
                json!({"id":Uuid::now_v7().to_string(),"title":self.task.trim()}),
            );
            self.task.clear();
        }
    }
}
#[derive(Default)]
pub(crate) struct LedgerEditor {
    title: String,
    points: i32,
}
impl Editor for LedgerEditor {
    fn document_type(&self) -> &str {
        ph_examples::LEDGER
    }
    fn show(&mut self, ui: &mut Ui, ctx: &EditorContext<'_>) {
        let s = ctx.state();
        label(ui, "Total points");
        ui.label(text(s["total"].to_string(), 40., GREEN).strong());
        ui.add_space(14.);
        for item in s["entries"].as_array().into_iter().flatten() {
            ui.horizontal(|ui| {
                ui.label(text(item["label"].as_str().unwrap_or_default(), 15., INK));
                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                    if tool(ui, icon::X, "Remove entry").clicked() {
                        ctx.dispatch_input("REMOVE_ENTRY", json!({"id":item["id"]}))
                    }
                    pill(ui, &format!("{} pts", item["points"]));
                });
            });
            divider(ui);
        }
        ui.add_space(10.);
        ui.horizontal_wrapped(|ui| {
            ui.add(
                TextEdit::singleline(&mut self.title)
                    .hint_text("Entry label")
                    .desired_width((ui.available_width() - 200.).max(85.)),
            );
            ui.add(
                DragValue::new(&mut self.points)
                    .range(0..=1_000_000)
                    .suffix(" pts"),
            );
            if primary(ui, "Add entry").clicked() && !self.title.trim().is_empty() {
                ctx.dispatch_input(
                    "ADD_ENTRY",
                    json!({"id":Uuid::now_v7().to_string(),"label":self.title.trim(),"points":self.points}),
                );
                self.title.clear();
                self.points = 0;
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
        if primary(ui, format!("{}  Attach file", icon::PAPERCLIP)).clicked()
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
                ui.label(text(icon::FILE, 20., GREEN));
                ui.label(text(name, 15., INK));
                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                    if tool(ui, icon::DOWNLOAD_SIMPLE, "Save a copy").clicked()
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
        ComboBox::from_id_salt("operation")
            .selected_text(selection.clone())
            .width(ui.available_width())
            .show_ui(ui, |ui| {
                for op in &ops {
                    let kind = op["actionType"].as_str().unwrap_or_default();
                    ui.selectable_value(selection, kind.into(), kind);
                }
            });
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
                ComboBox::from_id_salt(key)
                    .width(ui.available_width())
                    .selected_text(if value.is_empty() {
                        "Choose…"
                    } else {
                        value.as_str()
                    })
                    .show_ui(ui, |ui| {
                        if !required {
                            ui.selectable_value(value, String::new(), "Omit");
                        }
                        if name == "Boolean" {
                            for b in ["true", "false"] {
                                ui.selectable_value(value, b.into(), b);
                            }
                        } else if let Some(v) = descriptor {
                            for opt in v["values"].as_array().into_iter().flatten() {
                                let label = opt["name"].as_str().unwrap_or_default();
                                ui.selectable_value(value, label.into(), label);
                            }
                        }
                    });
            } else {
                let text = if is_text || matches!(name, "Int" | "Float") {
                    TextEdit::singleline(value)
                } else {
                    TextEdit::multiline(value)
                        .desired_rows(3)
                        .code_editor()
                        .hint_text("JSON")
                };
                ui.add(
                    text.id_salt(key)
                        .desired_width(f32::INFINITY)
                        .margin(Margin::symmetric(10, 8)),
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
        if primary(ui, format!("{}  Run action", icon::PLAY)).clicked() {
            if let Some(reason) = reason {
                self.error = Some(reason)
            } else {
                ctx.dispatch(Action::scoped(scope, selection, input));
                self.error = None;
            }
        }
        if let Some(reason) = &self.error {
            ui.label(text(reason, 13., WARN));
        }
    }
}
