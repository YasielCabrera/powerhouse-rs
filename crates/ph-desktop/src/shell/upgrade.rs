//! The way to a newer version of a document: the message of
//! `document-upgrade-toast` and the dialog of `ConfirmDocumentUpgradeModal`.
use super::*;
use std::sync::mpsc;

/// What an update changes in the state of a document.
#[derive(Debug, Default, PartialEq)]
struct Changes {
    added: Vec<String>,
    removed: Vec<String>,
}
pub(super) struct Upgrade {
    key: DocumentKey,
    from: u32,
    to: u32,
    /// The models run in a task, because they can be programs of a package.
    task: mpsc::Receiver<Option<Changes>>,
    changes: Option<Changes>,
}

/// The names that only one of two values has. A list has the names of its
/// first item.
fn compare(before: &Value, after: &Value, path: &str, changes: &mut Changes) {
    let below = |name: &str| match path {
        "" => name.to_owned(),
        path => format!("{path}.{name}"),
    };
    match (before, after) {
        (Value::Object(before), Value::Object(after)) => {
            for (name, value) in after {
                match before.get(name) {
                    Some(old) => compare(old, value, &below(name), changes),
                    None => changes.added.push(below(name)),
                }
            }
            let gone = before.keys().filter(|name| !after.contains_key(*name));
            changes.removed.extend(gone.map(|name| below(name)));
        }
        (Value::Array(before), Value::Array(after)) => {
            if let (Some(before), Some(after)) = (before.first(), after.first()) {
                compare(before, after, &format!("{path}[]"), changes);
            }
        }
        _ => (),
    }
}
/// The scopes with the content of a document.
fn changes(before: &Value, after: &Value) -> Changes {
    let mut changes = Changes::default();
    for scope in [ph_sdk::GLOBAL, "local"] {
        compare(&before[scope], &after[scope], "", &mut changes);
    }
    changes
}

impl Shell {
    pub(super) fn start_upgrade(&mut self, ctx: &Context, doc: &Document) {
        let Some(to) = self.newer(doc) else { return };
        let (sender, task) = mpsc::channel();
        let registry = self.session.client.reactor().registry();
        let (id, state) = (doc.header.document_type.clone(), doc.state.clone());
        let (from, ctx) = (doc.version(), ctx.clone());
        self.session.executor.spawn_blocking(move || {
            let after = registry.migrate(&id, from, to, &state);
            let _ = sender.send(after.ok().map(|after| changes(&state, &after)));
            ctx.request_repaint();
        });
        self.upgrade = Some(Upgrade {
            key: doc.key(),
            from,
            to,
            task,
            changes: None,
        });
    }
    pub(super) fn upgrade_dialog(&mut self, ctx: &Context) {
        let Some(upgrade) = &mut self.upgrade else {
            return;
        };
        let selected = self.data.selected.as_ref();
        if selected.is_none_or(|doc| doc.key() != upgrade.key || doc.version() != upgrade.from) {
            self.upgrade = None;
            return;
        }
        if let Ok(changes) = upgrade.task.try_recv() {
            upgrade.changes = changes;
        }
        let shown = modal(ctx, Id::unique("workspace-dialog"), 400., |ui| {
            ui.spacing_mut().item_spacing = Vec2::ZERO;
            let t = Tokens::of(ui);
            modal_title(ui, "Update document");
            ui.add_space(8. + 16. + 16.);
            let write = |ui: &mut Ui, value: String| {
                let value = text(value, 14., t.foreground).line_height(Some(20.));
                ui.add(Label::new(value).wrap());
            };
            let frame = Frame::new().inner_margin(Margin::symmetric(16, 0));
            frame.show(ui, |ui| {
                ui.set_width(ui.available_width());
                let Upgrade { from, to, .. } = upgrade;
                write(ui, format!("This document will be updated from version {from} to version {to}. Update required for the latest features."));
                if let Some(changes) = &upgrade.changes {
                    fields(ui, "New fields:", &changes.added);
                    fields(ui, "Removed fields:", &changes.removed);
                }
                ui.add_space(12.);
                write(ui, "Your existing content is preserved and migrated automatically. This update cannot be undone.".into());
            });
            ui.add_space(16. + 16.);
            low_buttons(ui, "Cancel", "Update document")
        });
        let answer = shown.inner;
        let leaves = shown.should_close();
        if answer == Some(true) {
            let command = Command::Upgrade(upgrade.key.clone(), upgrade.to);
            self.session.commands.send(command);
        }
        if leaves || answer.is_some() {
            self.upgrade = None;
        }
    }
}
/// The names of a scope share this list, because Connect leaves out the scope.
fn fields(ui: &mut Ui, title: &str, names: &[String]) {
    if names.is_empty() {
        return;
    }
    let t = Tokens::of(ui);
    ui.add_space(12.);
    ui.label(text(title, 14., t.foreground).line_height(Some(20.)));
    ui.add_space(6.);
    let room = (ui.ctx().content_rect().height() * 0.25).max(80.);
    let list = ScrollArea::vertical().id_salt(title.to_owned());
    list.max_height(room).show(ui, |ui| {
        rows(ui, names.len(), 24., 0., |ui, i| {
            let font = FontId::monospace(12.);
            let name = names[i].clone();
            let galley = ui.painter().layout_no_wrap(name, font, t.foreground);
            let size = vec2(galley.size().x + 16., 20.);
            let (rect, response) = ui.allocate_exact_size(size, Sense::hover());
            response.widget_info(|| WidgetInfo::labeled(Role::Label, true, &names[i]));
            ui.painter().rect_filled(rect, 6., t.muted);
            let at = rect.center() - galley.rect.center().to_vec2();
            ui.painter().galley(at, galley, t.foreground);
            ui.add_space(4.);
        });
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn an_update_names_the_new_and_the_removed_fields() {
        let before = json!({"auth": {}, "document": {"version": 1}, "global": {
            "title": "Plan", "old": 1, "tasks": [{"id": "a"}], "tags": [],
        }, "local": {}});
        let after = json!({"auth": {}, "document": {"version": 2}, "global": {
            "title": "Plan", "tasks": [{"id": "a", "state": "OPEN"}], "tags": [{"id": 1}],
            "owner": {"name": ""},
        }, "local": {"view": "LIST"}});
        let Changes { mut added, removed } = changes(&before, &after);
        added.sort();
        assert_eq!(added, ["owner", "tasks[].state", "view"]);
        assert_eq!(removed, ["old"]);
    }
}
