//! The folder operations of a Reactor Drive. TypeScript declares them in the
//! model. Here the drive listing applies them, so the Rust model does not have
//! them, and the generated API adds them.
use serde_json::{Value, json};

pub(super) fn module() -> Value {
    let field = |name: &str, required: bool| {
        json!({"key":name,"name":name,"description":null,"deprecated":null,
            "type":{"kind":"scalar","name":"String","required":required}})
    };
    let (id, name) = ("folderId", "name");
    let parent = || field("parentFolderId", false);
    let operations: Vec<_> = [
        (
            "ADD_FOLDER",
            "AddFolderInput",
            vec![field(id, true), parent(), field(name, true)],
        ),
        (
            "UPDATE_FOLDER",
            "UpdateFolderInput",
            vec![field(id, true), field(name, false), parent()],
        ),
        ("REMOVE_FOLDER", "RemoveFolderInput", vec![field(id, true)]),
    ]
    .into_iter()
    .map(|(action, input, fields)| {
        json!({"name":action,"actionType":action,"scope":"document",
            "input":{"kind":"input","name":input,"description":null,"fields":fields}})
    })
    .collect();
    json!({"name":"folders","operations":operations})
}
