//! Self-contained native implementations of the code-first interop project.
//! The declarations are exported by `interop/definitions.ts`. Node is only
//! needed to verify that the published metadata matches the original package.
use ph_model::{DomainError, Model, ModelError, Registry, Result, Transition};

use serde_json::{Value, json};

pub use ph_field_notes as files;
pub const SPRINT: &str = "lab/sprint";
pub const LEDGER: &str = ledger::ID;
pub const DRIVE: &str = "lab/drive";
pub const INTAKE: &str = "lab/intake";

pub fn registry() -> Result<Registry> {
    let mut registry = Registry::new();
    registry.register_all([sprint()?, ledger()?, drive()?])?;
    Ok(registry)
}

fn parse(source: &str) -> Result<Value> {
    serde_json::from_str(source).map_err(|err| ModelError::Invalid(err.to_string()))
}

pub fn ledger() -> Result<Model> {
    Model::new(
        parse(include_str!("../definitions/ledger.definition.json"))?,
        1,
        |state, action, _| {
            ledger::reduce(
                state,
                action["type"].as_str().unwrap_or_default(),
                &action["input"],
            )
            .map(Transition::new)
            .map_err(|reason| DomainError::new("LEDGER_ERROR", reason).into())
        },
    )
}

pub fn drive() -> Result<Model> {
    Model::new(
        parse(include_str!("../definitions/drive.definition.json"))?,
        1,
        |_, action, _| Ok(Transition::new(json!({"name":action["input"]["name"]}))),
    )
}

/// The model of `interop/intake.ts`: input defaults and an empty input. It is
/// not in [`registry`].
pub fn intake() -> Result<Model> {
    Model::new(
        parse(include_str!("../definitions/intake.definition.json"))?,
        1,
        |state, action, _| {
            let mut state = state.clone();
            let input = &action["input"];
            match action["type"].as_str() {
                Some("MARK") => {
                    state["label"] = input["label"].clone();
                    state["count"] = input["n"].clone();
                }
                Some("ADD_TASK") => {
                    if let Some(tasks) = state["tasks"].as_array_mut() {
                        if tasks.iter().any(|task| task["id"] == input["id"]) {
                            let id = input["id"].as_str().unwrap_or_default();
                            let text = format!("FORBIDDEN: a second {id}");
                            return Err(DomainError::new("DUPLICATE_INTAKE", text).into());
                        }
                        let notes = input["notes"].as_array().into_iter().flatten();
                        tasks.push(json!({
                            "id": input["id"],
                            "priority": input["detail"]["priority"],
                            "limit": input["detail"]["limit"],
                            "notes": notes.map(|n| n["text"].clone()).collect::<Vec<_>>(),
                        }));
                    }
                }
                _ => state["tasks"] = json!([]),
            }
            Ok(Transition::new(state))
        },
    )
}

pub use ph_sprint_example::{Sprint, SprintTask as Task, model as sprint};
