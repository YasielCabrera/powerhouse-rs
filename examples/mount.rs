use anyhow::Result;
use powerhouse_rs::{Action, Model, state_hash};
use serde_json::json;

fn main() -> Result<()> {
    let mut model = load()?;
    let definition = model.definition().expect("mounted code-first model");
    assert_eq!(definition["model"]["documentType"], "lab/sprint");
    let mut state = model.initial.clone();
    for (kind, input) in [
        ("RENAME_SPRINT", json!({"name": "Sprint 📦"})),
        ("SET_GOAL", json!({"goal": "Edited by a Rust app"})),
        ("ADD_TASK", json!({"id": "a", "title": "Try Rust"})),
        ("COMPLETE_TASK", json!({"id": "a"})),
    ] {
        state = model.reduce(&state, &Action::new(kind, input))?;
    }
    assert_eq!(state["name"], "Sprint 📦");
    assert_eq!(state["goal"], "Edited by a Rust app");
    assert_eq!(state["tasks"][0]["done"], true);
    println!(
        "{} v{}  {} ({}), hash {}",
        model.id,
        model.version,
        state["name"],
        state["goal"],
        state_hash(&state)?
    );
    Ok(())
}

fn load() -> Result<Model> {
    #[cfg(feature = "embedded")]
    if let Some(bundle) = std::env::args().nth(1) {
        return Model::embedded(&std::fs::read_to_string(bundle)?);
    }
    Model::mount("./interop/sprint.ts", "Sprint")
}
