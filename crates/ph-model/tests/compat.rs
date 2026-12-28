//! Which edits of a released model version can change stored results.
use ph_model::{Model, ModelBuilder, ModelType, Result, Value, json};
use serde::{Deserialize, Serialize};

#[derive(Default, Serialize, Deserialize, ModelType)]
struct Sprint {
    name: String,
    goal: String,
}
#[derive(Serialize, Deserialize, ModelType)]
struct Rename {
    name: String,
}
#[derive(Serialize, Deserialize, ModelType)]
struct SetGoal {
    goal: String,
}
fn sprint_builder() -> ModelBuilder<Sprint> {
    ModelBuilder::new("test/sprint", "Sprint", 1, Sprint::default())
        .global::<Rename>("planning", "rename", |state, input, _| {
            state.name = input.name;
            Ok(())
        })
        .global::<SetGoal>("planning", "setGoal", |state, input, _| {
            state.goal = input.goal;
            Ok(())
        })
}
fn sprint() -> Result<Model> {
    sprint_builder().build()
}

/// Edit the definition of the model and keep its reducer.
fn edited(edit: impl FnOnce(&mut Value)) -> Result<Model> {
    let base = sprint()?;
    let mut definition = base.definition().clone();
    edit(&mut definition);
    Model::new(definition, base.version(), move |state, action, context| {
        base.reduce(state, action, context)
    })
}
fn operation(definition: &mut Value, index: usize) -> &mut Value {
    &mut definition["specifications"][0]["modules"][0]["operations"][index]
}
fn field(kind: &str, required: bool) -> Value {
    json!({
        "key": "note",
        "name": "note",
        "description": null,
        "deprecated": null,
        "type": {"kind": "scalar", "name": kind, "required": required}
    })
}
fn push(fields: &mut Value, field: Value) {
    fields.as_array_mut().unwrap().push(field);
}

#[test]
fn texts_and_additions_do_not_change_stored_results() -> Result<()> {
    let old = sprint()?.replay_contract();
    let texts = edited(|d| {
        d["model"]["description"] = json!("Another text");
        operation(d, 0)["description"] = json!("Another text");
    })?;
    assert_eq!(texts.replay_contract(), old);
    let optional = edited(|d| {
        push(
            &mut operation(d, 1)["input"]["fields"],
            field("String", false),
        )
    })?;
    assert_ne!(optional.replay_contract(), old);
    assert!(optional.replay_changes(&old).is_empty());
    let added = sprint_builder()
        .global::<SetGoal>("planning", "resetGoal", |state, _, _| {
            state.goal.clear();
            Ok(())
        })
        .build()?;
    assert!(added.replay_changes(&old).is_empty());
    Ok(())
}

#[test]
fn edits_that_can_change_stored_results_are_named() -> Result<()> {
    let old = sprint()?.replay_contract();
    let required = edited(|d| {
        push(
            &mut operation(d, 1)["input"]["fields"],
            field("String", true),
        )
    })?;
    assert_eq!(
        required.replay_changes(&old),
        ["SET_GOAL.note is new and required"]
    );
    let retyped = edited(|d| operation(d, 1)["input"]["fields"][0]["type"]["name"] = json!("Int"))?;
    assert_eq!(
        retyped.replay_changes(&old),
        ["SET_GOAL.goal has another type"]
    );
    let removed = edited(|d| {
        let operations = &mut d["specifications"][0]["modules"][0]["operations"];
        operations.as_array_mut().unwrap().remove(1);
    })?;
    assert_eq!(
        removed.replay_changes(&old),
        ["operation SET_GOAL was removed"]
    );
    // The way back is an optional field that disappears.
    let optional = edited(|d| {
        push(
            &mut operation(d, 1)["input"]["fields"],
            field("String", false),
        )
    })?;
    assert_eq!(
        sprint()?.replay_changes(&optional.replay_contract()),
        ["SET_GOAL.note was removed"]
    );
    Ok(())
}

#[test]
fn another_equals_can_change_stored_results() -> Result<()> {
    let with = |pattern: Option<&str>| {
        edited(|definition| {
            let operation = &mut definition["specifications"][0]["modules"][0]["operations"][0];
            if let Some(pattern) = pattern {
                operation["input"]["fields"][0]["directives"] =
                    json!([{"name":"equals","arguments":[{"name":"value","value":pattern}]}]);
            }
        })
    };
    let models = [with(None)?, with(Some("a"))?, with(Some("b"))?];
    for (i, old) in models.iter().enumerate() {
        for (j, new) in models.iter().enumerate() {
            let changes = new.replay_changes(&old.replay_contract());
            assert_eq!(changes.is_empty(), i == j, "{changes:?}");
        }
    }
    Ok(())
}
