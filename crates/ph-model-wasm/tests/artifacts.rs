//! These tests consume real cdylib artifacts built separately for wasm32.
use ph_model::{DomainError, ModelError, Registry, Value, json};
use ph_model_wasm::{load, load_embedded};
use ph_reactor::{Action, Reactor};
use std::{env, fs, path::PathBuf};

fn target(name: &str) -> PathBuf {
    env::var_os(name)
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../target"))
}

#[test]
#[ignore = "build ph-sprint-example for wasm32-unknown-unknown --release first"]
fn native_and_wasm_dispatch_are_interchangeable() {
    let wasm = fs::read(
        target("PH_GUEST_TARGET").join("wasm32-unknown-unknown/release/ph_sprint_example.wasm"),
    )
    .unwrap();
    let native = ph_sprint_example::model().unwrap();
    let model = load_embedded(&wasm).unwrap();
    assert_eq!(model.definition(), native.definition());
    let mut state = native.initial("global").clone();
    for (kind, input) in [
        ("RENAME_SPRINT", json!({"name":"✅".repeat(3000)})),
        ("ADD_TASK", json!({"id":"x","title":"Proof"})),
        ("ADD_TASK", json!({"id":"x","title":"Duplicate"})),
        ("COMPLETE_TASK", json!({"id":"x"})),
    ] {
        let action = json!({"type":kind,"scope":"global","input":input});
        let expected = native.reduce(&state, &action, &Value::Null);
        let next = model.reduce(&state, &action, &Value::Null);
        assert_eq!(next, expected);
        if let Ok(next) = next {
            state = next.state;
        }
    }
    assert_eq!(state["tasks"][0]["done"], true);
    let mut wrong = model.definition().clone();
    wrong["model"]["description"] = json!("Different");
    assert!(load(&wasm, wrong).is_err());
}

/// `ph-sprint-example` compares the native model with the one of TypeScript.
#[test]
#[ignore = "build the examples of ph-sprint-example for wasm32-unknown-unknown --release first"]
fn a_guest_refuses_another_text_as_the_native_model() {
    let wasm = "wasm32-unknown-unknown/release/examples/options_model.wasm";
    let guest = load_embedded(&fs::read(target("PH_GUEST_TARGET").join(wasm)).unwrap()).unwrap();
    let native = ph_sprint_example::options::model().unwrap();
    assert_eq!(guest.definition(), native.definition());
    let state = native.initial("global");
    for (format, accepted) in [("v1.0", true), ("v1x0", false)] {
        let action = json!({"type":"AGREE","scope":"global","input":{"format":format}});
        let result = guest.reduce(state, &action, &Value::Null);
        assert_eq!(result, native.reduce(state, &action, &Value::Null));
        assert_eq!(result.is_ok(), accepted, "{format}");
    }
}

/// The name of the error is in the definition of the guest.
#[tokio::test]
#[ignore = "build the examples of ph-system-models for wasm32-unknown-unknown --release first"]
async fn a_refused_operation_has_the_name_of_its_error() -> anyhow::Result<()> {
    let guest = "wasm32-unknown-unknown/release/examples/reactor_group_model.wasm";
    let guest = load_embedded(&fs::read(target("PH_GUEST_TARGET").join(guest))?)?;
    let mut registry = Registry::new();
    registry.register_all([guest])?;
    let reactor = Reactor::memory(registry)?;
    let group = reactor.create("powerhouse/reactor-group", Default::default());
    let group = group.await?.document().await?.key();
    let action = Action::new("REMOVE_MEMBER", json!({"address":"0xAb"}));
    let job = reactor.execute(&group, vec![action]).await?;
    let outcomes = job.result.expect("a result").outcomes;
    assert_eq!(
        json!(outcomes.into_values().collect::<Vec<_>>()),
        json!([{
            "kind":"reducer-error", "code":"MEMBER_NOT_FOUND", "name":"MemberNotFound",
            "message":"Address is not a member: 0xAb"
        }])
    );
    Ok(())
}

/// Numbers whose decimal text a careless parser rounds two times.
fn decimals() -> Vec<f64> {
    let mut seed = 0x9e37_79b9_7f4a_7c15_u64;
    let mut next = || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed
    };
    let mut numbers = vec![0.999_999_999_999_999_9, 1.400_000_000_000_000_1];
    while numbers.len() < 5_002 {
        numbers.push((next() >> 11) as f64 / 9_007_199_254_740_992. * 1_000.);
    }
    while numbers.len() < 10_002 {
        // Of any size, but small enough for their sum.
        let number = f64::from_bits(next());
        if number.abs() < 1e300 {
            numbers.push(number);
        }
    }
    numbers
}

/// The guest gets no feature of another crate, as in `ph-rs build`.
#[test]
#[ignore = "builds a guest for wasm32-unknown-unknown"]
fn a_guest_calculates_decimals_as_the_native_model() {
    let folder = target("PH_GUEST_TARGET");
    let built = std::process::Command::new(env!("CARGO"))
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .args(["build", "--quiet", "--locked", "-p", "ph-sprint-example"])
        .args(["--example", "decimals_model", "--no-default-features"])
        .args(["--features", "ph-model/guest", "--release"])
        .args(["--target", "wasm32-unknown-unknown", "--target-dir"])
        .arg(&folder)
        .status()
        .unwrap();
    assert!(built.success());
    let wasm = folder.join("wasm32-unknown-unknown/release/examples/decimals_model.wasm");
    let guest = load_embedded(&fs::read(wasm).unwrap()).unwrap();
    let native = ph_sprint_example::decimals::model().unwrap();
    let mut state = native.initial("global").clone();
    let mut inputs: Vec<_> = decimals().chunks(500).map(<[f64]>::to_vec).collect();
    let random = inputs.len();
    inputs.extend((0..50).map(|_| vec![0.1]));
    for (step, values) in inputs.into_iter().enumerate() {
        if step == random {
            state = native.initial("global").clone();
        }
        let action = json!({"type":"ADD","scope":"global","input":{"values":values}});
        let expected = native.reduce(&state, &action, &Value::Null).unwrap();
        let next = guest.reduce(&state, &action, &Value::Null).unwrap();
        // Not the complete states, because a difference would print them.
        assert!(next == expected, "step {step}");
        state = next.state;
    }
}

#[test]
#[ignore = "build the ledger guest and its materialized definition first"]
fn runs_the_existing_ledger_guest_and_approved_definition() {
    let target = target("PH_LEDGER_TARGET");
    let ledger = fs::read(target.join("wasm32-unknown-unknown/release/ledger.wasm")).unwrap();
    let definition =
        serde_json::from_slice(&fs::read(target.join("ledger.definition.json")).unwrap()).unwrap();
    let mut malformed: Value =
        serde_json::from_slice(&fs::read(target.join("ledger.definition.json")).unwrap()).unwrap();
    malformed["specifications"][0]["modules"][0]["operations"][0]["input"]["fields"][0]["type"]["name"] =
        json!("Boolean");
    assert!(
        matches!(load(&ledger,malformed),Err(ModelError::Host(message)) if message.contains("signature"))
    );
    let model = load(&ledger, definition).unwrap();
    let add =
        json!({"type":"ADD_ENTRY","scope":"global","input":{"id":"a","label":"Work","points":42}});
    let next = model
        .reduce(model.initial("global"), &add, &Value::Null)
        .unwrap();
    assert_eq!(next.state["total"], 42);
    assert_eq!(
        model.reduce(&next.state, &add, &Value::Null).unwrap_err(),
        ModelError::Domain(DomainError::new("REDUCER_ERROR", "duplicate entry id"))
    );
}

#[test]
#[ignore = "build the board_model Wasm example first"]
fn a_versioned_guest_validates_nested_types_dispatches_and_upgrades() {
    let bytes = fs::read(
        target("PH_GUEST_TARGET").join("wasm32-unknown-unknown/release/examples/board_model.wasm"),
    )
    .unwrap();
    let mut registry = ph_model::Registry::new();
    registry
        .register_all(ph_model_wasm::load_all(&bytes).unwrap())
        .unwrap();
    let old = registry.get("lab/board", 1).unwrap();
    let new = registry.get("lab/board", 2).unwrap();
    assert_eq!(old.definition(), new.definition());
    let state = json!({"global":{"title":"Preserve"},"local":{},"document":{"version":1}});
    let next = registry.migrate(old.id(), 1, 2, &state).unwrap();
    assert_eq!(
        next["global"],
        json!({"title":"Preserve","items":[],"budget":0.0,"history":[]})
    );
    assert_eq!(next["local"], json!({"selected":null,"filters":[]}));
    let mut action = json!({"id":"op-1","type":"ADD_ITEM","scope":"global","input":{"item":{
        "id":"x","title":" ","status":"PLANNED","dueAt":null
    }}});
    assert!(matches!(
        new.reduce(&next["global"], &action, &Value::Null),
        Err(ModelError::Invalid(_))
    ));
    assert!(matches!(
        new.validate_input("global", "ADD_ITEM", &action["input"]),
        Err(ModelError::Invalid(_))
    ));
    action["input"]["item"]["title"] = json!("Work");
    new.validate_input("global", "ADD_ITEM", &action["input"])
        .unwrap();
    action["input"]["item"]
        .as_object_mut()
        .unwrap()
        .remove("status");
    let transition = new.reduce(&next["global"], &action, &Value::Null).unwrap();
    assert_eq!(transition.state["items"][0]["status"], "PLANNED");
    assert_eq!(
        transition.state["history"],
        json!([{"__typename":"ItemAdded","source":"op-1","item":"x"}])
    );
    let mut invalid = transition.state.clone();
    invalid["items"][0]["title"] = json!(" ");
    assert!(!new.accepts_scalar("ItemTitle", &json!(" ")).unwrap());
    assert!(matches!(
        new.validate("global", &invalid),
        Err(ModelError::Invalid(_))
    ));
    assert_eq!(
        transition.dispatches,
        vec![
            json!({"type":"CREATE_CHILD_DOCUMENT","input":{"id":"x","documentType":"lab/sprint"}})
        ]
    );
    let select = json!({"type":"SELECT_ITEM","scope":"local","input":{"id":"x"}});
    let local = new.reduce(&next["local"], &select, &Value::Null).unwrap();
    assert_eq!(local.state["selected"], "x");
}
