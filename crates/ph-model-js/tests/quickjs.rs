#![cfg(feature = "quickjs")]

use ph_model::{DomainError, ModelError, Registry, Value, json};
use ph_model_js::{QuickJsOptions, load_bundle};
use std::{fs, process::Command, time::Duration};

fn bundle(source: &str, export: &str) -> String {
    let temp = tempfile::tempdir_in(".").unwrap();
    let path = temp.path().join("bundle.js");
    let status = Command::new("node")
        .args(["bundle.mjs", source, export])
        .arg(&path)
        .status()
        .unwrap();
    assert!(status.success());
    fs::read_to_string(path).unwrap()
}

#[test]
fn native_and_quickjs_models_agree_on_state_and_typed_failures() {
    let source = bundle("../../interop/sprint.ts", "Sprint");
    let model = load_bundle(&source).unwrap().remove(0);
    let native = ph_sprint_example::model().unwrap();
    assert_eq!(model.definition(), native.definition());
    let add = json!({"scope":"global","type":"ADD_TASK","input":{"id":"x","title":"One"}});
    assert!(matches!(
        model.validate_input("global", "ADD_TASK", &json!({"id":42})),
        Err(ModelError::Invalid(_))
    ));
    model
        .validate_input("global", "ADD_TASK", &add["input"])
        .unwrap();
    let next = model
        .reduce(model.initial("global"), &add, &Value::Null)
        .unwrap();
    assert_eq!(
        next,
        native
            .reduce(native.initial("global"), &add, &Value::Null)
            .unwrap()
    );
    assert_eq!(
        model.reduce(&next.state, &add, &Value::Null).unwrap_err(),
        ModelError::Domain(DomainError::new("DUPLICATE_TASK", "DuplicateTask"))
    );
}

#[test]
fn bundle_preserves_version_chains_and_local_state() {
    let source = bundle("./tests/fixtures/family.ts", "family");
    let mut registry = Registry::new();
    registry
        .register_all(load_bundle(&source).unwrap())
        .unwrap();
    let model = registry.get("example/quota", 1).unwrap();
    let local = model
        .reduce(
            model.initial("local"),
            &json!({"scope":"local","type":"TOGGLE_QUOTA","input":{}}),
            &Value::Null,
        )
        .unwrap();
    assert_eq!(local.state["visible"], true);
    let upgraded = registry
        .migrate(
            model.id(),
            1,
            2,
            &json!({"global":model.initial("global"),"local":local.state}),
        )
        .unwrap();
    assert_eq!(upgraded["global"]["label"], model.id());
    assert_eq!(upgraded["local"]["visible"], true);
}

#[test]
fn interrupts_runaway_code_and_refuses_oversized_bundles() {
    let options = QuickJsOptions {
        timeout: Duration::from_millis(100),
        ..Default::default()
    };
    let error = options.load("while(true){}").unwrap_err();
    assert!(
        matches!(error,ModelError::Host(ref m) if m.contains("interrupt")),
        "{error}"
    );
    let options = QuickJsOptions {
        max_bundle_bytes: 5,
        ..Default::default()
    };
    assert!(matches!(options.load("nothing"),Err(ModelError::Host(m)) if m.contains("size limit")));
}

#[test]
fn custom_scalar_predicates_validate_external_state() {
    let source = bundle("./tests/fixtures/scalar.ts", "ReferenceModel");
    let model = load_bundle(&source).unwrap().remove(0);
    assert!(model.accepts_scalar("Reference", &json!("PH-0")).unwrap());
    assert!(
        !model
            .accepts_scalar("Reference", &json!("missing"))
            .unwrap()
    );
    assert!(matches!(
        model.validate("global", &json!({"reference":"wrong"})),
        Err(ModelError::Invalid(_))
    ));
}
