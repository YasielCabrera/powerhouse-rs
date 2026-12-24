use ph_model::{DomainError, ModelError, Registry, Value, json};
use ph_model_js::{NodeOptions, inspect, load};
use std::{fs, path::Path, time::Duration};

const FAMILY: &str = "./tests/fixtures/family.ts";

#[test]
fn native_and_ts_have_the_same_definition_and_behavior() {
    let native = ph_sprint_example::model().unwrap();
    let hosted = load("../../interop/sprint.ts", "Sprint").unwrap().remove(0);
    assert_eq!(native.definition(), hosted.definition());
    let mut state = native.initial("global").clone();
    for (kind, input) in [
        ("RENAME_SPRINT", json!({"name":false})),
        ("ADD_TASK", json!({})),
        ("ADD_TASK", json!({"id":7,"title":null})),
        ("ADD_TASK", json!([])),
        ("RENAME_SPRINT", json!({"name":"Launch"})),
        ("SET_GOAL", json!({"goal":"Ship"})),
        ("ADD_TASK", json!({"id":"abc","title":"Publish"})),
        ("ADD_TASK", json!({"id":"abc","title":"Duplicate"})),
        ("COMPLETE_TASK", json!({"id":"missing"})),
        ("COMPLETE_TASK", json!({"id":"abc"})),
    ] {
        let action = json!({"id":"op","scope":"global","type":kind,"input":input});
        let expected = hosted.reduce(&state, &action, &Value::Null);
        let actual = native.reduce(&state, &action, &Value::Null);
        assert_eq!(actual, expected);
        if let Ok(result) = actual {
            state = result.state;
        }
    }
    assert_eq!(state["tasks"][0]["done"], true);
}

/// The state of a document can be the largest part of a call.
#[test]
fn a_call_has_the_state_once() {
    let state = |title: &str| {
        json!({"global":{"name":"Launch","goal":"","tasks":[{"id":"a","title":title,"done":false}]},
            "local":{},"document":{"version":1},"auth":{}})
    };
    let state = state(&"x".repeat(600 * 1024));
    let context = json!({"header":{"id":"doc","name":"Plan"},"state":state,"initialState":{}});
    let action = json!({"id":"op","scope":"global","type":"RENAME_SPRINT","input":{"name":"Next"}});
    // The answer has the state too, so a call with two copies is the largest.
    let options = NodeOptions {
        max_frame_bytes: 1024 * 1024,
        ..Default::default()
    };
    let hosted = options.load("../../interop/sprint.ts", "Sprint").unwrap();
    let native = ph_sprint_example::model().unwrap();
    let expected = native.reduce(&state["global"], &action, &context).unwrap();
    assert_eq!(expected.state["name"], "Next");
    let actual = hosted[0].reduce(&state["global"], &action, &context);
    assert_eq!(actual.unwrap(), expected);
}

#[test]
fn named_and_factory_exports_materialize_and_preserve_domain_errors() {
    for selected in ["", "create", "token", "documentModels"] {
        let models = load(FAMILY, selected).unwrap();
        assert_eq!(models.len(), 2);
        let mut registry = Registry::new();
        registry.register_all(models).unwrap();
        let model = registry.get("example/quota", 1).unwrap();
        let global = model.initial("global");
        let mut action = json!({
            "id":"row", "scope":"global", "type":"LOG_MINUTES", "input":{"minutes":5},
            "context":{"signer":{"signatures":["time, key, input, state, signature"]}}
        });
        let next = model.reduce(global, &action, &Value::Null).unwrap();
        assert_eq!(next.state["minutes"], 5);
        assert_eq!(
            next.dispatches,
            vec![
                json!({"type":"COPY_CHILD_DOCUMENT","input":{"id":"row","newId":"entry-signature"}})
            ]
        );
        action["input"]["minutes"] = json!(25);
        assert_eq!(
            model.reduce(global, &action, &Value::Null).unwrap_err(),
            ModelError::Domain(DomainError::new("QUOTA_EXCEEDED", "QuotaExceeded"))
        );
        action["input"]["minutes"] = json!("not a number");
        let error = model.reduce(global, &action, &Value::Null).unwrap_err();
        assert!(
            matches!(error, ModelError::Invalid(ref message) if message.contains("invalid_type")),
            "{error:?}"
        );
        let toggle = json!({"scope":"local","type":"TOGGLE_QUOTA","input":{}});
        let local = model
            .reduce(model.initial("local"), &toggle, &Value::Null)
            .unwrap();
        assert_eq!(local.state["visible"], true);
        let state = json!({"global":next.state,"local":local.state,"auth":{"x":1}});
        let doc = json!({"state":state,"initialState":state,
            "header":{"name":"New label","id":"a","branch":"main","documentType":model.id()}});
        let out = registry
            .migrate_document(
                model.id(),
                1,
                2,
                &doc,
                &json!({"type":"UPGRADE_DOCUMENT","scope":"document","input":{}}),
            )
            .unwrap();
        assert_eq!(
            out["state"]["global"],
            json!({"minutes":5,"label":"New label"})
        );
        assert_eq!(out["state"]["document"]["version"], 2);
        assert_eq!(out["initialState"]["global"], out["state"]["global"]);
        assert!(out["initialState"].get("document").is_none());
    }
}

#[test]
fn npm_exports_source_resolution_and_extension_discovery() {
    let directory = tempfile::tempdir_in(".").unwrap();
    let package = directory.path().join("node_modules/@example/quota");
    fs::create_dir_all(&package).unwrap();
    fs::write(
        package.join("package.json"),
        r#"{
        "type":"module","name":"@example/quota",
        "exports":{".":{"import":"./index.mjs"},"./document-models":"./models.ts"}
    }"#,
    )
    .unwrap();
    fs::write(
        package.join("index.mjs"),
        "export const editors=[{id:'example/edit'}]; export function subgraphs(){}",
    )
    .unwrap();
    fs::write(
        package.join("models.ts"),
        "export { documentModels, upgradeManifests } from './family.js'",
    )
    .unwrap();
    fs::copy(FAMILY, package.join("family.ts")).unwrap();
    let options = NodeOptions {
        project_root: directory.path().to_owned(),
        ..NodeOptions::default()
    };
    let models = options.load("@example/quota", "").unwrap();
    assert_eq!(models.len(), 2);
    let exports = options.inspect("@example/quota").unwrap();
    assert_eq!(exports[0].name, "editors");
    assert_eq!(exports[0].length, Some(1));
    assert_eq!(exports[1].kind, "function");
    assert!(
        inspect(FAMILY)
            .unwrap()
            .iter()
            .any(|e| e.name == "documentModels")
    );
    assert!(matches!(
        load(FAMILY, "missing"),
        Err(ModelError::Invalid(_))
    ));
}

#[test]
fn bounds_imports_and_frames() {
    let directory = tempfile::tempdir_in(".").unwrap();
    let file = directory.path().join("stall.mjs");
    fs::write(&file, "while (true) {}").unwrap();
    let options = NodeOptions {
        startup_timeout: Duration::from_millis(300),
        ..NodeOptions::default()
    };
    let error = options
        .inspect(Path::new(&file).to_str().unwrap())
        .unwrap_err();
    assert!(
        matches!(error, ModelError::Host(ref message) if message.contains("timed out")),
        "{error:?}"
    );
    let options = NodeOptions {
        max_frame_bytes: 1024,
        ..NodeOptions::default()
    };
    assert!(
        matches!(options.load(FAMILY,""),Err(ModelError::Host(message)) if message.contains("answer of the model is too large. The limit node.modelLimits.maxMessageBytes is 1024"))
    );
    assert!(
        matches!(options.inspect(&"a".repeat(1024)),Err(ModelError::Host(message)) if message.contains("maxMessageBytes is 1024"))
    );
}

#[test]
fn a_slow_import_does_not_use_the_call_deadline() {
    let directory = tempfile::tempdir_in(".").unwrap();
    let file = directory.path().join("slow.mjs");
    fs::write(
        &file,
        "await new Promise((done) => setTimeout(done, 2500)); export const ready = true;",
    )
    .unwrap();
    let options = NodeOptions {
        timeout: Duration::from_secs(1),
        ..NodeOptions::default()
    };
    assert_eq!(
        options.inspect(file.to_str().unwrap()).unwrap()[0].name,
        "ready"
    );
}

#[test]
fn factory_arguments_and_concurrent_clones_are_isolated() {
    let options = NodeOptions::default();
    let model = options
        .load_with(FAMILY, "configured", &[json!(2)])
        .unwrap()
        .remove(0);
    assert_eq!(model.version(), 2);
    let workers = (0..8)
        .map(|index| {
            let model = model.clone();
            std::thread::spawn(move || {
                let action = json!({
                    "type":"LOG_MINUTES", "id":format!("row-{index}"),
                    "scope":"global", "input":{"minutes":index}
                });
                let result = model
                    .reduce(model.initial("global"), &action, &Value::Null)
                    .unwrap();
                assert_eq!(result.state["minutes"], 10 - index);
                assert_eq!(result.dispatches[0]["input"]["id"], format!("row-{index}"));
            })
        })
        .collect::<Vec<_>>();
    for worker in workers {
        worker.join().unwrap();
    }
}

#[test]
fn a_crashed_reducer_stays_a_host_error_and_the_environment_is_explicit() {
    let dir = tempfile::tempdir_in(".").unwrap();
    let module = dir.path().join("crash.ts");
    let fixture = fs::read_to_string(FAMILY)
        .unwrap()
        .replace("state.minutes -= minutes;", "process.exit(15);");
    assert!(fixture.contains("process.exit(15)"));
    fs::write(&module,format!("{fixture}\nexport const leaked = process.env.CARGO_MANIFEST_DIR;\nexport const allowed = process.env.PH_TEST;\nexport const inherited: string[] = Object.keys(process.env).filter((name) => name.toUpperCase() !== 'PATH' && name !== 'PH_TEST' && name !== '__CF_USER_TEXT_ENCODING');")).unwrap();
    let options = NodeOptions {
        environment: [("PH_TEST".into(), "granted".into())].into(),
        ..Default::default()
    };
    let spec = module.to_str().unwrap();
    let exports = options.inspect(spec).unwrap();
    assert!(
        exports
            .iter()
            .any(|e| e.name == "allowed" && e.kind == "string")
    );
    assert!(
        exports
            .iter()
            .any(|e| e.name == "leaked" && e.kind == "undefined")
    );
    let inherited = exports.iter().find(|e| e.name == "inherited").unwrap();
    assert_eq!(inherited.length, Some(usize::from(cfg!(windows))));
    let model = options.load(spec, "family").unwrap().remove(0);
    let action = json!({"type":"LOG_MINUTES","scope":"global","input":{"minutes":1}});
    for _ in 0..2 {
        let error = model
            .reduce(model.initial("global"), &action, &Value::Null)
            .unwrap_err();
        assert!(matches!(error, ModelError::Stopped(_)), "{error}");
    }
}

#[test]
fn hosted_actions_validate_custom_scalars_and_preserve_untransformed_wire_input() {
    let model = load("./tests/fixtures/scalar.ts", "ReferenceModel")
        .unwrap()
        .remove(0);
    let error = model
        .validate_input("global", "SET_REFERENCE", &json!({"reference":"wrong"}))
        .unwrap_err();
    assert!(matches!(error, ModelError::Invalid(_)), "{error}");
    let action = model
        .action(
            "setReference",
            json!({"reference":"  PH-5  "}),
            "op",
            "2026-01-01T00:00:00Z",
        )
        .unwrap();
    assert_eq!(action["input"]["reference"], "  PH-5  ");
    let next = model
        .reduce(model.initial("global"), &action, &Value::Null)
        .unwrap();
    assert_eq!(next.state["reference"], "PH-5");
    assert!(model.accepts_scalar("Reference", &json!("PH-0")).unwrap());
    assert!(!model.accepts_scalar("Reference", &json!("nope")).unwrap());
    assert!(matches!(
        model.validate("global", &json!({"reference":"wrong"})),
        Err(ModelError::Invalid(_))
    ));
}

#[test]
fn partial_re_exports_of_a_family_keep_its_other_versions_and_upgrade() {
    let dir = tempfile::tempdir_in(".").unwrap();
    fs::copy(FAMILY, dir.path().join("family.ts")).unwrap();
    let entry = dir.path().join("main.mjs");
    fs::write(
        &entry,
        r#"
        import {family,token} from './family.ts';
        export const quotaV1=family.at(1);
        export default {documentModels:{quota:token}};
    "#,
    )
    .unwrap();
    let all = load(entry.to_str().unwrap(), "").unwrap();
    assert_eq!(all.len(), 2);
    assert_eq!(all[1].upgrade_from(), Some(1));
    let single = load(entry.to_str().unwrap(), "quotaV1").unwrap();
    assert_eq!(single.len(), 1);
    assert_eq!(single[0].version(), 1);
}

#[test]
fn dynamically_named_commonjs_exports_are_discoverable() {
    let dir = tempfile::tempdir_in(".").unwrap();
    fs::copy(FAMILY, dir.path().join("family.ts")).unwrap();
    let file = dir.path().join("index.cjs");
    fs::write(
        &file,
        r#"
        const {family}=require("./family.ts");
        module.exports = Object.fromEntries([
            ["quota",family],["editors",[{name:"QuotaEditor"}]],["processors",[]],
            ["documentModels",family.modules],["upgradeManifests",[family.upgradeManifest]]
        ]);
    "#,
    )
    .unwrap();
    let file = file.to_str().unwrap();
    let exports = inspect(file).unwrap();
    assert!(
        exports
            .iter()
            .any(|e| e.name == "editors" && e.length == Some(1))
    );
    assert!(
        exports
            .iter()
            .any(|e| e.name == "processors" && e.length == Some(0))
    );
    for selected in ["", "quota", "documentModels"] {
        let models = load(file, selected).unwrap();
        assert_eq!(models.len(), 2);
        assert_eq!(models[1].upgrade_from(), Some(1));
    }
}

#[test]
fn upgrades_accept_a_state_that_breaks_the_schema() {
    let mut registry = Registry::new();
    registry.register_all(load(FAMILY, "").unwrap()).unwrap();
    let model = registry.get("example/quota", 1).unwrap();
    let state = json!({"global":{"minutes":"five"},"local":model.initial("local"),"auth":{}});
    assert!(model.validate("global", &state["global"]).is_err());
    let next = registry.migrate(model.id(), 1, 2, &state).unwrap();
    assert_eq!(next["global"]["minutes"], "five");
}

#[test]
fn a_type_error_in_one_document_leaves_the_model_usable_for_others() {
    let model = load("../../interop/reducers.ts", "Reducers")
        .unwrap()
        .remove(0);
    let send = |kind: &str, input: Value| {
        let action = json!({"type":kind,"scope":"global","input":input});
        model.reduce(model.initial("global"), &action, &Value::Null)
    };
    let error = send("REMOVE_NOTE", json!({"id":"missing"})).unwrap_err();
    let message = "Cannot set properties of undefined (setting 'note')";
    assert_eq!(
        error,
        ModelError::Domain(DomainError::new("REDUCER_ERROR", message))
    );
    assert_eq!(send("BUMP", json!({})).unwrap().state["count"], 1);
}
