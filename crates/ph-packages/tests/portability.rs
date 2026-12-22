#![cfg(feature = "quickjs")]
//! One pinned definition, four independently approved implementations.
use ph_model::{DomainError, Model, ModelError, Registry, Value, json};
use ph_packages::{Artifact, Binding, ModelPin, PackageLoader, PackageManifest};
use std::{
    env, fs,
    path::{Path, PathBuf},
    process::Command,
};

fn deploy(root: &Path, loader: &PackageLoader, binding: Binding, files: &[&str]) -> Model {
    let mut manifest = PackageManifest::new("lab/sprint");
    manifest.models.push(binding);
    for file in files {
        manifest
            .artifacts
            .push(Artifact::capture(root, file).unwrap());
    }
    let approved = root.join("sprint.ph.json");
    fs::write(&approved, serde_json::to_vec(&manifest).unwrap()).unwrap();
    let mut registry = Registry::new();
    let installed = loader.install(&mut registry, &approved).unwrap();
    assert_eq!(installed.len(), 1);
    registry.get("lab/sprint", 1).unwrap().clone()
}

#[test]
#[ignore = "build ph-sprint-example for wasm32-unknown-unknown --release first"]
fn approved_native_node_wasm_and_quickjs_replay_each_others_actions() {
    let scratch = tempfile::tempdir_in(".").unwrap();
    let root = scratch.path();
    let target = env::var_os("PH_GUEST_TARGET")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../target"));
    fs::copy(
        target.join("wasm32-unknown-unknown/release/ph_sprint_example.wasm"),
        root.join("guest.wasm"),
    )
    .unwrap();
    fs::copy("../../interop/sprint.ts", root.join("sprint.ts")).unwrap();
    let build = Command::new("node")
        .args([
            "../ph-model-js/bundle.mjs",
            "../../interop/sprint.ts",
            "Sprint",
        ])
        .arg(root.join("sprint.js"))
        .status()
        .unwrap();
    assert!(build.success());

    let pin = ModelPin::new(&ph_sprint_example::model().unwrap()).unwrap();
    let mut loader = PackageLoader::default();
    let node = deploy(
        root,
        &loader,
        Binding::Node {
            path: "sprint.ts".into(),
            export: "Sprint".into(),
            args: vec![],
            provides: vec![pin.clone()],
        },
        &["sprint.ts"],
    );
    loader.node = None;
    let wasm = deploy(
        root,
        &loader,
        Binding::Wasm {
            path: "guest.wasm".into(),
            definition: None,
            provides: vec![pin.clone()],
        },
        &["guest.wasm"],
    );
    loader.wasm = None;
    let quick = deploy(
        root,
        &loader,
        Binding::QuickJs {
            path: "sprint.js".into(),
            provides: vec![pin.clone()],
        },
        &["sprint.js"],
    );
    loader.quickjs = None;
    loader
        .register_native("sprint", || Ok(vec![ph_sprint_example::model()?]))
        .unwrap();
    let native = deploy(
        root,
        &loader,
        Binding::Native {
            factory: "sprint".into(),
            provides: vec![pin],
        },
        &[],
    );

    let hosts = [native, node, wasm, quick];
    let mut states = hosts
        .each_ref()
        .map(|model| model.initial("global").clone());
    for (index, (creator, input)) in [
        ("renameSprint", json!({"name":"Trial"})),
        ("setGoal", json!({"goal":"Prove compatibility"})),
        ("addTask", json!({"id":"a","title":"Replay"})),
        ("completeTask", json!({"id":"a"})),
    ]
    .into_iter()
    .enumerate()
    {
        let action = hosts[index]
            .action(
                creator,
                input,
                &format!("row-{index}"),
                "2026-01-01T00:00:00Z",
            )
            .unwrap();
        for (model, state) in hosts.iter().zip(&mut states) {
            *state = model.reduce(state, &action, &Value::Null).unwrap().state;
        }
        assert!(states.iter().all(|state| state == &states[0]));
    }
    assert_eq!(states[0]["tasks"][0]["done"], true);
    let duplicate = hosts[3]
        .action(
            "addTask",
            json!({"id":"a","title":"Duplicate"}),
            "again",
            "2026-01-01T00:00:00Z",
        )
        .unwrap();
    for (model, state) in hosts.iter().zip(&states) {
        assert_eq!(
            model.reduce(state, &duplicate, &Value::Null).unwrap_err(),
            ModelError::Domain(DomainError::new("DUPLICATE_TASK", "DuplicateTask"))
        );
    }
}
