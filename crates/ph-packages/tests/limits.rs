#![cfg(feature = "quickjs")]
//! The limits of the operator reach the hosts that run no process. The tests
//! of `ph-runtime` cover Node.
use ph_model::{ModelError, Registry, json};
use ph_packages::{Artifact, Binding, ModelLimits, ModelPin, PackageLoader, PackageManifest};
use std::fs;

const NAME: &str = "@team/limited";

/// Install one file with small limits for its package only.
fn install(file: &str, content: &[u8], seconds: u64) -> ModelError {
    let folder = tempfile::tempdir().unwrap();
    fs::write(folder.path().join(file), content).unwrap();
    let provides = vec![ModelPin::new(&ph_sprint_example::model().unwrap()).unwrap()];
    let path = file.to_owned();
    let mut manifest = PackageManifest::new(NAME);
    manifest.models.push(if file.ends_with(".wasm") {
        Binding::Wasm {
            path,
            definition: None,
            provides,
        }
    } else {
        Binding::QuickJs { path, provides }
    });
    let artifact = Artifact::capture(folder.path(), file).unwrap();
    manifest.artifacts.push(artifact);
    let approved = folder.path().join("powerhouse.json");
    fs::write(&approved, serde_json::to_vec(&manifest).unwrap()).unwrap();
    let limits = json!({"callSeconds": 600, "workerMemoryMb": 1024, "packages": {
        NAME: {"callSeconds": seconds, "workerMemoryMb": 128, "maxMessageBytes": 1 << 20}
    }});
    let mut loader = PackageLoader::default();
    loader.limits = serde_json::from_value::<ModelLimits>(limits).unwrap();
    let installed = loader.install(&mut Registry::new(), &approved);
    installed.expect_err("the limit has no effect")
}
fn wasm(run: &str) -> Vec<u8> {
    wat::parse_str(format!(
        r#"(module (memory (export "memory") 1)
        (func (export "prepare") (param i32) (result i32) i32.const 0)
        (func (export "run") (result i32) {run})
        (func (export "output") (result i32) i32.const 0))"#
    ))
    .unwrap()
}

#[test]
fn webassembly_has_the_limits_of_its_package() {
    for (run, limit) in [
        (
            "(loop br 0) i32.const 0",
            "callSeconds is 100000000 WebAssembly instructions",
        ),
        ("i32.const 2048 memory.grow", "workerMemoryMb is 128 MB"),
        ("i32.const 1048577", "maxMessageBytes is 1048576"),
    ] {
        let error = install("guest.wasm", &wasm(run), 1).to_string();
        assert!(
            error.contains(&format!("node.modelLimits.{limit}")),
            "{error}"
        );
    }
}

#[test]
fn quickjs_has_the_limits_of_its_package() {
    // A slow computer needs more than a second to fill the memory.
    for (seconds, script, limit) in [
        (1, "for (;;) {}", "callSeconds is 1 second"),
        (
            60,
            "const all = []; for (;;) all.push('x'.repeat(1 << 20) + all.length);",
            "workerMemoryMb is 128 MB",
        ),
    ] {
        let error = install("model.js", script.as_bytes(), seconds).to_string();
        assert!(
            error.contains(&format!("node.modelLimits.{limit}")),
            "{error}"
        );
    }
}
