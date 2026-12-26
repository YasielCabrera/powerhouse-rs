//! Packages whose files come from another storage than a folder.
#![cfg(feature = "quickjs")]
use ph_model::{ModelError, Registry, Result, Value, json};
use ph_packages::{
    Artifact, Binding, ModelPin, PackageLoader, PackageManifest, sha256, verify_files,
};
use std::{collections::BTreeMap, path::Path};

type Files = BTreeMap<String, Vec<u8>>;

fn bundled() -> (PackageManifest, Files) {
    let here = Path::new(env!("CARGO_MANIFEST_DIR"));
    let root = here.join("../..");
    let bundle = ph_model_js::bundle(&root, &root, "./interop/sprint.ts", "Sprint").unwrap();
    let mut package = PackageManifest::new("example/sprint");
    package.artifacts.push(Artifact {
        path: "sprint.js".into(),
        sha256: sha256(bundle.as_bytes()),
    });
    package.models.push(Binding::QuickJs {
        path: "sprint.js".into(),
        provides: vec![ModelPin::new(&ph_sprint_example::model().unwrap()).unwrap()],
    });
    let files = [("sprint.js".to_owned(), bundle.into_bytes())];
    (package, files.into())
}

fn install(loader: &PackageLoader, manifest: &PackageManifest, files: &Files) -> Result<Registry> {
    let read = |path: &str| {
        let missing = || ModelError::Unavailable(format!("no file {path}"));
        files.get(path).cloned().ok_or_else(missing)
    };
    let package = verify_files(&serde_json::to_vec(manifest).unwrap(), read)?;
    assert!(package.in_memory());
    let mut registry = Registry::new();
    loader.install_verified(&mut registry, &package)?;
    Ok(registry)
}

fn message(result: Result<Registry>) -> String {
    match result {
        Ok(_) => panic!("the package was installed"),
        Err(error) => error.to_string(),
    }
}

#[test]
fn a_package_needs_no_folder() {
    let (manifest, files) = bundled();
    let mut loader = PackageLoader::default();
    let registry = install(&loader, &manifest, &files).unwrap();
    let model = registry.get("lab/sprint", 1).unwrap();
    let action = json!({"scope":"global","type":"RENAME_SPRINT","input":{"name":"Stored"}});
    let next = model
        .reduce(model.initial("global"), &action, &Value::Null)
        .unwrap();
    assert_eq!(next.state["name"], "Stored");

    let mut changed = files.clone();
    changed.get_mut("sprint.js").unwrap().push(b' ');
    let error = message(install(&loader, &manifest, &changed));
    assert!(error.contains("digest mismatch for sprint.js"), "{error}");
    let error = message(install(&loader, &manifest, &Files::new()));
    assert!(error.contains("no file sprint.js"), "{error}");

    // The host allows less than the operator.
    loader.limits.worker_memory_mb = Some(256);
    loader.max_memory_bytes = Some(1024 * 1024);
    let error = message(install(&loader, &manifest, &files));
    assert!(error.contains("out of memory"), "{error}");
    assert!(error.contains("1 MB"), "{error}");
}

#[test]
fn a_package_that_needs_node_is_refused_with_the_reason() {
    let (mut manifest, files) = bundled();
    let provides = manifest.models[0].provides().to_vec();
    manifest.models = vec![Binding::Node {
        path: "sprint.js".into(),
        export: "Sprint".into(),
        args: vec![],
        provides,
    }];
    let mut loader = PackageLoader::default();
    loader.node = None;
    let error = message(install(&loader, &manifest, &files));
    assert!(error.contains("example/sprint need Node"), "{error}");
    assert!(error.contains("ph-rs package bundle --models"), "{error}");
}
