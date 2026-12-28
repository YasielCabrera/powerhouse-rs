use futures::executor::block_on;
use ph_model::{Model, ModelBuilder, ModelError, Registry, Value, json};
use ph_packages::{
    Artifact, Binding, ExtensionEntry, Folder, ModelPin, PackageFiles, PackageLoader,
    PackageManifest, VerifiedPackage, install, sha256, verify, verify_stored,
};
use std::{
    fs,
    path::{Path, PathBuf},
};

const SPRINT: &[u8] = include_bytes!("../../../interop/sprint.ts");

fn save(dir: &Path, manifest: &PackageManifest) -> PathBuf {
    let path = dir.join("package.ph.json");
    fs::write(&path, serde_json::to_vec_pretty(manifest).unwrap()).unwrap();
    path
}

/// Check the files in the folder, and the same ones in a storage that finds
/// them by their digests.
fn verify_both(dir: &Path, manifest: &PackageManifest) -> Result<VerifiedPackage, ModelError> {
    let storage = Folder::new(dir.join("files"));
    for artifact in &manifest.artifacts {
        if let Ok(bytes) = fs::read(dir.join(&artifact.path)) {
            block_on(storage.write(&artifact.sha256, bytes)).unwrap();
        }
    }
    let text = serde_json::to_vec(manifest).unwrap();
    let stored = block_on(verify_stored(&text, &storage));
    let package = verify(&save(dir, manifest));
    match (&package, stored) {
        (Ok(one), Ok(other)) => {
            assert!(one.paths().eq(other.paths()));
            for path in one.paths() {
                assert_eq!(one.bytes(path).unwrap(), other.bytes(path).unwrap());
            }
        }
        (Err(one), Err(other)) => {
            let other = other.downcast_ref::<ModelError>().unwrap();
            let kinds = [one, other].map(std::mem::discriminant);
            assert_eq!(kinds[0], kinds[1], "{one}\n{other}");
        }
        (one, other) => panic!("{one:?}\n{other:?}"),
    }
    package
}

fn approved_node(dir: &Path) -> PackageManifest {
    let mut package = PackageManifest::new("example/sprint");
    let path = "sprint.ts".to_owned();
    fs::write(dir.join(&path), SPRINT).unwrap();
    package.artifacts.push(Artifact {
        path: path.clone(),
        sha256: sha256(SPRINT),
    });
    let pin = ModelPin::new(&ph_sprint_example::model().unwrap()).unwrap();
    package.models.push(Binding::Node {
        path,
        export: "Sprint".into(),
        args: vec![],
        provides: vec![pin],
    });
    package
}

#[test]
fn verifies_extensions_and_installs_a_real_ts_model_on_cold_restart() {
    let dir = tempfile::tempdir_in(".").unwrap();
    let mut manifest = approved_node(dir.path());
    let code = b"export const subgraphs=[{name:'Sprint'}]";
    fs::write(dir.path().join("graphs.mjs"), code).unwrap();
    manifest.artifacts.push(Artifact {
        path: "graphs.mjs".into(),
        sha256: sha256(code),
    });
    manifest.extensions.push(ExtensionEntry {
        kind: "subgraph".into(),
        path: "graphs.mjs".into(),
        export: "subgraphs".into(),
        options: json!({"route":"sprint"}),
    });
    let path = save(dir.path(), &manifest);
    let package = verify(&path).unwrap();
    assert_eq!(
        package.extensions[0].path,
        dir.path().canonicalize().unwrap().join("graphs.mjs")
    );
    assert_eq!(package.extensions[0].options["route"], "sprint");
    for _ in 0..2 {
        let mut registry = Registry::new();
        let installed = install(&mut registry, &path).unwrap();
        assert_eq!(installed.len(), 1);
        let model = registry.get("lab/sprint", 1).unwrap();
        let next = model
            .reduce(
                model.initial("global"),
                &json!({
                    "scope":"global","type":"RENAME_SPRINT","input":{"name":"Approved"}
                }),
                &Value::Null,
            )
            .unwrap();
        assert_eq!(next.state["name"], "Approved");
        assert!(install(&mut registry, &path).is_err());
        assert_eq!(registry.iter().count(), 1);
    }
    fs::write(dir.path().join("graphs.mjs"), "changed").unwrap();
    assert!(package.recheck().is_err());
    assert!(verify(&path).is_err());
}

/// An operator can approve many packages, and a server installs few of them.
#[test]
fn an_approved_folder_stays_on_the_disk() {
    let dir = tempfile::tempdir_in(".").unwrap();
    let path = save(dir.path(), &approved_node(dir.path()));
    let package = verify(&path).unwrap();
    assert_eq!(package.memory(), 0);
    assert_eq!(package.bytes("sprint.ts").unwrap(), SPRINT);
    assert!(package.has("sprint.ts") && !package.has("package.ph.json"));
    assert!(package.bytes("package.ph.json").is_err());

    let file = dir.path().join("sprint.ts");
    fs::write(&file, "changed").unwrap();
    let error = package.bytes("sprint.ts").unwrap_err();
    assert!(error.to_string().contains("artifact changed: sprint.ts"));
    fs::remove_file(&file).unwrap();
    assert!(package.bytes("sprint.ts").is_err());
    fs::write(&file, SPRINT).unwrap();
    assert_eq!(package.bytes("sprint.ts").unwrap(), SPRINT);
}

#[test]
fn refuses_unlisted_files_invalid_paths_host_versions_and_changed_contents() {
    let dir = tempfile::tempdir_in(".").unwrap();
    let original = approved_node(dir.path());
    let mut package = original.clone();
    package.artifacts.clear();
    assert!(verify_both(dir.path(), &package).is_err());
    let mut package = original.clone();
    package.host_api = 2;
    assert!(matches!(
        verify_both(dir.path(), &package),
        Err(ModelError::Unavailable(_))
    ));
    for invalid in [
        "../sprint.ts",
        "/sprint.ts",
        "C:\\sprint.ts",
        "./sprint.ts",
        "a//b.ts",
        "a/../sprint.ts",
    ] {
        let mut package = original.clone();
        package.artifacts[0].path = invalid.into();
        assert!(matches!(
            verify_both(dir.path(), &package),
            Err(ModelError::Invalid(_))
        ));
    }
    verify_both(dir.path(), &original).unwrap();
    let path = save(dir.path(), &original);
    let approved = verify(&path).unwrap();
    fs::write(
        dir.path().join("sprint.ts"),
        b"throw Error('should never be loaded')",
    )
    .unwrap();
    let mut registry = Registry::new();
    assert!(
        matches!(PackageLoader::default().install_verified(&mut registry,&approved),Err(ModelError::Invalid(message)) if message.contains("changed"))
    );
    assert!(
        matches!(install(&mut registry,&path), Err(ModelError::Invalid(message)) if message.contains("digest mismatch"))
    );
    assert_eq!(registry.iter().count(), 0);
}

#[cfg(unix)]
#[test]
fn rejects_file_and_directory_symlinks() {
    use std::os::unix::fs::symlink;
    let dir = tempfile::tempdir_in(".").unwrap();
    let mut manifest = approved_node(dir.path());
    let alias = dir.path().join("alias");
    symlink("sprint.ts", &alias).unwrap();
    manifest.artifacts[0].path = "alias".into();
    assert!(
        matches!(verify(&save(dir.path(),&manifest)), Err(ModelError::Invalid(e)) if e.contains("symlink"))
    );
    fs::remove_file(&alias).unwrap();
    symlink(".", &alias).unwrap();
    manifest.artifacts[0].path = "alias/sprint.ts".into();
    assert!(
        matches!(verify(&save(dir.path(),&manifest)), Err(ModelError::Invalid(e)) if e.contains("symlink"))
    );
}

fn local() -> Model {
    ModelBuilder::new(
        "app/local",
        "Local",
        1,
        ph_sprint_example::Sprint::default(),
    )
    .build()
    .unwrap()
}

#[test]
fn native_factories_and_dependencies_are_explicit_and_atomic() {
    let dir = tempfile::tempdir_in(".").unwrap();
    let mut package = PackageManifest::new("test/native");
    let sprint = ph_sprint_example::model().unwrap();
    package.requires.push(ModelPin::new(&sprint).unwrap());
    let local_pin = ModelPin::new(&local()).unwrap();
    package.models.push(Binding::Native {
        factory: "local".into(),
        provides: vec![local_pin],
    });
    let path = save(dir.path(), &package);
    let mut loader = PackageLoader::default();
    loader
        .register_native("local", || Ok(vec![local()]))
        .unwrap();
    let mut registry = Registry::new();
    assert!(
        matches!(loader.install(&mut registry,&path),Err(ModelError::Unavailable(e)) if e.contains("dependency"))
    );
    registry.register(sprint).unwrap();
    assert!(
        matches!(install(&mut registry,&path),Err(ModelError::Unavailable(e)) if e.contains("factory"))
    );
    let pending = ModelBuilder::new(
        "app/pending",
        "Pending",
        1,
        ph_sprint_example::Sprint::default(),
    )
    .build()
    .unwrap();
    let pin = ModelPin::new(&pending).unwrap();
    package.models.push(Binding::Native {
        factory: "pending".into(),
        provides: vec![pin],
    });
    // The first factory succeeds. The second returns different metadata.
    loader
        .register_native("pending", || {
            Ok(vec![
                ModelBuilder::new(
                    "app/pending",
                    "Pending",
                    1,
                    ph_sprint_example::Sprint::default(),
                )
                .description("changed")
                .build()?,
            ])
        })
        .unwrap();
    assert!(
        matches!(loader.install(&mut registry,&save(dir.path(),&package)),Err(ModelError::Invalid(e)) if e.contains("approval"))
    );
    assert!(registry.latest("app/local").is_none());
    package.models.pop();
    loader
        .install(&mut registry, &save(dir.path(), &package))
        .unwrap();
    assert_eq!(registry.iter().count(), 2);
}

#[test]
fn every_local_import_in_a_node_package_requires_approval() {
    let dir = tempfile::tempdir_in(".").unwrap();
    let mut manifest = approved_node(dir.path());
    let index = b"export { Sprint } from './sprint.ts';";
    fs::write(dir.path().join("index.mjs"), index).unwrap();
    let source = manifest.artifacts.pop().unwrap();
    manifest.artifacts.push(Artifact {
        path: "index.mjs".into(),
        sha256: sha256(index),
    });
    let Binding::Node { path, .. } = &mut manifest.models[0] else {
        panic!()
    };
    *path = "index.mjs".to_owned();
    let mut registry = Registry::new();
    let error = install(&mut registry, &save(dir.path(), &manifest)).unwrap_err();
    assert!(
        matches!(error,ModelError::Invalid(ref message) if message.contains("Unapproved local module")),
        "{error:?}"
    );
    assert!(registry.latest("lab/sprint").is_none());
    manifest.artifacts.push(source);
    install(&mut registry, &save(dir.path(), &manifest)).unwrap();
    assert!(registry.latest("lab/sprint").is_some());
}

#[test]
fn approved_node_factories_receive_their_declared_configuration() {
    let dir = tempfile::tempdir_in(".").unwrap();
    let mut package = approved_node(dir.path());
    let file = "factory.mjs";
    fs::write(
        dir.path().join(file),
        r#"
        import {Sprint} from "./sprint.ts";
        export async function create(version,config) {
            if(version !== 1 || config.mode!=="public") throw Error("wrong arguments");
            return [Sprint];
        }
    "#,
    )
    .unwrap();
    package
        .artifacts
        .push(Artifact::capture(dir.path(), file).unwrap());
    let Binding::Node {
        path, export, args, ..
    } = &mut package.models[0]
    else {
        unreachable!()
    };
    *path = file.into();
    args.extend([json!(1), json!({"mode":"public"})]);
    *export = "create".into();
    let mut registry = Registry::new();
    install(&mut registry, &save(dir.path(), &package)).unwrap();
    assert_eq!(registry.latest("lab/sprint").unwrap().version(), 1);
    let Binding::Node { export, .. } = &mut package.models[0] else {
        unreachable!()
    };
    export.clear();
    assert!(matches!(
        verify(&save(dir.path(), &package)),
        Err(ModelError::Invalid(_))
    ));
}

#[test]
fn a_stopped_model_never_restarts_from_changed_files() {
    let dir = tempfile::tempdir_in(".").unwrap();
    let mut manifest = approved_node(dir.path());
    let source = String::from_utf8(SPRINT.to_vec())
        .unwrap()
        .replace("state.goal = input.goal;", "process.exit(3);");
    assert!(source.contains("process.exit(3)"));
    let path = dir.path().join("sprint.ts");
    fs::write(&path, &source).unwrap();
    manifest.artifacts[0].sha256 = sha256(source.as_bytes());
    let mut registry = Registry::new();
    install(&mut registry, &save(dir.path(), &manifest)).unwrap();
    let model = registry.latest("lab/sprint").unwrap();
    let send = |kind: &str, input: Value| {
        let action = json!({"id":"a","scope":"global","type":kind,"input":input});
        model.reduce(model.initial("global"), &action, &Value::Null)
    };
    let rename = || send("RENAME_SPRINT", json!({"name":"Next"}));
    send("SET_GOAL", json!({"goal":"stop"})).unwrap_err();
    assert_eq!(rename().unwrap().state["name"], "Next");
    send("SET_GOAL", json!({"goal":"stop"})).unwrap_err();
    fs::write(&path, format!("{source}\n")).unwrap();
    let error = rename().unwrap_err();
    assert!(matches!(error, ModelError::Restarting(_)), "{error:?}");
    assert!(model.unavailable().is_none(), "one failure is not reported");
    fs::write(&path, &source).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(1100));
    assert_eq!(rename().unwrap().state["name"], "Next");
}

/// Reading a large `node_modules` takes seconds, so a start does it once.
#[test]
fn a_start_reads_the_files_once_and_a_later_one_reads_them_again() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let library = root.join("node_modules/library.js");
    fs::create_dir_all(library.parent().unwrap()).unwrap();
    fs::write(&library, "export default 1").unwrap();
    let mut manifest = PackageManifest::new("large");
    manifest.format_version = 2;
    manifest.node_tree = Some(ph_packages::NodeTree::capture(root).unwrap());
    for file in ["main.mjs", "package.json", "package-lock.json"] {
        fs::write(root.join(file), "{}").unwrap();
        manifest
            .artifacts
            .push(Artifact::capture(root, file).unwrap());
    }
    manifest.extensions.push(ExtensionEntry {
        kind: "job".into(),
        path: "main.mjs".into(),
        export: "job".into(),
        options: Value::Null,
    });
    let path = save(root, &manifest);
    let (package, starting) = ph_packages::verify_to_start(&path).unwrap();
    for _ in 0..6 {
        package.recheck().unwrap();
    }
    assert_eq!(package.checks(), 1);

    // The start is over, so each change counts again.
    drop(starting);
    package.recheck().unwrap();
    package.recheck().unwrap();
    assert_eq!(package.checks(), 3);
    fs::write(&library, "export default 2").unwrap();
    assert!(package.recheck().is_err());

    // A check from before this start does not count for it, and neither does
    // one that found a change.
    let starting = package.starting();
    assert!(package.recheck().is_err());
    assert!(package.recheck().is_err());
    fs::write(&library, "export default 1").unwrap();
    let before = package.checks();
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| package.recheck().unwrap());
        }
    });
    assert_eq!(package.checks(), before + 1);
    drop(starting);
}
