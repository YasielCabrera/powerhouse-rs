//! Packages whose files come from another storage than a folder.
#![cfg(feature = "quickjs")]
use futures::executor::block_on;
use ph_model::{ModelError, Registry, Result, Value, json};
use ph_packages::{
    Artifact, Binding, Bundle, ExtensionEntry, Folder, ModelPin, PackageFiles, PackageLoader,
    PackageManifest, Runs, VerifiedPackage,
    bundle::{self, MAX_FILE, MAX_FILES, Part, Reader},
    sha256, verify_files, verify_stored,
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

/// Both the path and the digest of a file can be its name in a storage.
fn install(loader: &PackageLoader, manifest: &PackageManifest, files: &Files) -> Result<Registry> {
    let text = serde_json::to_vec(manifest).unwrap();
    let read = |path: &str| {
        let missing = || ModelError::Unavailable(format!("does not have the file {path}"));
        files.get(path).cloned().ok_or_else(missing)
    };
    let by_path = verify_files(&text, read);
    let folder = tempfile::tempdir().unwrap();
    let storage = Folder::new(folder.path().join("files"));
    for artifact in &manifest.artifacts {
        if let Some(bytes) = files.get(&artifact.path) {
            block_on(storage.write(&artifact.sha256, bytes.clone())).unwrap();
        }
    }
    let by_digest = block_on(verify_stored(&text, &storage));
    let package = match (by_path, by_digest) {
        (Ok(one), Ok(other)) => {
            assert!(one.paths().eq(other.paths()));
            assert!(other.memory() > 0);
            other
        }
        (Err(one), Err(other)) => {
            let part = "does not have the file";
            let same = one.to_string() == other.to_string();
            assert!(same || other.to_string().contains(part), "{one}\n{other}");
            return Err(one);
        }
        (one, other) => panic!("{one:?}\n{other:?}"),
    };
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
    assert!(
        error.contains("does not have the file sprint.js"),
        "{error}"
    );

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

/// A package without models. Its parts have every length of the padding that
/// matters.
fn small(files: &[(&str, &[u8])]) -> (PackageManifest, Result<VerifiedPackage>) {
    let mut manifest = PackageManifest::new("@team/notes");
    for (path, bytes) in files {
        manifest.artifacts.push(Artifact {
            path: (*path).into(),
            sha256: sha256(bytes),
        });
    }
    manifest.extensions.push(ExtensionEntry {
        kind: "subgraph".into(),
        path: files[0].0.into(),
        export: "Notes".into(),
        options: Value::Null,
    });
    let text = serde_json::to_vec(&manifest).unwrap();
    let files: BTreeMap<_, _> = files.iter().copied().collect();
    let package = verify_files(&text, |path| Ok(files[path].to_vec()));
    (manifest, package)
}
/// Read an archive that arrives in blocks of this size.
fn open(digest: &str, archive: &[u8], block: usize) -> Result<(PackageManifest, Files)> {
    let mut reader = Reader::new(digest)?;
    let mut files = Files::new();
    for mut block in archive.chunks(block) {
        while let Some(part) = reader.read(&mut block)? {
            if let Part::File { path, bytes, .. } = part {
                files.insert(path, bytes);
            }
        }
    }
    Ok((*reader.finish()?, files))
}

#[test]
fn an_archive_has_exactly_one_correct_form() {
    let long = format!(
        "{}/{}.js",
        "folder/".repeat(18).trim_end_matches('/'),
        "a".repeat(90)
    );
    let files: [(&str, &[u8]); 4] = [
        ("notes.js", b"export const Notes = 1"),
        ("empty.json", b""),
        ("full.json", &[b' '; 512]),
        (&long, b"export default 1"),
    ];
    let (_, package) = small(&files);
    let package = package.unwrap();
    let mut archive = vec![];
    let digest = bundle::write(&package, &mut archive).unwrap();
    assert_eq!(digest, package.digest().unwrap());
    for block in [1, 511, 512, 700, archive.len()] {
        let (manifest, found) = open(&digest, &archive, block).unwrap();
        assert_eq!(manifest.digest().unwrap(), digest);
        assert_eq!(found.len(), files.len());
        assert!(files.iter().all(|(path, bytes)| found[*path] == *bytes));
    }
    // No byte is without a meaning, so somebody who changes one is noticed.
    for at in 0..archive.len() {
        let mut changed = archive.clone();
        changed[at] ^= 1;
        assert!(open(&digest, &changed, archive.len()).is_err(), "{at}");
    }
    for end in [0, 512, archive.len() - 1] {
        assert!(open(&digest, &archive[..end], archive.len()).is_err());
    }
    let more = [&archive[..], &[0]].concat();
    assert!(open(&digest, &more, more.len()).is_err());
    assert!(open(&digest, &more, archive.len()).is_err());
    assert!(open(&sha256(b"other"), &archive, archive.len()).is_err());
    assert!(Reader::new("../secret").is_err());
}

#[test]
fn an_archive_has_limits() {
    let large = vec![b' '; MAX_FILE as usize + 1];
    let packed = |files: &[(&str, &[u8])]| {
        let (_, package) = small(files);
        bundle::write(&package.unwrap(), std::io::sink()).map_err(|error| error.to_string())
    };
    let error = packed(&[("notes.js", &large)]).unwrap_err();
    assert!(error.contains("notes.js has 8388609 bytes"), "{error}");
    let large = &large[1..];
    packed(&[("a.js", large), ("b.js", large)]).unwrap();
    let error = packed(&[("a.js", large), ("b.js", large), ("c.js", b" ")]).unwrap_err();
    assert!(error.contains("more than 16777216 bytes"), "{error}");
    let names: Vec<_> = (0..=MAX_FILES).map(|n| format!("{n}.js")).collect();
    let files: Vec<_> = names.iter().map(|name| (name.as_str(), &b""[..])).collect();
    let error = packed(&files).unwrap_err();
    assert!(error.contains("257 files"), "{error}");
    let (_, outside) = small(&[("../notes.js", b"")]);
    assert!(matches!(outside, Err(ModelError::Invalid(_))));
}

#[test]
fn the_manifest_names_each_part_that_needs_node() {
    let (mut manifest, _) = small(&[("notes.js", b""), ("mail.js", b"")]);
    assert!(manifest.needs_node(false).is_empty());
    let entry = |kind: &str| ExtensionEntry {
        kind: kind.into(),
        path: "mail.js".into(),
        export: "Mail".into(),
        options: Value::Null,
    };
    manifest
        .extensions
        .extend([entry("job"), entry("piece"), entry("plugin")]);
    let bundle = |runs, node: &[&str]| Bundle {
        runs,
        node: node.iter().map(|name| (*name).to_owned()).collect(),
    };
    let marks = [
        ("notes.js".into(), bundle(Runs::Isolate, &["path"])),
        ("mail.js".into(), bundle(Runs::Node, &["child_process"])),
    ];
    manifest.bundles = marks.into();
    assert_eq!(
        manifest.needs_node(false),
        [
            "the job Mail needs Node (child_process)",
            "the piece Mail needs Node (child_process)",
            "the plugin Mail needs a process of Node, like each plugin",
        ]
    );
    // A companion runs the marked code, but no plugins.
    assert_eq!(
        manifest.needs_node(true),
        ["the plugin Mail needs a process of Node, like each plugin"]
    );
}
