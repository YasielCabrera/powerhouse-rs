use anyhow::Result;
use ph_packages::{
    Artifact, ExtensionEntry, NodeTree, PackageManifest,
    archive::{Application, pack, unpack},
    sha256, verify,
};
use std::{
    collections::BTreeSet,
    fs,
    io::Write,
    path::Path,
    time::{Duration, SystemTime},
};
use zip::{ZipWriter, write::SimpleFileOptions};

fn make(root: &Path, standalone: bool) -> Result<()> {
    fs::create_dir_all(root)?;
    let mut spec = PackageManifest::new("@app/forms");
    fs::write(root.join("editor.js"), "throw Error('must not execute');")?;
    fs::write(root.join(".env"), "ignored")?;
    spec.artifacts.push(Artifact::capture(root, "editor.js")?);
    spec.extensions.push(ExtensionEntry {
        kind: "editor".into(),
        path: "editor.js".into(),
        export: "Main".into(),
        options: serde_json::json!({"documentTypes":["app/form"]}),
    });
    if standalone {
        fs::create_dir_all(root.join("node_modules/some/empty"))?;
        fs::write(
            root.join("node_modules/some/index.js"),
            "module.exports=42;",
        )?;
        for name in ["package.json", "package-lock.json"] {
            fs::write(root.join(name), "{}")?;
            spec.artifacts.push(Artifact::capture(root, name)?);
        }
        spec.node_tree = Some(NodeTree::capture(root)?);
        spec.format_version = 2;
    }
    fs::write(root.join("release.json"), serde_json::to_vec(&spec)?)?;
    Ok(())
}

#[test]
fn portable_archives_are_deterministic() -> Result<()> {
    for offline in [false, true] {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        make(root, offline)?;
        let spec = root.join("release.json");
        let archive = root.join("one.ph-package");
        let receipt = pack(&spec, &archive)?;
        assert_eq!(receipt, pack(&spec, &root.join("two.ph-package"))?);
        assert!(pack(&spec, &archive).is_err());
        let installation = root.join("standalone");
        assert!(unpack(&archive, &installation, &"0".repeat(64)).is_err());
        assert!(!installation.exists());
        assert_eq!(unpack(&archive, &installation, &receipt.sha256)?, receipt);
        assert!(!installation.join(".env").exists());
        assert!(unpack(&archive, &installation, &receipt.sha256).is_err());
        assert_eq!(
            verify(&installation.join("powerhouse.json"))?.digest()?,
            receipt.digest
        );
    }
    Ok(())
}

/// A version of an app with one package. `text` makes it different.
fn version(root: &Path, text: &str) -> Result<Application> {
    let source = root.join(text);
    make(&source, true)?;
    fs::write(source.join("node_modules/some/version.js"), text)?;
    let spec = source.join("release.json");
    let mut manifest: PackageManifest = serde_json::from_slice(&fs::read(&spec)?)?;
    manifest.node_tree = Some(NodeTree::capture(&source)?);
    fs::write(&spec, serde_json::to_vec(&manifest)?)?;
    let receipt = pack(&spec, &source.join("package"))?;
    fs::create_dir_all(root.join("resources"))?;
    let archive = root.join("resources").join(receipt.filename());
    fs::rename(source.join("package"), archive)?;
    Ok(Application {
        identifier: "org.example.forms".into(),
        product_name: "Forms".into(),
        format: "app".into(),
        node_sha256: None,
        no_examples: false,
        resources: Default::default(),
        packages: vec![receipt],
    })
}
fn folders(cache: &Path) -> Result<BTreeSet<String>> {
    let mut found = BTreeSet::new();
    for entry in fs::read_dir(cache)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            found.insert(entry.file_name().into_string().unwrap());
        }
    }
    Ok(found)
}

#[test]
fn a_damaged_installation_is_unpacked_again() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let app = version(dir.path(), "one")?;
    let (resources, cache) = (dir.path().join("resources"), dir.path().join("cache"));
    let first = app.install(&resources, &cache)?;
    assert!(first.repaired.is_empty());
    assert!(app.install(&resources, &cache)?.repaired.is_empty());
    let manifest = &first.packages[0];
    let root = manifest.parent().unwrap();
    let good = fs::read(root.join("editor.js"))?;
    type Damage = fn(&Path) -> std::io::Result<()>;
    let damages: [(&str, Damage); 5] = [
        ("editor.js", |file| fs::write(file, "changed")),
        ("editor.js", |file| fs::remove_file(file)),
        ("powerhouse.json", |file| fs::write(file, "")),
        ("node_modules/some/index.js", |file| fs::write(file, "")),
        ("node_modules/other.js", |file| fs::write(file, "extra")),
    ];
    for (name, damage) in damages {
        damage(&root.join(name))?;
        let again = app.install(&resources, &cache)?;
        assert_eq!(again.packages, first.packages);
        assert_eq!(again.repaired.len(), 1, "{name}");
        assert!(again.repaired[0].contains("@app/forms"));
        assert_eq!(verify(manifest)?.digest()?, app.packages[0].digest);
        assert_eq!(fs::read(root.join("editor.js"))?, good);
        // Only the last damaged folder stays.
        let digest = app.packages[0].sha256.clone();
        assert_eq!(folders(&cache)?, [digest, "damaged".into()].into());
    }
    assert!(cache.join("damaged/node_modules/other.js").exists());

    // The archive is the only source, and it has to be the approved one.
    fs::write(root.join("editor.js"), "changed")?;
    let archive = resources.join(app.packages[0].filename());
    fs::OpenOptions::new()
        .append(true)
        .open(&archive)?
        .write_all(b"changed")?;
    for _ in 0..2 {
        let error = app.install(&resources, &cache).unwrap_err();
        assert!(format!("{error:#}").contains("archive digest mismatch"));
        assert!(!root.exists());
    }
    Ok(())
}

#[test]
fn an_update_removes_only_packages_that_nobody_uses() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (one, two) = (version(dir.path(), "one")?, version(dir.path(), "two")?);
    let [old, new] = [&one, &two].map(|app| app.packages[0].sha256.clone());
    let (resources, cache) = (dir.path().join("resources"), dir.path().join("cache"));
    let earlier = one.install(&resources, &cache)?;
    let present = two.install(&resources, &cache)?;
    assert!(present.clean()?.is_empty(), "the other version still runs");
    assert_eq!(folders(&cache)?, [old.clone(), new.clone()].into());
    drop(earlier);
    assert_eq!(present.clean()?, std::slice::from_ref(&old));
    assert_eq!(folders(&cache)?, [new.clone()].into());

    // A version before the locks left this folder, and it could still run.
    let earlier = one.install(&resources, &cache)?;
    drop(earlier);
    fs::remove_file(cache.join(format!("{old}.lock")))?;
    for _ in 0..2 {
        assert!(present.clean()?.is_empty());
    }
    let seen = fs::File::options()
        .write(true)
        .open(cache.join(format!("{old}.unused")))?;
    let day = Duration::from_secs(24 * 60 * 60);
    seen.set_modified(SystemTime::now() - 29 * day)?;
    assert!(present.clean()?.is_empty());
    seen.set_modified(SystemTime::now() - 31 * day)?;
    drop(seen);
    assert_eq!(present.clean()?, [old]);
    assert_eq!(folders(&cache)?, [new.clone()].into());

    // A version without packages removes those of the version before it.
    drop(present);
    let empty = Application {
        packages: vec![],
        ..two
    };
    assert_eq!(empty.install(&resources, &cache)?.clean()?, [new]);
    assert!(folders(&cache)?.is_empty());
    Ok(())
}

/// One folder that stays does not keep the others.
#[test]
fn a_clean_goes_on_after_a_folder_that_stays() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (one, two) = (version(dir.path(), "one")?, version(dir.path(), "two")?);
    let (resources, cache) = (dir.path().join("resources"), dir.path().join("cache"));
    drop(one.install(&resources, &cache)?);
    let present = two.install(&resources, &cache)?;
    // No program can open a folder as a lock.
    let stuck = ["0", "f"].map(|digit| digit.repeat(64));
    for name in &stuck {
        fs::create_dir(cache.join(name))?;
        fs::create_dir(cache.join(format!("{name}.lock")))?;
    }
    let error = present.clean().unwrap_err().to_string();
    assert!(stuck.iter().all(|name| error.contains(name)), "{error}");
    assert!(!error.contains(&one.packages[0].sha256), "{error}");
    assert!(!cache.join(&one.packages[0].sha256).exists());
    Ok(())
}

/// Another program can still use a file of the last damaged folder.
#[cfg(windows)]
#[test]
fn a_damaged_folder_in_use_does_not_stop_the_repair() -> Result<()> {
    use std::os::windows::fs::OpenOptionsExt;
    let dir = tempfile::tempdir()?;
    let app = version(dir.path(), "one")?;
    let (resources, cache) = (dir.path().join("resources"), dir.path().join("cache"));
    let digest = app.packages[0].sha256.clone();
    let repair = || {
        fs::write(cache.join(&digest).join("editor.js"), "changed")?;
        let again = app.install(&resources, &cache)?;
        assert_eq!(again.repaired.len(), 1);
        assert_eq!(
            verify(&again.packages[0])?.digest()?,
            app.packages[0].digest
        );
        folders(&cache)
    };
    drop(app.install(&resources, &cache)?);
    repair()?;
    let used = fs::File::options()
        .read(true)
        .share_mode(0)
        .open(cache.join("damaged/editor.js"))?;
    let all = ["damaged", "damaged-1", &digest].map(String::from);
    for _ in 0..2 {
        assert_eq!(repair()?, BTreeSet::from(all.clone()));
    }
    drop(used);
    assert!(repair()?.contains("damaged"));
    Ok(())
}

#[test]
fn no_extra_file_traversal_link_or_tampering_is_published() -> Result<()> {
    for extra in [
        "unlisted",
        "../escape",
        "/escape",
        "a\\escape",
        "link",
        "changed",
    ] {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        make(root, false)?;
        let raw = root.join("untrusted.zip");
        let mut zip = ZipWriter::new(fs::File::create(&raw)?);
        let options = SimpleFileOptions::default();
        zip.start_file("powerhouse.json", options)?;
        zip.write_all(&fs::read(root.join("release.json"))?)?;
        zip.start_file("editor.js", options)?;
        zip.write_all(&fs::read(root.join("editor.js"))?)?;
        match extra {
            "link" => {
                zip.add_symlink("link", "../escape", options)?;
            }
            "changed" => zip.write_all(b"changed")?,
            _ => {
                zip.start_file(extra, options)?;
                zip.write_all(b"extra")?;
            }
        }
        zip.finish()?;
        let sha = sha256(&fs::read(&raw)?);
        let dest = root.join("delivery");
        assert!(unpack(&raw, &dest, &sha).is_err(), "{extra}");
        assert!(!dest.exists() && !root.join("escape").exists());
    }
    Ok(())
}
