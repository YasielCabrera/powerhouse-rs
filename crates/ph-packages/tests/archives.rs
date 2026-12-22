use anyhow::Result;
use ph_packages::{
    Artifact, ExtensionEntry, NodeTree, PackageManifest,
    archive::{pack, unpack},
    sha256, verify,
};
use std::{fs, io::Write, path::Path};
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
fn portable_archives_are_deterministic_and_cache_is_reverified() -> Result<()> {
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
        let cache = root.join("cache");
        let path = receipt.install(&archive, &cache)?;
        assert_eq!(receipt.install(&archive, &cache)?, path);
        fs::write(path.parent().unwrap().join("editor.js"), "changed")?;
        assert!(receipt.install(&archive, &cache).is_err());
    }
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
