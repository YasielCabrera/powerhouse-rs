//! The check of the files of a package before its code runs.
use anyhow::Result;
use ph_extensions::{Node, NodeOptions, PackageEntry, json};
use ph_packages::{Artifact, ExtensionEntry, NodeTree, PackageManifest};
use std::{cell::Cell, sync::Arc, time::Duration};

/// A server on one CPU has one thread for all requests.
#[tokio::test]
async fn other_work_goes_on_while_the_files_of_a_package_are_checked() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let root = folder.path().canonicalize()?;
    std::fs::create_dir_all(root.join("node_modules"))?;
    let bytes = vec![b'x'; 4 << 20];
    for n in 0..32 {
        std::fs::write(root.join(format!("node_modules/{n}")), &bytes)?;
    }
    std::fs::write(root.join("main.mjs"), "export const job = () => 1;")?;
    std::fs::write(root.join("package.json"), "{}")?;
    std::fs::write(root.join("package-lock.json"), "{}")?;
    let mut manifest = PackageManifest::new("large");
    manifest.format_version = 2;
    manifest.node_tree = Some(NodeTree::capture(&root)?);
    for file in ["main.mjs", "package.json", "package-lock.json"] {
        manifest.artifacts.push(Artifact::capture(&root, file)?);
    }
    manifest.extensions.push(ExtensionEntry {
        kind: "job".into(),
        path: "main.mjs".into(),
        export: "job".into(),
        options: json!({}),
    });
    let file = root.join("approved.json");
    std::fs::write(&file, serde_json::to_vec(&manifest)?)?;
    let package = Arc::new(ph_packages::verify(&file)?);
    package.recheck()?;

    // A check on this thread would be over before anything else runs.
    let during = Cell::new(0);
    let others = async {
        loop {
            tokio::time::sleep(Duration::from_millis(1)).await;
            if package.checks() == 2 {
                during.set(during.get() + 1);
            }
        }
    };
    let entry = PackageEntry::approved(package.clone(), 0)?;
    let node = tokio::select! {
        node = Node::open(entry, NodeOptions::default()) => node?,
        _ = others => unreachable!("it has no end"),
    };
    assert_eq!(package.checks(), 3);
    assert!(during.get() > 0, "nothing ran during the check");
    node.close().await
}
