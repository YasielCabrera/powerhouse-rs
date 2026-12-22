//! Cargo packages shared by the native and web application builders.
use anyhow::{Context, Result, ensure};
use serde_json::Value;
use std::{
    path::{Path, PathBuf},
    process::Command,
};

pub fn package(root: &Path, locked: bool) -> Result<(Value, PathBuf)> {
    let mut command = Command::new("cargo");
    command
        .current_dir(root)
        .args(["metadata", "--no-deps", "--format-version", "1"]);
    if locked {
        command.arg("--locked");
    }
    let output = command.output()?;
    ensure!(
        output.status.success(),
        "cargo metadata failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let info: Value = serde_json::from_slice(&output.stdout)?;
    let manifest = root.join("Cargo.toml").canonicalize()?;
    let package = info["packages"]
        .as_array()
        .and_then(|packages| {
            packages.iter().find(|p| {
                p["manifest_path"].as_str().is_some_and(|path| {
                    Path::new(path).canonicalize().as_ref().ok() == Some(&manifest)
                })
            })
        })
        .context("choose a package directory, not a virtual workspace")?;
    // Cargo can consider an existing path package fresh in a shared output
    // directory when two workspaces have the same name and version. Use the
    // project's own target for guest binaries, including --no-build.
    let workspace = Path::new(
        info["workspace_root"]
            .as_str()
            .context("missing Cargo workspace")?,
    );
    Ok((package.clone(), workspace.join("target")))
}
