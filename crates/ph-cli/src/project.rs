//! Cargo packages shared by the native and web application builders.
use anyhow::{Context, Result, bail, ensure};
use serde_json::Value;
use std::{
    fs,
    path::{Path, PathBuf},
    process::{Command, Stdio},
};

/// The Rust project of this folder: the nearest folder at or above it whose
/// Cargo.toml declares apps. A TypeScript project on the way is another one.
pub fn enclosing(folder: &Path) -> Option<&Path> {
    for folder in folder.ancestors() {
        let manifest = fs::read_to_string(folder.join("Cargo.toml"));
        if manifest.is_ok_and(|text| text.contains("metadata.powerhouse")) {
            return Some(folder);
        }
        if folder.join("package.json").is_file() || folder.join("hosts").is_dir() {
            break;
        }
    }
    None
}

/// How a report names a file of the project: relative to its folder, with
/// forward slashes on every platform.
pub fn shown(root: &Path, file: &Path) -> String {
    let path = file.strip_prefix(root).unwrap_or(file).iter();
    let parts: Vec<_> = path.map(|part| part.to_string_lossy()).collect();
    parts.join("/")
}

/// The name of the package. A project with an error in another part of its
/// Cargo.toml has one too, so that `ps` and `stop` still work.
pub fn name(root: &Path) -> Result<String> {
    let text = fs::read_to_string(root.join("Cargo.toml"))?;
    let lines = text.lines().map(str::trim);
    let table = lines.skip_while(|line| *line != "[package]").skip(1);
    let mut keys = table.take_while(|line| !line.starts_with('['));
    let name = keys.find_map(|line| {
        let (key, value) = line.split_once('=')?;
        let value = value.trim().strip_prefix('"')?;
        (key.trim() == "name").then(|| value.split('"').next())?
    });
    if let Some(name) = name {
        return Ok(name.to_owned());
    }
    let (package, _) = package(root, false)?;
    let name = package["name"].as_str();
    Ok(name.context("missing project name")?.to_owned())
}

/// The options that select the features of a declared binary.
pub fn features(names: &[String]) -> Vec<String> {
    if names.is_empty() {
        return Vec::new();
    }
    let features = format!("--features={}", names.join(","));
    vec!["--no-default-features".into(), features]
}

/// Finish and run a `cargo build` command for one binary. Returns its path.
pub fn compile(package: &Value, binary: &str, command: &mut Command) -> Result<PathBuf> {
    let json = "--message-format=json-render-diagnostics";
    command.args([json, "--bin", binary]);
    let output = command.stderr(Stdio::inherit()).output()?;
    ensure!(output.status.success(), "the build of {binary} failed");
    for line in output.stdout.split(|b| *b == b'\n') {
        if let Ok(v) = serde_json::from_slice::<Value>(line)
            && v["reason"] == "compiler-artifact"
            && v["package_id"] == package["id"]
            && v["target"]["name"] == binary
            && let Some(path) = v["executable"].as_str()
        {
            return Ok(PathBuf::from(path));
        }
    }
    bail!("Cargo returned no executable for {binary}")
}

/// What Cargo knows about a crate that this project uses.
pub fn dependency(root: &Path, name: &str) -> Result<Option<Value>> {
    let output = Command::new("cargo")
        .current_dir(root)
        .args(["metadata", "--locked", "--format-version", "1"])
        .output()?;
    ensure!(
        output.status.success(),
        "cargo metadata failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let mut info: Value = serde_json::from_slice(&output.stdout)?;
    let packages = info["packages"].as_array_mut();
    Ok(packages.and_then(|all| {
        let found = all.iter().position(|package| package["name"] == name)?;
        Some(all.swap_remove(found))
    }))
}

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

/// A build for the browser uses the versions of the lockfile, so create a
/// missing one.
pub fn lock(root: &Path) -> Result<()> {
    let (_, target) = package(root, false)?;
    if target.with_file_name("Cargo.lock").is_file() {
        return Ok(());
    }
    let mut command = Command::new("cargo");
    let status = command
        .current_dir(root)
        .arg("generate-lockfile")
        .status()?;
    ensure!(status.success(), "cargo generate-lockfile failed");
    Ok(())
}
