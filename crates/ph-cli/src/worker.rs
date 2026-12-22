//! Build-time adapter. The resulting worker runs inside the browser.
use anyhow::{Context, Result, ensure};
use clap::Args;
use serde_json::Value;
use std::{
    path::{Path, PathBuf},
    process::Command,
};

#[derive(Args)]
pub struct Options {
    /// A JS or TS module exporting the project's worker configuration factory.
    entry: PathBuf,
    /// A fresh output directory, normally DIST/__reactor_worker__.
    #[arg(short, long)]
    output: PathBuf,
    /// SDK checkout containing the locked Node and Rust dependencies.
    #[arg(long)]
    sdk: Option<PathBuf>,
    /// Reuse an existing Rust Wasm build and wasm-bindgen glue.
    #[arg(long)]
    no_build: bool,
}
impl Options {
    pub fn build(&self) -> Result<Value> {
        let root = self
            .sdk
            .clone()
            .unwrap_or_else(|| Path::new(env!("CARGO_MANIFEST_DIR")).join("../.."))
            .canonicalize()
            .context("Resolve the SDK checkout with --sdk")?;
        let tools = root.join("crates/ph-connect-worker/js");
        ensure!(
            tools.join("package.mjs").is_file(),
            "Missing worker builder under {}",
            root.display()
        );
        ensure!(
            !self.output.try_exists()?,
            "Output must be a fresh directory"
        );
        let entry = self
            .entry
            .canonicalize()
            .context("Worker entry does not exist")?;
        ensure!(entry.is_file(), "Expected a project module");
        let out = std::path::absolute(&self.output)?;
        if !self.no_build {
            let status = Command::new("node")
                .current_dir(&root)
                .arg(tools.join("build.mjs"))
                .arg("--runtime-only")
                .stdout(std::process::Stdio::inherit())
                .status()
                .context("Start Node to build the Wasm runtime")?;
            ensure!(status.success(), "Rust worker build failed");
        }
        let output = Command::new("node")
            .current_dir(&root)
            .arg(tools.join("package.mjs"))
            .arg(entry)
            .arg(&out)
            .output()
            .context("Start Node to bundle the approved worker")?;
        ensure!(
            output.status.success(),
            "Worker packaging failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let details: Value =
            serde_json::from_slice(&output.stdout).context("Read worker inventory")?;
        ensure!(
            details["sourceDigest"].as_str().is_some() && out.join("worker-meta.json").is_file(),
            "Incomplete worker build"
        );
        Ok(details)
    }
}
