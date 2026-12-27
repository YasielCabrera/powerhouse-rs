use crate::{inherited_environment, node_command};
use ph_model::{ModelError, Result};
use std::path::Path;

/// The scripts, in the folders that their imports name.
const SCRIPTS: [(&str, &str); 8] = [
    ("bundle.mjs", include_str!("../bundle.mjs")),
    ("runtime.mjs", include_str!("../runtime.mjs")),
    ("shims/buffer.cjs", include_str!("../shims/buffer.cjs")),
    ("shims/buffer.mjs", include_str!("../shims/buffer.mjs")),
    ("shims/crypto.cjs", include_str!("../shims/crypto.cjs")),
    ("shims/crypto.mjs", include_str!("../shims/crypto.mjs")),
    ("shims/global.mjs", include_str!("../shims/global.mjs")),
    ("shims/missing.mjs", include_str!("../shims/missing.mjs")),
];

/// One file with the models of a package.
pub enum Bundled {
    /// A script for QuickJS.
    QuickJs(String),
    /// A module for Node, and why QuickJS cannot run the models.
    Node { code: String, reason: String },
}
/// The status of the script if it wrote a module for Node.
const FOR_NODE: i32 = 3;

/// Bundle the models of a module or a package into one script for QuickJS.
/// Without `export` it takes all of them. This needs Node and esbuild, from
/// `project` or from `sdk`. It runs no code of the package.
pub fn bundle(project: &Path, sdk: &Path, module: &str, export: &str) -> Result<String> {
    match run(project, sdk, module, export, false)? {
        Bundled::QuickJs(code) => Ok(code),
        Bundled::Node { reason, .. } => Err(ModelError::Unavailable(reason)),
    }
}
/// The same, or a module for Node with all exports if the models need Node.
pub fn bundle_or_node(project: &Path, sdk: &Path, module: &str, export: &str) -> Result<Bundled> {
    run(project, sdk, module, export, true)
}
fn run(project: &Path, sdk: &Path, module: &str, export: &str, node: bool) -> Result<Bundled> {
    let failed = |error: std::io::Error| ModelError::Host(format!("bundler: {error}"));
    let folder = tempfile::tempdir().map_err(failed)?;
    // The scripts tell the name of this folder in no message.
    let place = folder.path();
    std::fs::create_dir(place.join("shims")).map_err(failed)?;
    for (name, source) in SCRIPTS {
        std::fs::write(place.join(name), source).map_err(failed)?;
    }
    let file = place.join("bundle.js");
    let other = place.join("node.mjs");
    let output = node_command(Path::new("node"))
        .current_dir(project)
        .env_clear()
        .envs(inherited_environment())
        .arg(place.join("bundle.mjs"))
        .args([module, export])
        .args([file.as_path(), sdk])
        .args(node.then_some(&other))
        .output()
        .map_err(failed)?;
    let read = |file: &Path| std::fs::read_to_string(file).map_err(failed);
    let reason = || String::from_utf8_lossy(&output.stderr).trim().to_owned();
    match output.status.code() {
        Some(0) => Ok(Bundled::QuickJs(read(&file)?)),
        Some(FOR_NODE) if node => Ok(Bundled::Node {
            code: read(&other)?,
            reason: reason(),
        }),
        _ => Err(ModelError::Unavailable(reason())),
    }
}
