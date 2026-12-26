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

/// Bundle the models of a module or a package into one script for QuickJS.
/// Without `export` it takes all of them. This needs Node and esbuild, from
/// `project` or from `sdk`. It runs no code of the package.
pub fn bundle(project: &Path, sdk: &Path, module: &str, export: &str) -> Result<String> {
    let failed = |error: std::io::Error| ModelError::Host(format!("bundler: {error}"));
    let folder = tempfile::tempdir().map_err(failed)?;
    // The scripts tell the name of this folder in no message.
    let place = folder.path();
    std::fs::create_dir(place.join("shims")).map_err(failed)?;
    for (name, source) in SCRIPTS {
        std::fs::write(place.join(name), source).map_err(failed)?;
    }
    let file = place.join("bundle.js");
    let output = node_command(Path::new("node"))
        .current_dir(project)
        .env_clear()
        .envs(inherited_environment())
        .arg(place.join("bundle.mjs"))
        .args([module, export])
        .args([file.as_path(), sdk])
        .output()
        .map_err(failed)?;
    if !output.status.success() {
        let reason = String::from_utf8_lossy(&output.stderr);
        return Err(ModelError::Unavailable(reason.trim().to_owned()));
    }
    std::fs::read_to_string(&file).map_err(failed)
}
