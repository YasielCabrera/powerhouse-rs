//! The JavaScript of a process.
use crate::{
    Result,
    guest::{IMPORTS, PART},
    isolate::MODELS,
};

/// How a process reads its messages.
const LINES: &str = include_str!("../../../ph-model-js/lines.mjs");
/// What the parts of a package share, once per process.
const SESSION: &str = concat!(
    include_str!("../../../ph-model-js/loader.mjs"),
    "\n",
    include_str!("../../process-session.mjs"),
    "\n",
    include_str!("../../session.mjs"),
);
/// A function of the command line may need the main thread of Node. Everything
/// else runs in a worker, which can wait for an answer of the host.
pub(super) fn source(kind: &str) -> Result<String> {
    if kind == MODELS {
        return Ok(ph_model_js::REMOTE_HOST.into());
    }
    if kind == "function" {
        return Ok(format!(
            "{LINES}\n{SESSION}\n{PART}\nserveProcess(async () => dispatch);"
        ));
    }
    let part = format!("import {{ {IMPORTS} }} from \"ph:session\";\n{PART}");
    let modules = serde_json::json!({"session": SESSION, "part": part});
    Ok(format!(
        "{LINES}\n{}\nrun({}, {modules});",
        include_str!("../../transport.mjs"),
        serde_json::to_string(include_str!("../../worker.mjs"))?,
    ))
}
