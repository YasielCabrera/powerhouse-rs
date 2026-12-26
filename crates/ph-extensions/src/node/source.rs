//! The JavaScript of a process.
use crate::Result;

/// How a process reads its messages.
const LINES: &str = include_str!("../../../ph-model-js/lines.mjs");
/// What the parts of a package share, once per process.
const SESSION: &str = concat!(
    include_str!("../../../ph-model-js/loader.mjs"),
    "\n",
    include_str!("../../session.mjs"),
);
/// The names that a part takes from it.
const IMPORTS: &str = "import { RequestEnded, call, createRequire, local, nextNumber, pending, prepareSources, resolveEntry, send, serverError, synchronous } from \"ph:session\";\n";
/// One part of a package.
const PART: &str = concat!(
    include_str!("../../http.mjs"),
    "\n",
    include_str!("../../../ph-model-wasm/js/materialize.mjs"),
    "\n",
    include_str!("../../../ph-attachments/js/streams.mjs"),
    "\n",
    include_str!("../../analytics.mjs"),
    "\n",
    include_str!("../../services.mjs"),
    "\n",
    include_str!("../../federation.mjs"),
    "\n",
    include_str!("../../database-client.mjs"),
    "\n",
    include_str!("../../access.mjs"),
    "\n",
    include_str!("../../processor-session.mjs"),
    "\n",
    include_str!("../../processor.mjs"),
    "\n",
    include_str!("../../piece-props.mjs"),
    "\n",
    include_str!("../../piece-context.mjs"),
    "\n",
    include_str!("../../piece-descriptor.mjs"),
    "\n",
    include_str!("../../piece.mjs"),
    "\n",
    include_str!("../../plugin.mjs"),
    "\n",
    include_str!("../../extension.mjs"),
);

/// A function of the command line may need the main thread of Node. Everything
/// else runs in a worker, which can wait for an answer of the host.
pub(super) fn source(kind: &str) -> Result<String> {
    if kind == "function" {
        return Ok(format!(
            "{LINES}\n{SESSION}\n{PART}\nserve(async () => dispatch);"
        ));
    }
    let modules = serde_json::json!({"session": SESSION, "part": format!("{IMPORTS}{PART}")});
    Ok(format!(
        "{LINES}\n{}\nrun({}, {modules});",
        include_str!("../../transport.mjs"),
        serde_json::to_string(include_str!("../../worker.mjs"))?,
    ))
}
