import { bindings } from "../../ph-connect-worker/js/bindgen.mjs";
import { existsSync, readFileSync, writeFileSync } from "node:fs";
import { join, resolve } from "node:path";
import { pathToFileURL } from "node:url";
const quote = JSON.stringify;

// Inspect metadata using the same binary that ships. Rendering is deferred
// until Connect opens the corresponding document in a browser.
export async function web({ project, binary, local, temp, types }) {
  if (!binary) return "const nativeEditors=[];";
  bindings(binary, temp, "editor");
  const script = join(temp, "editor.js"),
    wasm = join(temp, "editor_bg.wasm");
  const ui = await import(pathToFileURL(script).href);
  await ui.default({ module_or_path: readFileSync(wasm) });
  if (typeof ui.editors !== "function" || typeof ui.mount !== "function")
    throw Error("Use ph_web::export_editors! to export web editors.");
  const entries = JSON.parse(ui.editors());
  if (!Array.isArray(entries) || !entries.length)
    throw Error("Expected editor registrations");
  const ids = new Set();
  for (const { id, name, documentType } of entries) {
    if (
      typeof id !== "string" ||
      !id.trim() ||
      ids.has(id) ||
      typeof name !== "string" ||
      !name.trim()
    )
      throw Error("Duplicate or incomplete editor registration");
    if (!types.has(documentType))
      throw Error("Missing model for editor " + id + ": " + documentType);
    ids.add(id);
  }
  const css = join(project, "web/style.css");
  writeFileSync(
    local("rust"),
    `
    import init from "./editor.js";
    import binary from "./editor_bg.wasm";
    await init({module_or_path:binary});
    export {mount} from "./editor.js";
  `,
  );
  return `
    ${existsSync(css) ? `import ${quote(css)};` : ""}
    import {rustEditors} from ${quote(resolve("crates/ph-connect/js/editors.mjs"))};
    const nativeEditors=rustEditors(${quote(entries)},()=>import("./rust.mjs"));
  `;
}
