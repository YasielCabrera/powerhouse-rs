import assert from "node:assert/strict";
import {
  mkdtempSync,
  writeFileSync,
  readFileSync,
  existsSync,
  rmSync,
} from "node:fs";
import { join, resolve } from "node:path";
import { summaryQuery } from "../../../examples/field-notes/processor.ts";

// A project with no models, editor, processors or dependencies of its own.
// Only the project can select which projection queries to expose to the tab.
export function compose(ph, archive, discover) {
  const dir = mkdtempSync(resolve("target/connect-consumer-"));
  try {
    const out = join(dir, "release");
    const receipt = ph(
      "package",
      "import",
      "examples/field-notes",
      out,
      "--connect",
      ...(discover
        ? ["--discover"]
        : ["--recipe", "examples/field-notes/import.json"]),
    );
    const manifest = join(out, "powerhouse.json");
    assert.equal(receipt.name, "@lab/field-journal");
    assert.equal(receipt.models.length, 1);
    if (discover)
      assert.deepEqual(
        receipt.extensions
          .filter((e) => e.kind === "editor")
          .map((e) => e.options.editorId),
        ["sprint-ui", "files-ui"],
      );
    assert.deepEqual(
      receipt.extensions
        .filter((e) => e.kind === "app")
        .map((e) => e.options.role)
        .sort(),
      [
        ...(discover ? ["aiTools"] : []),
        "editor",
        "model",
        "processor",
        "style",
      ],
    );
    writeFileSync(
      join(dir, "worker.mjs"),
      `export default ()=>({relationalQueries:[${JSON.stringify(summaryQuery)}]});`,
    );
    const app = join(dir, "app.tsx");
    writeFileSync(
      app,
      'export const manifest={name:"@lab/empty",category:"app"};export const editors=[];\n',
    );
    const build = (file) =>
      ph(
        "--package",
        manifest,
        "connect",
        "build",
        dir,
        "--no-build",
        "--wasm",
        "target/wasm32-unknown-unknown/release/ph_field_notes.wasm",
        "--settings",
        "examples/field-notes/powerhouse.config.json",
        "-o",
        file,
      );
    const result = build(archive);
    const pkg = JSON.parse(readFileSync(manifest));
    pkg.models[0].provides[0].definitionSha256 = "0".repeat(64);
    writeFileSync(manifest, JSON.stringify(pkg));
    const invalid = join(dir, "invalid.zip");
    assert.throws(
      () => build(invalid),
      /browser model definitions differ from approval/,
    );
    assert(!existsSync(invalid));
    console.log(
      "PASS verified web model, editor and stylesheet from a TypeScript package. A mismatched definition blocked publication.",
    );
    return { inventory: result, receipt };
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}
