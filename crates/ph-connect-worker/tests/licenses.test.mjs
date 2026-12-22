import assert from "node:assert/strict";
import { mkdirSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { realpathSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { basename, dirname, join, relative } from "node:path";
import test from "node:test";
import { build } from "esbuild";
import { record, recordStyles, save } from "../js/licenses.mjs";

test("the license list names packages of scripts and stylesheets", async () => {
  const root = realpathSync(mkdtempSync(join(tmpdir(), "ph-licenses-")));
  const put = (path, text) => {
    mkdirSync(dirname(join(root, path)), { recursive: true });
    writeFileSync(join(root, path), text);
  };
  const manifest = (path, more = {}) =>
    put(
      path + "/package.json",
      JSON.stringify({ name: basename(path), version: "1.0.0", ...more }),
    );
  try {
    manifest("node_modules/used");
    put(
      "node_modules/used/esm/package.json",
      '{"name":"used","type":"module","version":"1.0.0"}',
    );
    put("node_modules/used/esm/index.js", "export const used = 1;");
    manifest("node_modules/unused");
    put("node_modules/unused/index.js", "export const unused = 1;");
    put(
      "app.js",
      'import {used} from "used/esm/index.js"; import {unused} from "unused"; console.log(used);',
    );
    const { metafile } = await build({
      entryPoints: [join(root, "app.js")],
      bundle: true,
      write: false,
      outdir: "out",
      metafile: true,
    });
    record(metafile);

    manifest("node_modules/toast");
    put("node_modules/toast/toast.css", ".toast{color:red}");
    // The styles of `flow` are in the result of another build.
    manifest("node_modules/workflow", {
      dependencies: { flow: "1", plain: "1" },
    });
    put("node_modules/workflow/dist/style.css", ".flow{color:red}");
    manifest("node_modules/workflow/node_modules/flow", {
      exports: { "./style.css": "./style.css" },
    });
    manifest("node_modules/workflow/node_modules/plain");
    put(
      "style.css",
      '@import "toast/toast.css"; @import "workflow/dist/style.css"; @source "./src"; body{background:url("/missing.png")}',
    );
    await recordStyles(join(root, "style.css"));

    process.env.PH_LICENSE_INPUTS = join(root, "list.json");
    save();
    const list = JSON.parse(readFileSync(process.env.PH_LICENSE_INPUTS));
    assert.deepEqual(
      list.map((path) => relative(root, path).replaceAll("\\", "/")),
      [
        "node_modules/toast",
        "node_modules/used",
        "node_modules/workflow",
        "node_modules/workflow/node_modules/flow",
      ],
    );
  } finally {
    delete process.env.PH_LICENSE_INPUTS;
    rmSync(root, { recursive: true, force: true });
  }
});
