// Refresh the optional browser UI from pinned, integrity-checked npm
// archives. A normal cargo build never calls npm or needs a networked UI.
// Run ../../js/licenses.mjs afterwards to refresh the license list.
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { gzipSync } from "node:zlib";
import assert from "node:assert/strict";

const out = (name) => new URL(name, import.meta.url);
const dir = mkdtempSync(join(tmpdir(), "ph-explorer-"));
const assets = {
  react: { "react.js": "umd/react.production.min.js" },
  "react-dom": { "react-dom.js": "umd/react-dom.production.min.js" },
  graphiql: {
    "graphiql.js": "graphiql.min.js",
    "graphiql.css": "graphiql.min.css",
  },
  "@graphiql/plugin-explorer": {
    "explorer.js": "dist/index.umd.js",
    "explorer.css": "dist/style.css",
  },
};
try {
  for (const { name, version, integrity } of JSON.parse(
    readFileSync(out("packages.json"), "utf8"),
  )) {
    const archive = process.env.PH_EXPLORER_CACHE
      ? join(
          process.env.PH_EXPLORER_CACHE,
          name.replace("@", "").replace("/", "-") + "-" + version + ".tgz",
        )
      : join(
          dir,
          JSON.parse(
            execFileSync(
              "npm",
              ["pack", "--ignore-scripts", "--json", name + "@" + version],
              { cwd: dir, maxBuffer: 8 << 20 },
            ),
          )[0].filename,
        );
    assert.equal(
      "sha512-" +
        createHash("sha512").update(readFileSync(archive)).digest("base64"),
      integrity,
    );
    const read = (path) =>
      execFileSync("tar", ["xOf", archive, "package/" + path], {
        maxBuffer: 20 << 20,
      });
    for (const [file, entry] of Object.entries(assets[name])) {
      const packed = gzipSync(read(entry), { level: 9 });
      packed[9] = 255;
      writeFileSync(out(file + ".gz"), packed);
    }
    if (name !== "@graphiql/plugin-explorer")
      writeFileSync(out(name + ".LICENSE"), read("LICENSE"));
  }
} finally {
  rmSync(dir, { recursive: true, force: true });
}
