// Produce an immutable, relocatable __reactor_worker__ directory. The host
// config and project entry are approved at build time, never fetched by RPC.
import { build } from "esbuild";
import { createHash } from "node:crypto";
import { mkdirSync, readFileSync, writeFileSync, rmSync } from "node:fs";
import { basename, dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { record } from "./licenses.mjs";

// The files of `packWorker` that a new user never needs.
export const copyFiles = [
  "typescript-copy.js",
  "pglite-16.js",
  "postgres.wasm",
  "postgres.data",
];

// The PGlite of PostgreSQL 16 names modules of Node without a prefix. It uses
// them only outside a browser.
export const legacyDatabase = {
  name: "pglite-16",
  setup(builder) {
    builder.onResolve(
      { filter: /^(fs|module|path|stream|stream\/promises|zlib)$/ },
      ({ path, importer }) =>
        importer.includes("pglite-legacy-02")
          ? { path, namespace: "node-only" }
          : undefined,
    );
    builder.onLoad({ filter: /.*/, namespace: "node-only" }, () => ({
      contents: "module.exports={}",
    }));
  },
};

const sdk = fileURLToPath(new URL("../../../", import.meta.url));
const generated = join(sdk, "target/browser");
const here = (name) => fileURLToPath(new URL(name, import.meta.url));
const sha = (data) => createHash("sha256").update(data).digest("hex");
const quote = JSON.stringify;
export async function packWorker(project, directory, { workflows } = {}) {
  // `build.mjs --workflows` writes the worker with the workflow models here.
  const runtime = workflows ? join(generated, "workflows") : generated;
  const out = resolve(directory);
  const entry = resolve(project);
  const result = await build({
    bundle: true,
    minify: true,
    format: "esm",
    target: "es2022",
    platform: "browser",
    jsx: "automatic",
    external: ["node:*"],
    define: { "process.env.NODE_ENV": '"production"' },
    nodePaths: [join(sdk, "node_modules")],
    entryPoints: {
      "reactor.worker": "ph:connect-worker",
      prepare: here("./prepare.mjs"),
      "key-worker": here("./key-worker.mjs"),
      // Loaded only for a store that the TypeScript worker left behind.
      "typescript-copy": here("./typescript-copy.mjs"),
      "pglite-16": "pglite-legacy-02",
    },
    plugins: [
      legacyDatabase,
      {
        name: "powerhouse-connect",
        setup(builder) {
          builder.onResolve({ filter: /^ph:connect-worker$/ }, () => ({
            path: "owner",
            namespace: "worker",
          }));
          builder.onLoad({ filter: /^owner$/, namespace: "worker" }, () => ({
            resolveDir: sdk,
            contents: `
        import init,{WorkerReactor} from ${quote(join(runtime, "ph_connect_worker.js"))};
        import {install} from ${quote(here("./connect.mjs"))};
        import configure from ${quote(entry)};
        install({initialized:init(),WorkerReactor,configure});
      `,
          }));
        },
      },
    ],
    loader: { ".wasm": "binary" },
    metafile: true,
    write: false,
    outdir: out,
  });
  record(result.metafile);
  for (const file of Object.values(result.metafile.outputs)) {
    for (const item of file.imports) {
      if (item.external && item.kind !== "dynamic-import")
        throw new Error("Unresolved browser dependency: " + item.path);
    }
  }
  const files = new Map(
    result.outputFiles.map((f) => [basename(f.path), f.contents]),
  );
  files.set(
    "ph_connect_worker_bg.wasm",
    readFileSync(join(runtime, "ph_connect_worker_bg.wasm")),
  );
  for (const name of ["pglite.wasm", "pglite.data"])
    files.set(name, readFileSync(join(generated, name)));
  for (const name of ["postgres.wasm", "postgres.data"])
    files.set(
      name,
      readFileSync(join(sdk, "node_modules/pglite-legacy-02/dist", name)),
    );
  files.set("packages/manifest.json", Buffer.from("[]\n"));
  const inventory = Array.from(files.keys())
    .sort()
    .map((path) => ({
      path,
      sha256: sha(files.get(path)),
      size: files.get(path).length,
    }));
  const sourceDigest = sha(JSON.stringify(inventory));
  files.set(
    "worker-meta.json",
    Buffer.from(
      JSON.stringify({ sourceDigest, files: inventory }, null, 2) + "\n",
    ),
  );
  // Never replace a working worker in place: a tab could fetch a Wasm module
  // from one build while still executing the JS glue of another.
  mkdirSync(dirname(out), { recursive: true });
  mkdirSync(out);
  try {
    for (const [name, data] of files) {
      mkdirSync(dirname(join(out, name)), { recursive: true });
      writeFileSync(join(out, name), data, { flag: "wx" });
    }
  } catch (error) {
    rmSync(out, { recursive: true, force: true });
    throw error;
  }
  return { directory: out, sourceDigest, files: inventory };
}
if (import.meta.main) {
  const [entry, out] = process.argv.slice(2);
  if (!entry || !out)
    throw new Error("Expected PROJECT_MODULE OUTPUT_DIRECTORY");
  console.log(JSON.stringify(await packWorker(entry, out)));
}
