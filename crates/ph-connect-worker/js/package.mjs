// Produce an immutable, relocatable __reactor_worker__ directory. The host
// config and project entry are approved at build time, never fetched by RPC.
import { build } from "esbuild";
import { createHash } from "node:crypto";
import { mkdirSync, readFileSync, writeFileSync, rmSync } from "node:fs";
import { basename, dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { record } from "./licenses.mjs";

const sdk = fileURLToPath(new URL("../../../", import.meta.url));
const generated = join(sdk, "target/browser");
const here = (name) => fileURLToPath(new URL(name, import.meta.url));
const sha = (data) => createHash("sha256").update(data).digest("hex");
const quote = JSON.stringify;
export async function packWorker(project, directory) {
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
    },
    plugins: [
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
        import init,{WorkerReactor} from ${quote(join(generated, "ph_connect_worker.js"))};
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
  for (const name of [
    "ph_connect_worker_bg.wasm",
    "pglite.wasm",
    "pglite.data",
  ])
    files.set(name, readFileSync(join(generated, name)));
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
