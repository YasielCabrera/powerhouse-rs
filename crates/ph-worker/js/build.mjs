// Builds the Worker into target/worker: worker.js and ph_worker.wasm. It needs
// wasm-bindgen in the version of Cargo.lock, and no account.
//   node crates/ph-worker/js/build.mjs [--no-build]
import { build, transform } from "esbuild";
import { execFileSync } from "node:child_process";
import { mkdirSync, readFileSync, renameSync, writeFileSync } from "node:fs";
import { join, resolve } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { gzipSync } from "node:zlib";
import { bindings, program } from "../../ph-connect-worker/js/bindgen.mjs";

const root = fileURLToPath(new URL("../../../", import.meta.url));
const source = (name) => fileURLToPath(new URL(name, import.meta.url));
export const out = join(root, "target/worker");
/** For both files with gzip. The platform allows more, but a larger Worker
 * takes longer to deploy and to start. */
const LIMIT = 8_000_000;
/** For a program that hangs, in milliseconds. */
const TIME = 30 * 60_000;

/** The generated code as a function, so that each call has its own state. */
async function instances() {
  const code = readFileSync(join(out, "ph_worker.js"), "utf8");
  const { code: body } = await transform(code, {
    format: "cjs",
    // Only the start in a browser asks for the address of the module.
    define: { "import.meta.url": "undefined" },
  });
  writeFileSync(
    join(out, "instance.js"),
    `import { guarded } from ${JSON.stringify(source("traps.mjs"))};
export function instance(program, abort) {
  const WebAssembly = guarded(abort);
  const module = { exports: {} };
  ${body}
  const exports = module.exports.initSync({ module: program });
  return { Server: module.exports.Server, exports };
}
`,
  );
}

/** One file from this entry and the code that it imports. */
export async function bundle(entry, name) {
  await build({
    entryPoints: [entry],
    outfile: join(out, name),
    bundle: true,
    minify: true,
    format: "esm",
    target: "es2022",
    // The platform has these.
    external: ["cloudflare:*", "node:*"],
    logLevel: "warning",
    plugins: [
      {
        name: "generated",
        setup(build) {
          build.onResolve({ filter: /\/instance\.js$/ }, () => ({
            path: join(out, "instance.js"),
          }));
          build.onResolve({ filter: /\/ph_worker\.wasm$/ }, () => ({
            path: "./ph_worker.wasm",
            external: true,
          }));
        },
      },
    ],
  });
}

function version(command, ...args) {
  const text = execFileSync(command, [...args, "--version"], {
    cwd: root,
    timeout: 60_000,
  });
  return text.toString().trim();
}

async function main() {
  process.chdir(root);
  const args = process.argv.slice(2);
  if (args.some((arg) => arg !== "--no-build"))
    throw Error("Usage: node crates/ph-worker/js/build.mjs [--no-build]");
  const { version: esbuild } = JSON.parse(
    readFileSync(join(root, "node_modules/esbuild/package.json"), "utf8"),
  );
  console.log(
    `${version("rustc")}, ${version(program())}, esbuild ${esbuild}, node ${process.version}`,
  );
  mkdirSync(out, { recursive: true });
  if (!args.length)
    execFileSync(
      "cargo",
      "build --quiet --locked --release --target wasm32-unknown-unknown -p ph-worker --lib"
        .split(" ")
        .concat("--target-dir", resolve("target")),
      { stdio: "inherit", timeout: TIME },
    );
  bindings(
    resolve("target/wasm32-unknown-unknown/release/ph_worker.wasm"),
    out,
    "ph_worker",
  );
  renameSync(join(out, "ph_worker_bg.wasm"), join(out, "ph_worker.wasm"));
  await instances();
  await bundle(source("worker.mjs"), "worker.js");
  let compressed = 0;
  for (const name of ["ph_worker.wasm", "worker.js"]) {
    const file = readFileSync(join(out, name));
    const small = gzipSync(file, { level: 9 }).length;
    compressed += small;
    console.log(`${name}: ${file.length} bytes, ${small} with gzip`);
  }
  if (compressed > LIMIT)
    throw Error(
      `The Worker has ${compressed} bytes with gzip. The limit is ${LIMIT}.`,
    );
}
if (import.meta.url === pathToFileURL(process.argv[1] ?? "").href) await main();
