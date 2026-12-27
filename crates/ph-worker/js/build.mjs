// Builds the Worker into target/worker: worker.js, ph_worker.wasm and
// quickjs.wasm. It needs wasm-bindgen in the version of Cargo.lock and a clang
// for WebAssembly, and no account.
//   node crates/ph-worker/js/build.mjs [--examples] [--no-build]
// With --examples the program is larger, has the example models, and is in
// target/worker-examples. The tests use it.
import { build, transform } from "esbuild";
import { execFileSync, spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import {
  copyFileSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  renameSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { builtinModules } from "node:module";
import { join, resolve } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { gunzipSync, gzipSync } from "node:zlib";
import { bindings, program } from "../../ph-connect-worker/js/bindgen.mjs";
import { collect } from "./assets.mjs";
import { compare, report } from "./numbers.mjs";

const root = fileURLToPath(new URL("../../../", import.meta.url));
const source = (name) => fileURLToPath(new URL(name, import.meta.url));
export const folder = (examples) =>
  join(root, examples ? "target/worker-examples" : "target/worker");
/** For a program that hangs, in milliseconds. */
const TIME = 30 * 60_000;
/** Cargo takes the C compiler and its flags from these variables. */
const CC = "CC_wasm32_unknown_unknown";
const CFLAGS = "CFLAGS_wasm32_unknown_unknown";

/** The generated code as a function, so that each call has its own state. */
async function instances(out) {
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
  return { ...module.exports, exports };
}
`,
  );
}

/** A part of Node, by its name with or without the prefix. */
const NODE = new RegExp(`^(node:)?(${builtinModules.join("|")})$`);

/** One file from this entry and the code that it imports. */
export async function bundle(out, entry, name) {
  // Scripts that run at the same time make the same file, and a server that
  // starts meanwhile must never read an incomplete one.
  const outfile = join(out, `${name}.${process.pid}`);
  await build({
    entryPoints: [entry],
    outfile,
    bundle: true,
    minify: true,
    format: "esm",
    target: "es2022",
    // The platform has these.
    external: ["cloudflare:*", "node:*"],
    // The client of PostgreSQL then takes the sockets of the platform.
    conditions: ["workerd"],
    logLevel: "warning",
    plugins: [
      {
        name: "generated",
        setup(build) {
          build.onResolve({ filter: /\/instance\.js$/ }, () => ({
            path: join(out, "instance.js"),
          }));
          build.onResolve(
            { filter: /\/(ph_worker|quickjs)\.wasm$/ },
            ({ path }) => ({ path, external: true }),
          );
          // That client loads its parts of Node when it starts.
          build.onResolve({ filter: NODE }, ({ path, kind }) =>
            kind === "require-call"
              ? { path: path.replace("node:", ""), namespace: "node" }
              : undefined,
          );
          build.onLoad({ filter: /.*/, namespace: "node" }, ({ path }) => ({
            contents: `import * as part from "node:${path}"; module.exports = part.default ?? part;`,
          }));
        },
      },
    ],
  });
  renameSync(outfile, join(out, name));
}

function version(command, ...args) {
  const text = execFileSync(command, [...args, "--version"], {
    cwd: root,
    timeout: 60_000,
  });
  return text.toString().trim();
}

/** QuickJS is C code. The clang of Apple cannot write WebAssembly. */
function clang() {
  const names = ["clang", ...[22, 21, 20, 19, 18].map((n) => `clang-${n}`)];
  const folders = ["/opt/homebrew/opt/llvm/bin", "/usr/local/opt/llvm/bin"];
  const given = process.env[CC];
  const all = given ? [given] : names.concat(folders.map((f) => f + "/clang"));
  const found = all.find((command) => {
    const { stdout } = spawnSync(command, ["--print-targets"], {
      encoding: "utf8",
      timeout: 60_000,
    });
    return stdout?.includes("wasm32");
  });
  if (found) return found;
  throw Error(
    `The Worker needs a clang that can write WebAssembly. Install clang, or \`brew install llvm\` on macOS, or set ${CC} to its path.`,
  );
}

/** Clang counts the work of the engine. crates/ph-quickjs/src/blocks.rs says
 * how. The instructions that copy a block of memory cannot be counted, so the
 * code uses only older ones. */
function counted() {
  const list = join(root, "crates/ph-quickjs/uncounted.txt");
  const text = readFileSync(list);
  return [
    process.env[CFLAGS] ?? "",
    "-fsanitize-coverage=edge,trace-pc",
    `-fsanitize-coverage-ignorelist=${list}`,
    // Cargo builds the engine again after a change of the list.
    `-DPH_UNCOUNTED=${createHash("sha256").update(text).digest("hex")}`,
    "-mcpu=mvp -msign-ext -mnontrapping-fptoint -mmutable-globals",
  ].join(" ");
}

/** Gives the folder with the result. */
function cargo(profile, env, ...args) {
  const target = resolve("target");
  const wasm = ["--target", "wasm32-unknown-unknown", "--profile", profile];
  execFileSync(
    "cargo",
    ["build", "--quiet", "--locked", ...wasm, "--target-dir", target, ...args],
    { stdio: "inherit", timeout: TIME, env: { ...process.env, ...env } },
  );
  return join(target, "wasm32-unknown-unknown", profile);
}

/** The program and the engine, before wasm-bindgen. */
function compile(out, examples) {
  const engine = ["-p", "ph-quickjs", "--example", "quickjs"];
  copyFileSync(
    join(
      cargo("worker", { [CC]: clang(), [CFLAGS]: counted() }, ...engine),
      "examples/quickjs.wasm",
    ),
    join(out, "quickjs.wasm"),
  );
  const program = ["-p", "ph-worker", "--lib"];
  // The tests need no small program, and this one is ready much sooner.
  const folder = examples
    ? cargo("worker-tests", {}, ...program, "--features", "examples")
    : cargo("worker", {}, ...program);
  copyFileSync(join(folder, "ph_worker.wasm"), join(out, "program.wasm"));
}

/** The files of the explorer and of the page for administrators, which a native
 * server has in its program. The platform compresses them itself. */
function files(out) {
  const own = join(out, "own");
  const explorer = join(own, "explorer/assets/v1");
  rmSync(own, { recursive: true, force: true });
  mkdirSync(explorer, { recursive: true });
  const packed = join(root, "crates/ph-api/assets/graphiql");
  for (const name of readdirSync(packed).filter((n) => n.endsWith(".gz")))
    writeFileSync(
      join(explorer, name.slice(0, -3)),
      gunzipSync(readFileSync(join(packed, name))),
    );
  for (const name of ["admin.css", "admin.js"])
    copyFileSync(
      join(root, "crates/ph-switchboard/assets", name),
      join(own, name),
    );
  collect({ own, out: join(out, "assets") });
}

async function main() {
  process.chdir(root);
  const args = process.argv.slice(2);
  if (args.some((arg) => !["--no-build", "--examples"].includes(arg)))
    throw Error(
      "Usage: node crates/ph-worker/js/build.mjs [--examples] [--no-build]",
    );
  const examples = args.includes("--examples");
  const out = folder(examples);
  const { version: esbuild } = JSON.parse(
    readFileSync(join(root, "node_modules/esbuild/package.json"), "utf8"),
  );
  console.log(
    `${version("rustc")}, ${version(program())}, esbuild ${esbuild}, node ${process.version}`,
  );
  mkdirSync(out, { recursive: true });
  if (!args.includes("--no-build")) compile(out, examples);
  bindings(join(out, "program.wasm"), out, "ph_worker");
  renameSync(join(out, "ph_worker_bg.wasm"), join(out, "ph_worker.wasm"));
  await instances(out);
  await bundle(out, source("worker.mjs"), "worker.js");
  files(out);
  let compressed = 0;
  for (const name of ["ph_worker.wasm", "quickjs.wasm", "worker.js"]) {
    const file = readFileSync(join(out, name));
    const small = gzipSync(file, { level: 9 }).length;
    compressed += small;
    console.log(`${name}: ${file.length} bytes, ${small} with gzip`);
  }
  if (examples) return;
  report(`size of the Worker: ${compressed} bytes with gzip`);
  // The platform allows more, but a larger Worker takes longer to deploy and
  // to start.
  compare("compressedBytes", compressed);
}
if (import.meta.url === pathToFileURL(process.argv[1] ?? "").href) await main();
