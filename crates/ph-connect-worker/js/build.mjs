import { build } from "esbuild";
import { copyFileSync, mkdirSync } from "node:fs";
import { bindings } from "./bindgen.mjs";
import { execFileSync } from "node:child_process";
import { resolve, join } from "node:path";

const target = resolve("target");
const out = join(target, "browser");
const runtimeOnly = process.argv.includes("--runtime-only");
mkdirSync(out, { recursive: true });
function run(prog, args) {
  execFileSync(prog, args, { stdio: "inherit" });
}
if (!process.argv.includes("--bundle-only")) {
  run("cargo", [
    "build",
    "--locked",
    "--target-dir",
    target,
    "-p",
    "ph-connect-worker",
    "--target",
    "wasm32-unknown-unknown",
    "--release",
  ]);
  bindings(
    join(target, "wasm32-unknown-unknown/release/ph_connect_worker.wasm"),
    out,
    "ph_connect_worker",
  );
  if (!runtimeOnly)
    run("cargo", [
      "build",
      "--locked",
      "--target-dir",
      target,
      "-p",
      "ph-sprint-example",
      "--example",
      "board_model",
      "--release",
      "--target",
      "wasm32-unknown-unknown",
    ]);
}
if (!runtimeOnly)
  copyFileSync(
    join(target, "wasm32-unknown-unknown/release/examples/board_model.wasm"),
    join(out, "board.wasm"),
  );
for (const name of ["pglite.data", "pglite.wasm"]) {
  copyFileSync(
    "node_modules/@electric-sql/pglite/dist/" + name,
    join(out, name),
  );
}
if (!runtimeOnly)
  await build({
    entryPoints: [
      "crates/ph-connect-worker/tests/owner.mjs",
      "crates/ph-connect-worker/tests/tab.mjs",
      "crates/ph-connect-worker/js/key-worker.mjs",
    ],
    platform: "browser",
    format: "esm",
    target: "es2022",
    bundle: true,
    minify: true,
    entryNames: "[name]",
    outdir: out,
    outExtension: { ".js": ".mjs" },
    external: ["node:*"],
    define: { "process.env.NODE_ENV": '"production"' },
  });
