import { build } from "esbuild";
import {
  copyFileSync,
  cpSync,
  mkdirSync,
  mkdtempSync,
  rmSync,
  statSync,
} from "node:fs";
import { bindings } from "./bindgen.mjs";
import { copyPglite } from "./pglite-buffers.mjs";
import { execFileSync } from "node:child_process";
import { resolve, join } from "node:path";

const target = resolve("target");
const out = join(target, "browser");
const runtimeOnly = process.argv.includes("--runtime-only");
// The worker of a site with the workflow screens has two more models.
const workflows = process.argv.includes("--workflows");
mkdirSync(out, { recursive: true });
function run(prog, args) {
  execFileSync(prog, args, { stdio: "inherit" });
}
// WebKit keeps no response of 10 MB or more. The page, the worker and the
// offline copy then each download the file again. With "--limit", as in the
// checks of this project, such a build fails and keeps the runtime of before.
// Somebody who builds a site cannot repair it, and gets only a warning.
const KEPT = 9.8e6;
const limited = process.argv.includes("--limit");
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
    // A fifth smaller than with the profile `release`.
    ...["--profile", "dist"],
    ...(workflows ? ["--features", "workflows"] : []),
  ]);
  const made = mkdtempSync(join(target, "browser-runtime-"));
  try {
    bindings(
      join(target, "wasm32-unknown-unknown/dist/ph_connect_worker.wasm"),
      made,
      "ph_connect_worker",
    );
    const { size } = statSync(join(made, "ph_connect_worker_bg.wasm"));
    if (size > KEPT) {
      const text = `The runtime has ${(size / 1e6).toFixed(1)} MB. Safari downloads a file above ${KEPT / 1e6} MB several times in a first visit.`;
      if (limited) throw Error(text);
      console.warn(text);
    }
    cpSync(made, workflows ? join(out, "workflows") : out, { recursive: true });
  } finally {
    rmSync(made, { recursive: true, force: true });
  }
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
      "--features",
      "ph-model/guest",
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
copyPglite(out);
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
