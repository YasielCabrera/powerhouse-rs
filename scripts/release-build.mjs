#!/usr/bin/env node
// Builds the programs of a release with the profile `dist` and prints the size
// of each one and the memory of its build. Publishes nothing.
//   node scripts/release-build.mjs [ph-switchboard] [ph-cli] [ph-desktop]
import { spawn, spawnSync } from "node:child_process";
import { statSync } from "node:fs";
import { freemem, totalmem } from "node:os";
import { join } from "node:path";
import { setInterval } from "node:timers";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";

process.chdir(fileURLToPath(new URL("../", import.meta.url)));
const programs = {
  "ph-switchboard": "ph-switchboard",
  "ph-cli": "ph-rs",
  "ph-desktop": "ph-desktop",
};
// In MB of 1,000,000 bytes. Only for the systems where somebody measured it.
const limits = { "linux-x64": { "ph-switchboard": 45 } };

const { positionals } = parseArgs({ allowPositionals: true });
const unknown = positionals.filter((name) => !Object.hasOwn(programs, name));
if (unknown.length) throw Error(`no program ${unknown.join(", ")}`);
const chosen = positionals.length ? positionals : Object.keys(programs);
const system = `${process.platform}-${process.arch}`;
const mac = process.platform === "darwin";
const target = process.env.CARGO_TARGET_DIR ?? "target";
// Some arm64 systems have memory pages of 64 KB, and a program for smaller ones
// does not start there.
if (system === "linux-arm64") process.env.JEMALLOC_SYS_WITH_LG_PAGE ??= "16";
const used = () => totalmem() - freemem();
const gb = (bytes) => `${(bytes / 1e9).toFixed(1)} GB`;

/** Resolves with the most memory that the computer used, and before it. */
async function build(name) {
  const before = used();
  let most = before;
  const timer = setInterval(() => (most = Math.max(most, used())), 250);
  const bin = programs[name];
  const args = ["build", "--quiet", "--locked", "--profile", "dist"];
  args.push("-p", name, "--bin", bin);
  // The free memory of macOS says little. There, `time` prints the most memory
  // of one process, which is that of the last step.
  const cargo = mac
    ? spawn("/usr/bin/time", ["-l", "cargo", ...args], { stdio: "inherit" })
    : spawn("cargo", args, { stdio: "inherit" });
  try {
    await new Promise((resolve, reject) => {
      cargo.once("error", reject);
      cargo.once("exit", (code) =>
        code === 0 ? resolve() : reject(Error(`${name} did not build`)),
      );
    });
  } finally {
    clearInterval(timer);
  }
  return { before, most };
}

console.log(`${system}, ${gb(totalmem())} of memory`);
const large = [];
// One after the other. The last step of one program needs 4 GB.
for (const name of chosen) {
  const began = Date.now();
  const { before, most } = await build(name);
  const file = programs[name] + (process.platform === "win32" ? ".exe" : "");
  const size = statSync(join(target, "dist", file)).size / 1e6;
  const limit = limits[system]?.[name];
  console.log(
    `${programs[name]}: ${size.toFixed(1)} MB` +
      `${limit ? ` of at most ${limit} MB` : ""}, ` +
      `${Math.round((Date.now() - began) / 1000)} seconds` +
      (mac
        ? ""
        : `, at most ${gb(most)} of memory in use, ${gb(before)} before`),
  );
  if (limit && size > limit) large.push(programs[name]);
  // The linker chooses between these settings and an empty text of jemalloc.
  if (process.platform === "linux" && name !== "ph-desktop") {
    const { stderr } = spawnSync(join(target, "dist", file), ["--version"], {
      encoding: "utf8",
      env: { ...process.env, MALLOC_CONF: "confirm_conf:true" },
    });
    if (!stderr.includes("narenas:4"))
      throw Error(`${programs[name]} has an allocator without its settings`);
  }
}
if (large.length) {
  console.error(`larger than the limit: ${large.join(", ")}`);
  process.exitCode = 1;
}
