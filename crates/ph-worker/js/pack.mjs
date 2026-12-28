// Packs the built Worker as an npm package, so that a deployment needs no Rust
// toolchain. It publishes nothing. First run build.mjs.
//   node crates/ph-worker/js/pack.mjs [--examples] [--release]
// npm/package.json has the name, and is the only place with it. The version is
// the one of the workspace. A package for others needs --release, which adds
// the licenses of the crates. To publish it:
//   1. Remove "private" from npm/package.json. `ph-rs cloud init` then takes
//      the package from the registry.
//   2. Run build.mjs, and pack.mjs with --release.
//   3. Give the file that it prints to `npm publish --access public`.
//   4. Run `npm install --package-lock-only` in examples/cloud, so that the
//      template has the checksum.
import { execFileSync } from "node:child_process";
import {
  copyFileSync,
  cpSync,
  mkdirSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { join } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { folder } from "./build.mjs";

const root = fileURLToPath(new URL("../../../", import.meta.url));
const source = (name) => join(root, "crates/ph-worker/npm", name);
const windows = process.platform === "win32";

/** Writes the files of the package into this folder. */
export function unpacked(stage, examples, release = false) {
  const out = folder(examples);
  mkdirSync(stage, { recursive: true });
  for (const name of ["worker.js", "ph_worker.wasm", "quickjs.wasm"])
    copyFileSync(join(out, name), join(stage, name));
  copyFileSync(
    join(root, "crates/ph-worker/js/assets.mjs"),
    join(stage, "assets.mjs"),
  );
  rmSync(join(stage, "assets"), { recursive: true, force: true });
  cpSync(join(out, "own"), join(stage, "assets"), { recursive: true });
  copyFileSync(source("README.md"), join(stage, "README.md"));
  copyFileSync(join(root, "LICENSE"), join(stage, "LICENSE"));
  const workspace = readFileSync(join(root, "Cargo.toml"), "utf8");
  const [, version] = /^version = "(.+)"$/m.exec(workspace);
  const manifest = JSON.parse(readFileSync(source("package.json"), "utf8"));
  if (release)
    execFileSync(
      "cargo",
      ["run", "--quiet", "--locked", "-p", "ph-cli", "--", "licenses"].concat(
        ["--target", "wasm32-unknown-unknown"],
        ["--also", join(root, "crates/ph-quickjs")],
        [source("licenses.json"), join(root, "crates/ph-worker"), stage],
      ),
      { cwd: root, stdio: ["ignore", "inherit", "inherit"] },
    );
  writeFileSync(
    join(stage, "package.json"),
    JSON.stringify({ ...manifest, version }, null, 2) + "\n",
  );
}

/** Gives the path of the packed file. */
export function pack(examples, release = false) {
  const out = folder(examples);
  const stage = join(out, "npm");
  unpacked(stage, examples, release);
  const list = execFileSync(
    windows ? "npm.cmd" : "npm",
    ["pack", "--json", "--ignore-scripts", "--pack-destination", out],
    { cwd: stage, shell: windows, stdio: ["ignore", "pipe", "inherit"] },
  );
  return join(out, JSON.parse(list)[0].filename);
}
if (import.meta.url === pathToFileURL(process.argv[1] ?? "").href) {
  const args = process.argv.slice(2);
  if (args.some((arg) => !["--examples", "--release"].includes(arg)))
    throw Error(
      "Usage: node crates/ph-worker/js/pack.mjs [--examples] [--release]",
    );
  console.log(pack(args.includes("--examples"), args.includes("--release")));
}
