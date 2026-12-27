// Packages for the tests, approved as `ph-rs package lock` does it.
import { execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { bundle } from "../../ph-model-js/bundle.mjs";

const target = resolve("target");
export const cargo = (...args) =>
  execFileSync(
    "cargo",
    [args.shift(), "--quiet", "--locked", "--target-dir", target, ...args],
    { stdio: "inherit" },
  );
if (!process.argv.includes("--no-build")) {
  const lock = ["--features", "quickjs", "--example", "lock"];
  cargo("build", "-p", "ph-packages", ...lock);
}

/** The folder of the files, until the end of the test. */
export const files = mkdtempSync(join(tmpdir(), "ph-models-"));
process.once("exit", () =>
  rmSync(files, { recursive: true, force: true, maxRetries: 10 }),
);

/** Approve these files as `ph-rs package lock` does. */
export function lock(name, runtime, entry, selector = "-") {
  const program = process.platform === "win32" ? "lock.exe" : "lock";
  const manifest = execFileSync(
    join(target, "debug/examples", program),
    [name, runtime, entry, selector],
    { cwd: files },
  ).toString();
  const encode = (path) => readFileSync(join(files, path)).toString("base64");
  const paths = JSON.parse(manifest).artifacts.map(({ path }) => path);
  return {
    manifest: Buffer.from(manifest).toString("base64"),
    files: Object.fromEntries(paths.map((path) => [path, encode(path)])),
  };
}
export async function script(name, source, selected) {
  await bundle(source, selected, join(files, name + ".js"));
  return lock("test/" + name, "quickjs", name + ".js");
}
