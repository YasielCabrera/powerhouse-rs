// Packages for the tests, approved as `ph-rs package lock` does it, and their
// archives.
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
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

export const sha256 = (bytes) =>
  createHash("sha256").update(bytes).digest("hex");
/** JSON with sorted names, as RFC 8785 says. */
function canonical(value) {
  if (Array.isArray(value)) return `[${value.map(canonical).join()}]`;
  if (!value || typeof value !== "object") return JSON.stringify(value);
  const names = Object.keys(value).sort();
  const fields = names.map(
    (n) => `${JSON.stringify(n)}:${canonical(value[n])}`,
  );
  return `{${fields.join()}}`;
}
function entry(path, bytes) {
  const header = Buffer.alloc(512);
  const put = (at, text) => header.write(text, at, "latin1");
  put(0, path);
  put(100, "0000644");
  put(108, "0000000");
  put(116, "0000000");
  put(124, bytes.length.toString(8).padStart(11, "0"));
  put(136, "00000000000");
  put(148, "        ");
  put(156, "0");
  put(257, "ustar\0" + "00");
  const sum = header.reduce((sum, byte) => sum + byte, 0);
  put(148, sum.toString(8).padStart(6, "0") + "\0 ");
  const rest = Buffer.alloc((512 - (bytes.length % 512)) % 512);
  return [header, bytes, rest];
}
/**
 * The archive and the digest of a package with these files and extensions,
 * from the format in docs/packages.md and without a line of the Rust code.
 */
export function archive(name, contents, { models = [], extensions = [] }) {
  const paths = Object.entries(contents);
  const text = canonical({
    formatVersion: 1,
    hostApi: 1,
    name,
    artifacts: paths.map(([path, bytes]) => ({ path, sha256: sha256(bytes) })),
    requires: [],
    models,
    extensions,
  });
  const all = [["powerhouse.json", Buffer.from(text)], ...paths];
  const bytes = Buffer.concat([
    ...all.flatMap(([path, bytes]) => entry(path, Buffer.from(bytes))),
    Buffer.alloc(1024),
  ]);
  return { digest: sha256(text), bytes };
}
