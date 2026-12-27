// Reproduce the preceding build without touching the workspace installation.
import { mkdir, copyFile, readFile, writeFile } from "node:fs/promises";
import { join, resolve } from "node:path";
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { fileURLToPath } from "node:url";

export const root = fileURLToPath(new URL("../../", import.meta.url));
export const previous = join(root, "target", "peers", "previous");
const source = join(root, "interop", "versions", "previous");
const version = async (dir) =>
  JSON.parse(await readFile(join(dir, "package.json"), "utf8")).dependencies[
    "@powerhousedao/reactor"
  ];
export const currentTag = await version(root);
export const previousTag = await version(source);
export async function prepare(reuse = false) {
  await mkdir(join(previous, "interop", "versions"), { recursive: true });
  for (const name of ["package.json", "package-lock.json"])
    await copyFile(join(source, name), join(previous, name));
  const digest = createHash("sha256")
    .update(await readFile(join(previous, "package-lock.json")))
    .digest("hex");
  const stamp = join(previous, ".installed");
  const cached = await readFile(stamp, "utf8").catch(() => "");
  if (!reuse || cached !== digest) {
    execFileSync(
      process.platform === "win32" ? "npm.cmd" : "npm",
      ["ci", "--ignore-scripts", "--no-fund", "--no-audit"],
      { cwd: previous, stdio: "inherit" },
    );
    await writeFile(stamp, digest);
  }
  for (const name of [
    "server.ts",
    "sprint.ts",
    "drive.ts",
    "ledger.ts",
    "wasm-model.ts",
    "mesh.mjs",
    "mesh-peer.mjs",
    "histories.mjs",
    "versions/peer.mjs",
  ])
    await copyFile(
      join(root, "interop", name),
      join(previous, "interop", name),
    );
  const ledger = "target/wasm32-unknown-unknown/release/ledger.wasm";
  await mkdir(resolve(previous, ledger, ".."), { recursive: true });
  await copyFile(join(root, ledger), join(previous, ledger));
}
if (
  process.argv[1] &&
  resolve(process.argv[1]) === fileURLToPath(import.meta.url)
)
  await prepare(process.argv.includes("--reuse"));
