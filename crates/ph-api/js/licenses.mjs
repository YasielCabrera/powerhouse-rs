// Refresh the list of the npm packages inside the vendored browser files. Run
// this after assets/graphiql/vendor.mjs. An installer includes the list.
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { format } from "prettier";
import { licenseFiles } from "../../ph-connect-worker/js/licenses.mjs";

const assets = new URL("../assets/", import.meta.url);
const read = (path) => JSON.parse(readFileSync(path, "utf8"));
const pinned = read(new URL("graphiql/packages.json", assets));
const { devDependencies } = read(
  new URL("../../../package.json", import.meta.url),
);
pinned.push({ name: "lz-string", version: devDependencies["lz-string"] });
const dir = mkdtempSync(join(tmpdir(), "ph-licenses-"));
const npm = (...args) =>
  execFileSync("npm", args, {
    cwd: dir,
    encoding: "utf8",
    maxBuffer: 8 << 20,
    // npm is a script on Windows. No argument contains a space.
    shell: process.platform === "win32",
  });
try {
  // The published files bundle dependencies and name no versions. Use the
  // newest ones that existed when the last package was published.
  const published = pinned.map(
    ({ name, version }) =>
      JSON.parse(npm("view", name, "time", "--json"))[version],
  );
  const before = new Date(Date.parse(published.sort().at(-1)) + 60_000);
  writeFileSync(join(dir, "package.json"), "{}");
  npm(
    "install",
    "--ignore-scripts",
    "--no-audit",
    "--no-fund",
    "--before=" + before.toISOString(),
    ...pinned.map(({ name, version }) => name + "@" + version),
  );
  const { packages } = read(join(dir, "package-lock.json"));
  const record = {};
  for (const [path, { version }] of Object.entries(packages).sort()) {
    if (!path) continue;
    const info = read(join(dir, path, "package.json"));
    const texts = licenseFiles(join(dir, path));
    assert(info.license || texts.length, "No license for " + path);
    record[info.name + " " + version] = {
      license: info.license ?? null,
      source: info.repository?.url ?? info.repository ?? null,
      authors: [info.author?.name ?? info.author ?? []].flat(),
      texts,
    };
  }
  writeFileSync(
    new URL("licenses.json", assets),
    await format(JSON.stringify(record), { parser: "json" }),
  );
} finally {
  rmSync(dir, { recursive: true, force: true });
}
