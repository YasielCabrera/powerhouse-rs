// Direct, explicit operator command. Separate from the server's restricted
// JSON worker. Never invoked using data received from a document or peer.
import { existsSync, statSync, readFileSync } from "node:fs";
import { spawn } from "node:child_process";
import { createRequire } from "node:module";
import { fileURLToPath, pathToFileURL } from "node:url";
import { resolve, basename, join } from "node:path";
const [sdk, target, bin, ...args] = process.argv.slice(1);
const require = createRequire(import.meta.url);
const meta = (path) =>
  JSON.parse(readFileSync(join(path, "package.json"), "utf8"));
function selectExport(exports) {
  if (typeof exports === "string") return exports;
  if (Array.isArray(exports)) return exports.map(selectExport).find(Boolean);
  for (const condition of [".", "node", "import", "default", "require"]) {
    const selected = exports?.[condition] && selectExport(exports[condition]);
    if (selected) return selected;
  }
}
let entry;
if (existsSync(target) && statSync(target).isFile()) {
  entry = resolve(target);
} else {
  const root = existsSync(target)
    ? resolve(target)
    : require.resolve
        .paths(target)
        ?.map((dir) => join(dir, target))
        .find((dir) => existsSync(join(dir, "package.json")));
  if (!root) {
    if (bin) throw new Error("Could not resolve the bin for " + target);
    entry = fileURLToPath(import.meta.resolve(target));
  } else {
    const pkg = meta(root);
    const bins =
      typeof pkg.bin === "string"
        ? { [basename(pkg.name ?? target)]: pkg.bin }
        : (pkg.bin ?? {});
    const names = Object.keys(bins);
    const key =
      bin || (names.length === 1 ? names[0] : basename(pkg.name ?? target));
    if (Object.hasOwn(bins, key)) entry = resolve(root, bins[key]);
    else if (bin || names.length)
      throw new Error("Choose --bin from " + names.join(", "));
    else
      entry = existsSync(target)
        ? resolve(
            root,
            selectExport(pkg.exports) ?? pkg.module ?? pkg.main ?? "index.js",
          )
        : fileURLToPath(import.meta.resolve(target));
  }
}
const TRANSFORM = "--experimental-transform-types";
const argv = [];
if (/\.(?:[cm]?tsx?|jsx)$/.test(entry)) {
  // Use the package's runtime if it has one. A desktop SDK checkout also
  // supplies tsx for uncompiled npm bins and packages with TypeScript imports.
  let loader;
  for (const base of [
    pathToFileURL(entry).href,
    import.meta.url,
    pathToFileURL(join(sdk, "bootstrap.mjs")).href,
  ]) {
    try {
      loader = import.meta.resolve("tsx", base);
      break;
    } catch (error) {
      if (error.code !== "ERR_MODULE_NOT_FOUND") throw error;
    }
  }
  if (loader) argv.push("--import", loader);
  else if (process.allowedNodeEnvironmentFlags.has(TRANSFORM))
    // Node 26 removes types without an option, and refuses this one.
    argv.push(TRANSFORM);
}
const child = spawn(process.execPath, [...argv, entry, ...args], {
  stdio: "inherit",
});
child.on("error", (error) => {
  console.error(error.message);
  process.exitCode = 1;
});
// On Windows the console gives Ctrl+C to the program too. A signal from here
// would end it at once, before it can close its files.
for (const signal of ["SIGINT", "SIGTERM"])
  process.on(signal, () => {
    if (process.platform !== "win32") child.kill(signal);
  });
child.on("exit", (code) => {
  process.exitCode = code ?? 1;
});
