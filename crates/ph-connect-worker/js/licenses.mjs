// The npm packages whose code or files a bundle contains. The command line
// tool turns them into the license list of the build.
import { build } from "esbuild";
import {
  existsSync,
  readdirSync,
  readFileSync,
  realpathSync,
  writeFileSync,
} from "node:fs";
import { dirname, join, resolve, sep } from "node:path";

const packages = new Set();

function owner(file) {
  // A package can have more manifests in its folders. They repeat its name and
  // version but not its license, so take the folder that npm made.
  const parts = file.split(sep);
  const at = parts.lastIndexOf("node_modules") + 1;
  if (at) {
    const depth = parts[at].startsWith("@") ? 2 : 1;
    const dir = parts.slice(0, at + depth).join(sep);
    if (existsSync(join(dir, "package.json"))) return dir;
  }
  for (let dir = dirname(file); dir !== dirname(dir); dir = dirname(dir)) {
    const manifest = join(dir, "package.json");
    if (!existsSync(manifest)) continue;
    // A nested manifest can hold only the module type and the version.
    const { name, version } = JSON.parse(readFileSync(manifest, "utf8"));
    if (name && version) return dir;
  }
  throw Error("No package contains " + file);
}
export function record({ outputs }) {
  const source = process.env.PH_TS_SOURCE;
  for (const { inputs } of Object.values(outputs))
    for (const [name, { bytesInOutput }] of Object.entries(inputs)) {
      const file = resolve(name);
      // Other inputs are the code of the application and of this repository.
      const external =
        file.split(sep).includes("node_modules") ||
        (source && file.startsWith(resolve(source) + sep));
      if (bytesInOutput && external && existsSync(file))
        packages.add(owner(file));
    }
}
// Connect ships a stylesheet that its own build made. Follow the imports of
// its source, because the result does not name the packages.
export async function recordStyles(entry) {
  const { metafile } = await build({
    entryPoints: [entry],
    bundle: true,
    write: false,
    outdir: "styles",
    metafile: true,
    logLevel: "error",
    // Tailwind has its own rules in these files.
    logOverride: { "unsupported-css-property": "silent" },
    conditions: ["style"],
    plugins: [
      {
        name: "assets",
        setup(b) {
          b.onResolve({ filter: /.*/ }, ({ kind }) =>
            kind === "url-token" ? { external: true } : undefined,
          );
        },
      },
    ],
  });
  record(metafile);
  for (const name of Object.keys(metafile.inputs)) {
    const file = resolve(name);
    if (!file.includes(sep + "dist" + sep) || !existsSync(file)) continue;
    // This file is a build result too. It can hold the styles of each
    // dependency that offers some.
    const directory = owner(file);
    const { dependencies = {} } = JSON.parse(
      readFileSync(join(directory, "package.json"), "utf8"),
    );
    for (const dependency of Object.keys(dependencies)) {
      const path = join(directory, "node_modules", dependency);
      const manifest = join(path, "package.json");
      if (!existsSync(manifest)) continue;
      const { style, exports } = JSON.parse(readFileSync(manifest, "utf8"));
      if (style || JSON.stringify(exports ?? "").includes(".css"))
        packages.add(realpathSync(path));
    }
  }
}
export function licenseFiles(directory) {
  return readdirSync(directory)
    .filter((name) => /^(licen[cs]e|copying|notice)/i.test(name))
    .sort()
    .map((name) =>
      readFileSync(join(directory, name), "utf8")
        .split(/\r?\n/)
        .map((line) => line.trimEnd())
        .join("\n")
        .replace(/^\n+|\n+$/g, ""),
    );
}
export function save() {
  if (process.env.PH_LICENSE_INPUTS)
    writeFileSync(
      process.env.PH_LICENSE_INPUTS,
      JSON.stringify([...packages].sort()),
    );
}
