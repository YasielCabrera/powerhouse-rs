// Resolve an installed package or local code-first project. The Rust caller
// chooses the output files, validates the bindings and seals the manifest.
import {
  readFileSync,
  statSync,
  existsSync,
  writeFileSync,
  realpathSync,
  rmSync,
} from "node:fs";
import {
  join,
  dirname,
  resolve,
  relative,
  isAbsolute,
  basename,
} from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { createRequire } from "node:module";

// The code of this script says nothing about a mistake in a package.
class SourceError extends Error {}
process.on("uncaughtException", (error) => {
  console.error(error instanceof SourceError ? error.message : error);
  process.exit(1);
});
const request = JSON.parse(readFileSync(0, "utf8"));
const { source, dir, sdk, recipe } = request;
const project = createRequire(join(process.cwd(), "package.json"));
const fallback = createRequire(join(sdk, "package.json"));
let esbuild;
try {
  esbuild = project("esbuild");
} catch {
  try {
    esbuild = fallback("esbuild");
  } catch (error) {
    if (error.code !== "MODULE_NOT_FOUND") throw error;
    throw new SourceError(
      "This command needs the npm packages of the SDK. Run `npm ci --ignore-scripts` in " +
        sdk,
    );
  }
}
function file(path) {
  try {
    return statSync(path).isFile();
  } catch {
    return false;
  }
}
function read(name) {
  return file(name) ? JSON.parse(readFileSync(name, "utf8")) : undefined;
}
function packageRoot(spec) {
  if (existsSync(spec)) {
    const path = realpathSync(spec);
    return file(path) ? { root: dirname(path), single: path } : { root: path };
  }
  if (!/^(?:@[\w.-]+\/)?[\w.-]+$/.test(spec))
    throw Error(
      "Expected a package directory, source file or installed npm package name",
    );
  for (const part of [
    "package.json",
    "document-models",
    "",
    "processors",
    "subgraphs",
    "editors",
    "pieces",
    "reactor",
  ]) {
    let path;
    try {
      path = fileURLToPath(
        import.meta.resolve(part ? spec + "/" + part : spec),
      );
    } catch {
      continue;
    }
    for (
      let folder = dirname(path);
      folder !== dirname(folder);
      folder = dirname(folder)
    ) {
      if (read(join(folder, "package.json"))?.name === spec)
        return { root: realpathSync(folder) };
    }
  }
  throw Error("Package not installed in this project: " + spec);
}
const { root, single } = packageRoot(source);
const pkg = single ? {} : (read(join(root, "package.json")) ?? {});
const manifest = single
  ? {}
  : (read(join(root, "powerhouse.manifest.json")) ?? {});
function entryPoint(entry, web = false) {
  if (typeof entry === "string")
    return entry.includes("*") || file(resolve(root, entry))
      ? entry
      : undefined;
  const conditions = [
    web ? "browser" : "node",
    "import",
    "default",
    "require",
    "source",
    ...(web ? ["node"] : []),
  ];
  for (const option of Array.isArray(entry)
    ? entry
    : conditions.map((k) => entry?.[k])) {
    if (!option) continue;
    const candidate = entryPoint(option, web);
    if (candidate) return candidate;
  }
}
function choose(
  kind,
  explicit,
  {
    web = kind === "editor" || kind.startsWith("web-"),
    dedicated = false,
  } = {},
) {
  if (!explicit && single) return single;
  const part = {
    model: "document-models",
    editor: "editors",
    "web-editor": "editors",
    "web-tools": "ai/tools",
    "web-processor": "processors",
    job: "jobs",
    processor: "processors",
    plugin: "plugins",
    subgraph: "subgraphs",
    piece: "pieces",
    reactor: "reactor",
  }[kind];
  const normal =
    entryPoint(pkg.exports?.["."] ?? pkg.exports, web) ??
    pkg.module ??
    pkg.main;
  const sources = part
    ? [part + "/index.ts", part + "/index.tsx", part + "/index.js"]
    : [];
  const candidates = explicit
    ? [explicit]
    : [
        // Somebody edits the source. A build of it can be old.
        ...(request.development ? sources : []),
        ...(request.development && !dedicated ? ["index.ts"] : []),
        part && entryPoint(pkg.exports?.["./" + part], web),
        ...(kind === "web-tools"
          ? [
              "ai/tools.ts",
              "ai/tools.js",
              "ai/tools.mjs",
              "dist/browser/ai/tools.js",
            ]
          : []),
        ...(part
          ? [
              part + "/index.ts",
              part + "/index.js",
              part + "/index.mjs",
              part + "/index.tsx",
              "dist/" +
                (web ? "browser" : "node") +
                "/" +
                part +
                "/index." +
                (web ? "js" : "mjs"),
            ]
          : []),
        ...(dedicated
          ? []
          : [
              normal,
              "index.ts",
              "index.js",
              "index.mjs",
              "index.tsx",
              "index.cjs",
            ]),
      ];
  for (const name of candidates.filter(Boolean)) {
    const selected = resolve(root, name);
    if (!file(selected)) continue;
    const actual = realpathSync(selected);
    const rel = relative(root, actual);
    if (isAbsolute(rel) || rel.startsWith("../") || rel.startsWith("..\\"))
      throw Error("Entry escapes the selected package: " + name);
    return actual;
  }
  if (!dedicated) throw Error("Cannot find " + kind + " entrypoint in " + root);
}
// A package can import itself by its name. Its exports can name a build.
function ownSource(build) {
  build.onResolve({ filter: /^[^./]/ }, ({ path }) => {
    if (!pkg.name || (path !== pkg.name && !path.startsWith(pkg.name + "/")))
      return;
    const name = path.slice(pkg.name.length + 1);
    const names = name ? ["", "/index"].map((end) => name + end) : ["index"];
    for (const start of names)
      for (const end of ["", ".ts", ".tsx", ".js", ".mjs"]) {
        const own = join(root, start + end);
        if (file(own)) return { path: own };
      }
  });
}
const modules = new Map();
const externals = new Set();
function bundleOnce(entry, name) {
  return esbuild
    .build({
      ...entry,
      absWorkingDir: root,
      platform: "node",
      format: "esm",
      target: "node24",
      bundle: true,
      packages: "external",
      write: false,
      metafile: true,
      outfile: join(dir, name),
      banner: {
        js: 'import { createRequire as __phRequire } from "node:module"; const require = __phRequire(import.meta.url);',
      },
      jsx: "automatic",
      logLevel: "silent",
      legalComments: "inline",
      ...(request.development && {
        // Errors name the source file, and imports of the own name use it.
        sourcemap: "inline",
        plugins: [{ name: "own-source", setup: ownSource }],
      }),
    })
    .catch((error) => {
      const place = ({ location: at }) =>
        at ? `${join(root, at.file)}:${at.line}:${at.column + 1}: ` : "";
      throw new SourceError(
        error.errors?.map((e) => place(e) + e.text).join("\n") ?? error.message,
      );
    });
}
// Whether code of the package ran before its modules were installed.
let packageCodeRan = false;
function runPackageCode(path) {
  packageCodeRan = true;
  return import(pathToFileURL(path).href);
}
// The bundler gives a CommonJS module a default export only. Published
// workflow pieces are CommonJS, so load it once to learn its other names.
async function namedExports(path, name, contents) {
  const probe = join(dir, "probe-" + name);
  writeFileSync(probe, contents, { flag: "wx" });
  const loaded = (await runPackageCode(probe)).default;
  rmSync(probe);
  const names = Object.keys(Object(loaded)).filter(
    (key) => !["default", "__esModule"].includes(key),
  );
  return {
    stdin: {
      resolveDir: dirname(path),
      contents: [
        `import * as all from ${JSON.stringify(path)};`,
        "export default all.default;",
        ...names.map(
          (key, i) =>
            `const e${i} = all[${JSON.stringify(key)}]; export { e${i} as ${JSON.stringify(key)} };`,
        ),
      ].join("\n"),
    },
  };
}
async function nodeBundle(path) {
  if (modules.has(path)) return modules.get(path);
  const name = "server-" + modules.size + ".mjs";
  let result = await bundleOnce({ entryPoints: [path] }, name);
  const main = Object.values(result.metafile.outputs).find((o) => o.entryPoint);
  if (result.metafile.inputs[main?.entryPoint]?.format === "cjs") {
    const [{ contents }] = result.outputFiles;
    result = await bundleOnce(await namedExports(path, name, contents), name);
  }
  if (result.outputFiles.length !== 1)
    throw Error(
      "A server module emitted browser assets. Select a server-only entry with --recipe.",
    );
  for (const output of Object.values(result.metafile.outputs)) {
    for (const imp of output.imports) if (imp.external) externals.add(imp.path);
  }
  writeFileSync(join(dir, name), result.outputFiles[0].contents, {
    flag: "wx",
  });
  modules.set(path, name);
  return name;
}
const models = [];
const extensions = [];
const candidates = request.discover ? await discoverEntries() : [];
for (const item of recipe.models ?? [{ export: "" }]) {
  const path = choose("model", item.entry);
  if (request.connect)
    await browserEntry(
      choose("model", item.entry, { web: true }),
      "model",
      item.export,
      { index: models.length },
    );
  models.push({
    path: await nodeBundle(path),
    export: item.export ?? "",
    args: item.args ?? [],
  });
}
for (const entry of recipe.extensions ?? []) {
  const { kind, export: selected } = entry;
  if (
    !selected ||
    ![
      "subgraph",
      "processor",
      "plugin",
      "job",
      "editor",
      "web-editor",
      "web-tools",
      "web-processor",
      "function",
      "piece",
    ].includes(kind)
  )
    throw Error("Invalid extension " + JSON.stringify(entry));
  const pattern =
    kind === "piece" && /^[A-Za-z0-9_-]+$/.test(selected)
      ? entryPoint(pkg.exports?.["./pieces/*"])?.replaceAll("*", selected)
      : undefined;
  const path = choose(kind, entry.entry ?? pattern);
  const options = entry.options ?? {};
  if (kind === "web-processor") {
    if (
      options.allowDispatch !== undefined &&
      typeof options.allowDispatch !== "boolean"
    )
      throw Error("Expected a boolean allowDispatch");
    await browserEntry(path, "processor", selected, options);
    continue;
  }
  if (kind === "web-tools") {
    await browserEntry(path, "aiTools", selected, options);
    continue;
  }
  if (
    kind === "web-editor" ||
    (kind === "editor" && request.connect && !entry.separateBrowser)
  ) {
    await browserEntry(path, "editor", selected, options);
    if (kind === "web-editor") continue;
  }
  if (kind === "piece") {
    options.name ??= pkg.name;
    options.version ??= pkg.version;
    if (!options.name || !options.version)
      throw Error("A workflow piece requires a package name and version");
  }
  if (kind === "editor") {
    const types =
      options.documentTypes ??
      manifest.editors?.find((e) => e.id === selected || e.name === selected)
        ?.documentTypes;
    if (
      !Array.isArray(types) ||
      !types.length ||
      types.some((t) => typeof t !== "string" || !t)
    )
      throw Error(
        "Associate an editor with one or more document types: " + selected,
      );
    const helper = join(sdk, "crates/ph-desktop/js/bundle.mjs");
    const { bundleEditor } = await import(pathToFileURL(helper).href);
    const stage = join(dir, "build-" + extensions.length);
    const candidate = await bundleEditor(path, selected, types, stage, {
      readDrive: options.readDrive === true,
      attachments: options.attachments === true,
      editorId: options.editorId,
    });
    const output = "editor-" + extensions.length + ".js";
    writeFileSync(join(dir, output), readFileSync(join(stage, "editor.js")), {
      flag: "wx",
    });
    extensions.push({ ...read(candidate).extensions[0], path: output });
  } else {
    extensions.push({
      kind,
      path: await nodeBundle(path),
      export: selected,
      options,
    });
  }
}
const result = {
  name:
    request.name ??
    recipe.name ??
    pkg.name ??
    manifest.name ??
    basename(single ?? root),
  version: pkg.version ?? null,
  models,
  extensions,
  external: [...externals].sort(),
};
if (request.standalone) installOffline(result, candidates);
if (request.discover) await resolveCandidates(candidates);
// The class describes itself, so its module has to run once.
for (const { kind, path, export: name } of extensions) {
  if (kind !== "subgraph") continue;
  const module = await import(pathToFileURL(join(dir, path)).href);
  refuseEntities(name.split(".").reduce((value, key) => value?.[key], module));
}
if (!models.length && !extensions.length)
  throw Error("No usable models or extensions selected");
writeFileSync(join(dir, "entrypoints.json"), JSON.stringify(result), {
  flag: "wx",
});
// A timer or a connection of the package must not keep this process alive.
process.exit(0);
