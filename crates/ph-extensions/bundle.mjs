// Bundles the code of a package with everything that it imports. The result
// runs in an isolate, which has no folder node_modules, and also in Node.
// `ph-rs package bundle` has this text in its own script, so nothing here
// imports a module.

/** What the program of an isolate imports by name, see isolate-session.mjs.
 * The package brings them, so that both have the same classes. */
const SHARED = [
  "graphql",
  "luxon",
  "@powerhousedao/analytics-engine-core",
  "@powerhousedao/reactor-attachments/client",
];
const nodePath = process.getBuiltinModule("node:path");
const AGAIN = Symbol("again");
const CHUNK = "ph-shared-chunk-";
const CHUNKS = new RegExp(CHUNK + "[A-Z0-9]+\\.js", "g");

/** Finds the imports. The SDK has what the project does not install. */
const packageCode = (parts, root, needed) => ({
  name: "package-code",
  setup(build) {
    const from = { resolveDir: root, kind: "import-statement" };
    const again = (path, args = from) =>
      build.resolve(path, { ...args, pluginData: AGAIN });
    build.onResolve({ filter: /^part:/ }, ({ path }) => ({
      path: path.slice(5),
      namespace: "part",
    }));
    build.onLoad({ filter: /.*/, namespace: "part" }, ({ path }) => {
      const { source, names } = parts[path];
      if (!names)
        return {
          contents: `export * from ${JSON.stringify(source)};`,
          resolveDir: root,
        };
      // A CommonJS module also gets these names.
      const lines = names.map((name, i) => {
        const text = JSON.stringify(name);
        return `const e${i} = all[${text}]; export { e${i} as ${text} };`;
      });
      const all = `import * as all from ${JSON.stringify(source)};`;
      return { contents: [all, ...lines].join("\n"), resolveDir: root };
    });
    // The main file of graphql 16 is CommonJS, which has no named exports for
    // another bundle.
    const find = async (path, args) => {
      if (path !== "graphql") return again(path, args);
      const module = await again("graphql/index.mjs");
      return module.errors.length ? again(path, args) : module;
    };
    build.onResolve({ filter: /^shared:/ }, ({ path }) => find(path.slice(7)));
    build.onResolve({ filter: /.*/ }, async (args) => {
      const { path, pluginData, ...rest } = args;
      if (pluginData === AGAIN || args.kind === "entry-point") return;
      if (path.startsWith(".") && args.kind !== "dynamic-import") return;
      const found = await find(path, rest);
      // Without this, a class from the package of the TypeScript server brings
      // all libraries of that server, and some of these need files.
      const own = /node_modules.@powerhousedao/.test(args.importer);
      if (found.errors.length)
        return { path, external: true, ...(own && { sideEffects: false }) };
      const { external, namespace, sideEffects, suffix } = found;
      if (args.kind === "dynamic-import" && needed?.has(found.path) === false)
        return { path, external: true };
      return {
        path: found.path,
        external,
        namespace,
        suffix,
        sideEffects: sideEffects && !own,
      };
    });
  },
});

/**
 * `parts` has the source of each new file, and the `names` that it exports.
 * Without names it has all named exports of a module that is not CommonJS.
 * Gives the files, and for the file of each part the modules of Node that it
 * can import.
 */
export async function bundleParts(esbuild, options) {
  // With `splitting`, esbuild keeps everything that an `import()` in unused
  // code would load, and what that shares with the package. This is most of
  // the TypeScript server. So the first build finds out what is in use.
  const { metafile } = await buildParts(esbuild, options, { splitting: false });
  const needed = new Set();
  for (const { inputs } of Object.values(metafile.outputs))
    for (const [path, { bytesInOutput }] of Object.entries(inputs))
      if (bytesInOutput) needed.add(nodePath.resolve(options.root, path));
  return reachable(
    await buildParts(esbuild, options, { splitting: true, needed }),
    options,
  );
}
function buildParts(
  esbuild,
  { parts, root, sdk, plugins = [] },
  { splitting, needed },
) {
  const entry = (name) => ({ in: "part:" + name, out: name });
  const shared = (name) => ({ in: "shared:" + name, out: "library/" + name });
  return esbuild.build({
    absWorkingDir: root,
    entryPoints: [...Object.keys(parts).map(entry), ...SHARED.map(shared)],
    outdir: "out",
    chunkNames: CHUNK + "[hash]",
    write: false,
    metafile: true,
    bundle: true,
    splitting,
    format: "esm",
    platform: "node",
    target: "es2024",
    jsx: "automatic",
    logLevel: "silent",
    // Without this, the code has the paths of its files on this computer.
    minify: true,
    keepNames: true,
    legalComments: "inline",
    nodePaths: [sdk + "/node_modules"],
    external: ["cloudflare:*"],
    define: { __filename: '"/entry.js"', __dirname: '"/"' },
    banner: {
      js: 'import { createRequire as nodeRequire } from "node:module"; const require = nodeRequire("/");',
    },
    plugins: [...plugins, packageCode(parts, root, needed)],
  });
}
/** The files that the parts and the shared libraries can load. */
function reachable(result, { parts, root }) {
  const { outputs } = result.metafile;
  const reached = new Set();
  /** The modules of Node that an output can import. */
  const follow = (output, source) => {
    const modules = new Set();
    const open = new Set([output]);
    for (const file of open) {
      reached.add(file);
      for (const { path, kind, external } of outputs[file].imports) {
        if (!external) open.add(path);
        else if (process.getBuiltinModule("node:module").isBuiltin(path))
          modules.add(path.replace(/^node:/, ""));
        // Code can go on without what it only tries to load.
        else if (kind === "import-statement" && !path.startsWith("cloudflare:"))
          throw Error(`${source} imports ${path}, which is not installed`);
      }
    }
    return [...modules].sort();
  };
  const uses = Object.fromEntries(
    Object.entries(parts).map(([name, { source }]) => [
      name + ".js",
      follow(`out/${name}.js`, source),
    ]),
  );
  for (const name of SHARED) {
    const output = `out/library/${name}.js`;
    follow(output, name);
    // The server uses it with `import *`, which leaves out the default.
    if (!outputs[output].exports.some((name) => name !== "default"))
      throw Error(`${name} has no named exports in this version`);
  }
  // The names of shared files depend on the folders of this computer.
  const names = new Map();
  for (const output of reached)
    if (output.startsWith("out/" + CHUNK))
      names.set(output.slice("out/".length), `shared-${names.size}.js`);
  // esbuild also writes what only unused code would load.
  const files = new Map();
  for (const { path, text } of result.outputFiles) {
    const output = nodePath.relative(root, path).replaceAll("\\", "/");
    if (!reached.has(output)) continue;
    const name = output.slice("out/".length);
    files.set(
      names.get(name) ?? name,
      text.replace(CHUNKS, (name) => names.get(name) ?? name),
    );
  }
  return { files, uses };
}
