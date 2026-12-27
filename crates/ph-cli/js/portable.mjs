// Appended to import.mjs. Replaces the bundles for Node by files that need no
// folder node_modules, for a server without folders. The models stay as they
// are, because the caller bundles them for QuickJS.
async function makePortable() {
  const sources = new Map([...modules].map(([path, name]) => [name, path]));
  const parts = {};
  for (const extension of extensions) {
    const name = extension.path.replace(/^server-(\d+)\.mjs$/, "code-$1");
    const part = (parts[name] ??= {
      source: sources.get(extension.path),
      names: [],
    });
    const [exported] = extension.export.split(".");
    if (!part.names.includes(exported)) part.names.push(exported);
    extension.path = name + ".js";
  }
  const bundled = Object.keys(parts).length
    ? await bundleParts(esbuild, {
        parts,
        root,
        sdk,
        plugins: [{ name: "own-exports", setup: ownExports }],
      }).catch((error) => {
        throw sourceError(error);
      })
    : { files: new Map(), uses: {} };
  // The code runs as modules of ECMAScript, and people see the version.
  const about = { name: pkg.name, version: pkg.version, type: "module" };
  bundled.files.set("package.json", JSON.stringify(about, null, 2) + "\n");
  for (const [name, contents] of bundled.files) {
    mkdirSync(dirname(join(dir, name)), { recursive: true });
    writeFileSync(join(dir, name), contents, { flag: "wx" });
  }
  return { files: [...bundled.files.keys()].sort(), uses: bundled.uses };
}
