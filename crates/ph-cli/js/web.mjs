// Embedded into import.mjs. A web entry must never be loaded as a server
// plugin. Keep the client runtime and React as shared dependencies, seal the
// rest of the package graph and styles into the verified application.
async function browserEntry(path, role, selected, options) {
  const name = "web-" + extensions.length;
  const bundle = await esbuild
    .build({
      absWorkingDir: root,
      entryPoints: [path],
      platform: "browser",
      format: "esm",
      bundle: true,
      jsx: "automatic",
      target: "es2022",
      define: { "process.env.NODE_ENV": '"production"' },
      metafile: true,
      write: false,
      outfile: join(dir, name + ".mjs"),
      legalComments: "inline",
      logLevel: "silent",
      external: [
        "react",
        "react-dom",
        "document-model",
        "zod",
        "@powerhousedao/reactor",
        "@powerhousedao/reactor-attachments",
        "@powerhousedao/reactor-browser",
        "@powerhousedao/shared",
      ],
      nodePaths: [join(sdk, "node_modules")],
      loader: {
        ".wasm": "binary",
        ...Object.fromEntries(
          ["svg", "woff", "woff2", "jpg", "png", "webp", "gif"].map((ext) => [
            "." + ext,
            "dataurl",
          ]),
        ),
      },
    })
    .catch((e) => {
      throw Error(e.errors?.map((item) => item.text).join("\n") ?? e.message);
    });
  const entry = Object.values(bundle.metafile.outputs).find(
    (output) => output.entryPoint,
  );
  const symbol = selected?.split(".")[0];
  if (
    symbol &&
    !entry.exports.includes(symbol) &&
    !entry.exports.includes("default")
  )
    throw Error("Browser package has no export " + symbol);
  for (const output of bundle.outputFiles) {
    const file = basename(output.path);
    const css = file === name + ".css";
    if (!css && file !== name + ".mjs")
      throw Error("Untracked asset in browser package: " + file);
    if (css && ["model", "processor"].includes(role))
      throw Error("Separate model code from editor styles for Connect workers");
    writeFileSync(join(dir, file), output.contents, { flag: "wx" });
    extensions.push({
      kind: "app",
      path: file,
      export: css ? "stylesheet" : selected || "*",
      options: {
        ...options,
        role: css ? "style" : role,
        version: pkg.version ?? null,
      },
    });
  }
}
