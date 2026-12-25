import { build } from "esbuild";
import { createHash } from "node:crypto";
import { fileURLToPath } from "node:url";
import { mkdir, writeFile } from "node:fs/promises";
import { resolve, join } from "node:path";
import { createRequire } from "node:module";
const require = createRequire(import.meta.url);
const here = (name) => fileURLToPath(new URL(name, import.meta.url));

/** Build a closed React component tree. The manifest approves the compiled
 * bytes including the dependencies, CSS and fonts. Review before installing. */
export async function bundleEditor(
  specifier,
  selected,
  documentTypes,
  outdir,
  { readDrive = false, editorId, attachments = false } = {},
) {
  if (!specifier || !selected || !documentTypes.length || !outdir)
    throw new Error("Expected MODULE EXPORT DOCUMENT_TYPE[,TYPE] OUT_DIR");
  const [root] = selected.split(".");
  if (
    !selected
      .split(".")
      .every(
        (key, i) =>
          /^[A-Za-z_$][A-Za-z0-9_$]*$/.test(key) ||
          (i > 0 && /^\d+$/.test(key)),
      )
  )
    throw new Error("Invalid editor export");
  const dir = resolve(outdir);
  const result = await build({
    stdin: {
      resolveDir: process.cwd(),
      contents: `
      import { ${root} as entry } from ${JSON.stringify(specifier)};
      import {mount} from ${JSON.stringify(here("./runtime.mjs"))};
      mount({[${JSON.stringify(root)}]:entry}, ${JSON.stringify(selected)}, ${JSON.stringify({ editorId, documentTypes })});
    `,
    },
    jsx: "automatic",
    inject: [here("./webview.mjs")],
    platform: "browser",
    target: "es2022",
    format: "iife",
    alias: {
      react: resolve(require.resolve("react/package.json"), ".."),
      "react-dom": resolve(require.resolve("react-dom/package.json"), ".."),
    },
    plugins: [
      {
        name: "powerhouse-providers",
        setup(b) {
          b.onResolve(
            { filter: /^@powerhousedao\/reactor-attachments\/client$/ },
            (args) => {
              if (args.importer === here("./attachments.mjs"))
                return { path: fileURLToPath(import.meta.resolve(args.path)) };
              return { path: here("./attachments.mjs") };
            },
          );
          b.onResolve(
            { filter: /^@powerhousedao\/reactor-browser$/ },
            (args) => {
              if (args.importer.startsWith(here("./")))
                return { path: fileURLToPath(import.meta.resolve(args.path)) };
              return { path: here("./browser.mjs") };
            },
          );
        },
      },
    ],
    // Some server-only reexports refer to Node. They must disappear after
    // tree shaking. The emitted webview never has a Node module loader.
    external: ["node:*", "pg", "@electric-sql/pglite-tools/*"],
    metafile: true,
    loader: Object.fromEntries(
      [".woff", ".woff2", ".ttf", ".svg", ".png", ".jpg", ".webp"].map(
        (ext) => [ext, "dataurl"],
      ),
    ),
    bundle: true,
    write: false,
    minify: true,
    outfile: join(dir, "editor.js"),
    // ESM dependencies resolve optional Worker URLs against import.meta.url
    // at load time. The closed bundle runs on about:blank with no network.
    define: {
      "process.env.NODE_ENV": '"production"',
      "import.meta.url": '"https://powerhouse.invalid/editor.js"',
    },
  });
  const imports = Object.values(result.metafile.outputs)
    .flatMap((out) => out.imports)
    .filter((i) => i.external);
  if (imports.length)
    throw new Error(
      "Editor needs unavailable imports: " +
        imports.map((i) => i.path).join(", "),
    );
  const css = result.outputFiles.find((f) => f.path.endsWith(".css"))?.text;
  const script =
    (css
      ? `{let s=document.createElement("style");s.textContent=${JSON.stringify(css)};document.head.append(s);}\n`
      : "") + result.outputFiles.find((f) => f.path.endsWith(".js")).text;
  const manifest = {
    formatVersion: 1,
    hostApi: 1,
    name: "editor/" + selected,
    artifacts: [
      {
        path: "editor.js",
        sha256: createHash("sha256").update(script).digest("hex"),
      },
    ],
    extensions: [
      {
        kind: "editor",
        path: "editor.js",
        export: selected,
        options: {
          documentTypes,
          readDrive,
          editorId,
          ...(attachments ? { attachments: true } : {}),
        },
      },
    ],
  };
  await mkdir(dir, { recursive: true });
  await writeFile(join(dir, "editor.js"), script);
  const lock = join(dir, "powerhouse.json");
  await writeFile(lock, JSON.stringify(manifest, null, 2) + "\n");
  return lock;
}
if (import.meta.main) {
  const [specifier, selected, types, outdir, ...flags] = process.argv.slice(2);
  console.log(
    await bundleEditor(specifier, selected, types?.split(",") ?? [], outdir, {
      readDrive: flags.includes("--read-drive"),
      attachments: flags.includes("--attachments"),
    }),
  );
}
