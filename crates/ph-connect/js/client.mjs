// Compile Connect's production entry as a consumer of independently deployed
// worker and model packages. Never generate routes or build in the TS tree.
import { build } from "esbuild";
import {
  readFileSync,
  writeFileSync,
  mkdirSync,
  copyFileSync,
  readdirSync,
  realpathSync,
} from "node:fs";
import { basename, dirname, relative, resolve, join } from "node:path";
import { createRequire } from "node:module";
import { defaultIcons } from "./brand.mjs";
import { once, pending } from "./changes.mjs";
import { workflowPackage } from "./workflows.mjs";
import { record, recordStyles } from "../../ph-connect-worker/js/licenses.mjs";
const require = createRequire(import.meta.url);
/** The list of the files that this build named after a hash of their content. A
 * name alone does not tell, because a project has files of its own. */
export const HASHED = "powerhouse.hashed.json";
// What a site changes in the source of Connect. "quiet.mjs" says why the
// service worker waits.
// The packages of a site are fixed when it is built. Connect's read-only list
// of packages replaces the screen that installs them. The workflow screens are
// one of these packages, so the build and not the public settings turns them
// on. The list of the documents in a drive has -1 columns in a window that is
// narrower than 420 pixels, as on a phone, and then shows nothing. It draws only
// the rows that its box shows, but this box is as high as the whole list, and a
// box around it scrolls. So the list has to look at that one, and has to know how
// far below its top it starts. That box has more than the list, so the list must
// never scroll it, and reads its place when it finds it. The library reports the
// place once more 150 ms after a scroll, also when the person already opened
// another folder, and this report must not count there. A row stays while the
// person drags it, writes its new name or has its menu open, also outside of the
// window. WebKit does not report that the field of the name lost its focus when
// it goes away, so the list compares the field. The Reactor of TypeScript in the
// page is not part of a site. "mode.mjs" says why.
export const changes = {
  "../../../packages/powerhouse-vetra-packages/editors/generic-drive-explorer/components/file-content-view.tsx":
    [
      [
        "Math.floor(availableWidth / (ITEM_WIDTH + GAP)) || 1",
        "Math.max(1, Math.floor(availableWidth / (ITEM_WIDTH + GAP)))",
      ],
      [
        "import React, { useRef }",
        "import React, { useLayoutEffect, useRef, useState }",
      ],
      [
        "import { useVirtualizer }",
        "import { defaultRangeExtractor, observeElementOffset, useVirtualizer }",
      ],
      [
        "const rowVirtualizer = useVirtualizer({\n    count: rowCount,\n    getScrollElement: () => parentRef.current,",
        `const rowsInUse = useRef({});
  const scrollBox = () =>
    parentRef.current?.parentElement.closest(".overflow-auto") ?? null;
  const [scrollMargin, setScrollMargin] = useState(0);
  useLayoutEffect(() => {
    const box = scrollBox();
    if (!box) return;
    const top = (element) => element.getBoundingClientRect().top;
    setScrollMargin(
      Math.round(top(parentRef.current) - top(box) + box.scrollTop),
    );
  });
  const rowVirtualizer = useVirtualizer({
    count: rowCount,
    getScrollElement: scrollBox,
    scrollMargin,
    scrollToFn: () => {},
    observeElementOffset: (list, report) => {
      let watched = true;
      report(list.scrollElement.scrollTop, false);
      const stop = observeElementOffset(list, (...place) => {
        if (watched) report(...place);
      });
      return () => {
        watched = false;
        stop?.();
      };
    },
    rangeExtractor: (range) => {
      const { focused, dragged } = rowsInUse.current;
      const rows = new Set(defaultRangeExtractor(range));
      if (focused?.field === document.activeElement && focused?.row < range.count)
        rows.add(focused.row);
      if (dragged < range.count) rows.add(dragged);
      return [...rows].sort((a, b) => a - b);
    },`,
      ],
      [
        "key={virtualColumn.key}",
        `key={virtualColumn.key}
                onFocus={({ target }) => {
                  rowsInUse.current.focused = { row: virtualRow.index, field: target };
                }}
                onDragStart={() => { rowsInUse.current.dragged = virtualRow.index; }}
                onDragEnd={() => { rowsInUse.current.dragged = undefined; }}`,
      ],
      [
        "translateY(${virtualRow.start}px)",
        "translateY(${virtualRow.start - scrollMargin}px)",
      ],
    ],
  "utils/reactor.ts": [
    [
      "): Promise<BrowserReactorClientModule> {\n  const signerConfig",
      '): Promise<BrowserReactorClientModule> {\n  throw new Error("A Rust site has no Reactor in its page");\n  const signerConfig',
    ],
  ],
  "utils/registerServiceWorker.ts": [
    [
      "import { connectConfig }",
      `import { quiet } from ${JSON.stringify(resolve("crates/ph-connect/js/quiet.mjs"))};\nimport { install } from ${JSON.stringify(resolve("crates/ph-connect/js/install.mjs"))};\nimport { connectConfig }`,
    ],
    ["this.#register()", "quiet().then(() => this.#register())"],
    // Another tab can still install it, and lose it.
    ["if (existing) {", "if (existing?.active) {"],
    [
      `const registration = await navigator.serviceWorker.register(
          serviceWorkerScriptPath,
        );
        this.#handleRegistration(registration);`,
      `await install(
          () => navigator.serviceWorker.register(serviceWorkerScriptPath),
          (registration) => this.#handleRegistration(registration),
        );`,
    ],
  ],
  "connect.config.ts": [
    ["runtime.app?.workflowsEnabled ?? false", "globalThis.__PH_WORKFLOWS__"],
  ],
  "generic/settings-tabs.ts": [
    [
      '"package-manager": tab({',
      '"package-manager": tab({\n    enabled: () => false,',
    ],
  ],
  "generic/ui.tsx": [
    ['"/_app/settings/packages": { staticData: { settings: undefined } },', ""],
  ],
  "generic/editors/editors.tsx": [
    ['settings: "package-manager"', 'settings: "packages"'],
    ["Open package manager", "Show packages"],
  ],
  "generic/modals/DocumentVersionUnsupportedModal.tsx": [
    ['settings: "package-manager"', 'settings: "packages"'],
    ["Open package manager", "Show packages"],
  ],
};
// The base path of a compiled shell. A site build replaces it with its own.
const shellBase = "/ph-shell-base/";
// The changes to what Connect imports, with the file that has the import.
const FILES = "the file service in src/store/reactor.ts";
const IDENTITY = "@renown/sdk in src/store/reactor.ts";
const PACKAGES = "../package-manager.js in src/store/reactor.ts";
const REGISTER = "ph-bundled-packages-virtual in src/store/reactor.ts";
const SESSION = "reactor-browser/rpc in src/reactor-worker-client.ts";
const COMMON = "powerhouse-vetra-packages in src/package-manager.ts";
const EXPLORER = "powerhouse-vetra-packages/editors in src/generic";
const ADDRESS = "the base path in the scripts of the shell";
/** The page of a site, or the one of a shell. */
function startPage(app, { shell, capture, production, base }) {
  if (shell) {
    const page = readFileSync(join(shell, "template.html"), "utf8");
    if (!page.includes(shellBase))
      throw Error("Unknown source in template.html: expected " + shellBase);
    return page.replaceAll(shellBase, base);
  }
  const start = capture ? shellBase : base;
  const script = start + (production ? "bootstrap.js" : "main.js");
  const manifest = `<link rel="manifest" href="${start}manifest.webmanifest"/>`;
  // Safari on a phone draws its toolbar over the end of a page that is 100vh
  // high, and there Connect has the links to its drives.
  const height = "<style>.h-screen{height:100dvh}</style>";
  let html = readFileSync(join(app, "index.html"), "utf8");
  for (const [from, to] of [
    ["%BASE_URL%", start],
    ['"/style.css"', `"${start}style.css"`],
    ["/main.tsx", script],
    [
      "</head>",
      `<link rel="stylesheet" href="${start}main.css"/>${height}${production ? manifest : ""}</head>`,
    ],
  ])
    html = once(html, from, to, "index.html");
  return html;
}
// All generated assets go into the chosen output directory. The TypeScript
// checkout supplies the official shell, styles and generic drive explorer.
export async function buildClient({
  root,
  out,
  common,
  models,
  bundled,
  production = false,
  localAttachments = false,
  // The worker of the site can offer the documents of a TypeScript store.
  typescriptStore = false,
  // A module with the workflow package, for a site with its screens.
  workflows,
  profileNamespace,
  capture = false,
  shell,
  // The public path of the site, with a slash at both ends.
  base = "/",
  // More directories to find packages in.
  modules = [],
}) {
  if (!root && !shell)
    throw Error("Set PH_TS_SOURCE to a prepared read-only Powerhouse checkout");
  // esbuild canonicalizes file imports, including the /var alias used by
  // macOS temporary directories for shell archives.
  const app = realpathSync(shell ?? resolve(root, "apps/connect"));
  const html = startPage(app, { shell, capture, production, base });
  const replaces = pending(
    ...(shell ? [ADDRESS] : Object.keys(changes)),
    ...(localAttachments ? [FILES] : []),
    ...(capture || shell || profileNamespace ? [IDENTITY] : []),
    ...(bundled && !shell ? [PACKAGES] : []),
    ...(bundled && !capture ? [REGISTER] : []),
    SESSION,
    ...(capture ? [] : [COMMON, EXPLORER]),
  );
  const replaced = (name, result) => {
    replaces.done(name);
    return result;
  };
  mkdirSync(out, { recursive: true });
  const entry = join(app, shell ? "connect.js" : "main.tsx");
  const version = JSON.parse(
    readFileSync(join(app, shell ? "ph-shell.json" : "package.json")),
  ).version;
  if (
    (capture || shell) &&
    version !==
      JSON.parse(
        readFileSync(
          "node_modules/@powerhousedao/reactor-browser/package.json",
        ),
      ).version
  )
    throw Error(
      "Connect version does not match the installed Reactor browser package",
    );
  const pkg = "@powerhousedao/powerhouse-vetra-packages";
  const generic = shell
    ? join(shell, "generic.js")
    : join(
        root,
        "packages/powerhouse-vetra-packages/editors/generic-drive-explorer/module.ts",
      );
  const result = await build({
    entryPoints: capture
      ? { connect: entry, generic, design: "ph-shell:design" }
      : production
        ? { main: entry, "dist/browser/document-models/index": models }
        : [entry],
    nodePaths: [resolve("node_modules"), ...modules],
    bundle: true,
    platform: "browser",
    format: "esm",
    target: "es2022",
    jsx: "automatic",
    outdir: out,
    minify: true,
    metafile: true,
    splitting: true,
    chunkNames: "chunk-[hash]",
    assetNames: "asset-[hash]",
    define: {
      "process.env.NODE_ENV": '"production"',
      ...(capture
        ? {}
        : { "globalThis.__PH_WORKFLOWS__": String(!!workflows) }),
      "import.meta.env": JSON.stringify({
        MODE: "production",
        PROD: true,
        DEV: false,
        BASE_URL: capture ? shellBase : base,
        PH_CONNECT_VERSION: version,
      }),
      CONNECT_VERSION: JSON.stringify(version),
      CONNECT_GIT_SHA: JSON.stringify(
        production ? "powerhouse-rs" : "ph-rpc-interop",
      ),
      CONNECT_PACKAGED_DIST: "true",
      PH_COMMON_PACKAGE_VERSION: JSON.stringify(version),
      PH_VETRA_PACKAGE_VERSION: JSON.stringify(version),
      PH_WORKFLOW_PACKAGE_VERSION: JSON.stringify(version),
    },
    loader: {
      ".woff2": "file",
      ".woff": "file",
      ".ttf": "file",
      ".svg": "file",
      ".png": "file",
      ".webp": "file",
      ".jpg": "file",
      ".wasm": "binary",
    },
    external: [
      "node:*",
      "pg",
      "@electric-sql/pglite-tools/*",
      "pglite-legacy-02",
      "pglite-tools-legacy-02/*",
    ],
    alias: capture
      ? {}
      : {
          react: resolve(require.resolve("react/package.json"), ".."),
          "react-dom": resolve(require.resolve("react-dom/package.json"), ".."),
        },
    plugins: [
      ...(workflows
        ? [workflowPackage({ entry: workflows, models, app, shell })]
        : []),
      {
        name: "code-first-project",
        setup(b) {
          for (const name of shell ? [] : Object.keys(changes)) {
            const path = join(app, "src", name);
            const filter = RegExp("[/\\\\]" + basename(name) + "$");
            b.onLoad({ filter, namespace: "file" }, (args) => {
              if (args.path !== path) return;
              let contents = readFileSync(path, "utf8");
              for (const [from, to] of changes[name])
                contents = once(contents, from, to, path);
              const loader = name.endsWith("x") ? "tsx" : "ts";
              return replaced(name, { contents, loader });
            });
          }
          if (localAttachments) {
            // The stock Connect store installs its HTTP adapter after the
            // worker handshake. Route that same setter to the active worker
            // for a replicated site, in source and precompiled shells.
            b.onResolve(
              { filter: /^@powerhousedao\/reactor-browser$/ },
              (args) => {
                if (
                  args.namespace !== "file" ||
                  (args.importer !== join(app, "src/store/reactor.ts") &&
                    !(shell && args.importer.startsWith(join(app, "/"))))
                )
                  return;
                const files = { path: "file-store", namespace: "project" };
                // Other imports of this package do not set the file service.
                return readFileSync(args.importer, "utf8").includes(
                  "setAttachmentService",
                )
                  ? replaced(FILES, files)
                  : files;
              },
            );
            b.onResolve({ filter: /^ph-worker:files$/ }, () => ({
              path: "file-store",
              namespace: "project",
            }));
            b.onLoad({ filter: /^file-store$/, namespace: "project" }, () => ({
              resolveDir: resolve("crates/ph-connect-worker/js"),
              contents: `
                import {setAttachmentService as set} from "@powerhousedao/reactor-browser";
                export * from "@powerhousedao/reactor-browser";
                let files;
                export function bindWorkerFiles(value){files=value;set(files)}
                export function setAttachmentService(value){set(files??value)}
              `,
            }));
          }
          if (capture) {
            b.onResolve({ filter: /^ph-shell:design$/ }, () => ({
              path: "design",
              namespace: "project",
            }));
            b.onLoad({ filter: /^design$/, namespace: "project" }, () => ({
              resolveDir: app,
              contents:
                'export {ConnectTooltip,ConnectTooltipProvider,Modal} from "@powerhousedao/design-system/connect";',
            }));
            b.onResolve({ filter: /^@renown\/sdk$/ }, (args) =>
              args.importer === join(app, "src/store/reactor.ts")
                ? replaced(IDENTITY, {
                    path: "ph-shell:identity",
                    external: true,
                  })
                : undefined,
            );
            b.onResolve(
              { filter: /^@powerhousedao\/reactor-browser\/rpc$/ },
              (args) =>
                args.importer === join(app, "src/reactor-worker-client.ts")
                  ? replaced(SESSION, { path: "ph-shell:rpc", external: true })
                  : undefined,
            );
            // Leave the singleton runtime and project definitions for the
            // final build. In particular all editor hooks must share React.
            b.onResolve(
              {
                filter:
                  /^(react|react-dom|@renown\/sdk$|@powerhousedao\/(reactor|reactor-browser|reactor-attachments|shared|powerhouse-vetra-packages|workflow)|document-model|ph-bundled-packages-virtual)(\/|$)/,
              },
              ({ path, kind }) =>
                kind === "require-call"
                  ? { path, namespace: "shell-require" }
                  : { path, external: true },
            );
            // A browser has no dynamic require. Keep the CJS wrapper in
            // this pass and let the final pass resolve its static import.
            b.onLoad(
              { filter: /.*/, namespace: "shell-require" },
              ({ path }) => ({
                contents: /^react(-dom)?(\/|$)/.test(path)
                  ? `import lib from ${JSON.stringify(path)};module.exports=lib;`
                  : `import * as lib from ${JSON.stringify(path)};module.exports=lib;`,
              }),
            );
          }
          if (shell) {
            b.onLoad({ filter: /\.js$/, namespace: "file" }, ({ path }) => {
              if (dirname(path) !== app) return;
              const contents = readFileSync(path, "utf8");
              if (contents.includes(shellBase)) replaces.done(ADDRESS);
              return { contents: contents.replaceAll(shellBase, base) };
            });
            b.onResolve({ filter: /^ph-shell:(identity|rpc)$/ }, (args) => {
              const identity = args.path === "ph-shell:identity";
              replaces.done(identity ? IDENTITY : SESSION);
              if (identity && profileNamespace)
                return { path: "renown-profile", namespace: "project" };
              if (!identity)
                return { path: "worker-client", namespace: "project" };
              return b.resolve("@renown/sdk", {
                kind: args.kind,
                resolveDir: resolve("."),
              });
            });
          }
          if (profileNamespace) {
            b.onResolve({ filter: /^@renown\/sdk$/ }, (args) =>
              args.importer === join(app, "src/store/reactor.ts")
                ? replaced(IDENTITY, {
                    path: "renown-profile",
                    namespace: "project",
                  })
                : undefined,
            );
            b.onLoad(
              { filter: /^renown-profile$/, namespace: "project" },
              () => ({
                resolveDir: resolve("crates/ph-connect/js"),
                contents: `
              export {RenownBuilder,RenownCryptoBuilder} from "./signer.mjs";
              import {storage} from "./signer.mjs";
              export const BrowserKeyStorage=storage(${JSON.stringify(profileNamespace)});
              `,
              }),
            );
          }
          if (bundled) {
            // Connect rehydrates its package list during init, before
            // registering bundled entries. Make sealed packages available
            // at that point too, without ever resolving them through a CDN.
            b.onResolve({ filter: /^\.\.\/package-manager\.js$/ }, (args) =>
              args.importer === join(app, "src/store/reactor.ts")
                ? replaced(PACKAGES, {
                    path: "local-packages",
                    namespace: "project",
                  })
                : undefined,
            );
            b.onLoad(
              { filter: /^local-packages$/, namespace: "project" },
              () => ({
                resolveDir: join(app, "src"),
                contents: `
                import {BrowserPackageManager as Manager} from "./package-manager.ts";
                import register from ${JSON.stringify(bundled)};
                export class BrowserPackageManager extends Manager {
                  async init(...args) { register(this); await super.init(...args); }
                }
              `,
              }),
            );
          }
          if (!capture) {
            // Use the tab's authenticated RPC session, with its existing
            // version handshake, identity, cancellation and idle handling.
            b.onResolve(
              { filter: /^@powerhousedao\/reactor-browser\/rpc$/ },
              (args) =>
                args.importer === join(app, "src/reactor-worker-client.ts")
                  ? replaced(SESSION, {
                      path: "worker-client",
                      namespace: "project",
                    })
                  : undefined,
            );
            b.onLoad(
              { filter: /^worker-client$/, namespace: "project" },
              () => ({
                resolveDir: resolve("crates/ph-connect-worker/js"),
                contents: `
                import {connectReactorClient as connect} from "@powerhousedao/reactor-browser/rpc";
                ${localAttachments ? 'import {bindWorkerFiles} from "ph-worker:files";' : ""}
                import {localAttachmentService} from "./attachments.mjs";
                import {guard} from "../../ph-connect/js/recovery.mjs";
                ${typescriptStore ? 'import {offerCopy} from "../../ph-connect/js/copy.mjs";' : ""}
                export * from "@powerhousedao/reactor-browser/rpc";
                ${profileNamespace ? 'import {rejected} from "../../ph-connect/js/signer.mjs";' : "const rejected=undefined;"}
                export function connectReactorClient(router,hello,reload,...args){
                  const limited=guard(router,reload,rejected);
                  const client=connect(router,hello,limited,...args);
                  ${localAttachments ? "bindWorkerFiles(localAttachmentService(router));" : ""}
                  ${typescriptStore ? "offerCopy(router,limited);" : ""}
                  return client;
                }
              `,
              }),
            );
          }
          b.onResolve({ filter: /^node:(crypto|worker_threads)$/ }, (args) => ({
            path: args.path,
            namespace: "web",
          }));
          b.onLoad({ filter: /.*/, namespace: "web" }, ({ path }) => ({
            contents:
              path === "node:crypto"
                ? "export const randomUUID=()=>globalThis.crypto.randomUUID()"
                : "export class Worker{constructor(){throw Error('Node worker pool unavailable')}}",
          }));
          b.onResolve(
            {
              filter: /^@powerhousedao\/powerhouse-vetra-packages(\/editors)?$/,
            },
            ({ path }) =>
              path === pkg
                ? replaced(COMMON, { path: common })
                : replaced(EXPLORER, { path: generic }),
          );
          b.onResolve(
            {
              filter: /^@powerhousedao\/reactor-browser\/base-document-models$/,
            },
            () => ({ path: models }),
          );
          b.onResolve({ filter: /^ph-bundled-packages-virtual$/ }, () =>
            bundled
              ? replaced(REGISTER, { path: bundled })
              : {
                  path: "register",
                  namespace: "project",
                },
          );
          b.onLoad({ filter: /^register$/, namespace: "project" }, () => ({
            contents: "export default function register(){}",
          }));
          b.onResolve(
            { filter: /^@powerhousedao\/(vetra|workflow)$/ },
            (args) =>
              args.importer === workflows
                ? undefined
                : { path: args.path, namespace: "disabled" },
          );
          b.onLoad({ filter: /.*/, namespace: "disabled" }, () => ({
            contents:
              "throw new Error('This package was not selected for this project');export const manifest=undefined;",
          }));
          b.onResolve(
            {
              filter:
                /^(@powerhousedao\/(reactor|reactor-browser|reactor-attachments|shared)|document-model)(\/|$)/,
            },
            (args) => {
              if (args.pluginData?.pinned) return;
              return b.resolve(args.path, {
                kind: args.kind,
                resolveDir: resolve("."),
                pluginData: { pinned: true },
              });
            },
          );
        },
      },
    ],
  });
  record(result.metafile);
  const imports = Object.values(result.metafile.outputs)
    .flatMap((output) => output.imports)
    .filter((i) => i.external);
  const required = imports.filter((i) => i.kind === "import-statement");
  if (!capture && required.length)
    throw Error(
      "Unbundled static dependencies " +
        [...new Set(required.map((i) => i.path))].join(", "),
    );
  if (process.env.PH_DEBUG_BROWSER)
    console.log("Optional imports", [...new Set(imports.map((i) => i.path))]);
  replaces.check();
  if (production && !capture) {
    // A shell has the pictures and fonts that its own build named.
    const names = Object.keys(result.metafile.outputs)
      .map((path) => relative(out, resolve(path)))
      .filter((name) => /^(chunk|asset)-/.test(name))
      .concat(
        (shell ? readdirSync(shell) : []).filter((name) =>
          name.startsWith("asset-"),
        ),
      );
    writeFileSync(
      join(out, HASHED),
      JSON.stringify([...new Set(names)].sort()),
    );
  }
  if (shell) {
    for (const name of readdirSync(shell)) {
      if (
        name.startsWith("asset-") ||
        ["style.css", "NOTICE.txt", "LICENSE.txt"].includes(name)
      )
        copyFileSync(join(shell, name), join(out, name));
    }
    const styles = ["connect.css", "generic.css"].filter((name) =>
      readdirSync(shell).includes(name),
    );
    const main = join(out, "main.css");
    const css = styles.map((name) => readFileSync(join(shell, name), "utf8"));
    if (readdirSync(out).includes("main.css"))
      css.push(readFileSync(main, "utf8"));
    writeFileSync(main, css.join("\n"));
    writeFileSync(join(out, "index.html"), html);
    return;
  }
  copyFileSync(join(app, "dist/style.css"), join(out, "style.css"));
  await recordStyles(join(app, "style.css"));
  for (const name of capture ? defaultIcons : ["icon.ico"])
    copyFileSync(join(app, "assets", name), join(out, name));
  writeFileSync(join(out, capture ? "template.html" : "index.html"), html);
  console.log(
    "Connect",
    version,
    Object.keys(result.metafile.inputs).length,
    "inputs",
  );
}
