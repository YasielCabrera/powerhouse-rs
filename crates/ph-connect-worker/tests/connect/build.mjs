// Read Connect's actual worker and tab wiring from the pinned checkout.
// Only bundled project models and feature packages are replaced. Build
// output and all writable caches stay in the Rust checkout.
import { build } from "esbuild";
import { fileURLToPath } from "node:url";
import { copyFileSync, existsSync, mkdirSync, readFileSync } from "node:fs";
import { join, resolve } from "node:path";
import { legacyDatabase } from "../../js/package.mjs";
const checkout = process.env.PH_TS_SOURCE;
if (!checkout)
  throw Error(
    "Set PH_TS_SOURCE to a read-only Powerhouse TypeScript checkout.",
  );
const sources = resolve(checkout, "apps/connect/src");
const fixtures = fileURLToPath(new URL("./", import.meta.url));
const base = resolve("node_modules");
const dist = join(base, "@powerhousedao/reactor-browser/dist");
const out = resolve("target/browser");
mkdirSync(out, { recursive: true });
for (const model of [
  "reactor_drive_model.wasm",
  "reactor_group_model.wasm",
  "document_drive_model.wasm",
]) {
  copyFileSync(
    join("target/wasm32-unknown-unknown/release/examples", model),
    join(out, model),
  );
}
for (const name of ["pglite.wasm", "pglite.data"])
  copyFileSync(join(base, "@electric-sql/pglite/dist", name), join(out, name));
// The worker still opens a store of PostgreSQL 16, which older releases wrote.
for (const name of ["postgres.wasm", "postgres.data"])
  copyFileSync(join(base, "pglite-legacy-02/dist", name), join(out, name));
const bootstrap = join(sources, "reactor.worker.ts");
if (!existsSync(bootstrap)) throw Error("Missing Connect worker source");
await build({
  entryPoints: {
    reference: bootstrap,
    "connect-tab": join(fixtures, "tab.mjs"),
  },
  loader: { ".wasm": "binary" },
  banner: process.env.PH_DEBUG_BROWSER
    ? {
        js: `if(typeof document==="undefined"){for(const key of ["error","warn","info"]){const fn=console[key].bind(console);console[key]=(...args)=>{fn(...args);fetch("/console",{method:"POST",body:args.map(x=>String(x?.message??x).slice(0,240)).join(" ")}).catch(()=>{})}}self.addEventListener("error",e=>console.error("worker",e.message,e.lineno,e.colno));}`,
      }
    : undefined,
  platform: "browser",
  format: "esm",
  target: "es2022",
  bundle: true,
  minify: true,
  outdir: out,
  outExtension: { ".js": ".mjs" },
  external: [
    "pg",
    "node:*",
    "pglite-tools-legacy-02/*",
    "@electric-sql/pglite-tools/*",
  ],
  define: {
    "process.env.NODE_ENV": '"production"',
    CONNECT_GIT_SHA: '"ph-rpc-interop"',
    CONNECT_VERSION: '"6.3.0-dev.30"',
  },
  plugins: [
    legacyDatabase,
    {
      name: "connect-code-first",
      setup(builder) {
        // The Reactor package also exports its Node thread pool. The
        // browser uses Web Crypto and runs its executor in the SharedWorker.
        builder.onResolve(
          { filter: /^node:(crypto|worker_threads)$/ },
          (args) => ({ path: args.path, namespace: "web" }),
        );
        builder.onLoad({ filter: /.*/, namespace: "web" }, ({ path }) => ({
          contents:
            path === "node:crypto"
              ? "export const randomUUID=()=>globalThis.crypto.randomUUID();"
              : 'export class Worker {constructor(){throw Error("Node worker pool unavailable")}}',
        }));
        builder.onResolve({ filter: /^connect\/worker-client$/ }, () => ({
          path: join(sources, "reactor-worker-client.ts"),
        }));
        builder.onResolve({ filter: /^connect\/worker-name$/ }, () => ({
          path: join(sources, "reactor-worker-name.ts"),
        }));
        builder.onResolve(
          { filter: /^@powerhousedao\/reactor-browser\/base-document-models$/ },
          () => ({ path: join(fixtures, "typescript-models.mjs") }),
        );
        builder.onResolve(
          {
            filter:
              /^@powerhousedao\/(powerhouse-vetra-packages|vetra|workflow)\/document-models$/,
          },
          (args) => ({ path: args.path, namespace: "omitted" }),
        );
        builder.onLoad({ filter: /.*/, namespace: "omitted" }, () => ({
          contents: "export {};",
        }));
        // Limit the browser barrel to the one relational hook imported by
        // Connect. This keeps unrelated default-model registration out.
        builder.onResolve(
          { filter: /^@powerhousedao\/reactor-browser$/ },
          () => ({ path: "relational", namespace: "binding" }),
        );
        builder.onLoad({ filter: /.*/, namespace: "binding" }, () => {
          const match = readFileSync(join(dist, "index.js"), "utf8").match(
            /import \{ (\w+) as setPGliteDB,[^\n]+? from "(.+?)"/,
          );
          if (!match) throw Error("Unexpected browser bindings");
          return {
            contents:
              "export { " +
              match[1] +
              " as setPGliteDB } from " +
              JSON.stringify(match[2]),
            resolveDir: dist,
          };
        });
        // Resolve package imports against the local lockfile even if the
        // reference checkout has its own independent node_modules.
        builder.onResolve({ filter: /^[a-zA-Z@]/ }, async (args) => {
          if (args.pluginData?.resolved || !args.importer.startsWith(sources))
            return;
          return builder.resolve(args.path, {
            kind: args.kind,
            resolveDir: resolve("."),
            pluginData: { resolved: true },
          });
        });
      },
    },
  ],
});
