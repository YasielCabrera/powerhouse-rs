// Compile the same Workbox worker Connect ships. Only public app resources
// enter its precache. Switchboard and document responses are never assets.
import { build, transform } from "esbuild";
import { createHash } from "node:crypto";
import { dirname, join, posix } from "node:path";
import { readdirSync, readFileSync, writeFileSync } from "node:fs";
import { copyFiles } from "../../ph-connect-worker/js/package.mjs";
import { record } from "../../ph-connect-worker/js/licenses.mjs";

export async function offline({
  root,
  out,
  manifest,
  shell,
  capture = false,
  base = "/",
  // connect.pwa. All public files are stored, so more globs or a higher size
  // limit have nothing to add.
  pwa = {},
}) {
  const paths = capture
    ? []
    : readdirSync(out, { recursive: true, withFileTypes: true })
        .filter((f) => f.isFile())
        .map((f) =>
          join(f.parentPath, f.name)
            .slice(out.length + 1)
            .replaceAll("\\", "/"),
        )
        .sort();
  const excluded = new Set([
    "powerhouse.config.json",
    "manifest.webmanifest",
    "index.html",
    "service-worker.js",
    // Every visitor would download them. The copy needs a connection instead.
    ...copyFiles.map((name) => "__reactor_worker__/" + name),
  ]);
  const assets = paths
    .filter(
      (name) =>
        !excluded.has(name) &&
        !pwa.globIgnores?.some((glob) => posix.matchesGlob(name, glob)),
    )
    .map((name) => ({
      url: base + name,
      revision: createHash("sha256")
        .update(readFileSync(join(out, name)))
        .digest("hex"),
    }));
  const settings = {
    EMBEDDED_BASE_MANIFEST: manifest,
    EXTRA_RUNTIME_CACHING: pwa.runtimeCaching ?? [],
    // Cache navigations only for the app shell. Explicitly exclude all other
    // namespaces, including future Switchboard routes, by default.
    NAVIGATE_FALLBACK_DENYLIST_EXTRA: [
      {
        source:
          "^" +
          base.replaceAll(".", "[.]") +
          "(?!($|[?]|index[.]html|d(/|$)|settings(/|$)))",
      },
      ...(pwa.navigateFallbackDenylist ?? []),
    ],
    STATIC_FILES: paths.filter((name) => name !== "index.html"),
  };
  // A reusable Workbox program keeps identifiers for the new application's
  // public resources. Esbuild substitutes values into the program as JSON.
  const site = {
    PH_SHELL_HTML: "index.html",
    PH_SHELL_RUNTIME: "powerhouse.config.json",
  };
  if (shell) {
    const code = readFileSync(join(shell, "workbox.js"), "utf8");
    const define = { PH_SHELL_CACHE: JSON.stringify(assets) };
    for (const [name, path] of Object.entries(site))
      define[name] = JSON.stringify(readFileSync(join(out, path), "utf8"));
    for (const [name, value] of Object.entries(settings))
      define["PH_SHELL_" + name] = JSON.stringify(value);
    const output = await transform(code, {
      define,
      minify: true,
      target: "es2022",
    });
    writeFileSync(join(out, "service-worker.js"), output.code);
    return;
  }
  const entry = join(
    root,
    "packages/builder-tools/connect-utils/service-worker/service-worker.ts",
  );
  // Connect's NetworkFirst strategy caches one entry per visited route.
  // A cold start can target a different route, or go offline before the
  // activated worker ever sees a navigation or runtime config request.
  // Keep a copy from this public build for those cache misses only.
  const literal = (name) =>
    capture
      ? name
      : JSON.stringify(readFileSync(join(out, site[name]), "utf8"));
  const result = await build({
    external: ["node:*"],
    metafile: true,
    platform: "browser",
    format: "iife",
    target: "es2022",
    bundle: true,
    minify: true,
    stdin: {
      resolveDir: dirname(entry),
      contents: `
        import "./service-worker.ts";
        import {setCatchHandler,registerRoute} from "workbox-routing";
        import {matchPrecache} from "workbox-precaching";
        const scope=new URL(self.registration.scope).pathname;
        registerRoute(({url})=>url.origin===self.location.origin&&url.pathname===scope+"dist/browser/document-models/index.js",
          async ({request})=>{
            const module=await matchPrecache(request.url);
            if(!module)return fetch(request);
            return new Response(null,{status:module.status,headers:module.headers});
          },"HEAD");
        setCatchHandler(({request})=>{
          const {origin,pathname}=new URL(request.url);
          if(request.method!=="GET"||origin!==self.location.origin)return Response.error();
          const path=pathname.startsWith(scope)?pathname.slice(scope.length):undefined;
          if(path==="powerhouse.config.json")
            return new Response(${literal("PH_SHELL_RUNTIME")},{headers:{"Content-Type":"application/json"}});
          if(request.mode==="navigate"&&path!==undefined&&/^(?:index\\.html|(?:d|settings)(?:\\/.*)?)?$/.test(path))
            return new Response(${literal("PH_SHELL_HTML")},{headers:{"Content-Type":"text/html;charset=utf-8","X-Content-Type-Options":"nosniff","Referrer-Policy":"same-origin"}});
          return Response.error();
        });
      `,
    },
    outfile: join(out, capture ? "workbox.js" : "service-worker.js"),
    define: {
      "process.env.NODE_ENV": '"production"',
      "self.__WB_MANIFEST": capture ? "PH_SHELL_CACHE" : JSON.stringify(assets),
    },
    plugins: [
      {
        name: "connect-pwa",
        setup(b) {
          // The upstream package marks its exports as side-effect free.
          // This specific entry installs listeners and must be retained.
          b.onResolve({ filter: /^\.\/service-worker\.ts$/ }, () => ({
            path: entry,
            sideEffects: true,
          }));
          b.onResolve({ filter: /^virtual:ph-sw-config$/ }, () => ({
            path: "config",
            namespace: "pwa",
          }));
          b.onLoad({ filter: /.*/, namespace: "pwa" }, () => ({
            contents: Object.entries(settings)
              .map(
                ([name, value]) =>
                  "export const " +
                  name +
                  "=" +
                  (capture ? "PH_SHELL_" + name : JSON.stringify(value)) +
                  ";",
              )
              .join("\n"),
          }));
        },
      },
    ],
  });
  record(result.metafile);
  if (
    !Object.values(result.metafile.outputs).some((output) =>
      Object.entries(output.inputs).some(
        ([path, info]) =>
          path.endsWith("/service-worker.ts") && info.bytesInOutput > 0,
      ),
    )
  )
    throw Error("Connect service worker entry was not retained");
  if (
    Object.values(result.metafile.outputs).some((f) =>
      f.imports.some((i) => i.external),
    )
  )
    throw Error("Unexpected service worker import");
}
