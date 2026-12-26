// Runs packages in the isolates of workerd for tests/support/mod.rs. Both write
// one JSON text per line. It also bundles the packages, and it serves files to
// them, because an isolate has no files.
import { build } from "esbuild";
import { randomBytes } from "node:crypto";
import {
  appendFileSync,
  cpSync,
  mkdtempSync,
  readFileSync,
  realpathSync,
  rmSync,
} from "node:fs";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { readLines } from "../../../ph-model-js/lines.mjs";
import { serve } from "../../../../interop/workerd.mjs";

const here = fileURLToPath(new URL(".", import.meta.url));
const root = join(here, "../../../..");
const secret = randomBytes(16).toString("hex");
const files = createServer((request, response) => {
  const path = decodeURIComponent(request.url.slice(1));
  let body = "";
  request.on("data", (data) => (body += data));
  request.on("end", () => {
    try {
      if (request.headers.authorization !== secret) throw Error("refused");
      if (request.method === "GET") response.end(readFileSync(path));
      else {
        appendFileSync(path, body);
        response.end();
      }
    } catch (error) {
      response.writeHead(404).end(String(error));
    }
  });
});
await new Promise((done) => files.listen(0, "127.0.0.1", done));

const folder = realpathSync(mkdtempSync(join(tmpdir(), "ph-isolates-")));
cpSync(join(here, "worker.mjs"), join(folder, "worker.js"));
cpSync(join(here, "../../isolate-host.mjs"), join(folder, "isolate-host.mjs"));
const server = await serve(folder, {
  print: true,
  services: [
    `(name = "files", external = (address = "127.0.0.1:${files.address().port}", http = (injectRequestHeaders = [(name = "authorization", value = "${secret}")])))`,
  ],
  worker: `modules = [
    (name = "worker.js", esModule = embed "worker.js"),
    (name = "isolate-host.mjs", esModule = embed "isolate-host.mjs"),
  ],
  compatibilityFlags = ["experimental", "nodejs_compat"],
  durableObjectNamespaces = [(className = "Bridge", uniqueKey = "bridge", enableSql = true)],
  durableObjectStorage = (inMemory = void),
  bindings = [
    (name = "BRIDGE", durableObjectNamespace = "Bridge"),
    (name = "LOADER", workerLoader = (id = "packages")),
    (name = "FILES", service = "files"),
  ],`,
});
const stop = async () => {
  await server.stop();
  rmSync(folder, { recursive: true, force: true });
  process.exit();
};

/** The functions of `node:fs/promises` that the fixtures use. */
const shim = `
const at = (path) => "http://files/" + encodeURIComponent(path);
export async function appendFile(path, body) {
  const answer = await fetch(at(path), { method: "POST", body });
  if (!answer.ok) throw Error(await answer.text());
}
export async function readFile(path) {
  const answer = await fetch(at(path));
  if (!answer.ok) throw Object.assign(Error("no file " + path), { code: "ENOENT" });
  return answer.text();
}`;
/** What this program itself imports by name in an isolate. */
const libraries = [
  "graphql",
  "luxon",
  "@powerhousedao/analytics-engine-core",
  "@powerhousedao/reactor-attachments/client",
];
const bundles = new Map();
/** The files of a package that needs no others. A file of this repository does
 * not change while the tests run. */
function bundle(entry) {
  if (!entry.startsWith("./")) return newBundle(entry);
  if (!bundles.has(entry)) bundles.set(entry, newBundle(entry));
  return bundles.get(entry);
}
async function newBundle(entry) {
  const { outputFiles } = await build({
    absWorkingDir: root,
    entryPoints: [
      { in: entry, out: "entry" },
      ...libraries.map((name) => ({ in: name, out: "library/" + name })),
    ],
    outdir: folder,
    write: false,
    bundle: true,
    splitting: true,
    format: "esm",
    platform: "node",
    target: "es2024",
    logLevel: "error",
    nodePaths: [join(root, "node_modules")],
    external: ["cloudflare:*"],
    define: { __filename: '"/entry.js"', __dirname: '"/"' },
    banner: {
      js: 'import { createRequire as nodeRequire } from "node:module"; const require = nodeRequire("/");',
    },
    plugins: [
      {
        name: "files",
        setup(build) {
          build.onResolve({ filter: /^node:fs\/promises$/ }, ({ importer }) =>
            importer.includes("node_modules")
              ? undefined
              : { path: "files", namespace: "files" },
          );
          // A library needs named exports, and the first file of graphql has
          // none for another bundle.
          build.onResolve({ filter: /^graphql$/ }, () => ({
            path: join(root, "node_modules/graphql/index.mjs"),
          }));
          // The classes for subgraphs are in the package of the TypeScript
          // server. Without this, all its libraries would come with them, and
          // some of these need files.
          build.onResolve({ filter: /^[^.]/ }, async (args) => {
            const { path, pluginData, ...rest } = args;
            if (pluginData === "again" || args.kind === "entry-point") return;
            const again = { ...rest, pluginData: "again" };
            const found = await build.resolve(path, again);
            if (found.errors.length) return { path, external: true };
            const { external, namespace } = found;
            const sideEffects =
              found.sideEffects &&
              !/node_modules.@powerhousedao/.test(args.importer);
            return { path: found.path, external, namespace, sideEffects };
          });
          build.onLoad({ filter: /.*/, namespace: "files" }, () => ({
            contents: shim,
          }));
        },
      },
    ],
  });
  return outputFiles.map(({ path, text }) => [
    path.slice(folder.length + 1).replaceAll("\\", "/"),
    text,
  ]);
}

const socket = new WebSocket(server.url.replace("http", "ws"));
await new Promise((open, fail) => {
  socket.onopen = open;
  socket.onerror = () => fail(Error("no connection to workerd"));
});
const write = (message) => process.stdout.write(message + "\n");
socket.onmessage = ({ data }) => write(data);
socket.onclose = stop;
const read = async (line) => {
  const message = JSON.parse(line);
  if (message.op !== "bundle") return socket.send(line);
  const { id } = message;
  try {
    const files = await bundle(message.entry);
    write(JSON.stringify({ op: "bundle", id, files }));
  } catch (error) {
    write(JSON.stringify({ op: "bundle", id, error: String(error) }));
  }
};
readLines(process.stdin, read, stop);
