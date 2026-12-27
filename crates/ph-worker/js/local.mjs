// Runs the Worker of build.mjs on this computer, in workerd. It needs no
// account. docs/worker.md describes it.
//   node crates/ph-worker/js/local.mjs --config settings.json [--data DIR]
//     [--port 4001] [--secret NAME]... [--companion ADDRESS] [--examples]
import { execFileSync } from "node:child_process";
import { generateKeyPairSync } from "node:crypto";
import { existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { parseArgs } from "node:util";
import { bucket } from "../../../interop/r2.mjs";
import { serve } from "../../../interop/workerd.mjs";
import { collect } from "./assets.mjs";
import { folder } from "./build.mjs";

const KEY = "PH_RENOWN_PRIVATE_KEY";

/** A new signing key in the form of the secret. */
export function key() {
  const pair = generateKeyPairSync("ec", { namedCurve: "P-256" });
  return JSON.stringify({
    privateKey: pair.privateKey.export({ format: "jwk" }),
    publicKey: pair.publicKey.export({ format: "jwk" }),
  });
}

/** Writes the Connect site of these settings below this folder with the real
 * command, and gives the folder with all static files. */
export function prepare(settings, project, examples = false) {
  mkdirSync(project, { recursive: true });
  const vars = { PH_CONFIG: settings };
  const config = JSON.stringify({ name: "local", vars });
  writeFileSync(join(project, "wrangler.jsonc"), config);
  const root = fileURLToPath(new URL("../../../", import.meta.url));
  execFileSync(join(root, "target/debug/ph-rs"), ["cloud", "site", project], {
    stdio: ["ignore", "ignore", "pipe"],
    encoding: "utf8",
  });
  const site = join(project, ".wrangler/site");
  const out = join(project, ".wrangler/assets");
  collect({ own: join(folder(examples), "own"), site, out });
  return out;
}

/**
 * Starts the Worker with these settings. The objects are in the folder `data`,
 * and `secrets` has their values by name. The files are in the folder `files`,
 * or the Worker has no bucket. `examples` takes the build with the example
 * models, and `internet` is what a request to another server reaches.
 * `companion` has the address and the token of a running ph-extension-host. Or
 * it has the `image` of one, and the class Companion then runs it with the
 * Docker of this computer. `engine` has the settings of workerd for that.
 * `assets` has the static files, if the settings name a site. The runtime serves
 * them as the platform does, before the Worker runs.
 */
export async function start({
  data,
  settings,
  secrets,
  files,
  worker = "worker.js",
  examples = false,
  companion,
  assets = join(folder(examples), "assets"),
  bindings = [],
  // Peers and sign-in services, also on this computer.
  internet = `network = (allow = ["public", "private"], tlsOptions = (trustBrowserCas = true))`,
  ...rest
}) {
  mkdirSync(data, { recursive: true });
  const text = JSON.stringify;
  const { address, token, image, engine } = companion ?? {};
  const own = companion && !address;
  if (address) secrets = { ...secrets, PH_COMPANION_TOKEN: token };
  const names = Object.keys(secrets).map(
    (name) => `(name = ${text(name)}, fromEnvironment = ${text(name)})`,
  );
  const routes = text({
    run_worker_first: ["/__ph/*"],
    headers: readFileSync(join(assets, "_headers"), "utf8"),
  });
  const stored = files ? await bucket(files, "files") : undefined;
  const server = await serve(folder(examples), {
    ...rest,
    env: secrets,
    first: "assets",
    services: [
      `(name = "assets", assets = (path = ${text(resolve(assets))}, config = ${text(routes)}, userWorker = "main"))`,
      `(name = "disk", disk = (path = ${text(resolve(data))}, writable = true))`,
      ...(stored ? [stored.service] : []),
      `(name = "internet", ${internet})`,
      ...(address
        ? [
            `(name = "companion", external = (address = ${text(address)}, http = ()))`,
          ]
        : []),
    ],
    worker: `modules = [
    (name = "worker.js", esModule = embed ${text(worker)}),
    (name = "ph_worker.wasm", wasm = embed "ph_worker.wasm"),
    (name = "quickjs.wasm", wasm = embed "quickjs.wasm"),
  ],
  durableObjectNamespaces = [
    (className = "Switchboard", uniqueKey = "powerhouse-switchboard", enableSql = true),
    ${own ? `(className = "Companion", uniqueKey = "powerhouse-companion", enableSql = true${image ? `, container = (imageName = ${text(image)})` : ""}),` : ""}
  ],
  durableObjectStorage = (localDisk = "disk"),
  ${image ? `containerEngine = (localDocker = (${engine})),` : ""}
  bindings = [
    (name = "ASSETS", service = (name = "assets", entrypoint = "AssetWorker")),
    (name = "SWITCHBOARD", durableObjectNamespace = "Switchboard"),
    ${stored ? `(name = "PH_ATTACHMENTS", r2Bucket = "files"),` : ""}
    (name = "LOADER", workerLoader = (id = "packages")),
    ${address ? `(name = "COMPANION", service = "companion"),` : ""}
    ${own ? `(name = "COMPANION", durableObjectNamespace = "Companion"),` : ""}
    (name = "PH_CONFIG", json = ${text(text(settings))}),
    ${names.concat(bindings).join(",\n    ")}
  ],`,
  }).catch((error) => {
    stored?.close();
    throw error;
  });
  return {
    ...server,
    bucket: stored?.objects,
    async stop() {
      await server.stop();
      stored?.close();
    },
  };
}

/** The key of the environment, or one that stays in the folder of the data. */
function ownKey(data) {
  if (process.env[KEY]) return process.env[KEY];
  const file = join(data, "key.json");
  if (!existsSync(file)) {
    writeFileSync(file, key(), { mode: 0o600, flag: "wx" });
    console.log(`Created the signing key ${file}`);
  }
  return readFileSync(file, "utf8");
}

async function main() {
  const { values } = parseArgs({
    options: {
      config: { type: "string" },
      examples: { type: "boolean", default: false },
      data: { type: "string", default: ".powerhouse-worker" },
      port: { type: "string", default: "4001" },
      secret: { type: "string", multiple: true, default: [] },
      companion: { type: "string" },
    },
  });
  if (!values.config) throw Error("Name the settings file with --config");
  const { examples } = values;
  if (!existsSync(join(folder(examples), "worker.js")))
    throw Error(
      `Run node crates/ph-worker/js/build.mjs${examples ? " --examples" : ""} first`,
    );
  mkdirSync(values.data, { recursive: true });
  const secrets = { [KEY]: ownKey(values.data) };
  for (const name of ["PH_ACCOUNT_CREDENTIAL", ...values.secret]) {
    const value = process.env[name];
    if (value !== undefined) secrets[name] = value;
    else if (values.secret.includes(name)) throw Error(`${name} is not set`);
  }
  const token = process.env.PH_COMPANION_TOKEN;
  if (values.companion && !token)
    throw Error(
      "PH_COMPANION_TOKEN is not set. The companion has the same one",
    );
  const settings = JSON.parse(readFileSync(values.config, "utf8"));
  const connect = settings.server?.connect;
  if (connect?.bundle)
    connect.bundle = resolve(dirname(values.config), connect.bundle);
  const server = await start({
    data: join(values.data, "objects"),
    files: join(values.data, "files"),
    settings,
    assets: connect?.bundle
      ? prepare(settings, join(values.data, "site"), examples)
      : undefined,
    secrets,
    examples,
    companion: values.companion && { address: values.companion, token },
    port: Number(values.port),
    // The platform does this with the real address.
    http: `injectRequestHeaders = [(name = "CF-Connecting-IP", value = "127.0.0.1")]`,
    file: "local.capnp",
    print: true,
  });
  console.log(`Switchboard at ${server.url}/explorer`);
  for (const signal of ["SIGINT", "SIGTERM"])
    process.once(signal, () => server.stop());
  await server.exit;
}
if (import.meta.url === pathToFileURL(process.argv[1] ?? "").href) await main();
