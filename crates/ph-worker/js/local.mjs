// Runs the Worker of build.mjs on this computer, in workerd. It needs no
// account. docs/worker.md describes it.
//   node crates/ph-worker/js/local.mjs --config settings.json [--data DIR]
//     [--port 4001] [--secret NAME]...
import { generateKeyPairSync } from "node:crypto";
import { existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { join, resolve } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { parseArgs } from "node:util";
import { serve } from "../../../interop/workerd.mjs";

const out = fileURLToPath(new URL("../../../target/worker", import.meta.url));
const KEY = "PH_RENOWN_PRIVATE_KEY";

/** A new signing key in the form of the secret. */
export function key() {
  const pair = generateKeyPairSync("ec", { namedCurve: "P-256" });
  return JSON.stringify({
    privateKey: pair.privateKey.export({ format: "jwk" }),
    publicKey: pair.publicKey.export({ format: "jwk" }),
  });
}

/**
 * Starts the Worker with these settings. The objects are in the folder `data`,
 * and `secrets` has their values by name.
 */
export function start({
  data,
  settings,
  secrets,
  worker = "worker.js",
  ...rest
}) {
  mkdirSync(data, { recursive: true });
  const text = JSON.stringify;
  const names = Object.keys(secrets).map(
    (name) => `(name = ${text(name)}, fromEnvironment = ${text(name)})`,
  );
  return serve(out, {
    ...rest,
    env: secrets,
    services: [
      `(name = "disk", disk = (path = ${text(resolve(data))}, writable = true))`,
      // Peers and sign-in services, also on this computer.
      `(name = "internet", network = (allow = ["public", "private"], tlsOptions = (trustBrowserCas = true)))`,
    ],
    worker: `modules = [
    (name = "worker.js", esModule = embed ${text(worker)}),
    (name = "ph_worker.wasm", wasm = embed "ph_worker.wasm"),
  ],
  durableObjectNamespaces = [(className = "Switchboard", uniqueKey = "powerhouse-switchboard", enableSql = true)],
  durableObjectStorage = (localDisk = "disk"),
  bindings = [
    (name = "SWITCHBOARD", durableObjectNamespace = "Switchboard"),
    (name = "PH_CONFIG", json = ${text(text(settings))}),
    ${names.join(",\n    ")}
  ],`,
  });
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
      data: { type: "string", default: ".powerhouse-worker" },
      port: { type: "string", default: "4001" },
      secret: { type: "string", multiple: true, default: [] },
    },
  });
  if (!values.config) throw Error("Name the settings file with --config");
  if (!existsSync(join(out, "worker.js")))
    throw Error("Run node crates/ph-worker/js/build.mjs first");
  mkdirSync(values.data, { recursive: true });
  const secrets = { [KEY]: ownKey(values.data) };
  for (const name of ["PH_ACCOUNT_CREDENTIAL", ...values.secret]) {
    const value = process.env[name];
    if (value !== undefined) secrets[name] = value;
    else if (values.secret.includes(name)) throw Error(`${name} is not set`);
  }
  const server = await start({
    data: join(values.data, "objects"),
    settings: JSON.parse(readFileSync(values.config, "utf8")),
    secrets,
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
