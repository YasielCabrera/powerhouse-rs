// Runs the store inside a Durable Object of workerd, the open source runtime
// of Cloudflare Workers. This needs no account and no network.
//   node crates/ph-store-object/tests/workerd.mjs [--no-build]
import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import {
  copyFileSync,
  mkdirSync,
  mkdtempSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { createInterface } from "node:readline";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import runtime from "workerd";
import { bindings } from "../../ph-connect-worker/js/bindgen.mjs";

process.chdir(fileURLToPath(new URL("../../../", import.meta.url)));
const target = resolve("target");
const modules = join(target, "object");
const wasm = join(
  target,
  "wasm32-unknown-unknown/release/examples/store_checks.wasm",
);
if (!process.argv.includes("--no-build"))
  execFileSync(
    "cargo",
    "build --quiet --locked --release --target wasm32-unknown-unknown -p ph-store-object --example store_checks"
      .split(" ")
      .concat("--target-dir", target),
    { stdio: "inherit" },
  );
mkdirSync(modules, { recursive: true });
bindings(wasm, modules, "store_checks");
copyFileSync(
  join(modules, "store_checks_bg.wasm"),
  join(modules, "store_checks.wasm"),
);
copyFileSync(
  new URL("worker.mjs", import.meta.url),
  join(modules, "worker.js"),
);

/** Starts workerd with the objects in `disk`. */
async function start(disk) {
  const text = JSON.stringify;
  const config = join(modules, "config.capnp");
  writeFileSync(
    config,
    `using Workerd = import "/workerd/workerd.capnp";
const config :Workerd.Config = (
  services = [
    (name = "main", worker = .main),
    (name = "disk", disk = (path = ${text(disk)}, writable = true)),
  ],
  sockets = [(name = "http", address = "127.0.0.1:0", http = (), service = "main")],
);
const main :Workerd.Worker = (
  modules = [
    (name = "worker.js", esModule = embed "worker.js"),
    (name = "store_checks.js", esModule = embed "store_checks.js"),
    (name = "store_checks.wasm", wasm = embed "store_checks.wasm"),
  ],
  compatibilityDate = "2026-12-01",
  durableObjectNamespaces = [(className = "Store", uniqueKey = "store", enableSql = true)],
  durableObjectStorage = (localDisk = "disk"),
  bindings = [(name = "STORE", durableObjectNamespace = "Store")],
);
`,
  );
  const child = spawn(
    // The path of the program for this system.
    runtime.default,
    ["serve", "--experimental", "--control-fd=3", config],
    { stdio: ["ignore", "pipe", "pipe", "pipe"] },
  );
  let log = "";
  for (const stream of [child.stdout, child.stderr])
    stream.on("data", (data) => (log += data));
  const exit = new Promise((done) => child.once("close", done));
  const port = await Promise.race([
    new Promise((done) =>
      createInterface({ input: child.stdio[3] }).on("line", (line) => {
        const message = JSON.parse(line);
        if (message.event === "listen") done(message.port);
      }),
    ),
    exit.then((code) => {
      throw Error(`workerd ended with ${code}: ${log}`);
    }),
  ]);
  return {
    async ask(path) {
      try {
        const answer = await fetch(`http://127.0.0.1:${port}/${path}`, {
          signal: AbortSignal.timeout(120_000),
        });
        const body = await answer.text();
        assert.equal(answer.status, 200, body);
        return JSON.parse(body);
      } catch (error) {
        throw Error(`${path} failed. workerd wrote: ${log}`, { cause: error });
      }
    },
    async stop() {
      child.kill("SIGKILL");
      await exit;
    },
  };
}

const failures = [];
/** Each check has a process and a disk of its own. */
async function check(name, run) {
  const disk = mkdtempSync(join(tmpdir(), "ph-object-"));
  const started = performance.now();
  let server;
  const restart = async () => {
    await server.stop();
    server = await start(disk);
  };
  try {
    server = await start(disk);
    const note = await run((path) => server.ask(path), restart);
    const time = Math.round(performance.now() - started);
    console.log(`ok   ${name} (${time} ms)${note ? ": " + note : ""}`);
  } catch (error) {
    failures.push(name);
    console.log(`FAIL ${name}`, error);
  } finally {
    await server?.stop();
    rmSync(disk, { recursive: true, force: true, maxRetries: 10 });
  }
}

await check(
  "The store contract, and the store after a kill",
  async (ask, restart) => {
    await ask("contract");
    const image = await ask("image");
    assert(JSON.parse(image).events.length > 100);
    await restart();
    assert.equal(await ask("image"), image);
  },
);
await check("A value of 20 MB", async (ask) => {
  assert.equal(await ask("long_value"), true);
});
await check(
  "A scan of a queue skips 10,000 finished documents",
  async (ask) => {
    const read = await ask("finished/10000");
    assert(read < 10, `${read} rows`);
    return `${read} rows read`;
  },
);
await check("A request goes on between the commits of others", async (ask) => {
  const crowd = ask("crowd/60/10");
  let seen = 0;
  while (!seen) seen = await ask("commits");
  await crowd;
  assert.equal(await ask("commits"), 600);
  assert(seen < 300, `The first answer came after ${seen} of 600 commits`);
  return `answered after ${seen} of 600 commits`;
});
// Each row costs money on the platform. Lower a limit when an edit gets
// cheaper, and explain a higher one.
await check("The rows of one signed edit", async (ask) => {
  const limit = { read: 44, written: 28 };
  const rows = JSON.parse(await ask("edit/20"));
  const most = (name) => Math.max(...rows.map((row) => row[name]));
  const found = { read: most("read"), written: most("written") };
  assert(found.read <= limit.read, JSON.stringify(rows));
  assert(found.written <= limit.written, JSON.stringify(rows));
  return `${found.written} written, ${found.read} read`;
});
if (failures.length) throw Error(`Failed: ${failures.join(", ")}`);
