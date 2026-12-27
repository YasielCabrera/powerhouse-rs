// Runs the store inside a Durable Object of workerd, the open source runtime
// of Cloudflare Workers. This needs no account and no network.
//   node crates/ph-store-object/tests/workerd.mjs [--no-build]
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { generateKeyPairSync } from "node:crypto";
import { copyFileSync, mkdirSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { bindings } from "../../ph-connect-worker/js/bindgen.mjs";
import { serve } from "../../../interop/workerd.mjs";

process.chdir(fileURLToPath(new URL("../../../", import.meta.url)));
const target = resolve("target");
const modules = join(target, "object");
const wasm = join(
  target,
  "wasm32-unknown-unknown/worker-tests/examples/store_checks.wasm",
);
if (!process.argv.includes("--no-build"))
  execFileSync(
    "cargo",
    "build --quiet --locked --profile worker-tests --target wasm32-unknown-unknown -p ph-store-object --example store_checks"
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
const start = (disk) =>
  serve(modules, {
    services: [
      `(name = "disk", disk = (path = ${JSON.stringify(disk)}, writable = true))`,
    ],
    worker: `modules = [
    (name = "worker.js", esModule = embed "worker.js"),
    (name = "store_checks.js", esModule = embed "store_checks.js"),
    (name = "store_checks.wasm", wasm = embed "store_checks.wasm"),
  ],
  durableObjectNamespaces = [(className = "Store", uniqueKey = "store", enableSql = true)],
  durableObjectStorage = (localDisk = "disk"),
  bindings = [(name = "STORE", durableObjectNamespace = "Store")],`,
  });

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
await check("An export while others write", (ask) => ask("export"));
await check("An import that stops, and one that ends", async (ask, restart) => {
  await ask("import");
  const image = await ask("image");
  await restart();
  assert.equal(await ask("image"), image);
});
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
await check("A complete server, and its next start", async (ask, restart) => {
  const pair = generateKeyPairSync("ec", { namedCurve: "P-256" });
  const secret = {
    privateKey: pair.privateKey.export({ format: "jwk" }),
    publicKey: pair.publicKey.export({ format: "jwk" }),
  };
  const key = encodeURIComponent(JSON.stringify(secret));
  assert.equal(await ask(`server/${key}/first`), '"projects"');
  await restart();
  assert.equal(await ask(`server/${key}/second`), '"first"');
  // There are no files, so this is an error and not the end of the program.
  assert.match(await ask(`no_files/${key}`), /notes\/powerhouse\.json/);
});
// Each row costs money on the platform. Lower a limit when an edit gets
// cheaper, and explain a higher one.
await check("The rows of one signed edit", async (ask) => {
  const limit = { read: 45, written: 28 };
  const rows = JSON.parse(await ask("edit/20"));
  const most = (name) => Math.max(...rows.map((row) => row[name]));
  const found = { read: most("read"), written: most("written") };
  assert(found.read <= limit.read, JSON.stringify(rows));
  assert(found.written <= limit.written, JSON.stringify(rows));
  return `${found.written} written, ${found.read} read`;
});
// Free pages do not count for the size and the limit of an object, so a move
// makes room at once. The numbers of docs/worker.md are from this check with
// `--operations 100000`. A backup reads the documents in the order of the log,
// where their operations are mixed.
await check("A database shrinks after a move", async (ask) => {
  const given = (name, usual) => {
    const at = process.argv.indexOf(name);
    return at < 0 ? usual : Number(process.argv[at + 1]);
  };
  const operations = given("--operations", 10_000);
  const documents = given("--documents", 10);
  const found = JSON.parse(await ask(`shrink/${operations}/${documents}`));
  assert(found.moved > operations * 0.89, JSON.stringify(found));
  assert(found.after < found.before * 0.2, JSON.stringify(found));
  const began = performance.now();
  assert.equal(JSON.parse(await ask("backup")), operations);
  found.backup = Math.round(performance.now() - began) + " ms";
  return JSON.stringify(found);
});
if (failures.length) throw Error(`Failed: ${failures.join(", ")}`);
