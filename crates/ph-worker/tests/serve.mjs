// `ph-rs cloud serve`: two starts with one folder, the end of workerd, both
// ways to stop, and code that needs Node. `crash.mjs --serve`, `move.mjs
// --serve` and `switchboards.mjs --kind serve` test the server itself.
//   node crates/ph-worker/js/build.mjs --examples
//   cargo build -p ph-cli -p ph-extensions --bins
//   node crates/ph-worker/tests/serve.mjs --serve
import assert from "node:assert/strict";
import { once } from "node:events";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { startCompanion } from "../../../interop/companion.mjs";
import { archive } from "../../../interop/archive.mjs";
import { Served, start } from "../../../interop/target.mjs";
import { check, finish, OPEN, serve, until } from "./harness.mjs";

assert(serve, "run it with --serve");
const names = (count) => Array.from({ length: count }, (_, n) => `Edit ${n}`);

// The settings of the command accept an open server, and no file does.
process.env.PH_ALLOW_PUBLIC_OPEN = "true";
const { allowPublicOpen, ...server } = OPEN.server;
assert(allowPublicOpen, "OPEN of the harness has another form");
const settings = { ...OPEN, server };

await check("Two starts, and workerd that ends", settings, async (host) => {
  const id = await host.create();
  await host.edit(id, "Edit 0");
  const second = new Served(host.settings);
  const { disk } = second;
  try {
    [second.disk, second.secrets] = [host.disk, host.secrets];
    await assert.rejects(second.start(), /another server uses/);
  } finally {
    second.disk = disk;
    await second.close();
  }
  await host.edit(id, "Edit 1");

  if (process.platform !== "win32") {
    assert(host.crash(), "workerd did not run");
    await until("the next start", async () => {
      const answer = await host.fetch("/ready").catch(() => {});
      return answer?.status === 200;
    });
    assert.match(host.server.log(), /workerd ended with .*starts again in 1 s/);
  }
  await host.edit(id, "Edit 2");
  assert.deepEqual(await host.names(id), names(3));

  // A server that cannot start ends the command, and nobody waits for it.
  await host.kill();
  const { secrets } = host;
  host.secrets = { ...secrets, PH_ACCOUNT_CREDENTIAL: "no JSON" };
  await assert.rejects(host.start(), /the server did not start/);
  host.secrets = secrets;
});

const windows = process.platform === "win32";
await check("A stop finishes the edits that run", settings, async (host) => {
  // This one also has the network that a person gets without an option.
  host.local = false;
  await host.restart();
  const id = await host.create();
  const accepted = [];
  let sent = 0;
  for (const signal of windows ? ["SIGTERM"] : ["SIGTERM", "SIGINT"]) {
    const { child } = host.server;
    // Each Connect has one of these, which nobody closes at a stop.
    const address = host.server.url.replace("http", "ws");
    const socket =
      signal === "SIGINT" &&
      new WebSocket(address + "/graphql/subscriptions", "graphql-transport-ws");
    if (socket) await once(socket, "open");
    const edits = Array.from({ length: 12 }, async () => {
      const name = `Edit ${sent++}`;
      await host.edit(id, name);
      accepted.push(name);
    });
    await Promise.any(edits);
    const before = accepted.length;
    child.kill(signal);
    const [[code]] = await Promise.all([
      once(child, "close"),
      Promise.allSettled(edits),
    ]);
    if (!windows) {
      assert.equal(code, 0, host.server.log());
      assert(accepted.length > before, "a stop finished no edit");
    }
    await assert.rejects(host.fetch("/ready"), "somebody still answers");
    await host.start();
    const there = await host.names(id);
    for (const name of accepted) assert(there.includes(name), name);
  }
});

const SOURCE = `
import { execFileSync } from "node:child_process";
export const Tools = {
  name: "tools",
  sdl: "type Query { shell: String! address: String }",
  resolvers: { Query: {
    shell: () => execFileSync(process.execPath, ["-p", "6 * 7"]).toString().trim(),
    address: (_, __, { headers }) => headers["x-forwarded-for"],
  } },
};
`;
const root = fileURLToPath(new URL("../../../", import.meta.url));
const exe = process.platform === "win32" ? ".exe" : "";

const program = await startCompanion(
  join(root, "target/debug/ph-extension-host" + exe),
);
const extensions = [
  { kind: "subgraph", path: "tools.js", export: "Tools", options: {} },
];
const tools = archive("@team/tools", { "tools.js": SOURCE }, { extensions });
let host;
try {
  host = await start({
    kind: "serve",
    settings: { extensions: { companion: true } },
    companion: program,
    packages: [tools],
    args: ["--client-address-header", "x-client"],
  });
  const ask = (headers) => host.query("{ shell address }", {}, { headers });
  const forged = {
    "cf-connecting-ip": "192.0.2.9",
    "x-forwarded-for": "192.0.2.8",
  };
  // A proxy appends its own value to the one of a client.
  const seen = await ask({ ...forged, "x-client": "192.0.2.7, 192.0.2.1" });
  assert.deepEqual(seen, { shell: "42", address: "192.0.2.1" });
  assert.equal((await ask(forged)).address, "127.0.0.1");
  // Some proxies use the header that the platform has.
  host.args = ["--client-address-header", "CF-Connecting-IP"];
  await host.restart();
  const own = await ask({ "cf-connecting-ip": "192.0.2.5" });
  assert.equal(own.address, "192.0.2.5");
  assert.equal((await ask({})).address, "127.0.0.1");
  console.log("ok   Node, and the address that a proxy gives");
} finally {
  await host?.close();
  await program.kill();
}
finish();
