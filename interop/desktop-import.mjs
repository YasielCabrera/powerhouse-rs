// The store of a TypeScript desktop app moves to the Rust app that replaces it.
// The original Reactor packages write the store in the folder that the app uses.
import assert from "node:assert/strict";
import { execFile, spawn } from "node:child_process";
import {
  existsSync,
  mkdtempSync,
  readdirSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { once } from "node:events";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { promisify } from "node:util";
import { fingerprint, inOrder, writeEarlierStore } from "./earlier-desktop.mjs";
import { treeOf, treeQuery } from "./earlier-drive.mjs";

const run = promisify(execFile);
const root = mkdtempSync(join(tmpdir(), "ph-desktop-import-"));
const folder = join(root, "app data");
const store = join(folder, ".ph", "reactor-storage");
const database = join(folder, ".ph", "switchboard");
const ph = async (...args) => {
  const { stdout } = await run("target/debug/ph-rs", args, {
    timeout: 60000,
  }).catch((error) => {
    throw Error(error.stderr || error.message);
  });
  return JSON.parse(stdout);
};
// A desktop host without explicit flags has the rules of TypeScript. A Rust
// database that was made with other rules does not open in its app.
const settings = join(root, "services.json");
writeFileSync(
  settings,
  JSON.stringify({
    node: {
      documentDrive: true,
      examples: true,
      protocol: { featureFlags: {} },
      drives: [{ slug: "office", id: "office", name: "Office" }],
    },
  }),
);

let server;
try {
  const original = await writeEarlierStore(folder, { unsupported: true });
  const before = fingerprint(store);
  const move = (...args) =>
    ph("--switchboard-config", settings, "import-desktop", folder, ...args);

  // The earlier app still runs.
  const owner = { pid: process.pid, startedAt: "", command: "" };
  writeFileSync(store + ".lock", JSON.stringify(owner));
  await assert.rejects(move(), /earlier app still runs/);
  rmSync(store + ".lock");
  await assert.rejects(ph("import-desktop", folder), /--switchboard-config/);
  await assert.rejects(move(), /nothing was imported[^]*Cash book/);
  assert.deepEqual(readdirSync(join(folder, ".ph")), ["reactor-storage"]);

  const report = await move("--skip-unsupported");
  assert.deepEqual(
    report.skipped.map(({ name, type }) => [name, type]),
    [["Cash book", "lab/memo"]],
  );
  assert.deepEqual(
    report.newDrives.map(({ name, earlierId }) => [name, earlierId]),
    [
      ["Office", "office"],
      ["Studio", "studio"],
    ],
  );
  assert.deepEqual(fingerprint(store), before);
  assert(existsSync(join(database, "reactor.sqlite3")));
  await assert.rejects(move("--skip-unsupported"), /has a Rust database/);
  console.log(
    "PASS the import named the document without a model, stored nothing before the user agreed and left the TypeScript store unchanged",
  );

  const app = ["--switchboard-config", settings, "--data-dir", database];
  assert.deepEqual(
    inOrder(
      (await ph(...app, "document", "history", original.id)).map(
        (row) => row.operation ?? row,
      ),
    ),
    original.history,
  );
  server = spawn(
    "target/debug/ph-switchboard",
    ["--config", settings, "--data-dir", database].concat([
      ...["--host", "127.0.0.1", "--port", "0"],
    ]),
    { stdio: ["ignore", "pipe", "inherit"] },
  );
  const [line] = await once(createInterface({ input: server.stdout }), "line", {
    signal: AbortSignal.timeout(30000),
  });
  const { url } = JSON.parse(line);
  const ask = async (query, variables) => {
    const response = await fetch(url + "/graphql/r", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ query, variables }),
    });
    const { data, errors } = await response.json();
    assert(!errors, JSON.stringify(errors));
    return data;
  };
  const data = await ask(
    `query($id:String!){
      document(identifier:$id){document{id name state}}
      drive:document(identifier:"office"){document{id name state}}
    }`,
    { id: original.id },
  );
  const { document } = data.document;
  assert.deepEqual(
    [document.id, document.name, document.state.global],
    [original.id, "Release plan", original.state],
  );
  // The configured drive of the app is the one with the earlier documents.
  const drive = data.drive.document;
  assert.equal(drive.id, report.newDrives[0].id);
  // Nodes of the same millisecond come in the order of their random ids.
  const { nodes } = drive.state.global;
  assert.deepEqual(
    nodes
      .map(({ id, name, parentFolder }) => [id, name, parentFolder])
      .sort((a, b) => (a[1] < b[1] ? -1 : 1)),
    [
      [original.folder, "Plans", null],
      [original.id, "Release plan", original.folder],
    ],
  );
  const studio = report.newDrives[1].id;
  assert.deepEqual(
    treeOf(await ask(treeQuery, { id: studio })),
    original.tree.nodes,
  );
  console.log(
    "PASS the Rust service opened the document in its drive with the same ID, state and signed history",
  );
} finally {
  if (server) {
    const closed = once(server, "close");
    server.kill();
    await closed;
  }
  rmSync(root, { recursive: true, force: true, maxRetries: 5 });
}
