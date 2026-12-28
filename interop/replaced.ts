// TypeScript clients keep their channel while the server behind the address is
// replaced: with an older copy of its data, a new Rust server or a Rust server
// after a TypeScript one. Also a long offline backlog in one push, and a client
// that returns after the server removed its channel.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { createServer } from "node:net";
import { cp, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { createInterface } from "node:readline";
import { setTimeout as delay } from "node:timers/promises";
import { requestStop } from "@powerhousedao/host-core";
import { agree } from "./histories.ts";
import { startConnect, startServer } from "./server.ts";
import { Sprint } from "./sprint.ts";
import { operations as rows } from "./target.mjs";

type Client = Awaited<ReturnType<typeof startConnect>>;
type Rust = Awaited<ReturnType<typeof startRust>>;
const dir = await mkdtemp(join(tmpdir(), "rs-replaced-"));
const running = new Set<{ close: () => Promise<void> }>();
const goal = (text: string) => Sprint.actions.setGoal({ goal: text });

async function until(check: () => unknown, label: string, ms = 20_000) {
  const end = Date.now() + ms;
  for (;;) {
    let cause: unknown;
    try {
      if (await check()) return;
    } catch (error) {
      cause = error;
    }
    if (Date.now() > end) throw new Error(`waiting for ${label}`, { cause });
    await delay(50);
  }
}
async function freePort(): Promise<number> {
  const socket = createServer().listen(0, "127.0.0.1");
  await once(socket, "listening");
  const address = socket.address();
  assert(address && typeof address === "object");
  socket.close();
  await once(socket, "close");
  // Windows can give a port that `fetch` never connects to, such as 6000.
  const url = `http://127.0.0.1:${address.port}`;
  const refused = await fetch(url).catch((error) => error.cause?.message);
  return refused === "bad port" ? freePort() : address.port;
}
function track<T extends { close: () => Promise<void> }>(peer: T): T {
  const close = peer.close;
  peer.close = async () => {
    if (running.delete(peer)) await close();
  };
  running.add(peer);
  return peer;
}

let configs = 0;
async function startRust(
  data: string,
  port: number,
  peers: object[] = [],
  settings: object = {},
) {
  const path = join(dir, `server-${configs++}.json`);
  const node = { dataDir: data, examples: true, ...settings };
  await writeFile(path, JSON.stringify({ node, server: { port }, peers }));
  const proc = spawn(
    process.env.PH_SWITCHBOARD ?? "target/debug/ph-switchboard",
    ["--config", path],
    {
      stdio: ["ignore", "pipe", "inherit"],
      env: { ...process.env, RUST_LOG: "error" },
    },
  );
  const exit = once(proc, "exit");
  const line = await Promise.race([
    once(createInterface({ input: proc.stdout }), "line"),
    exit.then(() => {
      throw new Error("the Rust server did not start");
    }),
  ]);
  const { url }: { url: string } = JSON.parse(line[0]);
  const graphql = url + "/graphql/r";
  async function query(query: string, variables: object = {}) {
    const response = await fetch(graphql, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ query, variables }),
    });
    const { data, errors } = await response.json();
    if (errors) throw new Error(JSON.stringify(errors));
    return data;
  }
  return track({
    url: graphql,
    query,
    async create(type: string, parent?: string): Promise<string> {
      const created = await query(
        `mutation($type:String!,$parent:String){
          createEmptyDocument(documentType:$type,parentIdOrSlug:$parent){id}}`,
        { type, parent },
      );
      return created.createEmptyDocument.id;
    },
    async setGoal(id: string, text: string) {
      await query(
        `mutation($id:String!,$actions:[JSONObject!]!){
          mutateDocument(documentIdentifier:$id,actions:$actions){id}}`,
        { id, actions: [goal(text)] },
      );
    },
    async goal(id: string): Promise<unknown> {
      const found = await query(
        `query($id:String!){document(idOrSlug:$id){document{state}}}`,
        { id },
      );
      return found.document?.document.state.global.goal;
    },
    async close() {
      if (!(await requestStop(proc.pid!))) proc.kill();
      const [code] = await exit;
      assert.equal(code, 0, "exit code of the Rust server");
    },
  });
}

const goalAt = async (client: Client, id: string) =>
  Reflect.get((await client.read.get(id)).state, "global").goal;
/** Counts the operations of a document in the client that are in effect. */
async function operations(client: Client, id: string) {
  const ids: string[] = [];
  const pages = await client.module.reactor.getOperations(id);
  for (const { results } of Object.values(pages)) {
    // A late operation appends the later ones again. Its skip names how many
    // of the earlier copies it replaces.
    let next = Infinity;
    for (const op of results.toReversed()) {
      if (op.index > next) continue;
      ids.push(op.id);
      next = op.index - op.skip - 1;
    }
  }
  assert.equal(new Set(ids).size, ids.length, "an operation was applied twice");
  return ids.length;
}
/** Both peers have the same hashes and signatures. */
const same = (client: Client, server: Rust, id: string) =>
  agree(id, client, {
    operations: (id: string) => rows(server.query, id),
  });
/** Both peers receive the next edit of the other one. */
async function talk(client: Client, server: Rust, id: string, name: string) {
  const before = await operations(client, id);
  await server.setGoal(id, name + " by the server");
  await until(
    async () => (await goalAt(client, id)) === name + " by the server",
    name + ": the edit of the server",
  );
  await (
    await client.write.execute(id, "main", [goal(name)])
  ).readable;
  await until(
    async () => (await server.goal(id)) === name,
    name + ": the edit of the client",
  );
  assert.equal(await operations(client, id), before + 2);
  const channel = client.channel();
  await until(() => channel.outbox.items.length === 0, name + ": the outbox");
  assert.deepEqual(channel.deadLetter.items, []);
  assert.equal(channel.getConnectionState().state, "connected");
}
/** Fill the store of a new Rust server from another server. */
async function replicate(data: string, url: string, drive: string, id: string) {
  // An empty store needs its own channel. The operations of another one can
  // be confirmed already.
  const peers = [{ id: `copy-${configs}`, url, drive, intervalMs: 50 }];
  const copy = await startRust(data, 0, peers);
  await until(() => copy.goal(id).then((g) => g !== undefined), "the copy");
  await copy.close();
}

async function restoredAndNew() {
  const port = await freePort();
  const data = join(dir, "data");
  const [backup, fresh, replica] = ["backup", "fresh", "replica"].map((name) =>
    join(dir, name),
  );
  let server = await startRust(data, port);
  const drive = await server.create("lab/drive");
  const id = await server.create("lab/sprint", drive);
  await server.setGoal(id, "in the backup");
  await server.close();
  await cp(data, backup, { recursive: true });

  server = await startRust(data, port);
  const connect = () =>
    startConnect(server.url, drive, [], undefined, [], false, replica);
  let client = track(await connect());
  for (let n = 0; n < 5; n++) await server.setGoal(id, "after the backup " + n);
  await until(
    async () => (await goalAt(client, id)) === "after the backup 4",
    "the first download",
  );
  await talk(client, server, id, "before");
  await same(client, server, id);

  await server.close();
  server = await startRust(backup, port);
  await talk(client, server, id, "older copy");
  console.log("PASS  A TypeScript client after its server got an older copy");

  await replicate(fresh, server.url, drive, id);
  await server.close();
  server = await startRust(fresh, port);
  await talk(client, server, id, "new server");
  console.log("PASS  A TypeScript client after a new server took the address");

  // The saved position of the client is ahead of the backup again.
  await client.close();
  await server.close();
  await rm(data, { recursive: true });
  const older = join(dir, "older");
  await replicateFrom(backup, older, drive, id);
  server = await startRust(older, port);
  client = track(await connect());
  await talk(client, server, id, "opened again");
  console.log("PASS  The same after the client is closed and opened again");
  await client.close();
  await server.close();
}
async function replicateFrom(
  from: string,
  to: string,
  drive: string,
  id: string,
) {
  const source = await startRust(from, 0);
  await replicate(to, source.url, drive, id);
  await source.close();
}

async function afterTypeScript() {
  const ts = track(await startServer());
  const id = (await ts.create("lab/sprint")).header.id;
  await (
    await ts.write.execute(id, "main", [goal("TypeScript")])
  ).readable;
  const client = track(await startConnect(ts.url, ts.driveId));
  await until(
    async () => (await goalAt(client, id)) === "TypeScript",
    "the TypeScript server",
  );
  const data = join(dir, "takeover");
  await replicate(data, ts.url, ts.driveId, id);
  await ts.close();
  const server = await startRust(data, Number(new URL(ts.url).port));
  await talk(client, server, id, "takeover");
  await same(client, server, id);
  console.log("PASS  A TypeScript client after Rust replaced its server");
  await client.close();
  await server.close();
}

async function backlog() {
  const port = await freePort();
  const data = join(dir, "backlog");
  let server = await startRust(data, port);
  const drive = await server.create("lab/drive");
  const ids: string[] = [];
  for (let n = 0; n < 10; n++)
    ids.push(await server.create("lab/sprint", drive));
  const client = track(await startConnect(server.url, drive));
  await until(
    () => Promise.all(ids.map((id) => client.read.get(id))),
    "the first download",
  );
  await server.close();
  for (let part = 0; part < 10; part++) {
    const edits = ids.map(async (id) => {
      const actions = Array.from({ length: 100 }, (_, n) =>
        goal(`${part}-${n}`),
      );
      await (
        await client.write.execute(id, "main", actions)
      ).readable;
    });
    await Promise.all(edits);
  }
  const waiting = client.channel().outbox.items.flatMap((s) => s.operations);
  assert.equal(waiting.length, 10_000);
  server = await startRust(data, port);
  const channel = client.channel();
  // The client waits longer after each failed attempt, up to a minute here, and
  // a debug build then needs half a minute for the push.
  await until(() => channel.outbox.items.length === 0, "the backlog", 240_000);
  assert.deepEqual(channel.deadLetter.items, []);
  for (const id of ids) {
    assert.equal(await server.goal(id), "9-99");
    await same(client, server, id);
  }
  console.log("PASS  A TypeScript client with 10,000 offline operations");
  await client.close();
  await server.close();
}

/** The server removed the channel of a client that was away for 91 days. */
async function longAway() {
  const port = await freePort();
  const data = join(dir, "away");
  let server = await startRust(data, port, [], { channelRetentionDays: 0 });
  const drive = await server.create("lab/drive");
  const id = await server.create("lab/sprint", drive);
  await server.setGoal(id, "before");
  const client = track(await startConnect(server.url, drive));
  await until(
    async () => (await goalAt(client, id)) === "before",
    "the first download",
  );
  await talk(client, server, id, "known");
  await server.close();

  const channels = () => {
    // A removed record leaves a row with "null".
    const db = new DatabaseSync(join(data, "reactor.sqlite3"));
    const table =
      "ph_store_kv WHERE namespace='sync.channel' AND payload<>'null'";
    const all = db.prepare(`SELECT entry_key, payload FROM ${table}`).all();
    return { db, all };
  };
  const { db, all } = channels();
  assert.equal(all.length, 1);
  const away = 91 * 24 * 60 * 60 * 1000;
  for (const { entry_key: key, payload } of all) {
    const channel = JSON.parse(String(payload));
    channel.lastExchangeAt -= away;
    channel.peerReceivedAt -= away;
    db.prepare(
      "UPDATE ph_store_kv SET payload=? WHERE namespace='sync.channel' AND entry_key=?",
    ).run(JSON.stringify(channel), key);
  }
  // The server looked for such channels until now. After a longer pause it
  // gives all clients another week.
  db.prepare(
    `INSERT INTO ph_store_kv (namespace, entry_key, revision, payload)
     VALUES ('sync.sweep', 'pass', 1, ?)`,
  ).run(JSON.stringify({ at: Date.now(), from: 0 }));
  db.close();

  // Nobody asks at this address, so the client stays away.
  server = await startRust(data, 0);
  await until(() => {
    const { db, all } = channels();
    db.close();
    return all.length === 0;
  }, "the end of the channel");
  const added = await server.create("lab/sprint", drive);
  await server.setGoal(added, "meanwhile");
  await server.close();

  server = await startRust(data, port);
  await until(
    async () => (await goalAt(client, added)) === "meanwhile",
    "the new document",
    60_000,
  );
  await talk(client, server, id, "back again");
  await same(client, server, id);
  console.log("PASS  A TypeScript client whose channel the server removed");
  await client.close();
  await server.close();
}

const parts = { restoredAndNew, afterTypeScript, backlog, longAway };
try {
  const only = process.argv[2];
  for (const [name, part] of Object.entries(parts))
    if (!only || only === name) await part();
} finally {
  for (const peer of [...running]) await peer.close().catch(() => {});
  await rm(dir, { recursive: true, force: true });
}
