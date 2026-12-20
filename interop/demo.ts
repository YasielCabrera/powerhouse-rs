// All traffic goes through Powerhouse's real GraphQL endpoint. Every invocation
// is a fresh process, including the offline edits and journal replay checks.
import assert from "node:assert/strict";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { cli, type External, type Snapshot } from "./peer.ts";
import { bundleModel } from "./bundle.ts";
import { verifyActionSignature } from "@powerhousedao/reactor";
import { hashDocumentStateForScope, type PHDocument } from "document-model";
import { Sprint } from "./sprint.ts";
import { ledger } from "./ledger.ts";
import { startConnect, startServer } from "./server.ts";

type Server = Awaited<ReturnType<typeof startServer>>;
const globalOf = (doc: PHDocument) => Reflect.get(doc.state, "global");
async function eventually(check: () => Promise<void>) {
  const end = performance.now() + 8_000;
  for (;;) {
    try {
      await check();
      return;
    } catch (error) {
      if (performance.now() >= end) throw error;
      await delay(40);
    }
  }
}

async function matched(s: Server, snapshot: Snapshot) {
  assert.equal(snapshot.pending, 0);
  const id = snapshot.document;
  await eventually(async () => {
    const doc = await s.read.get(id);
    assert.equal(doc.header.documentType, snapshot.model);
    assert.deepEqual(doc.header.protocolVersions, {
      "base-reducer": 3,
      signature: 2,
    });
    assert.deepEqual(globalOf(doc), snapshot.global);
    assert.equal(hashDocumentStateForScope(doc), snapshot.hash);
  });
  const history = await s.reactor.getOperations(id);
  const rows = history.global.results;
  assert.equal(rows.at(-1)?.hash, snapshot.hash, "stored head hash");
  const ids = new Set(
    [...history.document.results, ...rows].map((op) => op.id),
  );
  assert.equal(ids.size, snapshot.operations, "unique operation count");
  assert.deepEqual(
    ids,
    new Set(snapshot.operationIds),
    "logical operation ids",
  );
  return rows;
}

async function signedByRust(s: Server, id: string) {
  const history = await s.reactor.getOperations(id);
  const rows = [...history.document.results, ...history.global.results];
  const target = {
    documentId: id,
    branch: "main",
    policy: "v2-required",
  } as const;
  for (const op of rows) {
    assert.equal(op.action.context?.signer?.app.name, "Rust demo");
    const verdict = await verifyActionSignature(op.action, target, "load", op);
    assert.deepEqual(verdict, { ok: true, scheme: "v2" });
  }
  // The verifier is live. Changing a signed field invalidates the action.
  const op = rows.at(-1)!;
  const altered = { ...op.action, input: { points: 999 } };
  assert.equal(
    (await verifyActionSignature(altered, target, "load", op)).ok,
    false,
  );
  return rows.length;
}

async function ledgerRoundTrip(s: Server, dir: string) {
  const id = (await s.create(ledger.definition.model.documentType)).header.id;
  const file = join(dir, "ledger.json");
  const rust = cli(file);
  const first = ledger.actions.addEntry({
    id: "a",
    label: "Ship 🚀",
    points: 3,
  });
  await (
    await s.write.execute(id, "main", [first])
  ).readable;
  await rust("follow", s.driveId, id);
  const initial = await rust("sync", s.url);
  assert.equal(initial.exchange.pulled, 3);
  assert.equal(initial.global.total, 3);
  await matched(s, initial);
  console.log(
    "PASS  TypeScript → Rust    create, upgrade and ADD_ENTRY replayed, total 3",
  );

  const add = JSON.stringify({ id: "b", label: "Offline", points: 5 });
  const offline = await rust("edit", "ADD_ENTRY", add);
  assert.equal(offline.pending, 1);
  assert.equal(offline.global.total, 8);
  assert.deepEqual(await rust("show"), offline);
  const saved = await readFile(file);
  await assert.rejects(rust("edit", "ADD_ENTRY", add), /duplicate entry id/);
  assert.deepEqual(await readFile(file), saved);
  const sent = await rust("sync", s.url);
  assert.equal(sent.exchange.pushed, 1);
  assert.equal(sent.exchange.acknowledged, 1);
  assert.equal(sent.hash, offline.hash);
  await matched(s, sent);
  console.log(
    "PASS  Rust → TypeScript    offline +5 survived restart, total 8, hash " +
      sent.hash,
  );

  // Simulate a crash after the server committed but before saving its ack.
  await writeFile(file, saved);
  const retry = await rust("sync", s.url);
  assert.equal(retry.exchange.acknowledged, 1);
  assert.equal(retry.exchange.pushed, 0);
  assert.equal(retry.hash, sent.hash);
  assert.equal((await matched(s, retry)).length, 2);
  console.log(
    "PASS  Lost acknowledgement restart confirmed the edit without resending it",
  );

  // Earlier edit delivered last. The TypeScript reactor rewinds its physical
  // history. The two peers must still agree on one logical action per id.
  await rust("edit", "SET_TITLE", JSON.stringify({ title: "Rust first" }));
  await (
    await s.write.execute(id, "main", [
      ledger.actions.setTitle({ title: "TS second" }),
    ])
  ).readable;
  const merged = await rust("sync", s.url);
  assert.equal(merged.global.title, "TS second");
  const rows = await matched(s, merged);
  assert(
    rows.some((op) => op.skip > 0),
    "expected a real v3 rewind",
  );
  console.log(
    "PASS  Competing edits      both chose “TS second” after a v3 rewind",
  );

  await (
    await s.write.undo(id)
  ).readable;
  const undone = await rust("sync", s.url);
  assert.equal(undone.global.title, "Rust first");
  const undo = (await matched(s, undone)).at(-1)!;
  assert.equal(undo.action.type, "RETRACT");
  await rust("edit", "RETRACT", JSON.stringify({ target: undo.action.id }));
  const redone = await rust("sync", s.url);
  assert.equal(redone.hash, merged.hash);
  await matched(s, redone);
  const idle = await rust("sync", s.url);
  assert.equal(idle.exchange.pulled + idle.exchange.pushed, 0);
  assert.equal(idle.operations, redone.operations);
  assert.equal(idle.hash, redone.hash);
  console.log(
    "PASS  Undo and redo        TypeScript undo, Rust redo, idle sync transferred 0",
  );

  // Late join with a new channel, including the re-appended physical rows.
  const late = cli(join(dir, "late.json"));
  await late("follow", s.driveId, id);
  const recovered = await late("sync", s.url);
  assert.equal(recovered.hash, redone.hash);
  await matched(s, recovered);
  console.log(
    "PASS  Cold replica         recovered the same state from signed history",
  );

  // Two independently numbered Rust outboxes, with the TS reactor relaying edits.
  await rust(
    "edit",
    "ADD_ENTRY",
    JSON.stringify({ id: "c", label: "Review", points: 2 }),
  );
  await late(
    "edit",
    "ADD_ENTRY",
    JSON.stringify({ id: "d", label: "Test", points: 3 }),
  );
  await late("sync", s.url);
  await rust("sync", s.url);
  const a = await rust("sync", s.url);
  const b = await late("sync", s.url);
  assert.equal(a.global.total, 13);
  assert.deepEqual(b.global, a.global);
  assert.equal(b.hash, a.hash);
  await matched(s, a);
  await matched(s, b);
  console.log(
    "PASS  Rust → hub → Rust    two offline writers converged at 13 points",
  );
}

async function rustCreation(s: Server, dir: string) {
  const rust = cli(join(dir, "created.json"));
  const { document } = await rust("create", s.driveId);
  await rust(
    "edit",
    "ADD_ENTRY",
    JSON.stringify({ id: "r", label: "From Rust", points: 13 }),
  );
  const pushed = await rust("sync", s.url);
  assert.equal(pushed.exchange.acknowledged, 3);
  assert.equal(pushed.global.total, 13);
  await matched(s, pushed);
  assert.equal(await signedByRust(s, document), 3);
  console.log(
    "PASS  Rust creation        TypeScript verified 3 v2 signatures and rejected a changed input",
  );

  // Drive membership is a write on the parent, outside this single-document peer.
  await (
    await s.write.addRelationship(s.driveId, document, "child")
  ).readable;
  await (
    await s.write.execute(document, "main", [
      ledger.actions.removeEntry({ id: "r" }),
    ])
  ).readable;
  const back = await rust("sync", s.url);
  assert.equal(back.global.total, 0);
  await matched(s, back);
  console.log(
    "PASS  Drive membership     TypeScript linked the child, Rust received REMOVE_ENTRY",
  );
}

async function existingModel(s: Server, dir: string) {
  const type = Sprint.definition.model.documentType;
  const id = (await s.create(type)).header.id;
  const file = join(dir, "model.json");
  const node = cli(file, {
    filePath: "./interop/sprint.ts",
    exportName: "Sprint",
  });
  const embedded = cli(file, { bundle: "target/model.js" });
  await (
    await s.write.execute(id, "main", [
      Sprint.actions.renameSprint({ name: "Sprint 📦" }),
      Sprint.actions.addTask({ id: "a", title: "Try Rust" }),
    ])
  ).readable;
  await node("follow", s.driveId, id, type);
  const mounted = await node("sync", s.url);
  await matched(s, mounted);
  assert.equal(mounted.global.name, "Sprint 📦");
  assert.equal((await embedded("show")).hash, mounted.hash);
  console.log(
    "PASS  TypeScript module    Node and embedded QuickJS replayed code-first lab/sprint",
  );

  const connect = await startConnect(s.url, s.driveId);
  try {
    await eventually(async () =>
      assert.equal(globalOf(await connect.read.get(id)).name, "Sprint 📦"),
    );
    await assert.rejects(
      embedded("edit", "COMPLETE_TASK", JSON.stringify({ id: "none" })),
      /MissingTask/,
    );
    await embedded("edit", "COMPLETE_TASK", JSON.stringify({ id: "a" }));
    const updated = await embedded("sync", s.url);
    await matched(s, updated);
    await eventually(async () =>
      assert.deepEqual(globalOf(await connect.read.get(id)), updated.global),
    );
    assert.deepEqual(updated.global.tasks, [
      { id: "a", title: "Try Rust", done: true },
    ]);
    console.log(
      "PASS  Rust → hub → Connect embedded edit reached a second TypeScript reactor",
    );

    const goal = "Back from Connect";
    await (
      await connect.write.execute(id, "main", [
        Sprint.actions.setGoal({ goal }),
      ])
    ).readable;
    await eventually(async () =>
      assert.equal(globalOf(await s.read.get(id)).goal, goal),
    );
    const reply = await node("sync", s.url);
    assert.equal(reply.global.goal, goal);
    assert.equal((await embedded("show")).hash, reply.hash);
    await matched(s, reply);
    assert.equal(
      hashDocumentStateForScope(await connect.read.get(id)),
      reply.hash,
    );
    console.log(
      "PASS  Connect → hub → Rust all three agree, hash " + reply.hash,
    );
  } finally {
    await connect.close();
  }
}

// The source run mounts an unmodified code-first project from the checkout.
async function projectModel(s: Server, dir: string, project: External) {
  const doc = await s.create("test/ledger");
  const bundle = join(dir, "project.js");
  await bundleModel(project.filePath, project.exportName, bundle);
  const file = join(dir, "project.json");
  const node = cli(file, project);
  const embedded = cli(file, { bundle });
  await node("follow", s.driveId, doc.header.id);
  const initial = await node("sync", s.url);
  assert.equal(initial.global.total, 0);
  const before = await embedded(
    "edit",
    "ADD_AMOUNT",
    JSON.stringify({ amount: 21 }),
  );
  await assert.rejects(
    embedded("edit", "ADD_AMOUNT", JSON.stringify({ amount: -1 })),
    /NegativeAmount/,
  );
  await assert.rejects(
    node("edit", "SET_NOTE", JSON.stringify({ note: "local" })),
    /Undeclared global action/,
  );
  assert.deepEqual(await node("show"), before);
  const sent = await node("sync", s.url);
  assert.equal(sent.global.total, 21);
  await matched(s, sent);
  assert.equal((await embedded("show")).hash, sent.hash);
  console.log(
    "PASS  Project module       Node and QuickJS mounted test/ledger, synced +21 and rejected -1",
  );
}

export async function run(project?: External) {
  const dir = await mkdtemp(join(tmpdir(), "powerhouse-rs-"));
  try {
    const server = await startServer(project ? [project] : []);
    try {
      await ledgerRoundTrip(server, dir);
      await rustCreation(server, dir);
      await existingModel(server, dir);
      if (project) await projectModel(server, dir, project);
    } finally {
      await server.close();
    }
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
}

if (import.meta.main) await run();
