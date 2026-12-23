// Offline migration using the installed TS operation store on both sides.
import assert from "node:assert/strict";
import { promisify } from "node:util";
import { execFile } from "node:child_process";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  StorageManager,
  HypercoreOperationStore,
} from "@powerhousedao/reactor-hypercore";
import { hashDocumentStateForScope } from "@powerhousedao/shared/document-model";
import { Sprint } from "./sprint.ts";
import { startServer } from "./server.ts";

const base = await mkdtemp(join(tmpdir(), "ph-bee-"));
const profile = join(base, "profile");
const old = join(base, "from-ts");
const bad = join(base, "wrong-hash");
const next = join(base, "from-rust");
const server = await startServer();
const run = promisify(execFile);
const exec = async (...args) =>
  JSON.parse(
    (
      await run(
        process.env.PH_CLI ?? "target/debug/ph-rs",
        ["--data-dir", profile, ...args],
        { timeout: 30000 },
      )
    ).stdout,
  );
const ph = (...args) => exec("--hypercore", next, ...args);

async function open(path, fn) {
  const manager = new StorageManager(path);
  await manager.open();
  try {
    return await fn(new HypercoreOperationStore(manager.getBee()));
  } finally {
    await manager.close();
  }
}

try {
  const id = (await server.create("lab/sprint")).header.id;
  await (
    await server.write.execute(id, "main", [
      Sprint.actions.addTask({ id: "1", title: "Meet" }),
      Sprint.actions.setGoal({ goal: "Plan" }),
    ])
  ).readable;
  const expected = await server.read.get(id);
  const log = await server.reactor.getOperations(id);
  const ops = [...log.document.results, ...log.global.results];
  for (const source of [old, bad]) {
    await open(source, async (store) => {
      for (const op of ops) {
        const record =
          source === bad && op === ops.at(-1)
            ? { ...op, hash: "mismatch" }
            : op;
        await store.apply(
          id,
          "lab/sprint",
          op.action.scope,
          "main",
          op.index,
          (txn) => txn.addOperations(record),
        );
      }
    });
  }
  await assert.rejects(exec("--hypercore", old, "doctor"), /external writes/);
  await assert.rejects(ph("hypercore", "import", bad), /differs from source/);
  assert.deepEqual(await exec("hypercore", "check", old), {
    documents: 1,
    operations: ops.length,
    imported: false,
  });
  assert.deepEqual(await ph("hypercore", "import", old), {
    documents: 1,
    operations: ops.length,
    imported: true,
  });
  await assert.rejects(ph("hypercore", "import", old), /empty/);
  const doc = await ph("document", "get", id);
  assert.deepEqual(doc.state.global, expected.state.global);
  await ph(
    "document",
    "apply",
    id,
    "SET_GOAL",
    JSON.stringify({ goal: "Ship" }),
  );
  const restart = await ph("document", "get", id);
  assert.equal(restart.state.global.goal, "Ship");
  assert.equal((await ph("doctor")).verifiedDocuments, 1);
  await open(next, async (store) => {
    await assert.rejects(
      ph("document", "list"),
      /--url[^]*has the Hypercore store/,
    );
    const rows = (await store.getSinceId(-1, { limit: 100 })).results;
    assert.equal(rows.length, ops.length + 1);
    assert.deepEqual(
      rows.slice(0, -1).map((r) => r.operation.id),
      ops.map((op) => op.id),
    );
    for (const { operation } of rows) {
      assert.equal(operation.action.context.signer.signatures[0].length, 5);
    }
    assert.equal(
      rows.at(-2).operation.hash,
      hashDocumentStateForScope(expected),
    );
    assert.equal(
      rows.at(-1).operation.hash,
      hashDocumentStateForScope(restart),
    );
    const scoped = (await store.getSince(id, "global", "main", -1)).results;
    assert.equal(scoped.at(-1).action.input.goal, "Ship");
  });
  // Also migrate a Rust-written log to the default SQLite backend.
  assert.equal(
    (await exec("hypercore", "import", next)).operations,
    ops.length + 1,
  );
  assert.deepEqual(
    (await exec("document", "get", id)).state.global,
    restart.state.global,
  );
  console.log(
    "PASS  Hypercore • TS → Rust → TS operation store, hash rejection, restart, scoped reads and SQLite import",
  );
} finally {
  await server.close();
  await rm(base, { recursive: true, force: true });
}
