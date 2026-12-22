// Mixed peers with a real TypeScript Switchboard and a fresh native process
// on every step. The only shared application data crosses GraphQL or a ZIP.
import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { promisify } from "node:util";
import { mkdtemp, readFile, writeFile, rm } from "node:fs/promises";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { setTimeout as delay } from "node:timers/promises";
import {
  createZip,
  hashDocumentStateForScope,
} from "@powerhousedao/shared/document-model";
import { Sprint } from "./sprint.ts";
import { startServer } from "./server.ts";

const run = promisify(execFile);
const dir = await mkdtemp(join(tmpdir(), "rs-request-"));
const zip = join(dir, "portable.sprint");
const server = await startServer();
try {
  const id = (await server.create("lab/sprint")).header.id;
  await (
    await server.write.execute(id, "main", [
      Sprint.actions.renameSprint({ name: "Review 🗂️" }),
      Sprint.actions.addTask({ id: "a", title: "Check both peers" }),
    ])
  ).readable;
  async function request(mode: string) {
    const { stdout } = await run(
      process.env.PH_REQUEST_PEER ?? "target/debug/examples/request_peer",
      [join(dir, "replica.sqlite"), server.url, server.driveId, id, mode, zip],
      { timeout: 25000 },
    );
    const result = JSON.parse(stdout);
    assert.equal(result.sync.pending, 0);
    assert.equal(result.sync.deadLetters, 0);
    const cutoff = Date.now() + 5000;
    for (;;) {
      try {
        const doc = await server.read.get(result.id);
        assert.deepEqual(result.state, Reflect.get(doc.state, "global"));
        assert.equal(result.hash, hashDocumentStateForScope(doc));
        break;
      } catch (err) {
        if (Date.now() > cutoff) throw err;
        await delay(50);
      }
    }
    return result;
  }
  const first = await request("pull");
  assert.equal(first.state.tasks[0].done, false);
  assert.equal(first.operations.length, 4);
  const complete = await request("complete");
  assert.equal(complete.state.tasks[0].done, true);
  assert.equal(complete.sync.pushed, 1);
  const loaded = await Sprint.utils.loadFromInput(await readFile(zip));
  assert.deepEqual(Reflect.get(loaded.state, "global"), complete.state);
  await writeFile(zip, await createZip(loaded));
  const imported = await request("import");
  assert.deepEqual(imported.operations, complete.operations);
  const other = await request("create");
  assert.equal(other.state.goal, "native creation");
  assert.equal(other.operations.length, 3);
  await (
    await server.write.execute(id, "main", [
      Sprint.actions.setGoal({ goal: "After restart" }),
    ])
  ).readable;
  const resumed = await request("pull");
  assert.equal(resumed.state.goal, "After restart");
  assert.equal(resumed.sync.pushed, 0);
  console.log(
    "PASS  TypeScript Switchboard ↔ Rust SQLite requester • creation, edits, signed ZIP round trip, restart and no echo",
  );
} finally {
  await server.close();
  await rm(dir, { recursive: true, force: true });
}
