// Public protocol matrix. All stores, transports and keys are independent.
// Run after cargo build -p ph-switchboard --example mesh and npm run build.
import assert from "node:assert/strict";
import { setTimeout as delay } from "node:timers/promises";
import { findPurged } from "@powerhousedao/reactor";
import { startServer, startConnect } from "./server.ts";
import { Sprint } from "./sprint.ts";

import { until, rust, snapshot, equivalent } from "./mesh-peer.mjs";
const active = [];
const hold = async (promise) => {
  const peer = await promise;
  active.unshift(peer);
  return peer;
};
try {
  const ts = await hold(startServer());
  const drive = ts.driveId;
  const doc = (await ts.create("lab/sprint")).header.id;
  await (
    await ts.write.execute(doc, "main", [
      Sprint.actions.addTask({ id: "t", title: "TS origin" }),
    ])
  ).readable;
  const did = (await ts.reactor.getOperations(doc)).document.results[0].action
    .context.signer.app.key;
  const observer = await hold(startConnect(ts.url, drive));
  await until(
    async () =>
      assert.deepEqual(await snapshot(observer, doc), await snapshot(ts, doc)),
    "TS → TS",
  );
  console.log("PASS  TypeScript Switchboard → TypeScript Connect");

  const relay = await hold(rust(did));
  await relay.sync("upstream", ts, drive);
  await equivalent(ts, relay, doc);
  const native = await hold(rust(did, relay.did));
  await native.sync("downstream", relay, drive);
  await equivalent(ts, native, doc);
  console.log(
    "PASS  TypeScript Switchboard → Rust Switchboard → Rust Switchboard",
  );

  const downstream = await hold(startConnect(relay.url, drive));
  await until(
    async () =>
      assert.deepEqual(
        await snapshot(downstream, doc),
        await snapshot(ts, doc),
      ),
    "Rust → TS",
  );
  await (
    await downstream.write.execute(doc, "main", [
      Sprint.actions.completeTask({ id: "t" }),
    ])
  ).readable;
  await until(
    async () => assert.equal((await relay.get(doc)).state.tasks[0].done, true),
    "downstream write",
  );
  await relay.sync("upstream", ts, drive);
  await until(
    async () =>
      assert.equal((await snapshot(observer, doc)).state.tasks[0].done, true),
    "relay → TS → TS",
  );
  await native.sync("downstream", relay, drive);
  await equivalent(observer, native, doc);
  console.log(
    "PASS  Signed write crosses Rust and TypeScript hubs to a second Connect peer",
  );

  // Leave one client offline, then submit an action with an earlier signed
  // timestamp. A live edit on the hub has already reached the other clients.
  await native.apply(doc, "ADD_TASK", { id: "early", title: "Offline edit" });
  await delay(35);
  await (
    await ts.write.execute(doc, "main", [
      Sprint.actions.setGoal({ goal: "Later on hub" }),
    ])
  ).readable;
  await relay.sync("upstream", ts, drive);
  await native.sync("downstream", relay, drive);
  await relay.sync("upstream", ts, drive);
  await until(async () => {
    const value = await equivalent(ts, native, doc);
    assert.equal(value.state.tasks.length, 2);
    assert.equal(value.state.goal, "Later on hub");
    await equivalent(observer, relay, doc);
    await equivalent(downstream, relay, doc);
  }, "late edit and physical rewind");
  const idle = await native.sync("downstream", relay, drive);
  assert.equal(idle.pushed, 0);
  console.log(
    "PASS  Offline late edit, rewind, effective IDs and hashes on five independent replicas",
  );

  const goal = await relay.apply(doc, "SET_GOAL", { goal: "Temporary" });
  assert.equal(goal.goal, "Temporary");
  await relay.call("undo", { id: doc });
  await relay.sync("upstream", ts, drive);
  await until(
    async () =>
      assert.equal(
        (await equivalent(observer, relay, doc)).state.goal,
        "Later on hub",
      ),
    "Rust retract",
  );
  await relay.call("redo", { id: doc });
  await relay.sync("upstream", ts, drive);
  await until(
    async () =>
      assert.equal((await equivalent(ts, relay, doc)).state.goal, "Temporary"),
    "Rust redo",
  );
  console.log(
    "PASS  Rust retraction and retraction of a retraction on the TypeScript peer",
  );

  const hidden = (await ts.create("lab/sprint")).header.id;
  await relay.sync("upstream", ts, drive);
  await native.sync("downstream", relay, drive);
  await until(
    async () => assert.equal((await snapshot(downstream, hidden)).id, hidden),
    "future purge received",
  );
  await (
    await ts.write.deleteDocument(hidden)
  ).readable;
  const [job] = await ts.module.documentPurgeService.enqueuePurge(
    [hidden],
    "mixed-erasure",
  );
  await until(async () => {
    const info = await ts.reactor.getJobStatus(job.id);
    assert.notEqual(info.status, "FAILED", JSON.stringify(info.error));
    assert.ok((await findPurged(ts.module.database, [hidden])).has(hidden));
  }, "TS purge");
  await until(async () => {
    await relay.sync("upstream", ts, drive);
    const marker = await relay.marker(hidden);
    assert.equal(marker?.marker?.action.input.requestId, "mixed-erasure");
  }, "TS marker → Rust");
  await native.sync("downstream", relay, drive);
  assert.equal(
    (await native.marker(hidden)).marker.id,
    (await relay.marker(hidden)).marker.id,
  );
  await until(
    async () =>
      assert.ok(
        (await findPurged(downstream.module.database, [hidden])).has(hidden),
      ),
    "forwarded marker → TS",
  );
  console.log(
    "PASS  TypeScript erasure → trusted Rust relay → Rust and TypeScript peers",
  );

  const removed = await relay.create("lab/sprint", "Offline delete", drive);
  await relay.sync("upstream", ts, drive);
  await native.sync("downstream", relay, drive);
  await until(
    async () => assert.equal((await snapshot(ts, removed)).id, removed),
    "before offline delete",
  );
  const linked = async () =>
    (await ts.read.getOutgoingRelationshipEdges(drive)).results.some(
      (edge) => edge.targetId === removed,
    );
  assert.equal(await linked(), true);
  assert.equal((await native.get(removed)).id, removed);
  await relay.call("delete", { id: removed });
  await relay.sync("upstream", ts, drive);
  await native.sync("downstream", relay, drive);
  await until(async () => {
    await assert.rejects(ts.read.get(removed), {
      name: "DocumentNotFoundError",
    });
    assert.equal(await linked(), false);
  }, "deletion before detach");
  assert.equal(await native.get(removed), null);
  console.log(
    "PASS  Rust offline deletion and detach reach a TypeScript server and a Rust replica without a purge marker",
  );

  const other = await relay.create("lab/sprint", "Rust erasure", drive);
  await until(
    async () => assert.equal((await snapshot(downstream, other)).id, other),
    "Rust-created member",
  );
  await relay.call("delete", { id: other });
  const record = await relay.call("purge", { id: other });
  assert.equal(record.marker.action.context.signer.app.key, relay.did);
  await until(
    async () =>
      assert.ok(
        (await findPurged(downstream.module.database, [other])).has(other),
      ),
    "native Rust marker → TS",
  );
  console.log(
    "PASS  Rust-originated signed marker accepted by TypeScript Connect",
  );
} finally {
  const errors = [];
  for (const peer of active)
    try {
      await peer.close();
    } catch (error) {
      errors.push(error);
    }
  if (errors.length) throw new AggregateError(errors, "mesh shutdown");
}
