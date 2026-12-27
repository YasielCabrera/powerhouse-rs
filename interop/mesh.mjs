// Public protocol matrix. All stores, transports and keys are independent. The
// relay between the TypeScript peers and a second Rust peer is a native server
// and a Worker, each with peers of its own.
//   node crates/ph-worker/js/build.mjs --examples
//   node interop/mesh.mjs [native] [worker]
import assert from "node:assert/strict";
import { setTimeout as delay } from "node:timers/promises";
import { findPurged } from "@powerhousedao/reactor";
import { startServer, startConnect } from "./server.ts";
import { Sprint } from "./sprint.ts";

import { agree } from "./histories.ts";
import { until, rust, snapshot, equivalent } from "./mesh-peer.mjs";
const HOSTS = {
  native: (ts, did) => rust(did),
  // Not every tree with this script has the Worker. See versions/prepare.mjs.
  async worker(ts, did) {
    const { worker } = await import("./worker-peer.mjs");
    const { url, driveId: drive } = ts;
    return worker({
      authorization: { purgeAuthorities: [did] },
      peers: [{ id: "upstream", url, drive, intervalMs: 100, idleMs: 400 }],
    });
  },
};
/** The key with which this peer signs. */
async function author(peer) {
  const id = await peer.create("lab/sprint", "Signed");
  const [first] = await peer.operations(id);
  return first.action.context.signer.app.key;
}

/** Everything that the relay in the middle has to do. */
async function relays(kind, hub) {
  const pass = (text) => console.log(`PASS  ${kind}: ${text}`);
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
        assert.deepEqual(
          await snapshot(observer, doc),
          await snapshot(ts, doc),
        ),
      "TS → TS",
    );
    pass("TypeScript Switchboard → TypeScript Connect");

    const relay = await hold(hub(ts, did));
    /** A Worker exchanges with its peers by itself. */
    const exchange = () => relay.sync?.("upstream", ts, drive);
    await exchange();
    await until(() => equivalent(ts, relay, doc), "TS → relay");
    const key = await author(relay);
    const native = await hold(rust(did, key));
    await native.sync("downstream", relay, drive);
    await equivalent(ts, native, doc);
    pass("TypeScript Switchboard → Rust Switchboard → Rust Switchboard");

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
      async () =>
        assert.equal((await relay.get(doc)).state.tasks[0].done, true),
      "downstream write",
    );
    await exchange();
    await until(
      async () =>
        assert.equal((await snapshot(observer, doc)).state.tasks[0].done, true),
      "relay → TS → TS",
    );
    await native.sync("downstream", relay, drive);
    await agree(doc, ts, observer, relay, downstream, native);
    pass(
      "Signed write crosses Rust and TypeScript hubs to a second Connect peer",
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
    await until(async () => {
      await exchange();
      await native.sync("downstream", relay, drive);
      await exchange();
      const value = await equivalent(ts, native, doc);
      assert.equal(value.state.tasks.length, 2);
      assert.equal(value.state.goal, "Later on hub");
      await equivalent(observer, relay, doc);
      await equivalent(downstream, relay, doc);
    }, "late edit and physical rewind");
    const idle = await native.sync("downstream", relay, drive);
    assert.equal(idle.pushed, 0);
    pass(
      "Offline late edit, rewind, effective IDs and hashes on five independent replicas",
    );

    const goal = await relay.apply(doc, "SET_GOAL", { goal: "Temporary" });
    assert.equal(goal.goal, "Temporary");
    await relay.call("undo", { id: doc });
    await exchange();
    await until(
      async () =>
        assert.equal(
          (await equivalent(observer, relay, doc)).state.goal,
          "Later on hub",
        ),
      "Rust retract",
    );
    await relay.call("redo", { id: doc });
    await exchange();
    await until(
      async () =>
        assert.equal(
          (await equivalent(ts, relay, doc)).state.goal,
          "Temporary",
        ),
      "Rust redo",
    );
    pass(
      "Rust retraction and retraction of a retraction on the TypeScript peer",
    );

    const hidden = (await ts.create("lab/sprint")).header.id;
    await exchange();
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
      await exchange();
      await native.sync("downstream", relay, drive);
      const marker = await native.marker(hidden);
      assert.equal(marker?.marker?.action.input.requestId, "mixed-erasure");
    }, "TS marker → relay → Rust");
    await until(
      async () =>
        assert.ok(
          (await findPurged(downstream.module.database, [hidden])).has(hidden),
        ),
      "forwarded marker → TS",
    );
    pass("TypeScript erasure → trusted Rust relay → Rust and TypeScript peers");

    const removed = await relay.create("lab/sprint", "Offline delete", drive);
    await exchange();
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
    await exchange();
    await native.sync("downstream", relay, drive);
    await until(async () => {
      await assert.rejects(ts.read.get(removed), {
        name: "DocumentNotFoundError",
      });
      assert.equal(await linked(), false);
    }, "deletion before detach");
    assert.equal(await native.get(removed), null);
    pass(
      "Rust offline deletion and detach reach a TypeScript server and a Rust replica without a purge marker",
    );

    const other = await relay.create("lab/sprint", "Rust erasure", drive);
    await until(
      async () => assert.equal((await snapshot(downstream, other)).id, other),
      "Rust-created member",
    );
    await relay.call("delete", { id: other });
    await relay.call("purge", { id: other });
    await until(
      async () =>
        assert.ok(
          (await findPurged(downstream.module.database, [other])).has(other),
        ),
      "native Rust marker → TS",
    );
    await native.sync("downstream", relay, drive);
    const { marker } = await native.marker(other);
    assert.equal(marker.action.context.signer.app.key, key);
    pass("Rust-originated signed marker accepted by TypeScript Connect");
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
}
/** The object of a Worker sleeps between two exchanges with TypeScript. */
async function sleeper() {
  const ts = await startServer();
  let relay;
  try {
    const { worker } = await import("./worker-peer.mjs");
    const { url, driveId: drive } = ts;
    const peers = [{ id: "upstream", url, drive, intervalMs: 100 }];
    relay = await worker({ peers });
    const id = (await ts.create("lab/sprint")).header.id;
    const goal = async (text) =>
      (
        await ts.write.execute(id, "main", [
          Sprint.actions.setGoal({ goal: text }),
        ])
      ).readable;
    await goal("Before the sleep");
    // Without changes, the next exchange can take up to a minute.
    await until(() => equivalent(ts, relay, id), "the first exchange", 70_000);
    await relay.sleep();
    await goal("After the sleep");
    await relay.apply(id, "ADD_TASK", { id: "late", title: "Late" });
    await until(() => equivalent(ts, relay, id), "after the sleep", 70_000);
    const { goal: last, tasks } = (await relay.get(id)).state;
    assert.deepEqual([last, tasks.length], ["After the sleep", 1]);
    console.log(
      "PASS  worker: Edits of both sides after a sleep of the object",
    );
  } finally {
    await relay?.close();
    await ts.close();
  }
}
const kinds =
  process.argv.length > 2 ? process.argv.slice(2) : Object.keys(HOSTS);
const parts = kinds.map((kind) => relays(kind, HOSTS[kind]));
if (kinds.includes("worker")) parts.push(sleeper());
// Each part closes its own servers, also if another one failed.
const failed = (await Promise.allSettled(parts)).filter(
  ({ status }) => status === "rejected",
);
if (failed.length) throw new AggregateError(failed.map((end) => end.reason));
