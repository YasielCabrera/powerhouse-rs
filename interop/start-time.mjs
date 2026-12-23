// A TypeScript and a Rust client add the same drive with a start time. Both keep
// their older edits to themselves, and both still receive the whole history.
import assert from "node:assert/strict";
import { setTimeout as delay } from "node:timers/promises";
import { DriveCollectionId } from "@powerhousedao/reactor";
import { rust, until } from "./mesh-peer.mjs";
import { startConnect } from "./server.ts";
import { Sprint } from "./sprint.ts";

const COLLECTION = { documentId: [], scope: [], branch: "main" };
const unique = (list) => [...new Set(list)].toSorted();

// Edits with an older and a newer time than the start, on both sides.
async function exercise(hub, id, name, client) {
  await client.edit(name + " before");
  await hub.apply(id, "SET_GOAL", { goal: "hub before " + name });
  await delay(20);
  const start = Date.now();
  await delay(20);
  await client.edit(name + " after");
  await client.connect(start);
  await until(async () => {
    const { state } = await hub.get(id);
    assert.equal(state.goal, name + " after");
    assert((await client.goals()).includes("hub before " + name));
  }, name + " start time");
  // Another exchange does not bring the older edit either.
  await client.edit(name + " last");
  await client.again();
  await until(
    async () => assert.equal((await hub.get(id)).state.goal, name + " last"),
    name + " last edit",
  );
  return client.goals();
}

const hub = await rust();
let native;
let reference;
try {
  const { url } = hub;
  const drive = await hub.create("lab/drive", "Hub");
  const id = await hub.create("lab/sprint", "Sprint", drive);
  native = await rust();
  await native.sync("whole", hub, drive);
  const change = (since) =>
    native.call("sync", { peer: { id: "recent", url, drive }, since });
  let start;
  const fromRust = await exercise(hub, id, "Rust", {
    edit: (goal) => native.apply(id, "SET_GOAL", { goal }),
    connect: (since) => change((start = since)),
    again: () => change(start),
    goals: () => native.call("goals", { id }),
  });

  reference = await startConnect(url, drive);
  await until(() => reference.read.get(id), "the first copy");
  const { syncManager } = reference.module.syncModule;
  // Without the manifest, TypeScript holds a document that changes while the
  // remote opens. Then it sends the document whole, as after every hold.
  const { peer } = syncManager.getByName("switchboard").meta;
  await syncManager.remove("switchboard");
  const edit = async (goal) => {
    const job = await reference.write.execute(id, "main", [
      Sprint.actions.setGoal({ goal }),
    ]);
    await job.readable;
  };
  const fromTypescript = await exercise(hub, id, "TypeScript", {
    edit,
    connect: (since) =>
      syncManager.add(
        "recent",
        DriveCollectionId.forDrive(drive),
        { type: "gql", parameters: { url, pollIntervalMs: 50 } },
        COLLECTION,
        { sinceTimestampUtcMs: new Date(since).toISOString() },
        undefined,
        peer.manifest,
      ),
    again: () => {},
    goals: async () => {
      const found = await reference.module.reactor.getOperations(id);
      return found.global.results.map((op) => op.action.input.goal);
    },
  });

  const stored = await hub.call("goals", { id });
  const sent = (name) => unique(stored.filter((goal) => goal.startsWith(name)));
  for (const [name, own] of [
    ["Rust", fromRust],
    ["TypeScript", fromTypescript],
  ]) {
    assert.deepEqual(sent(name), [name + " after", name + " last"]);
    assert(own.includes(name + " before"), "the client keeps its own edit");
  }
  console.log(
    "PASS a TypeScript and a Rust client with a start time sent no older edit and received the whole history",
  );
} finally {
  await reference?.close();
  await native?.close();
  await hub.close();
}
