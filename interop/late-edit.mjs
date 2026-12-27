// A Rust peer and a TypeScript peer, both with their default limits, agree on
// how late an edit may be.
import assert from "node:assert/strict";
import { Sprint } from "./sprint.ts";
import { startServer } from "./server.ts";
import { equivalent, rust, until } from "./mesh-peer.mjs";

const COUNT = 1500;
const ts = await startServer();
const native = await rust();
const goal = (text, time) => ({
  ...Sprint.actions.setGoal({ goal: text }),
  timestampUtcMs: new Date(time).toISOString(),
});
/** Add `COUNT` edits with one millisecond between them. */
async function edit(id, start) {
  for (let from = 0; from < COUNT; from += 250) {
    const numbers = Array.from({ length: 250 }, (_, n) => from + n);
    const actions = numbers.map((n) => goal("goal " + n, start + n));
    await (
      await ts.write.execute(id, "main", actions)
    ).readable;
  }
}
const exchange = () =>
  native.call("sync", {
    peer: { id: "office", url: ts.url, drive: ts.driveId },
  });
try {
  const id = (await ts.create("lab/sprint")).header.id;
  const start = Date.now();
  await edit(id, start);
  await native.sync("office", ts, ts.driveId);
  await equivalent(ts, native, id);

  const late = (behind) =>
    native.call("apply", {
      id,
      kind: "ADD_TASK",
      input: { id: "late-" + behind, title: "Late" },
      time: new Date(start + COUNT - behind).toISOString(),
    });
  await assert.rejects(late(COUNT), (error) => {
    assert.match(error.message, /ExcessiveReshuffleError/);
    assert.match(error.message, /limit is 1000.*node\.maxRewind/);
    return true;
  });
  await native.sync("office", ts, ts.driveId);
  await equivalent(ts, native, id);
  console.log(`PASS  Rust refuses an edit ${COUNT} operations late`);

  // An edit that both sides accept.
  await late(900);
  // On a busy computer, TypeScript needs more than the 8 seconds after which the
  // client reports a document as unconfirmed. The next exchange then goes on.
  await until(
    async () => {
      await native.sync("office", ts, ts.driveId);
      await equivalent(ts, native, id);
    },
    "the late edit on both sides",
    60_000,
  );
  assert.equal((await native.get(id)).state.tasks.length, 1);
  console.log("PASS  Both peers accept an edit 900 operations late");

  // The Rust peer edits while it is offline, and the edits of the TypeScript
  // peer come after that. TypeScript refuses the edit, and Rust says so.
  const other = (await ts.create("lab/sprint")).header.id;
  await native.sync("office", ts, ts.driveId);
  const input = { id: "offline", title: "Offline" };
  await native.apply(other, "ADD_TASK", input);
  await edit(other, Date.now() + 5);
  const { deadLetters } = await exchange();
  assert.equal(deadLetters, 1);
  // The refused document does not hold up the others.
  await native.apply(id, "SET_GOAL", { goal: "After the refusal" });
  await exchange();
  await until(() => equivalent(ts, native, id), "an edit of another document");
  assert.equal((await native.get(other)).state.tasks.length, 1);
  assert.equal((await ts.read.get(other)).state.global.tasks.length, 0);
  console.log("PASS  Rust reports an offline edit that TypeScript refused");
} finally {
  await native.close();
  await ts.close();
}
