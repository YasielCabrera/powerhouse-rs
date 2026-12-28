import { test } from "node:test";
import assert from "node:assert/strict";
import { processorSession, recentStates } from "../processor-session.mjs";

const row = (ordinal) => ({
  operation: { index: ordinal, action: { type: "SET_GOAL" } },
  context: { documentId: "file", branch: "main", scope: "global", ordinal },
  replay: false,
});

test("the processors of all drives share the state of an operation", async () => {
  const asked = [];
  const got = [];
  const session = processorSession({
    create: () => (drive) => [
      {
        processor: {
          onOperations(operations) {
            for (const { context } of operations)
              got.push([drive.id, JSON.parse(context.resultingState).n]);
          },
          onDisconnect() {},
        },
      },
    ],
    async call(name, input) {
      asked.push([name, input.ordinal]);
      return { state: JSON.stringify({ n: input.ordinal }) };
    },
  });
  for (const ordinal of [1, 2])
    for (const id of ["one", "two"]) {
      const drive = { id, branch: "main" };
      const answer = await session.deliver({
        drive,
        slot: "0",
        rows: [row(ordinal)],
      });
      assert.deepEqual(answer, { delivered: 1 });
    }
  assert.deepEqual(got, [
    ["one", 1],
    ["two", 1],
    ["one", 2],
    ["two", 2],
  ]);
  assert.deepEqual(asked, [
    ["processorState", 1],
    ["processorState", 2],
  ]);
});

test("the states of a session have a limit and end after a moment", async () => {
  const read = recentStates({ limit: 100, time: 30 });
  let loads = 0;
  const load = () => {
    loads++;
    return Promise.resolve({ state: "x".repeat(38) });
  };
  for (const key of ["a", "b", "b", "a"]) await read(key, load);
  assert.equal(loads, 2);
  await read("c", load);
  // The oldest state made room for the third one.
  await read("b", load);
  assert.equal(loads, 3);
  await read("a", load);
  assert.equal(loads, 4);
  await new Promise((resolve) => setTimeout(resolve, 60));
  await read("a", load);
  assert.equal(loads, 5);
  // An answer without a state is asked for again.
  let empty = 0;
  for (let n = 0; n < 2; n++) await read("none", async () => void empty++);
  assert.equal(empty, 2);
});

test("a processor and its tables move together", async () => {
  // The tables of a host: a batch either stays with its position or not at all.
  const kept = { position: 0, rows: [] };
  let open;
  let fault;
  const batches = {
    position: async () => kept.position,
    async run({ first, last }, work) {
      open = [];
      try {
        await work();
      } catch (error) {
        return { error };
      }
      const wrong = fault?.(open, { first, last });
      if (wrong instanceof Error) throw wrong;
      if (wrong) return wrong;
      kept.rows.push(...open);
      kept.position = last;
      return {};
    },
  };
  const sizes = [];
  const session = processorSession({
    batches,
    call: async () => undefined,
    create: () => () => [
      {
        processor: {
          onOperations(operations) {
            sizes.push(operations.length);
            for (const { context } of operations) open.push(context.ordinal);
          },
          onDisconnect() {},
        },
      },
    ],
  });
  const deliver = (from, to, position) =>
    session.deliver({
      drive: { id: "one", branch: "main" },
      slot: "0",
      rows: Array.from({ length: to - from + 1 }, (_, n) => row(from + n)),
      position: { key: "k", run: "0", last: to, ...position },
    });
  assert.deepEqual(await deliver(1, 3), { delivered: 3 });
  // Its answer was lost, so the next delivery begins at the same place.
  assert.deepEqual(await deliver(1, 5, { check: true, head: 5 }), {
    delivered: 2,
  });
  assert.deepEqual(await deliver(4, 5, { check: true, head: 5 }), {
    delivered: 0,
  });
  assert.deepEqual(kept, { position: 5, rows: [1, 2, 3, 4, 5] });

  // A batch that takes too long goes in parts, and so do the next ones.
  sizes.length = 0;
  fault = (rows) =>
    rows.length > 2 && { error: new Error("30 seconds"), late: true };
  await assert.rejects(deliver(6, 13), /30 seconds/);
  await assert.rejects(deliver(6, 13), /30 seconds/);
  assert.deepEqual(await deliver(6, 13), { delivered: 8 });
  assert.deepEqual(sizes, [8, 4, 2, 2, 2, 2]);
  assert.deepEqual(await deliver(14, 16), { delivered: 3 });
  assert.equal(kept.rows.length, new Set(kept.rows).size);
  assert.equal(kept.position, 16);

  // A database that is away is no fault of the processor.
  fault = () => new Error("not available");
  await assert.rejects(deliver(17, 17), /not available/);
  // Neither is another transaction, and the host then does not wait.
  fault = () => ({ error: new Error("in the way"), conflict: true });
  assert.deepEqual(await deliver(17, 17), {
    error: "in the way",
    conflict: true,
  });
  fault = undefined;
  const { error } = await deliver(9, 10, { check: true, head: 10 });
  assert.match(error, /Clear and replay the processor/);
});
