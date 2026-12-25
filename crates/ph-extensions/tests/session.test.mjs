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
