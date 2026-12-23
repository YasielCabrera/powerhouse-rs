// Writes case files for the contract kit. The requests come from the case
// lists of this repository, and every expected result from the TypeScript
// driver. With `--record`, it creates the files that do not exist yet and
// never changes one that does. Without it, it checks that TypeScript still
// gives every result in the files.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { existsSync } from "node:fs";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { dirname, resolve } from "node:path";
import { parseArgs } from "node:util";
import { format } from "prettier";
import { expand, open } from "../contracts/driver.mjs";
import { Form } from "./form.ts";
import { Reducers } from "./reducers.ts";

const { values } = parseArgs({ options: { record: { type: "boolean" } } });
const here = import.meta.dirname;
const json = async (path) => JSON.parse(await readFile(resolve(here, path)));
const reducers = await json("reducer-cases.json");
const drives = await json("drive-cases.json");
const signatures = await json(
  "../crates/ph-reactor/tests/fixtures/signatures.json",
);
const start = (documentType) => ({ op: "open", documentType, version: 1 });
const execute = ({
  type,
  input,
  scope = "global",
  offset,
  op = "execute",
}) => ({
  op,
  actions: [{ scope, type, input, offset }],
});
const [state, history, listing, replicate] = [
  { op: "state" },
  { op: "history" },
  { op: "listing" },
  { op: "replicate" },
];

/** The engine words this error. Any text is right. */
const anyText = (observed) => {
  assert(observed.error);
  return { ...observed, error: { anyText: true } };
};
const engine = new Map();
const reducerSteps = reducers.rows.flatMap((row) => {
  const send = execute(row);
  if (row.engineText) engine.set(send, anyText);
  return [send, state];
});

const goal = { type: "SET_GOAL", input: { goal: "Ship" } };
const task = (id, offset, op) =>
  execute({ type: "ADD_TASK", input: { id, title: id }, offset, op });

// These need a service that confirms the account of a key.
const account = /credential|delegation|statement|stranger/;
const signed = signatures.cases.filter(({ name }) => !account.test(name));
assert(signed.length > 20);
const { documentId, documentType } = signatures;
const deliver = (op, operation) => ({
  op,
  documentId,
  documentType,
  operation,
});

const folders = (steps) => steps.filter((step) => step.type);
const reactorDrives = drives.reactorDrive.filter(
  ({ name, steps }) =>
    name === "name collisions" || steps.every((step) => step.type),
);
const usable = reactorDrives.filter(({ name }) => !/document-drive/.test(name));
assert(usable.length > 4);

const model = "powerhouse.model-cases/1";
const operation = "powerhouse.operation-cases/1";
const plan = (input) => ({ op: "apply", action: "FILL", input });
const window = { label: null, days: 1 };
const cases = [
  {
    path: "models/defaults.json",
    format: model,
    name: "input-defaults",
    driver: "model-driver.mjs",
    send: [
      start("lab/form"),
      plan({}),
      plan({ tags: ["a"] }),
      plan({ tags: ["a"], window: {} }),
      plan({ tags: [], window, priorities: ["LOW"], note: "" }),
      plan({ tags: ["b"], window, priorities: null, note: null }),
      plan({ tags: null, window }),
      plan({ tags: ["a"], window: { days: "one" } }),
      plan({ tags: ["a"], window, priorities: ["NONE"] }),
    ],
  },
  {
    path: "operations/reducers.json",
    name: "reducer-results",
    send: [
      start(reducers.model),
      ...reducerSteps,
      execute({ type: "OVERFLOW", input: {} }),
      // Not BUMP: TypeScript adds to `NaN` or to `null` here, which depends on
      // whether it still has the live state.
      execute({ type: "SET_TITLE", input: { title: "after a refusal" } }),
      history,
      replicate,
    ],
  },
  {
    path: "operations/signatures.json",
    name: "signature-refusals",
    send: [
      ...signatures.base.map((operation) => deliver("load", operation)),
      ...signed.map(({ path, operation }) =>
        deliver(path === "load" ? "load" : "submit", operation),
      ),
      state,
      history,
      replicate,
    ],
  },
  {
    path: "operations/late-edit.json",
    name: "late-edit",
    send: [
      start("lab/sprint"),
      // 1,001 edits with the offsets 2, 4, … 2002.
      ...[250, 250, 250, 250, 1].map((count, index) => ({
        ...execute({ ...goal, offset: 2 + index * 500 }),
        repeat: { count, every: 2 },
      })),
      task("moves 1,001 edits", 1, "receive"),
      state,
      task("moves 1,000 edits", 3, "receive"),
      state,
      task("last", 4000),
      task("before the last", 3000, "receive"),
      state,
    ],
  },
  {
    path: "drives/document-drive.json",
    name: "document-drive",
    send: [
      start("powerhouse/document-drive"),
      ...drives.documentDrive.rows.map(execute),
      state,
      history,
      replicate,
      start("powerhouse/document-drive"),
      ...drives.documentDrive.ids.added.map((id) =>
        execute({ type: "ADD_FOLDER", input: { id, name: "Docs" } }),
      ),
      state,
    ],
  },
  {
    path: "drives/reactor-drive.json",
    name: "reactor-drive",
    send: usable.flatMap(({ steps }) => [
      start("powerhouse/reactor-drive"),
      ...folders(steps).flatMap((step) => [
        execute({ ...step, scope: "document" }),
        listing,
      ]),
      history,
    ]),
  },
];

const wrong = [];
async function write({
  path,
  driver = "operations-driver.mjs",
  send,
  ...head
}) {
  const child = open([process.execPath, resolve(here, driver)]);
  const steps = [];
  try {
    for (const request of send) {
      const plain = JSON.parse(JSON.stringify(request));
      const step = steps.length + 1;
      const { value } = await child.call({ ...expand(plain), step });
      const expect = engine.get(request)?.(value) ?? value;
      steps.push({ send: plain, expect });
    }
  } finally {
    await child.close(false).catch((error) => {
      if (steps.length === send.length) throw error;
    });
  }
  await keep(path, { format: operation, ...head, steps });
}
/** Create a file, or compare it with the one that exists. */
async function keep(path, content) {
  const file = resolve(here, "../contracts", path);
  if (existsSync(file)) {
    const stored = JSON.parse(await readFile(file, "utf8"));
    try {
      assert.deepEqual(content, stored);
    } catch (error) {
      wrong.push(path + ": " + error.message);
    }
  } else {
    assert(values.record, path + " does not exist. Use --record");
    await mkdir(dirname(file), { recursive: true });
    const text = await format(JSON.stringify(content), { parser: "json" });
    await writeFile(file, text, { flag: "wx" });
  }
  const digest = createHash("sha256")
    .update(await readFile(file))
    .digest("hex");
  console.log(path, content.steps?.length ?? "", digest);
}
for (const [name, model] of Object.entries({
  form: Form,
  reducers: Reducers,
})) {
  const definition = JSON.parse(JSON.stringify(model.definition));
  await keep(`definitions/${name}.json`, definition);
}
// Three at a time, because each driver has its own database.
const waiting = [...cases];
await Promise.all(
  [1, 2, 3].map(async () => {
    while (waiting.length) await write(waiting.shift());
  }),
);
assert.deepEqual(wrong, []);
