// What TypeScript makes of the model in `defaults.ts`: its specification with
// the printed schemas, and the inputs that its operation accepts. `--record`
// writes the case file of the Rust test `defaults`, which declares the same
// model. Without it, the script checks that TypeScript still does the same.
import assert from "node:assert/strict";
import { readFile, writeFile } from "node:fs/promises";
import * as runtime from "document-model";
import { codeFirstRuntime, wireError } from "../crates/ph-model-js/runtime.mjs";
import { Defaults } from "./defaults.ts";

const path = new URL(
  "../crates/ph-model/tests/fixtures/defaults.json",
  import.meta.url,
);
const host = codeFirstRuntime(runtime, () => ({}));
await host.open({ documentModels: [Defaults], upgradeManifests: [] });
const window = { days: 1 };
const inputs = [
  {},
  { tags: ["a"] },
  { window },
  { tags: null, window },
  { tags: "a", window },
  { tags: ["a"], window: {} },
  { tags: ["a"], window: { days: "one" } },
  { tags: [], window, partial: null, windows: [{}], priorities: [] },
  { tags: ["a"], window, priorities: ["NONE"] },
  { tags: ["a"], window, windows: null, priorities: null, note: null },
];
const cases = inputs.map((input) => {
  const action = { id: "a", type: "PLAN", scope: "global", input };
  try {
    host.call({ method: "validateInput", index: 0, creator: "plan", input });
    const { state } = host.call({
      method: "reduce",
      index: 0,
      action,
      state: { seen: "" },
      context: {},
    });
    return { input, seen: JSON.parse(state.seen) };
  } catch (cause) {
    const { kind, message } = wireError(cause);
    assert.equal(kind, "invalid");
    return { input, error: message };
  }
});
const actual = JSON.parse(
  JSON.stringify({
    types: Defaults.definition.specifications[0].types,
    specification: Defaults.documentModel.global.specifications[0],
    cases,
  }),
);
if (process.argv.includes("--record")) {
  await writeFile(path, `${JSON.stringify(actual, null, 2)}\n`);
} else {
  assert.deepEqual(actual, JSON.parse(await readFile(path, "utf8")));
}
for (const { input, error } of cases)
  console.log(`${error ? "refused" : "accepted"}: ${JSON.stringify(input)}`);
