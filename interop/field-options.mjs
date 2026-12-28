// The model of `field-options.ts` in TypeScript and as a Rust guest: the same
// definition, and the same inputs are refused with the same texts. `--record`
// writes the case file for the native model.
import assert from "node:assert/strict";
import { readFile, writeFile } from "node:fs/promises";
import * as runtime from "document-model";
import { codeFirstRuntime, wireError } from "../crates/ph-model-js/runtime.mjs";
import { loadRustModel } from "../crates/ph-model-wasm/js/model.mjs";
import { FieldOptions } from "./field-options.ts";

const here = (path) => new URL(path, import.meta.url);
const input = (more) => ({ format: "v1.0", ...more });
const at = "2026-01-01T00:00:00.000Z";
const inputs = [
  input(),
  input({ answer: "yes", at, by: "me", proofs: [{ place: "a/b" }] }),
  input({ answer: null, at: null, by: null, proofs: null }),
  {},
  { format: "v1x0" },
  { format: "v1.0\n" },
  { format: " v1.0" },
  { format: 1 },
  input({ answer: "no" }),
  input({ answer: "" }),
  input({ at: "2026-01-02T00:00:00.000Z" }),
  input({ at: "tomorrow" }),
  input({ by: "you", answer: "YES" }),
  input({ proofs: [{ place: "a/b" }, { place: "a\\/b" }] }),
];
async function results(model) {
  const host = codeFirstRuntime(runtime, () => ({}));
  await host.open({ documentModels: [model], upgradeManifests: [] });
  const state = { format: "v1.0", agreed: null };
  return inputs.map((input) => {
    const action = { id: "a", type: "AGREE", scope: "global", input };
    try {
      host.call({ method: "validateInput", index: 0, creator: "agree", input });
      const reduce = { method: "reduce", index: 0, action, state, context: {} };
      return { input, state: host.call(reduce).state };
    } catch (cause) {
      const { kind, message } = wireError(cause);
      assert.equal(kind, "invalid");
      return { input, error: message };
    }
  });
}
const plain = (value) => JSON.parse(JSON.stringify(value));
const describe = async (model) =>
  plain({
    definition: model.definition,
    specification: model.documentModel.global.specifications[0],
    cases: await results(model),
  });

const actual = await describe(FieldOptions);
const path = here("field-options.json");
if (process.argv.includes("--record")) {
  await writeFile(path, `${JSON.stringify(actual, null, 2)}\n`);
} else {
  assert.deepEqual(actual, JSON.parse(await readFile(path, "utf8")));
  const guest = here(
    "../target/wasm32-unknown-unknown/release/examples/options_model.wasm",
  );
  const rust = await describe(loadRustModel(await readFile(guest)));
  assert.deepEqual(rust, actual);
}
assert.equal(actual.cases.filter((one) => one.error).length, 11);
console.log("PASS  equals and templates are the same in both languages");
