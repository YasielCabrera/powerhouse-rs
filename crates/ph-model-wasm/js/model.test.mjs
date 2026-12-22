import { strict as assert } from "node:assert";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import {
  hashDocumentStateForScope,
  inspectDocumentModelDefinition,
  reduceOne,
  stateReducerOf,
} from "document-model";
import { Sprint } from "../../../interop/sprint.ts";
import { loadRustModel } from "./model.mjs";

const bytes = readFileSync(
  new URL(
    "../../../target/wasm32-unknown-unknown/release/ph_sprint_example.wasm",
    import.meta.url,
  ),
);
const wasm = loadRustModel(bytes);

test("a real Rust guest materializes as the TypeScript Sprint model", () => {
  assert.equal(inspectDocumentModelDefinition(wasm).kind, "structured");
  assert.deepEqual(wasm.definition, Sprint.definition);
});

test("real base-reducer 3 state, domain errors, and hashes agree", () => {
  let native = Sprint.utils.createDocument();
  let guest = structuredClone(native);
  function apply(model, state, action) {
    return reduceOne(
      state,
      {
        action,
        id: action.id,
        timestampUtcMs: action.timestampUtcMs,
        index: 0,
        hash: "",
        skip: 0,
      },
      () => stateReducerOf(model.reducer),
    );
  }
  for (const action of [
    Sprint.actions.renameSprint({ name: "📝".repeat(50000) }),
    Sprint.actions.setGoal({ goal: "Ship" }),
    Sprint.actions.addTask({ id: "a", title: "Verify" }),
    Sprint.actions.completeTask({ id: "a" }),
  ]) {
    native = apply(Sprint, native, action);
    guest = apply(wasm, guest, action);
    assert.deepEqual(guest.state, native.state);
    assert.equal(
      hashDocumentStateForScope(guest),
      hashDocumentStateForScope(native),
    );
  }
  const duplicate = Sprint.actions.addTask({ id: "a", title: "Duplicate" });
  for (const [model, state] of [
    [Sprint, native],
    [wasm, guest],
  ]) {
    assert.throws(() => apply(model, state, duplicate), {
      name: "DuplicateTask",
      errorCode: "DUPLICATE_TASK",
    });
  }
});
