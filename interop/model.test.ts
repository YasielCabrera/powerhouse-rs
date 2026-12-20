import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import {
  hashDocumentStateForScope,
  inspectDocumentModelDefinition,
} from "document-model";
import { Sprint } from "./sprint.ts";
import { labDrive } from "./drive.ts";
import { openModel } from "./host.ts";
import { ledger } from "./ledger.ts";

test("the Wasm has zero host imports and declares its own Powerhouse schema", () => {
  const bytes = readFileSync(
    "target/wasm32-unknown-unknown/release/ledger.wasm",
  );
  assert.deepEqual(
    WebAssembly.Module.imports(new WebAssembly.Module(new Uint8Array(bytes))),
    [],
  );
  const definition = ledger.definition;
  assert.equal(definition.model.documentType, "lab/points-ledger");
  const spec = definition.specifications[0];
  assert.match(
    spec.state.global.materialized.schema,
    /entries: \[PointsLedgerEntry!\]!/,
  );
  assert.match(spec.state.global.materialized.schema, /points: Int!/);
  assert.deepEqual(
    spec.modules[0].operations.map((op) => op.actionType).sort(),
    ["ADD_ENTRY", "REMOVE_ENTRY", "SET_TITLE"],
  );
});

test("every lab model has a structured code-first definition", () => {
  for (const model of [labDrive, Sprint, ledger]) {
    const result = inspectDocumentModelDefinition(model);
    assert.equal(result.kind, "structured");
    assert.equal(result.definition.compatibility.identity, "derived-v1");
    assert.equal(result.definition.compatibility.serialization, "canonical-v1");
  }
});

test("a Wasm memory growth cannot overwrite the next call or a preceding document", () => {
  const title = "🦀".repeat(80_000);
  const original = ledger.utils.createDocument();
  const renamed = ledger.reducer(original, ledger.actions.setTitle({ title }));
  assert.equal(renamed.state.global.title, title);
  const another = ledger.reducer(
    original,
    ledger.actions.addEntry({ id: "a", label: "x", points: 2 }),
  );
  assert.equal(another.state.global.total, 2);
  assert.equal(
    hashDocumentStateForScope(another),
    "0PmBwcnnumzfx6NTM2y1Qvnd3Us=",
  );
  assert.equal(renamed.state.global.total, 0);
  assert.equal(original.state.global.title, "");
});

test("the TypeScript bridge checks the declared scope and action before reduction", () => {
  const host = openModel(Sprint);
  const state = host.definition.specifications[0].state.global.initialValue;
  const action = Sprint.actions.renameSprint({ name: "Hello" });
  const ok = JSON.parse(host.step(JSON.stringify({ state, action })));
  assert.equal(ok.state.name, "Hello");
  assert.throws(
    () =>
      host.step(JSON.stringify({ state, action: { ...action, type: "BAD" } })),
    /Undeclared/,
  );
  assert.throws(
    () =>
      host.step(
        JSON.stringify({ state, action: { ...action, scope: "local" } }),
      ),
    /global/,
  );
});
