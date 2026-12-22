import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import {
  applyUpgradeDocumentAction,
  inspectDocumentModelDefinition,
  reduceOne,
  stateReducerOf,
} from "document-model";
import { loadRustModels } from "./model.mjs";

const bytes = readFileSync(
  new URL(
    "../../../target/wasm32-unknown-unknown/release/examples/board_model.wasm",
    import.meta.url,
  ),
);
const {
  documentModels: [v1, v2],
  upgradeManifests: [manifest],
} = loadRustModels(bytes);

test("a Rust model family exports all specifications and its typed upgrade", () => {
  assert.equal(v1.version, 1);
  assert.equal(v2.version, 2);
  assert.equal(inspectDocumentModelDefinition(v2).kind, "structured");
  assert.deepEqual(v1.definition, v2.definition);
  const doc = v1.utils.createDocument({ global: { title: "Before" } });
  doc.state = { ...doc.state, global: { title: "Current" } };
  const action = {
    type: "UPGRADE_DOCUMENT",
    scope: "document",
    input: {
      model: "lab/board",
      fromVersion: 1,
      toVersion: 2,
    },
  };
  const next = applyUpgradeDocumentAction(doc, action, [manifest.upgrades.v2]);
  assert.equal(next.state.document.version, 2);
  assert.equal(next.initialState.document.version, 1);
  assert.deepEqual(next.initialState.global, {
    title: "Before",
    items: [],
    budget: 0,
    history: [],
  });
  assert.deepEqual(next.state.global, {
    title: "Current",
    items: [],
    budget: 0,
    history: [],
  });
  assert.deepEqual(next.state.local, { selected: null, filters: [] });
});

test("nested inputs, catalog scalars, signal dispatch and local operations survive Wasm", () => {
  let document = v2.utils.createDocument();
  const reducer = stateReducerOf(v2.reducer);
  const signals = [];
  const apply = (action) => {
    document = reduceOne(
      document,
      {
        id: action.id,
        action,
        timestampUtcMs: action.timestampUtcMs,
        skip: 0,
        index: 0,
        hash: "",
      },
      () => (draft, action) =>
        reducer(draft, action, (signal) => signals.push(signal)),
    );
  };
  const item = {
    id: "sprint-id",
    title: "Week 1",
    status: "IN_PROGRESS",
    dueAt: "2026-01-01T12:00:00.000Z",
  };
  assert.throws(() =>
    apply(v2.actions.addItem({ item: { ...item, title: "   " } })),
  );
  assert.equal(document.state.global.items.length, 0);
  const added = v2.actions.addItem({ item });
  apply(added);
  assert.deepEqual(document.state.global.history, [
    { __typename: "ItemAdded", source: added.id, item: item.id },
  ]);
  apply(v2.actions.selectItem({ id: item.id }));
  assert.deepEqual(document.state.global.items, [item]);
  assert.equal(document.state.local.selected, item.id);
  assert.deepEqual(signals, [
    {
      type: "CREATE_CHILD_DOCUMENT",
      input: { id: item.id, documentType: "lab/sprint" },
    },
  ]);
  assert.throws(() => apply(v2.actions.addItem({ item })), {
    errorCode: "DUPLICATE_ITEM",
  });
  assert.equal(signals.length, 1);
});

test("Rust metadata and enum defaults survive the TypeScript compiler", () => {
  const spec = v2.definition.specifications[1];
  assert.match(spec.state.global.materialized.schema, /@deprecated\(reason:/);
  const action = v2.actions.addItem({
    item: { id: "todo", title: "New item", dueAt: null },
  });
  const current = v2.reducer(v2.utils.createDocument(), action);
  assert.equal(current.state.global.items[0].status, "PLANNED");
  assert.equal(
    Object.hasOwn(current.operations.global[0].action.input.item, "status"),
    false,
  );
});
