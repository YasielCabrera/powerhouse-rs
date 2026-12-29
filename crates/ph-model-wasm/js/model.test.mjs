import { strict as assert } from "node:assert";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import {
  defineDocumentModel,
  hashDocumentStateForScope,
  inspectDocumentModelDefinition,
  materialize,
  ph,
  reduceOne,
  stateReducerOf,
} from "document-model";
import { defineScalar } from "document-model/scalars";
import { z } from "zod";
import { Sprint } from "../../../interop/sprint.ts";
import { loadRustModel, loadRustModels } from "./model.mjs";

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

test("each call starts with the models of one build", () => {
  const { Instance } = WebAssembly;
  let builds = 0;
  const memories = new Set();
  WebAssembly.Instance = function (module, imports) {
    const { exports } = new Instance(module, imports);
    if (imports) return { exports };
    const warm = () => (builds++, exports.warm());
    memories.add(exports.memory);
    return { exports: { ...exports, warm } };
  };
  try {
    const model = loadRustModel(bytes);
    const loaded = memories.size;
    const first = model.utils.createDocument();
    const rename = Sprint.actions.renameSprint({ name: "Launch" });
    const names = Array.from({ length: 100 }, () => {
      const next = model.reducer(first, rename);
      return next.state.global.name;
    });
    assert.deepEqual(new Set(names), new Set(["Launch"]));
    assert.ok(memories.size >= loaded + 100, "a call has its own memory");
    assert.equal(builds, 1);
  } finally {
    WebAssembly.Instance = Instance;
  }
});

test("an export of another type is no build of the models", () => {
  const { Instance } = WebAssembly;
  for (const name of ["memory", "run", "prepare", "none"]) {
    WebAssembly.Instance = function (module, imports) {
      const { exports } = new Instance(module, imports);
      return { exports: { ...exports, warm: exports[name] } };
    };
    try {
      const model = loadRustModel(bytes);
      const rename = Sprint.actions.renameSprint({ name: "Launch" });
      const next = model.reducer(model.utils.createDocument(), rename);
      assert.equal(next.state.global.name, "Launch");
    } finally {
      WebAssembly.Instance = Instance;
    }
  }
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

/** The model `marks` of `ph-sprint-example/src/statics.rs`. */
function marks() {
  const required = { required: true };
  const Mark = defineScalar({
    name: "Mark",
    description: "",
    representation: "string",
    schema: z.string().refine((value) => value !== "wrong"),
  });
  const marked = ph.object("Marked", { fields: { value: Mark(required) } });
  const plain = ph.object("Plain", { fields: { value: ph.String(required) } });
  const item = ph.union("Item", { members: [marked, plain] });
  const state = ph.object("MarksState", {
    fields: {
      item: ph.ref(() => item, required),
      marks: ph.list(
        ph.ref(() => marked, required),
        required,
      ),
    },
  });
  const model = defineDocumentModel({
    id: "lab/marks",
    name: "Marks",
    version: 1,
    description: "",
    extension: "marks",
    author: { name: "Powerhouse Rust Lab" },
    scopes: {
      global: {
        schema: state,
        initialValue: { item: { value: "first" }, marks: [] },
      },
      local: { schema: null, initialValue: {} },
    },
  });
  const operations = model.module("marks", {
    operations: ({ global }) => ({
      setItem: global({
        input: ph.input({ fields: { value: ph.String(required) } }),
        reduce(state, input) {
          state.item = input;
        },
      }),
    }),
  });
  return {
    model: materialize(model.version({ modules: [operations] })),
    validator: state.validator,
  };
}

test("a union takes a value that the package refuses for one member", () => {
  const { model: typescript, validator } = marks();
  const bytes = readFileSync(
    new URL(
      "../../../target/wasm32-unknown-unknown/release/examples/statics_model.wasm",
      import.meta.url,
    ),
  );
  const guest = loadRustModels(bytes).documentModels.find(
    (model) => model.documentModel.global.id === "lab/marks",
  );
  const wrong = { value: "wrong" };
  assert.ok(validator.safeParse({ item: wrong, marks: [] }).success);
  assert.ok(!validator.safeParse({ item: wrong, marks: [wrong] }).success);
  assert.ok(!validator.safeParse({ item: { value: 7 }, marks: [] }).success);
  // `tests/artifacts.rs` has the same hashes for native and WebAssembly models.
  const hashes = [
    "/TGpN4BEtvpl9N9Ku1NKrMn+PF0=",
    "um92PnzvxH6oEYEkUAFJXcO2qlk=",
  ];
  for (const model of [typescript, guest]) {
    let document = model.utils.createDocument();
    for (const [n, value] of ["wrong", "right", "wrong"].entries()) {
      document = model.reducer(document, model.actions.setItem({ value }));
      assert.deepEqual(document.state.global.item, { value });
      assert.equal(hashDocumentStateForScope(document), hashes[n % 2]);
    }
  }
});
