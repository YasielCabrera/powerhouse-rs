// A model whose reducers do what careless ones do: copy a missing input,
// divide by zero, leave the schema and throw every kind of value.
import { defineDocumentModel, materialize, ph } from "document-model";

class CustomFail extends Error {}

const reducers = defineDocumentModel({
  id: "lab/reducers",
  name: "Reducers",
  version: 1,
  description: "Unusual reducer results",
  extension: "reducers",
  author: { name: "Powerhouse Rust Lab" },
  scopes: {
    global: {
      schema: ph.object("ReducersState", {
        fields: {
          title: ph.String(),
          site: ph.URL(),
          count: ph.Int({ required: true }),
          items: ph.list(
            ph.ref(
              ph.object("ReducersItem", {
                fields: { id: ph.ID({ required: true }), note: ph.String() },
              }),
              { required: true },
            ),
            { required: true },
          ),
        },
      }),
      initialValue: { title: null, site: null, count: 0, items: [] },
    },
    local: { schema: null, initialValue: {} },
  },
});

const Declared = ph.error("Declared", { code: "DECLARED" });
const thrown: Record<string, () => unknown> = {
  type: () => new TypeError("wrong type"),
  range: () => new RangeError("out of range"),
  custom: () => new CustomFail("custom failure"),
  plain: () => new Error("plain failure"),
  empty: () => new Error(),
  string: () => "only text",
  null: () => null,
  undefined: () => undefined,
  object: () => ({ message: "not an error", errorCode: "IGNORED" }),
};

const operations = reducers.module("operations", {
  operations: ({ global }) => ({
    bump: global({
      input: ph.input({ fields: {} }),
      reduce(state) {
        state.count += 1;
      },
    }),
    setTitle: global({
      input: ph.input({ fields: { title: ph.String() } }),
      reduce(state, input) {
        state.title = input.title;
      },
    }),
    addItem: global({
      input: ph.input({
        fields: { id: ph.ID({ required: true }), note: ph.String() },
      }),
      reduce(state, input) {
        state.items.push({ id: input.id, note: input.note });
      },
    }),
    removeNote: global({
      input: ph.input({ fields: { id: ph.ID({ required: true }) } }),
      reduce(state, input) {
        state.items.find((item) => item.id === input.id)!.note = null;
      },
    }),
    divide: global({
      input: ph.input({ fields: { by: ph.Int({ required: true }) } }),
      reduce(state, input) {
        state.count = state.count / input.by;
      },
    }),
    clearSite: global({
      input: ph.input({ fields: {} }),
      reduce(state) {
        state.site = "";
      },
    }),
    // Leaves the schema with values that JSON changes or drops.
    scatter: global({
      input: ph.input({ fields: {} }),
      reduce(state) {
        Object.assign(state, {
          extra: {
            at: new Date(0),
            gone: undefined,
            run: () => 1,
            symbol: Symbol("s"),
            list: [undefined, NaN, Infinity, () => 1, Symbol("s"), -0],
            map: new Map([["a", 1]]),
          },
        });
      },
    }),
    // JSON has no form for it, so neither runtime can store the operation.
    overflow: global({
      input: ph.input({ fields: {} }),
      reduce(state) {
        Object.assign(state, { count: 1n });
      },
    }),
    fail: global({
      input: ph.input({ fields: { kind: ph.String({ required: true }) } }),
      errors: [Declared],
      reduce(state, input, { errors }) {
        state.title = "never stored";
        if (input.kind === "declared") throw new errors.Declared("declared");
        throw thrown[input.kind]();
      },
    }),
    spin: global({
      input: ph.input({ fields: {} }),
      reduce() {
        for (;;);
      },
    }),
    hoard: global({
      input: ph.input({ fields: {} }),
      reduce() {
        const kept: unknown[] = [];
        for (;;) kept.push({ kept });
      },
    }),
    exit: global({
      input: ph.input({ fields: {} }),
      reduce() {
        process.exit(3);
      },
    }),
  }),
});

export const Reducers = materialize(
  reducers.version({ modules: [operations] }),
);
