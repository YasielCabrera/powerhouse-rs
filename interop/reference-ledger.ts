// Independent implementation for cross-checks. This path never imports Wasm.
import { defineDocumentModel, materialize, ph } from "document-model";

const required = { required: true } as const;
const Entry = ph.object("PointsLedgerEntry", {
  fields: {
    id: ph.String(required),
    label: ph.String(required),
    points: ph.Int(required),
  },
});
const model = defineDocumentModel({
  id: "lab/points-ledger",
  name: "PointsLedger",
  description: "Rust document model",
  author: { name: "Powerhouse Rust Lab" },
  extension: "points",
  version: 1,
  scopes: {
    global: {
      schema: ph.object("PointsLedgerState", {
        fields: {
          entries: ph.list(ph.ref(Entry, required), required),
          title: ph.String(required),
          total: ph.Int(required),
        },
      }),
      initialValue: { entries: [], title: "", total: 0 },
    },
    local: { schema: null, initialValue: {} },
  },
});

function rejection(message: string) {
  return Object.assign(new Error(message), { errorCode: "LEDGER_ERROR" });
}

function checked(total: number) {
  // The code-first Int scalar accepts numbers. The points model has a
  // narrower whole-number domain, including inside the JS runtime.
  if (!Number.isInteger(total)) throw rejection("expected whole points");
  if (total < -2147483648 || total > 2147483647)
    throw rejection("points overflow");
  return total;
}

const operations = model.module("operations", {
  operations: ({ global }) => ({
    setTitle: global({
      input: ph.input({ fields: { title: ph.String(required) } }),
      reduce(state, input) {
        state.title = input.title;
      },
    }),
    addEntry: global({
      input: ph.input({
        fields: {
          id: ph.String(required),
          label: ph.String(required),
          points: ph.Int(required),
        },
      }),
      reduce(state, { id, label, points }) {
        checked(points);
        if (!id.trim() || !label.trim())
          throw rejection("entry needs an id and label");
        if (state.entries.some((entry) => entry.id === id))
          throw rejection("duplicate entry id");
        state.total = checked(state.total + points);
        state.entries.push({ id, label, points });
      },
    }),
    removeEntry: global({
      input: ph.input({ fields: { id: ph.String(required) } }),
      reduce(state, input) {
        const index = state.entries.findIndex((entry) => entry.id === input.id);
        if (index < 0) throw rejection("unknown entry");
        state.total = checked(state.total - state.entries[index].points);
        state.entries.splice(index, 1);
      },
    }),
  }),
});
export const ReferenceLedger = materialize(
  model.version({ modules: [operations] }),
);
