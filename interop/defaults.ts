// A model with input defaults of every kind and a type that no field uses. The
// Rust test `defaults` declares the same model.
import { defineDocumentModel, materialize, ph } from "document-model";

const Priority = ph.enum("Priority", { values: ["LOW", "HIGH"] });
const Window = ph.input("WindowInput", {
  fields: {
    label: ph.String(),
    days: ph.Int({ required: true, defaultValue: 7 }),
  },
});
const Audit = ph.object("Audit", {
  description: "Written by an export",
  fields: {
    at: ph.String({ required: true }),
    priority: ph.ref(Priority),
  },
});

const defaults = defineDocumentModel({
  id: "lab/defaults",
  name: "Defaults",
  version: 1,
  description: "Input defaults",
  extension: "defaults",
  author: { name: "Powerhouse Rust Lab" },
  scopes: {
    auxiliaryTypes: [Audit],
    global: {
      schema: ph.object("DefaultsState", {
        fields: { seen: ph.String({ required: true }) },
      }),
      initialValue: { seen: "" },
    },
    local: { schema: null, initialValue: {} },
  },
});

const operations = defaults.module("operations", {
  operations: ({ global }) => ({
    plan: global({
      input: ph.input({
        fields: {
          tags: ph.list(ph.String({ required: true }), {
            required: true,
            defaultValue: ["new", "open"],
          }),
          window: ph.ref(Window, {
            required: true,
            defaultValue: { label: "short", days: 3 },
          }),
          partial: ph.ref(Window, { defaultValue: {} }),
          windows: ph.list(ph.ref(Window, { required: true }), {
            defaultValue: [{ label: "first", days: 1 }, {}],
          }),
          priorities: ph.list(ph.ref(Priority, { required: true }), {
            defaultValue: ["HIGH"],
          }),
          note: ph.String({ defaultValue: "none" }),
        },
      }),
      reduce(state, input) {
        state.seen = JSON.stringify(input);
      },
    }),
  }),
});

export const Defaults = materialize(
  defaults.version({ modules: [operations] }),
);
