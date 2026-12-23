// The model of the contract case `models/defaults.json`. Its input fields
// have defaults of every kind, and the state shows what a reducer gets.
// contracts/KIT.md describes it.
import { defineDocumentModel, materialize, ph } from "document-model";

const required = { required: true } as const;
const Priority = ph.enum("FormPriority", { values: ["LOW", "HIGH"] });
const Window = ph.input("FormWindowInput", {
  fields: {
    label: ph.String(),
    days: ph.Int({ required: true, defaultValue: 7 }),
  },
});

const form = defineDocumentModel({
  id: "lab/form",
  name: "Form",
  version: 1,
  description: "Input defaults",
  extension: "form",
  author: { name: "Powerhouse Rust Lab" },
  scopes: {
    global: {
      schema: ph.object("FormState", {
        fields: {
          tags: ph.list(ph.String(required), required),
          days: ph.Int(),
          priorities: ph.list(ph.ref(Priority, required)),
          note: ph.String(),
        },
      }),
      initialValue: { tags: [], days: 0, priorities: [], note: "" },
    },
    local: { schema: null, initialValue: {} },
  },
});

const operations = form.module("operations", {
  operations: ({ global }) => ({
    fill: global({
      input: ph.input({
        fields: {
          tags: ph.list(ph.String(required), {
            required: true,
            defaultValue: ["new", "open"],
          }),
          window: ph.ref(Window, {
            required: true,
            defaultValue: { label: "short", days: 3 },
          }),
          priorities: ph.list(ph.ref(Priority, required), {
            defaultValue: ["HIGH"],
          }),
          note: ph.String({ defaultValue: "none" }),
        },
      }),
      reduce(state, input) {
        // The model refuses an action without the two required fields.
        state.tags = input.tags!;
        state.days = input.window!.days ?? null;
        state.priorities = input.priorities ?? null;
        state.note = input.note ?? null;
      },
    }),
  }),
});

export const Form = materialize(form.version({ modules: [operations] }));
