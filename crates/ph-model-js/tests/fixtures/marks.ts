/** The model `marks` of `ph-sprint-example/src/statics.rs`, in TypeScript. */
import { defineDocumentModel, materialize, ph } from "document-model";
import { defineScalar } from "document-model/scalars";
import { z } from "zod";

const required = { required: true } as const;
const Mark = defineScalar({
  name: "Mark",
  description: "",
  representation: "string",
  schema: z.string().refine((value) => value !== "wrong"),
});
// Both members have the same form, and only the package can tell them apart.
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

function marks(id: string, first: string) {
  const model = defineDocumentModel({
    id,
    name: "Marks",
    version: 1,
    description: "",
    extension: "marks",
    author: { name: "Powerhouse Rust Lab" },
    scopes: {
      global: {
        schema: state,
        initialValue: { item: { value: first }, marks: [] },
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
  return materialize(model.version({ modules: [operations] }));
}

export const Marks = marks("lab/marks", "first");
/** Only the second member of the union accepts the initial state. */
export const Plainly = marks("lab/plainly", "wrong");
export const validator = state.validator;
