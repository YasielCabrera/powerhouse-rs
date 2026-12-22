import { defineDocumentModel, materialize, ph } from "document-model";
import { defineScalar } from "document-model/scalars";
import { z } from "zod";

const Reference = defineScalar({
  name: "Reference",
  schema: z
    .string()
    .trim()
    .regex(/^PH-\d+$/),
});
const context = defineDocumentModel({
  id: "app/reference",
  name: "Reference",
  description: "Business reference",
  version: 1,
  extension: "ref",
  author: { name: "Powerhouse" },
  scopes: {
    global: {
      schema: ph.object("ReferenceState", {
        fields: { reference: Reference({ required: true }) },
      }),
      initialValue: { reference: "PH-0" },
    },
    local: { schema: null, initialValue: {} },
  },
});
const references = context.module("references", {
  operations: ({ global }) => ({
    setReference: global({
      input: ph.input({ fields: { reference: Reference({ required: true }) } }),
      reduce(state, input) {
        state.reference = input.reference;
      },
    }),
  }),
});
export const ReferenceModel = materialize(
  context.version({ modules: [references] }),
);
