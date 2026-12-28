// A model with a field that has only one text, and an error with a template.
// The Rust model is `crates/ph-sprint-example/src/options.rs`.
import { defineDocumentModel, materialize, ph } from "document-model";

const Proof = ph.input("ProofInput", {
  fields: {
    place: ph.String({
      required: true,
      equals: "a\\/b",
      description: "Where it is",
    }),
  },
});
const options = defineDocumentModel({
  id: "lab/field-options",
  name: "FieldOptions",
  version: 1,
  description: "Fields with one text",
  extension: "field-options",
  author: { name: "Powerhouse Rust Lab" },
  scopes: {
    global: {
      schema: ph.object("FieldOptionsState", {
        fields: {
          format: ph.String({ required: true, equals: "v1\\.0" }),
          agreed: ph.String({ equals: "yes" }),
        },
      }),
      initialValue: { format: "v1.0", agreed: null },
    },
    local: { schema: null, initialValue: {} },
  },
});
const AlreadyAgreed = ph.error("AlreadyAgreed", {
  code: "ALREADY_AGREED",
  description: "Only once",
  template: "{format} has an answer",
});

const answers = options.module("answers", {
  operations: ({ global }) => ({
    agree: global({
      input: ph.input({
        fields: {
          format: ph.String({ required: true, equals: "v1\\.0" }),
          answer: ph.String({ equals: "yes", defaultValue: "yes" }),
          at: ph.DateTime({ equals: "2026-01-01T00:00:00\\.000Z" }),
          by: ph.PHID({ equals: "me", deprecated: "Nobody reads it" }),
          proofs: ph.list(ph.ref(Proof, { required: true })),
        },
      }),
      errors: [AlreadyAgreed],
      reduce(state) {
        if (state.agreed) throw new AlreadyAgreed("Already agreed");
        state.agreed = "yes";
      },
    }),
  }),
});

export const FieldOptions = materialize(
  options.version({ modules: [answers] }),
);
