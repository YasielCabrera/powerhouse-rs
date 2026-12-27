// A model that needs Node, and whose reducers can end their process.
import { appendFileSync } from "node:fs";
import { defineDocumentModel, materialize, ph } from "document-model";

const fragile = defineDocumentModel({
  id: "test/fragile",
  name: "Fragile",
  version: 1,
  description: "Reducers that end their process",
  extension: "fragile",
  author: { name: "Powerhouse Rust Lab" },
  scopes: {
    global: {
      schema: ph.object("FragileState", {
        fields: { text: ph.String({ required: true }) },
      }),
      initialValue: { text: "" },
    },
    local: { schema: null, initialValue: {} },
  },
});

const none = ph.input({ fields: {} });
const text = ph.input({ fields: { text: ph.String({ required: true }) } });
const operations = fragile.module("operations", {
  operations: ({ global }) => ({
    setText: global({
      input: text,
      reduce(state, input) {
        state.text = input.text;
      },
    }),
    /** Notes each try in the file of this name, and ends the process. */
    exit: global({
      input: text,
      reduce(_, input) {
        appendFileSync(input.text, "x");
        process.exit(7);
      },
    }),
    loop: global({
      input: none,
      reduce() {
        for (;;);
      },
    }),
  }),
});
export const Fragile = materialize(fragile.version({ modules: [operations] }));
