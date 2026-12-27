// A model that needs Node, with a state that can become large.
import { existsSync } from "node:fs";
import { defineDocumentModel, materialize, ph } from "document-model";
import { defineScalar } from "document-model/scalars";
import { z } from "zod";

const Code = defineScalar({
  name: "TicketCode",
  schema: z.string().regex(/^PH-\d+$/),
});

const needsNode = defineDocumentModel({
  id: "test/needs-node",
  name: "NeedsNode",
  version: 1,
  description: "A model for a process of Node",
  extension: "node",
  author: { name: "Powerhouse Rust Lab" },
  scopes: {
    global: {
      schema: ph.object("NeedsNodeState", {
        fields: {
          text: ph.String({ required: true }),
          code: Code({ required: true }),
          items: ph.list(ph.String({ required: true }), { required: true }),
        },
      }),
      initialValue: { text: "", code: "PH-0", items: [] },
    },
    local: { schema: null, initialValue: {} },
  },
});

const operations = needsNode.module("operations", {
  operations: ({ global }) => ({
    setText: global({
      input: ph.input({ fields: { text: ph.String({ required: true }) } }),
      reduce(state, input) {
        state.text = input.text;
      },
    }),
    setCode: global({
      input: ph.input({ fields: { code: Code({ required: true }) } }),
      reduce(state, input) {
        state.code = input.code;
      },
    }),
    /** A thousand entries with a thousand characters each. */
    fill: global({
      input: ph.input({ fields: {} }),
      reduce(state) {
        const folder = existsSync("/") ? "/" : "none";
        for (let n = 0; n < 1000; n++)
          state.items.push(folder + String(n).padEnd(999, "x"));
      },
    }),
    refuse: global({
      input: ph.input({ fields: {} }),
      reduce() {
        throw new Error("not today");
      },
    }),
  }),
});
export const NeedsNode = materialize(
  needsNode.version({ modules: [operations] }),
);
