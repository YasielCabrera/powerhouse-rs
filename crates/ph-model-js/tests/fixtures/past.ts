import { defineDocumentModel, materialize, ph } from "document-model";
import { defineScalar } from "document-model/scalars";
import { z } from "zod";

const PastTime = defineScalar({
  name: "PastTime",
  schema: z.string().refine((time) => Date.parse(time) <= Date.now()),
});
const context = defineDocumentModel({
  id: "test/past",
  name: "Past",
  description: "A time that is over",
  version: 1,
  extension: "past",
  author: { name: "Powerhouse" },
  scopes: {
    global: {
      schema: ph.object("PastState", {
        fields: { at: PastTime({ required: true }) },
      }),
      initialValue: { at: "1970-01-01T00:00:00.000Z" },
    },
    local: { schema: null, initialValue: {} },
  },
});
const times = context.module("times", {
  operations: ({ global }) => ({
    setTime: global({
      input: ph.input({ fields: { at: PastTime({ required: true }) } }),
      reduce(state, input) {
        state.at = input.at;
      },
    }),
  }),
});
export const Past = materialize(context.version({ modules: [times] }));
