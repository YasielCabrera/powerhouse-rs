/** A scalar that needs long to refuse a value. */
import { defineDocumentModel, materialize, ph } from "document-model";
import { defineScalar } from "document-model/scalars";
import { z } from "zod";

const required = { required: true } as const;
const Slow = defineScalar({
  name: "Slow",
  description: "",
  representation: "string",
  // "wrong 500 7" is refused after 500 rounds.
  schema: z.string().refine((value) => {
    const [word, rounds] = value.split(" ");
    let sum = 0;
    for (let round = 0; round < Number(rounds); round++) sum += round % 7;
    return word !== "wrong" || sum < 0;
  }),
});
const slow = ph.object("Checked", { fields: { value: Slow(required) } });
const plain = ph.object("Plain", { fields: { value: ph.String(required) } });
const item = ph.union("Item", { members: [slow, plain] });
const state = ph.object("SlowState", {
  fields: {
    items: ph.list(
      ph.ref(() => item, required),
      required,
    ),
  },
});
const model = defineDocumentModel({
  id: "test/slow",
  name: "Slow",
  version: 1,
  description: "",
  extension: "slow",
  author: { name: "Powerhouse Rust Lab" },
  scopes: {
    global: { schema: state, initialValue: { items: [] } },
    local: { schema: null, initialValue: {} },
  },
});
const clear = model.module("clear", {
  operations: ({ global }) => ({
    clear: global({
      input: ph.input({ fields: { value: ph.String() } }),
      reduce(state) {
        state.items = [];
      },
    }),
  }),
});
export const SlowModel = materialize(model.version({ modules: [clear] }));
