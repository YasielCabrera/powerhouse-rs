// The same decimal numbers in the same model: written in TypeScript, as a Rust
// guest in the TypeScript host, and as native Rust. Every digit is in the hash.
import { readFileSync } from "node:fs";
import assert from "node:assert/strict";
import { defineDocumentModel, materialize, ph } from "document-model";
import { loadRustModel } from "../crates/ph-model-wasm/js/model.mjs";
import { startServer } from "./server.ts";
import { equivalent, rust, until } from "./mesh-peer.mjs";

const numbers = { required: true };
const sum = defineDocumentModel({
  id: "lab/sum",
  name: "Sum",
  version: 1,
  description: "Adds numbers",
  extension: "sum",
  author: { name: "Powerhouse Rust Lab" },
  scopes: {
    global: {
      schema: ph.object("SumState", {
        fields: {
          total: ph.Float(numbers),
          last: ph.list(ph.Float(numbers), numbers),
        },
      }),
      initialValue: { total: 0, last: [] },
    },
    local: { schema: null, initialValue: {} },
  },
});
const adding = sum.module("sum", {
  operations: ({ global }) => ({
    add: global({
      input: ph.input({
        fields: { values: ph.list(ph.Float(numbers), numbers) },
      }),
      reduce(state, { values }) {
        state.total += values.reduce((all, value) => all + value, 0);
        state.last = values;
      },
    }),
  }),
});
const TypeScript = materialize(sum.version({ modules: [adding] }));
const guest = loadRustModel(
  readFileSync(
    new URL(
      "../target/wasm32-unknown-unknown/release/examples/decimals_model.wasm",
      import.meta.url,
    ),
  ),
);

const given = [
  [0.9999999999999999],
  [1.4000000000000001, 0.1, 0.2],
  [1 / 3, 2 / 3, 1e21, 5e-324, 123456789.12345679],
  ...Array.from({ length: 20 }, (_, n) => [Math.sqrt(n + 2) / 10]),
];
const states = [];
for (const model of [TypeScript, guest]) {
  const server = await startServer([model]);
  const native = await rust("--decimals");
  try {
    const id = (await server.create("lab/sum")).header.id;
    const add = async (values) =>
      (await server.write.execute(id, "main", [model.actions.add({ values })]))
        .readable;
    for (const values of given) await add(values);
    await native.sync("upstream", server, server.driveId);
    await equivalent(server, native, id);
    // And the other direction.
    for (const values of given) await native.apply(id, "ADD", { values });
    await native.sync("upstream", server, server.driveId);
    await until(async () => {
      states.push((await equivalent(server, native, id)).state);
    }, "the numbers of the native server");
    const last = states.at(-1);
    assert.deepEqual(last.last, given.at(-1));
  } finally {
    await native.close();
    await server.close();
  }
}
assert.equal(states.at(-1).total, states[0].total);
console.log(
  "PASS  Decimal numbers give the same hash in TypeScript, in a guest and in native Rust",
);
