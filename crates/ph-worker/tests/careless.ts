// A model whose reducers use up what they get, for the tests of the limits.
import { createHash } from "node:crypto";
import { defineDocumentModel, materialize, ph } from "document-model";

const careless = defineDocumentModel({
  id: "test/careless",
  name: "Careless",
  version: 1,
  description: "Reducers without an end",
  extension: "careless",
  author: { name: "Powerhouse Rust Lab" },
  scopes: {
    global: {
      schema: ph.object("CarelessState", {
        fields: { text: ph.String({ required: true }) },
      }),
      initialValue: { text: "" },
    },
    local: { schema: null, initialValue: {} },
  },
});

const none = ph.input({ fields: {} });
const operations = careless.module("operations", {
  operations: ({ global }) => ({
    setText: global({
      input: ph.input({ fields: { text: ph.String({ required: true }) } }),
      reduce(state, input) {
        state.text = input.text;
      },
    }),
    /** Uses the replacements for Node, and the clock. */
    sign: global({
      input: none,
      reduce(state) {
        const digest = createHash("sha256").update("añ€").digest("hex");
        const text = Buffer.from("añ€").toString("base64");
        state.text = [digest, text, new Date().getTime()].join(" ");
      },
    }),
    loop: global({
      input: none,
      reduce() {
        for (;;);
      },
    }),
    /** A function of the engine reads a long text, and nothing else runs. */
    search: global({
      input: none,
      reduce() {
        const text = "x".repeat(1_000_000);
        for (;;) text.indexOf("y");
      },
    }),
    /** The same with a list. */
    scan: global({
      input: none,
      reduce() {
        const list = Array(100_000).fill(0);
        for (;;) list.indexOf(1);
      },
    }),
    fill: global({
      input: none,
      reduce() {
        const all: string[] = [];
        for (;;) all.push("x".repeat(100_000) + all.length);
      },
    }),
    recurse: global({
      input: none,
      reduce(state) {
        const down = (): number => down() + 1;
        state.text = String(down());
      },
    }),
    /** As deep as `docs/packages.md` promises. */
    descend: global({
      input: none,
      reduce(state) {
        const down = (n: number): number => n && 1 + down(n - 1);
        const each = (n: number): void =>
          [n].forEach((n) => (n ? each(n - 1) : undefined));
        each(250);
        JSON.parse("[".repeat(1000) + "]".repeat(1000));
        state.text = String(down(1000));
      },
    }),
    /** Deeper than the engine can read or write. */
    nest: global({
      input: none,
      reduce(state) {
        let nested: unknown[] = [];
        for (let depth = 0; depth < 1_000_000; depth++) nested = [nested];
        state.text = JSON.stringify(nested);
      },
    }),
  }),
});
export const Careless = materialize(
  careless.version({ modules: [operations] }),
);
