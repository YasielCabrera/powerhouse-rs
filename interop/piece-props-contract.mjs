// The values a piece action receives, compared with the TypeScript runtime.
// Every prop type meets every value, so a difference has nowhere to hide.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { build } from "esbuild";
import { join } from "node:path";
import { pathToFileURL } from "node:url";

const source = process.env.PH_TS_SOURCE;
if (!source) throw new Error("Set PH_TS_SOURCE to the TypeScript checkout");
const load = async (options) => {
  const result = await build({
    bundle: true,
    write: false,
    format: "esm",
    platform: "node",
    logLevel: "error",
    ...options,
  });
  const text = Buffer.from(result.outputFiles[0].contents).toString("base64");
  return import("data:text/javascript;base64," + text);
};
const reference = await load({
  // TypeScript prints a stack trace for each value that is not a date.
  drop: ["console"],
  entryPoints: [
    join(
      source,
      "packages/reactor-workflow/src/pieces/activepieces/context/normalize.ts",
    ),
  ],
});
// The bridge is concatenated into one worker script, so it has no exports.
const bridge = new URL(
  "../crates/ph-extensions/piece-props.mjs",
  import.meta.url,
);
const rust = await load({
  stdin: {
    contents: `import { Socket } from "node:net";
      import { Readable } from "node:stream";
      const local = { getStore: () => undefined };
      const call = () => { throw new Error("no host"); };
      ${readFileSync(bridge, "utf8")}
      export { prepareProps };`,
    resolveDir: new URL(".", pathToFileURL(process.cwd() + "/")).pathname,
  },
});

const types = [
  ..."SHORT_TEXT LONG_TEXT RICH_TEXT NUMBER CHECKBOX DATE_TIME ARRAY OBJECT".split(
    " ",
  ),
  ..."JSON DROPDOWN STATIC_DROPDOWN MULTI_SELECT_DROPDOWN".split(" "),
  ..."STATIC_MULTI_SELECT_DROPDOWN MARKDOWN DYNAMIC COLOR FILE".split(" "),
];
const values = [
  undefined,
  null,
  "",
  " ",
  "text",
  "42",
  "4.5",
  "-1e3",
  "0x10",
  "Infinity",
  "NaN",
  "1,000",
  "12abc",
  42,
  0,
  -0.5,
  "true",
  "false",
  "TRUE",
  "yes",
  true,
  false,
  "2026-02-03",
  "2026-02-03T04:05:06Z",
  "2026-02-03T04:05:06+02:00",
  "03/02/2026",
  "February 3, 2026",
  "13:30",
  1770091200000,
  "1770091200000",
  "[1,2]",
  "[]",
  '["a"]',
  "[1,",
  '{"a":1}',
  "{}",
  "{a:1}",
  '"quoted"',
  "null",
  "a,b",
  [],
  [1, "two"],
  [{ a: "1" }],
  {},
  { a: "1" },
  { a: ["1", "2"], b: "x" },
  { nested: { deep: [1] } },
  "data:text/plain;base64,aGVsbG8=",
  "data:text/plain,hello",
  "aGVsbG8=",
];
const variants = [
  {},
  { required: true },
  { defaultValue: "7" },
  { required: true, defaultValue: [] },
];
const nested = {
  a: { type: "NUMBER", displayName: "A", required: true },
  b: {
    type: "CHECKBOX",
    displayName: "B",
    required: false,
    defaultValue: "true",
  },
};
const outcome = async (run, prop, value) => {
  const given = value === undefined ? {} : { x: structuredClone(value) };
  try {
    const out = await run('action "x"', { x: structuredClone(prop) }, given);
    const show = (v) =>
      Buffer.isBuffer(v) ? { bytes: v.toString("base64") } : v;
    return JSON.parse(
      JSON.stringify(out, (_, v) =>
        v?.data && Buffer.isBuffer(v.data)
          ? { ...v, data: show(v.data) }
          : v?.type === "Buffer"
            ? { bytes: Buffer.from(v.data).toString("base64") }
            : v,
      ),
    );
  } catch (error) {
    // Which fields are refused has to match. The wording may differ.
    const fields = error.message.match(/\w+ \(\w+\):|\w+[.[]\d+\]?\.\w+/g);
    return { name: error.name, fields };
  }
};
let compared = 0;
const different = [];
const compare = async (prop) => {
  for (const value of values) {
    const [ours, theirs] = await Promise.all([
      outcome(rust.prepareProps, prop, value),
      outcome(reference.preparePropsValue, prop, value),
    ]);
    compared++;
    try {
      assert.deepEqual(ours, theirs);
    } catch {
      different.push({ prop, value, ours, theirs });
    }
  }
};
for (const type of types)
  for (const variant of variants)
    await compare({ type, displayName: "X", required: false, ...variant });
for (const variant of variants)
  await compare({
    type: "ARRAY",
    displayName: "X",
    required: false,
    properties: nested,
    ...variant,
  });
for (const { prop, value, ours, theirs } of different.slice(0, 12))
  console.error(JSON.stringify([prop.type, value, ours, theirs]).slice(0, 400));
assert.equal(different.length, 0, `${different.length} of ${compared} differ`);
console.log(`Piece props: ${compared} combinations match TypeScript`);
