import assert from "node:assert/strict";
import test from "node:test";
import { exceeded, format, limits, rows, summary } from "./desktop.mjs";

const run = (value) =>
  Object.fromEntries(rows.map(({ key }) => [key, key === "size" ? 5 : value]));

test("a summary has the middle and the spread", () => {
  const result = summary([run(30), run(10), run(20)]);
  assert.deepEqual(result.start, { value: 20, low: 10, high: 30 });
  assert.equal(summary([run(10), run(20)]).start.value, 15);
  const row = rows.find(({ key }) => key === "start");
  assert.match(
    format(row, result.start),
    /20\.0 ms {2}\(10\.0 ms to 30\.0 ms\)/,
  );
  assert.doesNotMatch(format(row, { value: 1, low: 1, high: 1 }), /to/);
});

test("memory, size and frames have limits, and times have none", () => {
  for (const system of Object.keys(limits)) {
    const result = summary([run(Number.MAX_SAFE_INTEGER)]);
    result.size.value = Number.MAX_SAFE_INTEGER;
    const problems = exceeded(result, system);
    assert.equal(problems.length, Object.keys(limits[system]).length);
    const text = problems.join("\n");
    assert.match(text, /Size of the program/);
    assert.match(text, /Memory after the start/);
    assert.match(text, /Memory with a large drive/);
    assert.doesNotMatch(text, / ms/);
    assert.deepEqual(exceeded(summary([run(0)]), system), []);
  }
  assert.match(exceeded(summary([run(0)]), "other")[0], /no limits/);
});
