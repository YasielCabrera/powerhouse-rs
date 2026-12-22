import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { spawnSync } from "node:child_process";

const bootstrap = readFileSync(
  new URL("../bootstrap.mjs", import.meta.url),
  "utf8",
);
function launch(input, count) {
  const result = spawnSync(
    process.execPath,
    ["--input-type=module", "--eval", bootstrap, String(count)],
    { input, encoding: "utf8", timeout: 5000 },
  );
  if (result.error) throw result.error;
  return result;
}
test("large embedded host preserves byte boundaries, package resolution and both initial frames", () => {
  const source =
    "//" +
    "🍰".repeat(50000) +
    '\nimport {createInterface} from "node:readline"; import {isType} from "graphql";for await(const line of createInterface({input:process.stdin})){console.log(line,isType(null));}';
  const { status, stderr, stdout } = launch(
    source + "first\nsecond\n",
    Buffer.byteLength(source),
  );
  assert.equal(status, 0, stderr);
  assert.deepEqual(stdout.trim().split(/\r?\n/), [
    "first false",
    "second false",
  ]);
});
test("a truncated or oversized source is never executed", () => {
  const src = 'console.log("ran");';
  for (const length of [src.length + 2, 4 * 1024 * 1024 + 1]) {
    const result = launch(src, length);
    assert.notEqual(result.status, 0);
    assert.equal(result.stdout, "");
    assert.match(
      result.stderr,
      /Truncated embedded module|Invalid embedded module length/,
    );
  }
});
