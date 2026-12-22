import { DriveCollectionId, bucketFor } from "@powerhousedao/reactor";
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
const cases = [];
for (const collection of [
  "a",
  "1e089b9d-cd69-45a8-990a-7fd8cd9d800b",
  "展示",
  "création",
  "🚦",
]) {
  for (const branch of ["main", "review.2", "phase.🧭", "lápiz", "日本語"]) {
    for (let n = 1; n <= 16; n++) cases.push([collection, branch, n]);
  }
}
const result = spawnSync(
  process.env.PH_PLACEMENT_DRIVER ?? "target/debug/examples/placement",
  [],
  {
    encoding: "utf8",
    input: cases.map((row) => JSON.stringify(row)).join("\n") + "\n",
  },
);
if (result.error) throw result.error;
assert.equal(result.status, 0, result.stderr);
assert.deepEqual(
  result.stdout
    .trimEnd()
    .split("\n")
    .map((row) => JSON.parse(row)),
  cases.map(([id, branch, n]) => {
    const key = DriveCollectionId.forDrive(id, branch).key;
    return [key, bucketFor(key, n)];
  }),
);
console.log(
  "PASS",
  cases.length,
  "TypeScript ↔ Rust drive placements over UTF-16 keys",
);
